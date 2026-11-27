"""Run live PetKit/Gemini acceptance in an isolated local directory.

PYTHONPATH=src python scripts/validate_joint_evidence.py --source-day 2026-10-27 \
    --output-dir tmp/joint-acceptance --analyze
Media downloads and Gemini uploads occur only when explicitly requested here.
Feishu is optional and requires a separate test table ID, never the configured table.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path

from meow_toilet.adapters.feishu import FeishuBitableSink
from meow_toilet.adapters.gemini import GeminiAnalyzer
from meow_toilet.adapters.petkit import PetKitApiAdapter
from meow_toilet.adapters.video import FfmpegVideoProcessor
from meow_toilet.config import get_settings
from meow_toilet.domain.entities import PipelineRequest
from meow_toilet.scheduler.service import PetKitPollingScheduler
from meow_toilet.services.artifacts import PersistentArtifactStore
from meow_toilet.services.feishu_sync import FeishuSyncService
from meow_toilet.services.pipeline import LitterEventPipeline
from meow_toilet.services.sql_task_store import SqlAlchemyMediaTaskStore
from meow_toilet.services.temp_files import TemporaryMediaStore


async def run(args: argparse.Namespace) -> None:
    settings = get_settings()
    root = Path(args.output_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)
    database = root / "acceptance.db"
    if str(database) in {
        settings.database_url.removeprefix("sqlite:///"),
        settings.database_fallback_url.removeprefix("sqlite:///"),
    }:
        raise ValueError("Acceptance must use an isolated database")
    if args.feishu_test_table_id == settings.feishu_bitable_table_id:
        raise ValueError("Feishu acceptance cannot use the configured production table")
    store = SqlAlchemyMediaTaskStore(f"sqlite:///{database}")
    petkit = PetKitApiAdapter.from_settings(settings)
    analyzer = GeminiAnalyzer.from_settings(settings) if args.analyze else None
    feishu = (
        FeishuBitableSink.from_settings(
            replace(settings, feishu_bitable_table_id=args.feishu_test_table_id)
        )
        if args.feishu_test_table_id
        else None
    )
    try:
        artifacts = PersistentArtifactStore(root / "screenshots", root / "previews")
        scheduler = PetKitPollingScheduler(
            petkit=petkit,
            task_store=store,
            artifact_store=artifacts,
            timezone_name=settings.app_timezone,
        )
        await scheduler.poll(source_day=args.source_day)
        tasks = await store.list_tasks()
        negatives = {"105874_1793058031", "105874_1792979487", "105874_1792887825"}
        assert not any(t.media.id in negatives for t in tasks)
        assert all(t.media.event_type == "pet_out" for t in tasks)
        pipeline = (
            LitterEventPipeline(
                petkit=petkit,
                video_processor=FfmpegVideoProcessor(),
                analyzer=analyzer,
                artifact_store=artifacts,
                temp_store=TemporaryMediaStore(root / "media"),
            )
            if analyzer
            else None
        )
        for task in tasks:
            assert all(
                i.related_event == task.media.raw_event_id for i in task.media.cleaning_images
            )
            if pipeline and not task.elimination_type and task.status.value == "queued":
                started = await store.start_task(task.id, datetime.now(UTC))
                if started:
                    outcome = await pipeline.run(
                        PipelineRequest(started.media, evidence_state=started.evidence_state)
                    )
                    task = await store.mark_succeeded(task.id, datetime.now(UTC), outcome)
            if feishu and task.elimination_type:
                started_sync = await store.start_feishu_sync(task.id, datetime.now(UTC))
                if started_sync:
                    row = await FeishuSyncService(feishu=feishu).sync_task(started_sync)
                    await store.mark_feishu_sync_succeeded(
                        task.id, datetime.now(UTC), feishu_record_id=row
                    )
        report = []
        for task in await store.list_tasks():
            state = {k: v for k, v in task.evidence_state.items() if k != "media"}
            report.append(
                {
                    "id": task.id,
                    "event_type": task.media.event_type,
                    "status": task.status.value,
                    "elimination_type": task.elimination_type,
                    "reason": task.raw_summary,
                    "screenshot": task.screenshot_path,
                    "images": [
                        {k: v for k, v in asdict(i).items() if k not in {"url", "aes_key"}}
                        for i in task.media.cleaning_images
                    ],
                    "evidence": state,
                    "feishu_record_id": task.feishu_record_id,
                }
            )
        (root / "results.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str)
        )
        print(f"Saved {len(report)} isolated event results to {root / 'results.json'}")
    finally:
        await petkit.aclose()
        if analyzer:
            await analyzer.aclose()
        if feishu:
            await feishu.aclose()
        store.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-day", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument(
        "--analyze", action="store_true", help="Upload downloaded evidence to Gemini"
    )
    parser.add_argument(
        "--feishu-test-table-id", help="Optional separately created isolation table"
    )
    asyncio.run(run(parser.parse_args()))

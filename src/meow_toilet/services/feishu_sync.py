from __future__ import annotations

from pathlib import Path

from meow_toilet.domain.entities import (
    AnalysisResult,
    EliminationStatus,
    EliminationType,
    MediaTask,
    ScreenshotArtifact,
    SyncStatus,
)
from meow_toilet.services.interfaces import FeishuSink


class FeishuSyncService:
    def __init__(self, *, feishu: FeishuSink) -> None:
        self._feishu = feishu

    async def sync_task(self, task: MediaTask) -> str | None:
        if task.feishu_sync_status == SyncStatus.SUCCEEDED and task.feishu_record_id:
            return task.feishu_record_id
        if not task.evidence_state and (task.event_time is None or task.elimination_type is None):
            raise ValueError(f"Task {task.id} is missing analysis data for Feishu sync.")
        if (
            not task.evidence_state
            and task.elimination_type
            and not task.elimination_type.includes_stool
        ):
            return task.feishu_record_id
        if task.screenshot_path is None and not task.evidence_state:
            raise ValueError(f"Task {task.id} is missing persisted screenshot path.")
        screenshot_path = Path(task.screenshot_path) if task.screenshot_path else None
        latest = (task.evidence_state.get("history") or [{}])[-1]
        missing = tuple(latest.get("missing_reasons", []))
        if screenshot_path is not None and not screenshot_path.is_file():
            if not task.evidence_state:
                raise FileNotFoundError(f"Persisted screenshot for task {task.id} is missing.")
            screenshot_path = None
            missing += ("已保存的视频截图无法读取",)
        analysis = AnalysisResult(
            event_time=task.event_time or task.media.started_at,
            event_offset_seconds=latest.get("event_offset_seconds"),
            screenshot_offset_seconds=latest.get("screenshot_offset_seconds"),
            evidence_source=latest.get("evidence_source"),
            cleaning_image_ids=tuple(latest.get("cleaning_image_ids", [])),
            missing_reasons=missing,
            elimination_type=task.elimination_type or EliminationType.UNKNOWN,
            elimination_status=task.occurrence if task.evidence_state else None,
            stool_score=task.stool_score,
            stool_shape_note=task.stool_shape_note,
            confidence=task.confidence or 0.0,
            raw_summary=task.raw_summary or task.last_error or "素材不足，是否排泄待确认。",
        )
        screenshot = (
            ScreenshotArtifact(path=screenshot_path, captured_at=task.event_time)
            if screenshot_path and analysis.occurrence != EliminationStatus.NO_ELIMINATION
            else None
        )
        return await self._feishu.upsert_event(
            task.media,
            analysis,
            screenshot,
            existing_record_id=task.feishu_record_id,
        )

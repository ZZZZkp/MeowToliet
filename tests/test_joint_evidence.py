from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from pypetkitapi import LitterRecord

from meow_toilet.adapters.gemini import GeminiAnalyzer
from meow_toilet.adapters.petkit import PetKitApiAdapter
from meow_toilet.domain.entities import (
    AnalysisResult,
    CleaningImage,
    EliminationStatus,
    EliminationType,
    JobStatus,
    PetKitMedia,
    PipelineOutcome,
    PipelineRequest,
    SyncStatus,
)
from meow_toilet.services.artifacts import PersistentArtifactStore
from meow_toilet.services.evidence import backfill_review_task
from meow_toilet.services.feishu_sync import FeishuSyncService
from meow_toilet.services.pipeline import (
    LitterEventPipeline,
    MediaAcquisitionFailed,
    UnchangedEvidence,
)
from meow_toilet.services.sql_task_store import SqlAlchemyMediaTaskStore
from meow_toilet.services.task_store import InMemoryMediaTaskStore
from meow_toilet.services.temp_files import TemporaryMediaStore

NOW = datetime(2026, 10, 27, 2, tzinfo=UTC)


def media(**changes):
    return replace(
        PetKitMedia(
            id="raw-event",
            device_id="123",
            started_at=NOW,
            source_day="2026-10-27",
            cover_url=None,
            encrypted_download_url="video",
            event_type="pet_out",
            raw_event_id="raw-event",
        ),
        **changes,
    )


def image(index=0, *, local=True):
    return CleaningImage(
        id=f"image-{index}",
        cleaning_event_id="clean",
        related_event="raw-event",
        order=index,
        url=f"image{index}",
        local_path=f"image{index}.jpg" if local else None,
    )


def result(kind=EliminationType.UNKNOWN):
    return AnalysisResult(
        event_time=NOW,
        event_offset_seconds=None,
        elimination_type=kind,
        stool_score=None,
        stool_shape_note=None,
        confidence=0.6,
        raw_summary="证据不足，无法判断",
        evidence_source="video_only",
    )


@pytest.fixture(params=["memory", "sql"])
def store(request, tmp_path):
    s = (
        InMemoryMediaTaskStore()
        if request.param == "memory"
        else SqlAlchemyMediaTaskStore(f"sqlite:///{tmp_path / 'tasks.db'}")
    )
    yield s
    if hasattr(s, "dispose"):
        s.dispose()


@pytest.mark.parametrize(
    ("kind", "status"),
    [
        (EliminationType.PEE, EliminationStatus.CONFIRMED),
        (EliminationType.POOP, EliminationStatus.CONFIRMED),
        (EliminationType.BOTH, EliminationStatus.CONFIRMED),
        (EliminationType.UNKNOWN, EliminationStatus.CONFIRMED),
        (EliminationType.UNKNOWN, EliminationStatus.PENDING),
        (EliminationType.NONE, EliminationStatus.NO_ELIMINATION),
    ],
)
def test_confirmed_and_pending_events_enter_feishu_sync(store, kind, status):
    async def run():
        m = media()
        task, _ = await store.enqueue_media(m, NOW)
        outcome = PipelineOutcome(m.id, None, replace(result(kind), elimination_status=status))
        completed = await store.mark_succeeded(task.id, NOW, outcome)
        assert completed.elimination_type == kind
        assert completed.occurrence == status
        if status != EliminationStatus.NO_ELIMINATION:
            assert completed.feishu_sync_status == SyncStatus.PENDING
            assert await store.start_next_feishu_sync(NOW) is not None
        else:
            assert completed.feishu_sync_status is None
            assert await store.start_next_feishu_sync(NOW) is None

    asyncio.run(run())


def test_absence_needs_full_video_and_fresh_post_deadline_photo_check(store):
    async def run():
        candidate = media(cleaning_listing_complete=True)
        task, _ = await store.enqueue_media(candidate, NOW)
        video_result = replace(result(), video_supports_no_elimination=True)
        task = await store.mark_succeeded(
            task.id, NOW + timedelta(days=1), PipelineOutcome(candidate.id, None, video_result)
        )
        task = await store.mark_feishu_sync_succeeded(
            task.id, NOW + timedelta(days=1), feishu_record_id="same-row"
        )
        task, _ = await store.enqueue_media(candidate, NOW + timedelta(days=6))
        assert task.occurrence == EliminationStatus.PENDING
        cutoff = NOW + timedelta(days=7)
        task, _ = await store.enqueue_media(candidate, cutoff, fresh=False)
        assert task.occurrence == EliminationStatus.PENDING
        assert not task.evidence_state.get("photo_absence_confirmed")
        task, _ = await store.enqueue_media(candidate, cutoff, fresh=True)
        assert task.occurrence == EliminationStatus.NO_ELIMINATION
        assert task.elimination_type == EliminationType.NONE
        assert task.feishu_sync_status == SyncStatus.PENDING

        async def upsert_event(media, analysis, screenshot, *, existing_record_id):
            assert analysis.occurrence == EliminationStatus.NO_ELIMINATION
            assert existing_record_id == "same-row"
            assert screenshot is None
            return existing_record_id

        sink = SimpleNamespace(upsert_event=upsert_event)
        assert await FeishuSyncService(feishu=sink).sync_task(task) == "same-row"

    asyncio.run(run())


@pytest.mark.parametrize("has_clear_video", [True, False])
def test_photo_placeholder_or_incomplete_video_stays_pending(store, has_clear_video):
    async def run():
        candidate = media(
            cleaning_listing_complete=True,
            cleaning_images=(image(local=False),) if has_clear_video else (),
        )
        task, _ = await store.enqueue_media(candidate, NOW)
        await store.mark_succeeded(
            task.id,
            NOW + timedelta(days=1),
            PipelineOutcome(
                candidate.id, None, replace(result(), video_supports_no_elimination=has_clear_video)
            ),
        )
        task, _ = await store.enqueue_media(candidate, NOW + timedelta(days=7))
        assert task.occurrence == EliminationStatus.PENDING
        assert task.evidence_state["photo_absence_confirmed"] is not has_clear_video

    asyncio.run(run())


def test_review_video_is_available_only_for_seven_days(tmp_path):
    store = PersistentArtifactStore(tmp_path / "screenshots")
    source = tmp_path / "source.mp4"
    source.write_bytes(b"decoded")
    candidate = media()
    store.persist_review_video(candidate, source, NOW)
    before, expiry = NOW + timedelta(days=6), NOW + timedelta(days=7)
    archived = store.load_review_video(candidate, before)
    assert archived is not None and archived.read_bytes() == b"decoded"
    assert store.load_review_video(candidate, expiry) is None
    store.prune_review_videos(expiry)
    assert not archived.exists()


def test_v2_backfill_reclassifies_old_none_without_overwriting_history(store):
    async def run():
        candidate = media()
        task, _ = await store.enqueue_media(candidate, NOW)
        task = await store.mark_succeeded(
            task.id, NOW, PipelineOutcome(candidate.id, None, result(EliminationType.NONE))
        )
        old = replace(task, evidence_state={**task.evidence_state, "workflow_version": 2})
        updated = backfill_review_task(old, NOW)
        assert updated.occurrence == EliminationStatus.PENDING
        assert updated.elimination_type == EliminationType.UNKNOWN
        assert updated.evidence_state["history"][0]["elimination_type"] == "none"
        assert updated.feishu_sync_status == SyncStatus.PENDING
        assert backfill_review_task(updated, NOW) is updated

    asyncio.run(run())


def test_video_is_queued_immediately_and_later_photos_trigger_reanalysis(store):
    async def run():
        m = media()
        t, created = await store.enqueue_media(m, NOW)
        assert created and t.status == JobStatus.QUEUED
        assert t.evidence_state["poll_count"] == 1
        assert await store.start_next_task(NOW) is not None
        t = await store.mark_succeeded(t.id, NOW, PipelineOutcome(m.id, None, result()))
        t = await store.mark_feishu_sync_succeeded(t.id, NOW, feishu_record_id="original-row")
        t, _ = await store.enqueue_media(m, NOW + timedelta(days=2))
        assert t.status == JobStatus.SUCCEEDED
        complete = replace(m, cleaning_images=(image(), image(1)))
        t, _ = await store.enqueue_media(complete, NOW + timedelta(days=3))
        assert t.status == JobStatus.QUEUED
        await store.start_task(t.id, NOW + timedelta(days=3))
        t = await store.mark_succeeded(
            t.id, NOW + timedelta(days=3), PipelineOutcome(m.id, None, result(EliminationType.PEE))
        )
        assert t.feishu_record_id == "original-row"
        assert len(t.evidence_state["history"]) == 2
        assert t.evidence_state["history"][0]["elimination_type"] == "unknown"
        t, _ = await store.enqueue_media(complete, NOW + timedelta(days=4))
        assert t.status == JobStatus.SUCCEEDED
        assert len(await store.list_tasks()) == 1

    asyncio.run(run())


def test_missing_all_then_recover_expiry_and_manual_retry(store):
    async def run():
        m = media(encrypted_download_url=None)
        t, _ = await store.enqueue_media(m, NOW)
        assert t.status == JobStatus.WAITING
        t, _ = await store.enqueue_media(m, NOW + timedelta(days=1))
        assert t.status == JobStatus.MEDIA_FAILED
        assert t.elimination_type is None
        t, _ = await store.enqueue_media(
            replace(m, cleaning_images=(image(),)), NOW + timedelta(days=2)
        )
        assert t.status == JobStatus.QUEUED
        # Expiry does not restart from failure/retry time.
        t, _ = await store.enqueue_media(
            media(cleaning_images=(image(), image(1))), NOW + timedelta(days=8)
        )
        assert t.evidence_state["reconciliation"] == "expired"
        assert datetime.fromisoformat(t.evidence_state["deadline"]) == NOW + timedelta(days=7)
        assert await store.start_task(t.id, NOW + timedelta(days=8)) is not None

    asyncio.run(run())


def test_sql_restart_keeps_wait_and_history_untouched(tmp_path):
    async def run():
        url = f"sqlite:///{tmp_path / 'restart.db'}"
        s = SqlAlchemyMediaTaskStore(url)
        candidate = media(encrypted_download_url=None, cleaning_images=(image(),))
        t, _ = await s.enqueue_media(candidate, NOW)
        old = replace(media(), id="historical", event_type=None)
        await s.enqueue_media(old, NOW)
        s.dispose()
        s = SqlAlchemyMediaTaskStore(url)
        t, _ = await s.enqueue_media(candidate, NOW + timedelta(minutes=10))
        assert t.status == JobStatus.WAITING and t.evidence_state["poll_count"] == 1
        h, _ = await s.enqueue_media(replace(old, event_type="pet_out"), NOW + timedelta(days=1))
        assert not h.evidence_state and h.status == JobStatus.QUEUED
        t, _ = await s.enqueue_media(candidate, NOW + timedelta(days=1))
        assert t.status == JobStatus.QUEUED
        s.dispose()

    asyncio.run(run())


def test_strict_association_and_entire_group():
    record = LitterRecord(
        eventId="raw-event",
        eventType=10,
        enumEventType="pet_out",
        timestamp=123,
        subContent=[
            dict(
                eventId="clean",
                enumEventType="clean_over",
                relatedEvent="raw-event",
                shitPictures=[dict(shitPicture=f"url{i}", shitAesKey="key") for i in range(5)],
            ),
            dict(
                eventId="wrong",
                enumEventType="clean_over",
                relatedEvent="another-event",
                shitPictures=[dict(shitPicture="wrong", shitAesKey="key")],
            ),
        ],
    )
    images, errors = PetKitApiAdapter._cleaning_images(record)
    assert len(images) == 5 and [i.order for i in images] == list(range(5))
    assert all(i.related_event == "raw-event" for i in images)
    assert errors == ("清理事件关联不明",)


@pytest.mark.parametrize("kind", list(EliminationType))
def test_five_categories_keep_null_video_times(kind):
    parsed = GeminiAnalyzer._parse_model_payload(
        json.dumps(
            {
                "elimination_type": kind.value,
                "event_offset_seconds": None,
                "screenshot_offset_seconds": None,
                "cleaning_image_ids": ["image-0"],
                "raw_summary": "依据清理图，视频不可定位",
            }
        )
    )
    r = GeminiAnalyzer._payload_to_result(parsed, media())
    assert r.elimination_type == kind and r.event_offset_seconds is None
    assert r.event_time == NOW
    assert r.cleaning_image_ids == ("image-0",)


def test_image_only_all_images_sent_and_no_upload_or_fake_time(tmp_path):
    photos = []
    for i in range(5):
        p = tmp_path / f"{i}.jpg"
        p.write_bytes(b"\xff\xd8\xffjpeg")
        photos.append(replace(image(i), local_path=str(p)))
    m = media(encrypted_download_url=None, cleaning_images=tuple(photos))
    calls = []

    def handler(req):
        calls.append(req)
        body = json.loads(req.content)
        parts = body["contents"][0]["parts"]
        assert sum("inline_data" in p for p in parts) == 5
        assert all(any(i.id in p.get("text", "") for p in parts) for i in photos)
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "elimination_type": "unknown",
                                            "event_offset_seconds": 12,
                                            "screenshot_offset_seconds": 20,
                                            "cleaning_image_ids": [photos[0].id],
                                            "raw_summary": "结块形态无法区分",
                                            "confidence": 0.5,
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ]
            },
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            a = GeminiAnalyzer(api_key="test", model="test", client=client)
            r = await a.analyze_litter_evidence(None, m)
            assert r.event_offset_seconds is None and r.screenshot_offset_seconds is None
            assert r.evidence_source == "images_only"
            assert len(calls) == 1

    asyncio.run(run())


def test_pipeline_image_only_never_creates_screenshot_and_missing_skips_ai(tmp_path):
    photo = tmp_path / "image.jpg"
    photo.write_bytes(b"jpeg")
    calls = []

    class Analyzer:
        async def analyze_litter_evidence(self, video, m, **kwargs):
            calls.append(m)
            assert video is None
            return result()

    pipeline = LitterEventPipeline(
        petkit=SimpleNamespace(),
        video_processor=SimpleNamespace(),
        analyzer=Analyzer(),
        temp_store=TemporaryMediaStore(tmp_path / "temp"),
        artifact_store=PersistentArtifactStore(tmp_path / "screenshots"),
    )

    async def run():
        m = media(
            encrypted_download_url=None, cleaning_images=(replace(image(), local_path=str(photo)),)
        )
        outcome = await pipeline.run(PipelineRequest(m))
        assert outcome.screenshot is None
        with pytest.raises(UnchangedEvidence):
            await pipeline.run(
                PipelineRequest(m, evidence_state={"analyzed_version": outcome.input_version})
            )
        with pytest.raises(MediaAcquisitionFailed):
            await pipeline.run(PipelineRequest(media(encrypted_download_url=None)))
        assert len(calls) == 1
        assert list((tmp_path / "temp").iterdir()) == []

    asyncio.run(run())


def test_pet_detect_three_counterexamples_excluded_at_adapter(monkeypatch):
    from pypetkitapi.const import RecordType
    from pypetkitapi.media import MediaCloud

    a = PetKitApiAdapter(
        username="test", password="test", region="cn", timezone_name="Asia/Shanghai"
    )
    from meow_toilet.domain.entities import PetKitDevice

    device = PetKitDevice("123", "test", "test", "test")
    negatives = ["105874_1793058031", "105874_1792979487", "105874_1792887825"]
    records = [
        LitterRecord(eventId=i, eventType=20, enumEventType="pet_detect", timestamp=n)
        for n, i in enumerate(negatives)
    ]
    records.append(
        LitterRecord(eventId="real", eventType=10, enumEventType="pet_out", timestamp=10)
    )
    a._device_entities["123"] = SimpleNamespace(device_records=[])
    clouds = [
        MediaCloud(
            event_id=r.event_id,
            event_type=RecordType.PET if r.event_type == 20 else RecordType.TOILETING,
            device_id=123,
            user_id=1,
            image=None,
            video=None,
            filepath="test",
            aes_key="",
            timestamp=r.timestamp,
        )
        for r in records
    ]

    async def fetch(**kwargs):
        return records

    async def gather(entities):
        assert [r.event_id for r in entities[0].device_records] == ["real"]
        return clouds

    async def session(operation):
        return await operation(
            SimpleNamespace(media_manager=SimpleNamespace(gather_all_media_from_cloud=gather))
        )

    monkeypatch.setattr(a, "_run_with_session_recovery", session)
    monkeypatch.setattr(a, "_fetch_litter_records_for_day", fetch)
    found = asyncio.run(a.list_media(device, "2026-10-27"))
    assert [m.id for m in found] == ["real"]
    assert found[0].encrypted_download_url is None  # image-only/missing video remains discoverable


def test_feishu_joint_updates_same_row_and_replaces_full_attachments(tmp_path):
    from meow_toilet.adapters.feishu import FeishuBitableSink

    files = []
    for i in range(5):
        p = tmp_path / f"{i}.jpg"
        p.write_bytes(b"jpeg")
        files.append(replace(image(i), local_path=str(p)))
    m = media(encrypted_download_url=None, cleaning_images=tuple(files))
    changes, uploads = [], []

    def handler(req):
        path = req.url.path
        if path.endswith("tenant_access_token/internal"):
            return httpx.Response(200, json={"code": 0, "tenant_access_token": "test"})
        if path.endswith("/fields"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {"field_id": "c", "field_name": "清理图片", "type": 17},
                            {"field_id": "s", "field_name": "大便照片", "type": 17},
                            {"field_id": "d", "field_name": "大便描述", "type": 1},
                            {
                                "field_id": "e",
                                "field_name": "排泄类型",
                                "type": 3,
                                "property": {
                                    "options": [
                                        {"id": str(i), "name": name}
                                        for i, name in enumerate(
                                            [
                                                "大便",
                                                "小便",
                                                "大小便都有",
                                                "未见排泄",
                                                "无法判断",
                                                "看不清",
                                            ]
                                        )
                                    ]
                                },
                            },
                        ]
                    },
                },
            )
        if path.endswith("upload_all"):
            uploads.append(req)
            return httpx.Response(
                200, json={"code": 0, "data": {"file_token": f"token{len(uploads)}"}}
            )
        assert req.method == "PUT" and path.endswith("/records/original-row")
        changes.append(json.loads(req.content)["fields"])
        return httpx.Response(
            200, json={"code": 0, "data": {"record": {"record_id": "original-row"}}}
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            sink = FeishuBitableSink(
                app_id="test",
                app_secret="test",
                app_token="test",
                table_id="test",
                field_mapping={
                    "screenshot": "大便照片",
                    "stool_shape_note": "大便描述",
                    "elimination_type": "排泄类型",
                },
                client=client,
            )
            for _ in range(2):
                assert (
                    await sink.upsert_event(
                        m,
                        replace(result(), evidence_source="images_only"),
                        None,
                        existing_record_id="original-row",
                    )
                    == "original-row"
                )
        assert len(changes) == 2 and len(uploads) == 10
        assert all(len(f["清理图片"]) == 5 and f["大便照片"] == [] for f in changes)
        assert all(f["排泄类型"] == "无法判断" and "仅图片" in f["大便描述"] for f in changes)

    asyncio.run(run())


def test_ambiguous_material_overrides_high_confidence_and_invented_video_time(tmp_path):
    p = tmp_path / "photo.jpg"
    p.write_bytes(b"jpeg")
    m = media(encrypted_download_url=None, cleaning_images=(replace(image(), local_path=str(p)),))

    def handler(req):
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "elimination_type": "poop",
                                            "visual_evidence": "indeterminate",
                                            "video_evidence_visible": False,
                                            "event_offset_seconds": 20,
                                            "screenshot_offset_seconds": 30,
                                            "confidence": 0.99,
                                            "raw_summary": "条状结块",
                                            "stool_shape_note": "成型",
                                            "cleaning_image_ids": ["image-0"],
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ]
            },
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            a = GeminiAnalyzer(api_key="test", model="test", client=c)
            r = await a.analyze_litter_evidence(None, m)
            assert r.elimination_type == EliminationType.UNKNOWN
            assert r.stool_shape_note is None
            assert r.event_offset_seconds is None and r.screenshot_offset_seconds is None
            assert r.model_payload["elimination_type"] == "poop"

    asyncio.run(run())


@pytest.mark.parametrize(
    "kind,evidence,has_video,visible,offset,expected_status,expected_kind",
    [
        ("poop", "exposed_stool", True, True, 8, "confirmed", "poop"),
        ("unknown", "untyped_waste", True, True, 8, "confirmed", "unknown"),
        ("pee", "urine", True, False, None, "pending", "unknown"),
        ("pee", "urine", False, True, 8, "pending", "unknown"),
        ("pee", "urine", True, True, None, "pending", "unknown"),
        ("pee", "indeterminate", True, True, 8, "pending", "unknown"),
    ],
)
def test_single_gemini_call_requires_locatable_video_evidence(
    monkeypatch,
    tmp_path,
    kind,
    evidence,
    has_video,
    visible,
    offset,
    expected_status,
    expected_kind,
):
    photo = tmp_path / "cleaning.jpg"
    photo.write_bytes(b"jpeg")
    candidate = media(cleaning_images=(replace(image(), local_path=str(photo)),))

    async def upload(_path):
        return SimpleNamespace(name="video", mime_type="video/mp4", uri="test-video")

    async def wait(_name):
        return await upload(None)

    async def delete(_name):
        pass

    calls = []

    def handler(req):
        calls.append(req.url.path)
        parts = json.loads(req.content)["contents"][0]["parts"]
        assert sum("inline_data" in part for part in parts) == 1
        assert any("file_data" in part for part in parts) is has_video
        payload = {
            "elimination_type": kind,
            "visual_evidence": evidence,
            "video_evidence_visible": visible,
            "event_offset_seconds": offset,
            "screenshot_offset_seconds": offset,
            "cleaning_image_ids": ["image-0"],
            "confidence": 0.99,
            "raw_summary": "证据说明",
        }
        return httpx.Response(
            200, json={"candidates": [{"content": {"parts": [{"text": json.dumps(payload)}]}}]}
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            analyzer = GeminiAnalyzer(api_key="test", model="test", client=client)
            monkeypatch.setattr(analyzer, "_upload_file", upload)
            monkeypatch.setattr(analyzer, "_wait_until_active", wait)
            monkeypatch.setattr(analyzer, "_delete_file", delete)
            outcome = await analyzer.analyze_litter_evidence(
                Path("video.mp4") if has_video else None, candidate
            )
            assert calls == ["/v1beta/models/test:generateContent"]
            assert outcome.occurrence == EliminationStatus(expected_status)
            assert outcome.elimination_type == EliminationType(expected_kind)
            assert outcome.screenshot_offset_seconds == (
                8 if expected_status == "confirmed" else None
            )
            assert outcome.model_payload["elimination_type"] == kind

    asyncio.run(run())


@pytest.mark.parametrize("has_video,full_visit", [(True, True), (True, False), (False, True)])
def test_gemini_no_waste_requires_full_video_and_stays_pending(monkeypatch, has_video, full_visit):
    async def upload(_path):
        return SimpleNamespace(name="video")

    async def wait(_name):
        return object()

    async def delete(_name):
        pass

    async def generate(*_args, **_kwargs):
        return {
            "elimination_type": "none",
            "visual_evidence": "no_waste",
            "full_visit_visible": full_visit,
            "video_evidence_visible": False,
            "confidence": 0.9,
            "raw_summary": "画面中未见排泄物。",
        }

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _req: None)) as client:
            analyzer = GeminiAnalyzer(api_key="test", model="test", client=client)
            monkeypatch.setattr(analyzer, "_upload_file", upload)
            monkeypatch.setattr(analyzer, "_wait_until_active", wait)
            monkeypatch.setattr(analyzer, "_delete_file", delete)
            monkeypatch.setattr(analyzer, "_generate_structured_response", generate)
            candidate = media()
            result = await analyzer.analyze_litter_evidence(
                Path("video.mp4") if has_video else None, candidate
            )
            assert result.video_supports_no_elimination == (has_video and full_visit)
            assert result.occurrence == EliminationStatus.PENDING
            assert result.elimination_type == EliminationType.UNKNOWN

    asyncio.run(run())


def test_dashboard_entire_image_group_and_missing_paths(tmp_path):
    from meow_toilet.services.dashboard import DashboardMediaService

    async def run():
        s = InMemoryMediaTaskStore()
        pictures = []
        for i in range(5):
            p = tmp_path / f"{i}.jpg"
            p.write_bytes(b"\xff\xd8\xffjpeg")
            pictures.append(replace(image(i), local_path=str(p)))
        t, _ = await s.enqueue_media(media(cleaning_images=tuple(pictures)), NOW)
        service = DashboardMediaService(task_store=s)
        for pic in pictures:
            asset = await service.load_cleaning_asset(t.id, pic.id)
            assert asset == (b"\xff\xd8\xffjpeg", "image/jpeg")
        assert await service.load_cleaning_asset(t.id, "unrelated-image") is None
        assert await service.load_cleaning_asset("unrelated-event", pictures[0].id) is None

    asyncio.run(run())


def test_failed_video_waits_daily_then_image_fallback_does_not_repeat_ai(tmp_path):
    from meow_toilet.services.retries import RetryPolicy
    from meow_toilet.workers.jobs import MediaJobWorker

    photo = tmp_path / "photo.jpg"
    photo.write_bytes(b"jpeg")
    m = media(cleaning_images=(replace(image(), local_path=str(photo)),))
    calls = []
    clock = [NOW]

    class Gateway:
        async def download_media(self, media, destination):
            raise OSError("video unavailable")

    class Analyzer:
        async def analyze_litter_evidence(self, video, media, **kwargs):
            calls.append(media)
            assert video is None
            return replace(
                result(), evidence_source="images_only", missing_reasons=kwargs["missing_reasons"]
            )

    async def run():
        s = InMemoryMediaTaskStore()
        t, _ = await s.enqueue_media(m, NOW)
        p = LitterEventPipeline(
            petkit=Gateway(),
            video_processor=SimpleNamespace(),
            analyzer=Analyzer(),
            artifact_store=PersistentArtifactStore(tmp_path / "screenshots"),
            temp_store=TemporaryMediaStore(tmp_path / "temp"),
        )
        w = MediaJobWorker(
            task_store=s,
            pipeline=p,
            feishu_sync_service=SimpleNamespace(),
            retry_policy=RetryPolicy(max_attempts=3, backoff_seconds=60, max_backoff_seconds=3600),
            stale_task_timeout_seconds=3600,
            now_provider=lambda: clock[0],
        )
        t = await w.process_task(t.id)
        assert t.status == JobStatus.WAITING and not calls
        clock[0] += timedelta(days=1)
        await s.enqueue_media(m, clock[0])
        t = await w.process_task(t.id)
        assert t.status == JobStatus.SUCCEEDED and len(calls) == 1
        assert t.evidence_state["completeness"] == "partial"
        clock[0] += timedelta(days=1)
        await s.enqueue_media(m, clock[0])
        t = await w.process_task(t.id)
        assert t.status == JobStatus.SUCCEEDED and len(calls) == 1
        assert len(t.evidence_state["history"]) == 1

    asyncio.run(run())


def test_feishu_empty_table_items_null_is_empty_not_error():
    from meow_toilet.adapters.feishu import FeishuBitableSink, FeishuField

    def handler(req):
        return httpx.Response(
            200, json={"code": 0, "data": {"items": None, "total": 0, "has_more": False}}
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            sink = FeishuBitableSink(
                app_id="test",
                app_secret="test",
                app_token="test",
                table_id="test",
                field_mapping={},
                client=client,
            )
            found = await sink._find_existing_record_id(
                media_id="new",
                media_field=FeishuField("id", "eventId", 1),
                tenant_access_token="test",
            )
            assert found is None

    asyncio.run(run())


def test_scheduler_app_timezone_and_cross_day_window():
    from meow_toilet.domain.entities import PetKitDevice
    from meow_toilet.scheduler.service import PetKitPollingScheduler

    days = []

    class Gateway:
        async def ensure_session(self):
            pass

        async def list_devices(self):
            return [PetKitDevice("123", "test", "test", "test")]

        async def list_media(self, device, source_day):
            days.append(source_day)
            return []

    scheduler = PetKitPollingScheduler(
        petkit=Gateway(),
        task_store=InMemoryMediaTaskStore(),
        now_provider=lambda: datetime(2026, 10, 26, 18, tzinfo=UTC),
        timezone_name="Asia/Shanghai",
    )
    poll = asyncio.run(scheduler.poll())
    assert poll.source_day == "2026-10-27"
    assert set(days) == {f"2026-10-{d}" for d in range(20, 28)}


def test_scheduler_dedupes_legacy_ids_per_device():
    from meow_toilet.domain.entities import PetKitDevice
    from meow_toilet.scheduler.service import PetKitPollingScheduler

    class Gateway:
        async def ensure_session(self):
            pass

        async def list_devices(self):
            return [PetKitDevice(id, id, id, "home") for id in ("105874", "108228")]

        async def list_media(self, device, source_day):
            return [media(device_id=device.id, source_day=source_day)]

    async def run():
        store = InMemoryMediaTaskStore()
        legacy_media = media(
            id=f"105874_{int(NOW.timestamp())}", device_id="105874", event_type=None
        )
        await store.enqueue_media(legacy_media, NOW)
        scheduler = PetKitPollingScheduler(
            petkit=Gateway(), task_store=store, now_provider=lambda: NOW
        )
        poll = await scheduler.poll(source_day="2026-10-27")
        assert poll.scanned_device_count == 2
        assert poll.deduped_task_count == poll.enqueued_task_count == 1
        assert {task.id for task in await store.list_tasks()} == {
            legacy_media.dedupe_key,
            "108228:raw-event",
        }

    asyncio.run(run())


def test_sql_local_petkit_time_does_not_gain_eight_hours(tmp_path):
    from zoneinfo import ZoneInfo

    async def run():
        s = SqlAlchemyMediaTaskStore(f"sqlite:///{tmp_path / 'timezone.db'}")
        local = datetime(2026, 10, 27, 3, 5, 50, tzinfo=ZoneInfo("Asia/Shanghai"))
        m = media(started_at=local, cleaning_images=(image(),))
        t, _ = await s.enqueue_media(m, NOW)
        assert t.media.started_at == local
        assert t.media.started_at.astimezone(ZoneInfo("Asia/Shanghai")).hour == 3
        t = await s.mark_succeeded(
            t.id, NOW, PipelineOutcome(m.id, None, replace(result(), event_time=local))
        )
        assert t.event_time == local
        s.dispose()

    asyncio.run(run())


def test_background_worker_cannot_bypass_material_wait(store):
    from meow_toilet.services.retries import RetryPolicy
    from meow_toilet.workers.jobs import MediaJobWorker

    async def run():
        t, _ = await store.enqueue_media(
            media(encrypted_download_url=None, cleaning_images=(image(),)), NOW
        )
        assert t.status == JobStatus.WAITING
        worker = MediaJobWorker(
            task_store=store,
            pipeline=SimpleNamespace(),
            feishu_sync_service=SimpleNamespace(),
            retry_policy=RetryPolicy(max_attempts=3, backoff_seconds=60, max_backoff_seconds=3600),
            stale_task_timeout_seconds=3600,
            now_provider=lambda: NOW,
        )
        assert (await worker.process_task(t.id)).status == JobStatus.WAITING
        assert await worker.process_next_job() is None

    asyncio.run(run())


def test_background_worker_stops_expired_queued_evidence(store):
    from meow_toilet.services.retries import RetryPolicy
    from meow_toilet.workers.jobs import MediaJobWorker

    async def run():
        t, _ = await store.enqueue_media(media(cleaning_images=(image(),)), NOW)
        worker = MediaJobWorker(
            task_store=store,
            pipeline=SimpleNamespace(),
            feishu_sync_service=SimpleNamespace(),
            retry_policy=RetryPolicy(max_attempts=3, backoff_seconds=60, max_backoff_seconds=3600),
            stale_task_timeout_seconds=3600,
            now_provider=lambda: NOW + timedelta(days=8),
        )
        t = await worker.process_task(t.id)
        assert t.status == JobStatus.MEDIA_FAILED
        assert t.evidence_state["reconciliation"] == "expired"
        assert not t.elimination_type

    asyncio.run(run())

"""Versioned evidence state; shared by SQL and in-memory stores.

Only pet_out tasks opt in. A repeated/manual poll inside the daily interval cannot
advance the fallback clock. Signed URL refreshes are deliberately not input changes.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, replace
from datetime import datetime, timedelta
from typing import Any

from meow_toilet.domain.entities import (
    AnalysisResult,
    CleaningImage,
    EliminationStatus,
    EliminationType,
    JobStatus,
    MediaTask,
    PetKitMedia,
    PipelineOutcome,
    ScreenshotArtifact,
    SyncStatus,
)

REVIEW_WINDOW = timedelta(days=7)
WORKFLOW_VERSION = 3


def media_payload(media: PetKitMedia) -> dict[str, Any]:
    return {
        "event_type": media.event_type,
        "raw_event_id": media.raw_event_id,
        "cleaning_images": [asdict(image) for image in media.cleaning_images],
        "evidence_errors": list(media.evidence_errors),
        "cleaning_listing_complete": media.cleaning_listing_complete,
    }


def media_from_payload(media: PetKitMedia, payload: dict[str, Any]) -> PetKitMedia:
    return replace(
        media,
        event_type=payload.get("event_type"),
        raw_event_id=payload.get("raw_event_id"),
        cleaning_images=tuple(CleaningImage(**item) for item in payload.get("cleaning_images", [])),
        evidence_errors=tuple(payload.get("evidence_errors", [])),
        cleaning_listing_complete=payload.get("cleaning_listing_complete", False),
    )


def input_version(media: PetKitMedia) -> str:
    inputs = ["video" if media.encrypted_download_url else ""]
    inputs.extend(sorted(image.id for image in media.cleaning_images if image.local_path))
    return hashlib.sha256(json.dumps(inputs).encode()).hexdigest()


def observe(task: MediaTask, media: PetKitMedia, now: datetime, *, fresh: bool = True) -> MediaTask:
    if media.event_type != "pet_out":
        return task
    state = dict(task.evidence_state)
    # Existing historical rows are never enrolled implicitly.
    if not state and task.attempts:
        return task
    if not state:
        state = {
            "workflow_version": WORKFLOW_VERSION,
            "first_seen": now.isoformat(),
            "last_poll": now.isoformat(),
            "poll_count": 1,
            "deadline": (media.started_at + REVIEW_WINDOW).isoformat(),
            "history": [],
        }
    elif now - datetime.fromisoformat(state["last_poll"]) >= timedelta(days=1):
        state["poll_count"] += 1
        state["last_poll"] = now.isoformat()
    old_images = {image.id: image for image in task.media.cleaning_images}
    images = []
    for image in media.cleaning_images:
        old = old_images.pop(image.id, None)
        if old and old.local_path and not image.local_path:
            image = replace(image, local_path=old.local_path, error=None)
        images.append(image)
    images.extend(old_images.values())
    media = replace(
        media,
        cleaning_images=tuple(images),
        encrypted_download_url=(media.encrypted_download_url or task.media.encrypted_download_url),
    )
    state["media"] = media_payload(media)
    state["input_version"] = input_version(media)
    video = bool(media.encrypted_download_url)
    pictures = [image for image in media.cleaning_images if image.local_path]
    complete = video and bool(pictures) and len(pictures) == len(media.cleaning_images)
    state["missing_reasons"] = list(media.evidence_errors)
    if not video:
        state["missing_reasons"].append("视频缺失或尚未上传")
    if not pictures:
        state["missing_reasons"].append("清理图片缺失或不可用")
    state["missing_reasons"].extend(image.error for image in media.cleaning_images if image.error)
    state["completeness"] = (
        "complete" if complete else "partial" if video or pictures else "missing"
    )
    expired = now >= datetime.fromisoformat(state["deadline"])
    if expired and not state.get("final_photo_lookup_done"):
        state["final_photo_lookup_done"] = True
    if expired and fresh:
        state["photo_absence_confirmed"] = (
            media.cleaning_listing_complete
            and not media.evidence_errors
            and not media.cleaning_images
        )
    state["reconciliation"] = "expired" if expired else "complete" if complete else "pending"
    status = task.status
    busy = status == JobStatus.RUNNING or (
        task.feishu_sync_status is not None and task.feishu_sync_status.value == "running"
    )
    changed = state["input_version"] != state.get("analyzed_version")
    if not busy and not expired:
        if complete or state["poll_count"] >= 2:
            if not video and not pictures:
                status = JobStatus.MEDIA_FAILED
            elif changed:
                status = JobStatus.QUEUED
        elif not state.get("analyzed_version"):
            status = JobStatus.WAITING
    elif not busy and expired and status in {JobStatus.WAITING, JobStatus.QUEUED}:
        status = JobStatus.SUCCEEDED if task.elimination_type else JobStatus.MEDIA_FAILED
    updated = replace(
        task,
        media=media,
        evidence_state=state,
        status=status,
        last_error="素材获取失败" if status == JobStatus.MEDIA_FAILED else task.last_error,
    )
    return finalize_expired_review(updated, now) if expired and not busy else updated


def finalize_expired_review(task: MediaTask, now: datetime) -> MediaTask:
    state = task.evidence_state
    if state.get("reconciliation") != "expired":
        return task
    if task.occurrence == EliminationStatus.PENDING and state.get("photo_absence_confirmed"):
        latest = (state.get("history") or [{}])[-1]
        if latest.get("video_supports_no_elimination") is True:
            analysis = AnalysisResult(
                event_time=task.event_time or task.media.started_at,
                event_offset_seconds=None,
                elimination_type=EliminationType.NONE,
                stool_score=None,
                stool_shape_note=None,
                confidence=task.confidence or 0,
                raw_summary="完整录像未见排泄物，七天追补后确认无关联清理照片。",
                evidence_source=latest.get("evidence_source"),
                model_payload=latest.get("model_payload", {}),
                elimination_status=EliminationStatus.NO_ELIMINATION,
                video_supports_no_elimination=True,
            )
            return complete_analysis(
                task,
                PipelineOutcome(
                    task.media.id,
                    None,
                    analysis,
                    input_version=state.get("analyzed_version"),
                    change_reason="七天追补完成",
                ),
                now,
            )
    if task.status in {JobStatus.MEDIA_FAILED, JobStatus.FAILED} and not task.feishu_sync_status:
        return replace(
            task,
            updated_at=now,
            feishu_sync_status=SyncStatus.PENDING,
            feishu_sync_next_attempt_at=now,
        )
    return task


def complete_analysis(task: MediaTask, outcome: PipelineOutcome, now: datetime) -> MediaTask:
    analysis = outcome.analysis
    record_id = outcome.feishu_record_id or task.feishu_record_id
    if task.evidence_state:
        sync_required = (
            analysis.occurrence != EliminationStatus.NO_ELIMINATION
            or bool(record_id)
            or task.feishu_sync_attempts > 0
        )
    else:
        sync_required = analysis.elimination_type.includes_stool
    updated = replace(
        task,
        status=JobStatus.SUCCEEDED,
        updated_at=now,
        finished_at=now,
        screenshot_path=outcome.screenshot.path if outcome.screenshot else None,
        feishu_record_id=record_id,
        feishu_sync_status=SyncStatus.PENDING if sync_required else None,
        feishu_sync_attempts=0,
        feishu_synced_at=None,
        feishu_sync_next_attempt_at=now if sync_required else None,
        feishu_sync_last_error=None,
        feishu_sync_last_error_kind=None,
        event_time=analysis.event_time,
        elimination_type=analysis.elimination_type,
        stool_score=analysis.stool_score,
        stool_shape_note=analysis.stool_shape_note,
        confidence=analysis.confidence,
        raw_summary=analysis.raw_summary,
        last_error=None,
        last_error_kind=None,
        next_attempt_at=None,
        evidence_state=analyzed_state(task, outcome),
    )
    if analysis.occurrence == EliminationStatus.NO_ELIMINATION:
        return updated
    return finalize_expired_review(updated, now)


def manual_review_outcome(
    task: MediaTask,
    status: EliminationStatus,
    kind: EliminationType,
    reason: str,
    image_ids: tuple[str, ...],
) -> PipelineOutcome:
    if task.media.event_type != "pet_out" or not task.evidence_state:
        raise ValueError("此任务没有可复核的如厕事件。")
    if task.status == JobStatus.RUNNING or task.feishu_sync_status == SyncStatus.RUNNING:
        raise ValueError("任务正在处理，请稍后再保存复核结果。")
    if not reason.strip():
        raise ValueError("请填写直接观察到的证据。")
    if status == EliminationStatus.NO_ELIMINATION:
        if not task.evidence_state.get("photo_absence_confirmed"):
            raise ValueError("须先完成七天追补并确认无关联清理照片。")
        if kind != EliminationType.NONE:
            raise ValueError("确认未排泄时请清空排泄类型。")
    elif (status == EliminationStatus.PENDING and kind != EliminationType.UNKNOWN) or (
        status == EliminationStatus.CONFIRMED and kind == EliminationType.NONE
    ):
        raise ValueError("排泄类型与确认状态不一致。")
    available = {image.id for image in task.media.cleaning_images if image.local_path}
    if set(image_ids) - available:
        raise ValueError("证据照片必须来自此次事件。")
    screenshot = (
        ScreenshotArtifact(task.screenshot_path, None)
        if task.screenshot_path and status == EliminationStatus.CONFIRMED
        else None
    )
    return PipelineOutcome(
        task.media.id,
        screenshot,
        AnalysisResult(
            event_time=task.event_time or task.media.started_at,
            event_offset_seconds=None,
            elimination_type=kind,
            elimination_status=status,
            stool_score=None,
            stool_shape_note=None,
            confidence=1.0 if status != EliminationStatus.PENDING else 0.0,
            raw_summary=reason.strip(),
            cleaning_image_ids=image_ids,
            video_supports_no_elimination=status == EliminationStatus.NO_ELIMINATION,
        ),
        change_reason="人工复核",
    )


def backfill_review_task(task: MediaTask, now: datetime) -> MediaTask:
    state = task.evidence_state
    if not (
        state.get("workflow_version") == 2
        and task.media.event_type == "pet_out"
        and task.status == JobStatus.SUCCEEDED
        and task.elimination_type is not None
        and task.feishu_sync_status != SyncStatus.RUNNING
    ):
        return task
    kind = task.elimination_type
    latest = (state.get("history") or [{}])[-1]
    payload = latest.get("model_payload") or {}
    independent = payload.get("independent_visual_review") or {}
    status = EliminationStatus.from_type(kind)
    if kind == EliminationType.NONE:
        kind = EliminationType.UNKNOWN
    summary = task.raw_summary or latest.get("reason") or ""
    if status == EliminationStatus.PENDING:
        summary = "原结论待复核，尚无满足新规则的证据。" + summary
    screenshot = ScreenshotArtifact(task.screenshot_path, None) if task.screenshot_path else None
    outcome = PipelineOutcome(
        task.media.id,
        screenshot,
        AnalysisResult(
            event_time=task.event_time or task.media.started_at,
            event_offset_seconds=latest.get("event_offset_seconds"),
            screenshot_offset_seconds=latest.get("screenshot_offset_seconds"),
            elimination_type=kind,
            elimination_status=status,
            stool_score=task.stool_score if kind.includes_stool else None,
            stool_shape_note=task.stool_shape_note if kind.includes_stool else None,
            confidence=task.confidence or 0,
            raw_summary=summary,
            evidence_source=latest.get("evidence_source"),
            cleaning_image_ids=tuple(
                independent.get("cleaning_image_ids") or latest.get("cleaning_image_ids", [])
            ),
            missing_reasons=tuple(latest.get("missing_reasons", [])),
            model_payload=payload,
        ),
        input_version=state.get("analyzed_version"),
        change_reason="旧鉴定按新规则复核",
    )
    task = replace(task, evidence_state={**state, "workflow_version": WORKFLOW_VERSION})
    return complete_analysis(task, outcome, now)


def analyzed_state(task: MediaTask, outcome: PipelineOutcome) -> dict[str, Any]:
    state = dict(task.evidence_state)
    if not state:
        return state
    manual_retry = state.pop("manual_retry", False)
    analysis = outcome.analysis
    history = list(state.get("history", []))
    history.append(
        {
            "version": len(history) + 1,
            "input_version": outcome.input_version or state["input_version"],
            "confidence": analysis.confidence,
            "model_payload": analysis.model_payload,
            "stool_shape_note": analysis.stool_shape_note,
            "stool_score": analysis.stool_score,
            "elimination_type": analysis.elimination_type.value,
            "elimination_status": analysis.occurrence.value,
            "video_supports_no_elimination": analysis.video_supports_no_elimination,
            "reason": analysis.raw_summary,
            "evidence_source": analysis.evidence_source,
            "cleaning_image_ids": list(analysis.cleaning_image_ids),
            "missing_reasons": list(analysis.missing_reasons),
            "event_offset_seconds": analysis.event_offset_seconds,
            "screenshot_offset_seconds": analysis.screenshot_offset_seconds,
            "change_reason": outcome.change_reason
            or ("手动重试" if manual_retry else "新增可用素材补判" if history else "首次鉴定"),
        }
    )
    if analysis.evidence_source:
        partial = analysis.evidence_source != "video_and_images" or bool(analysis.missing_reasons)
        state["completeness"] = "partial" if partial else "complete"
        state["reconciliation"] = (
            "expired"
            if state.get("reconciliation") == "expired"
            else "pending"
            if partial
            else "complete"
        )
        state["missing_reasons"] = list(analysis.missing_reasons)
    state.update(
        workflow_version=WORKFLOW_VERSION,
        history=history,
        analyzed_version=outcome.input_version or state.get("input_version"),
        result_version=len(history),
    )
    return state

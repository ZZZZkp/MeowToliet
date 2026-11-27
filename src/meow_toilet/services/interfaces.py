from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Protocol

from meow_toilet.domain.entities import (
    AnalysisResult,
    CleaningImage,
    EliminationStatus,
    EliminationType,
    MediaTask,
    PetKitDevice,
    PetKitMedia,
    PipelineOutcome,
    ScreenshotArtifact,
    StaleRecoveryResult,
)


class PetKitGateway(Protocol):
    async def ensure_session(self) -> None: ...

    async def list_devices(self) -> list[PetKitDevice]: ...

    async def list_media(self, device: PetKitDevice, source_day: str) -> list[PetKitMedia]: ...

    async def download_media(self, media: PetKitMedia, destination: Path) -> Path: ...

    async def download_cover_image(self, media: PetKitMedia, destination: Path) -> Path: ...

    async def download_cleaning_image(
        self, media: PetKitMedia, image: CleaningImage, destination: Path
    ) -> Path: ...


class VideoProcessor(Protocol):
    async def decode(self, encrypted_video: Path) -> Path: ...

    async def probe_duration(self, video_path: Path) -> float: ...

    async def capture_cover_frame(
        self,
        decoded_video: Path,
        second_offset: float,
        destination: Path,
    ) -> Path: ...


class VisionAnalyzer(Protocol):
    async def verify_litter_evidence(
        self,
        media: PetKitMedia,
        analysis: AnalysisResult,
        screenshot: Path | None,
    ) -> AnalysisResult: ...

    async def analyze_litter_evidence(
        self,
        decoded_video: Path | None,
        media: PetKitMedia,
        *,
        missing_reasons: tuple[str, ...] = (),
    ) -> AnalysisResult: ...

    async def analyze_litter_video(
        self,
        decoded_video: Path,
        media: PetKitMedia,
    ) -> AnalysisResult: ...


class FeishuSink(Protocol):
    async def upsert_event(
        self,
        media: PetKitMedia,
        analysis: AnalysisResult,
        screenshot: ScreenshotArtifact | None,
        *,
        existing_record_id: str | None = None,
    ) -> str | None: ...


class MediaTaskStore(Protocol):
    async def enqueue_media(
        self,
        media: PetKitMedia,
        discovered_at: datetime,
        *,
        preview_path: Path | None = None,
        fresh: bool = True,
    ) -> tuple[MediaTask, bool]: ...

    async def start_task(self, task_id: str, started_at: datetime) -> MediaTask | None: ...

    async def start_next_task(self, started_at: datetime) -> MediaTask | None: ...

    async def start_feishu_sync(self, task_id: str, started_at: datetime) -> MediaTask | None: ...

    async def start_next_feishu_sync(self, started_at: datetime) -> MediaTask | None: ...

    async def mark_succeeded(
        self,
        task_id: str,
        completed_at: datetime,
        outcome: PipelineOutcome,
    ) -> MediaTask: ...

    async def prepare_manual_evidence_retry(self, task_id: str, now: datetime) -> MediaTask: ...

    async def record_manual_review(
        self,
        task_id: str,
        now: datetime,
        status: EliminationStatus,
        kind: EliminationType,
        reason: str,
        image_ids: tuple[str, ...],
    ) -> MediaTask: ...

    async def defer_evidence(
        self, task_id: str, now: datetime, reason: str, *, missing: bool = False
    ) -> MediaTask: ...

    async def mark_failed(
        self,
        task_id: str,
        failed_at: datetime,
        error: str,
        *,
        error_kind: str | None = None,
        next_attempt_at: datetime | None = None,
    ) -> MediaTask: ...

    async def mark_feishu_sync_succeeded(
        self,
        task_id: str,
        synced_at: datetime,
        *,
        feishu_record_id: str | None,
    ) -> MediaTask: ...

    async def mark_feishu_sync_failed(
        self,
        task_id: str,
        failed_at: datetime,
        error: str,
        *,
        error_kind: str | None = None,
        next_attempt_at: datetime | None = None,
    ) -> MediaTask: ...

    async def get_task(self, task_id: str) -> MediaTask | None: ...

    async def list_tasks(self, *, limit: int | None = None) -> list[MediaTask]: ...

    async def recover_stale_tasks(
        self,
        *,
        stale_before: datetime,
        recovered_at: datetime,
    ) -> StaleRecoveryResult: ...


class JobDispatcher(Protocol):
    async def enqueue_media_task(self, task_id: str) -> bool: ...


class SchedulerStateStore(Protocol):
    async def get_last_successful_poll_at(self) -> datetime | None: ...

    async def set_last_successful_poll_at(self, occurred_at: datetime) -> None: ...

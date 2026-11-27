from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any


class EliminationType(StrEnum):
    POOP = "poop"
    PEE = "pee"
    BOTH = "both"
    UNKNOWN = "unknown"
    NONE = "none"

    @property
    def includes_stool(self) -> bool:
        return self in {EliminationType.POOP, EliminationType.BOTH}


class EliminationStatus(StrEnum):
    CONFIRMED = "confirmed"
    PENDING = "pending"
    NO_ELIMINATION = "no_elimination"

    @property
    def label(self) -> str:
        return {
            EliminationStatus.CONFIRMED: "确认排泄",
            EliminationStatus.PENDING: "是否排泄待确认",
            EliminationStatus.NO_ELIMINATION: "确认未排泄",
        }[self]

    @classmethod
    def from_type(cls, kind: EliminationType | None) -> EliminationStatus:
        if kind in {EliminationType.PEE, EliminationType.POOP, EliminationType.BOTH}:
            return cls.CONFIRMED
        return cls.PENDING


class JobStatus(StrEnum):
    WAITING = "waiting"
    MEDIA_FAILED = "media_failed"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class SyncStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class PetKitDevice:
    id: str
    name: str
    serial_number: str
    household_id: str


@dataclass(frozen=True, slots=True)
class CleaningImage:
    id: str
    cleaning_event_id: str
    related_event: str
    order: int
    url: str | None
    aes_key: str = ""
    captured_at: str | None = None
    local_path: str | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class PetKitMedia:
    id: str
    device_id: str
    started_at: datetime
    cover_url: str | None
    encrypted_download_url: str | None
    source_day: str
    pet_name: str | None = None
    event_type: str | None = None
    raw_event_id: str | None = None
    cleaning_images: tuple[CleaningImage, ...] = ()
    evidence_errors: tuple[str, ...] = ()
    cleaning_listing_complete: bool = False

    @property
    def dedupe_key(self) -> str:
        return f"{self.device_id}:{self.id}"


@dataclass(frozen=True, slots=True)
class PipelineRequest:
    media: PetKitMedia
    pet_id: str | None = None
    evidence_state: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ScreenshotArtifact:
    path: Path
    captured_at: datetime | None


@dataclass(frozen=True, slots=True)
class AnalysisResult:
    event_time: datetime
    event_offset_seconds: float | None
    elimination_type: EliminationType
    stool_score: str | None
    stool_shape_note: str | None
    confidence: float
    raw_summary: str
    screenshot_offset_seconds: float | None = None
    evidence_source: str | None = None
    cleaning_image_ids: tuple[str, ...] = ()
    missing_reasons: tuple[str, ...] = ()
    model_payload: dict[str, Any] = field(default_factory=dict)
    elimination_status: EliminationStatus | None = None
    video_supports_no_elimination: bool = False

    @property
    def occurrence(self) -> EliminationStatus:
        return self.elimination_status or EliminationStatus.from_type(self.elimination_type)

    @property
    def capture_offset_seconds(self) -> float | None:
        if self.screenshot_offset_seconds is not None:
            return self.screenshot_offset_seconds
        return self.event_offset_seconds


@dataclass(frozen=True, slots=True)
class PipelineOutcome:
    media_id: str
    screenshot: ScreenshotArtifact | None
    analysis: AnalysisResult
    feishu_record_id: str | None = None
    input_version: str | None = None
    change_reason: str | None = None


@dataclass(frozen=True, slots=True)
class MediaTask:
    id: str
    media: PetKitMedia
    status: JobStatus
    discovered_at: datetime
    updated_at: datetime
    attempts: int = 0
    last_error: str | None = None
    last_error_kind: str | None = None
    next_attempt_at: datetime | None = None
    finished_at: datetime | None = None
    preview_path: Path | None = None
    screenshot_path: Path | None = None
    feishu_record_id: str | None = None
    feishu_sync_status: SyncStatus | None = None
    feishu_sync_attempts: int = 0
    feishu_sync_last_error: str | None = None
    feishu_sync_last_error_kind: str | None = None
    feishu_sync_next_attempt_at: datetime | None = None
    feishu_synced_at: datetime | None = None
    event_time: datetime | None = None
    elimination_type: EliminationType | None = None
    stool_score: str | None = None
    stool_shape_note: str | None = None
    confidence: float | None = None
    raw_summary: str | None = None
    evidence_state: dict[str, Any] = field(default_factory=dict)

    @property
    def occurrence(self) -> EliminationStatus:
        latest = (self.evidence_state.get("history") or [{}])[-1]
        status = latest.get("elimination_status")
        return (
            EliminationStatus(status)
            if status
            else EliminationStatus.from_type(self.elimination_type)
        )


@dataclass(frozen=True, slots=True)
class SchedulerPollResult:
    source_day: str
    scanned_device_count: int
    discovered_media_count: int
    enqueued_task_count: int
    deduped_task_count: int
    dispatched_task_count: int = 0


@dataclass(frozen=True, slots=True)
class StaleRecoveryResult:
    analysis_recovered: int = 0
    feishu_sync_recovered: int = 0


@dataclass(frozen=True, slots=True)
class QueueSnapshot:
    total: int
    queued: int
    running: int
    succeeded: int
    failed: int
    waiting: int = 0
    media_failed: int = 0


@dataclass(frozen=True, slots=True)
class IntegrationSnapshot:
    petkit_ready: bool
    gemini_ready: bool
    feishu_ready: bool


@dataclass(frozen=True, slots=True)
class DashboardSnapshot:
    generated_at: datetime
    integration: IntegrationSnapshot
    queue: QueueSnapshot
    poll_interval_seconds: int
    check_interval_seconds: int
    recent_tasks: list[MediaTask]
    has_more: bool = False

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

from meow_toilet.domain.entities import EliminationStatus, PipelineOutcome, PipelineRequest
from meow_toilet.services.artifacts import PersistentArtifactStore
from meow_toilet.services.evidence import input_version
from meow_toilet.services.interfaces import PetKitGateway, VideoProcessor, VisionAnalyzer
from meow_toilet.services.temp_files import TemporaryMediaStore


class LitterEventPipeline:
    def __init__(
        self,
        *,
        petkit: PetKitGateway,
        video_processor: VideoProcessor,
        analyzer: VisionAnalyzer,
        temp_store: TemporaryMediaStore,
        artifact_store: PersistentArtifactStore,
        now_provider: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._petkit = petkit
        self._video_processor = video_processor
        self._analyzer = analyzer
        self._temp_store = temp_store
        self._artifact_store = artifact_store
        self._now_provider = now_provider

    async def run(self, request: PipelineRequest) -> PipelineOutcome:
        if request.media.event_type == "pet_out":
            return await self._run_joint(request)
        async with self._temp_store.allocate(request.media) as workspace:
            await self._petkit.download_media(request.media, workspace.encrypted_video)
            decoded_video = await self._video_processor.decode(workspace.encrypted_video)
            analysis = await self._analyzer.analyze_litter_video(decoded_video, request.media)
            offset = analysis.capture_offset_seconds
            if offset is None:
                return PipelineOutcome(request.media.id, None, analysis)
            screenshot_file = await self._video_processor.capture_cover_frame(
                decoded_video,
                second_offset=offset,
                destination=workspace.screenshot_path,
            )
            screenshot = await self._artifact_store.persist_screenshot(
                task_id=request.media.dedupe_key,
                source_path=screenshot_file,
                captured_at=request.media.started_at + timedelta(seconds=offset),
            )
            return PipelineOutcome(
                media_id=request.media.id,
                screenshot=screenshot,
                analysis=analysis,
                feishu_record_id=None,
            )

    async def _run_joint(self, request: PipelineRequest) -> PipelineOutcome:
        media = request.media
        reasons = list(media.evidence_errors)
        images = tuple(
            image
            for image in media.cleaning_images
            if image.local_path and Path(image.local_path).is_file()
        )
        reasons.extend(image.error for image in media.cleaning_images if image.error)
        if not images:
            reasons.append("清理图片缺失或不可用")
        async with self._temp_store.allocate(media) as workspace:
            now = self._now_provider()
            video = (
                self._artifact_store.load_review_video(media, now)
                if request.evidence_state
                else None
            )
            if video is None and media.encrypted_download_url:
                try:
                    await self._petkit.download_media(media, workspace.encrypted_video)
                    video = await self._video_processor.decode(workspace.encrypted_video)
                except Exception as exc:
                    reasons.append(f"视频获取失败: {type(exc).__name__}")
                if video is not None and request.evidence_state:
                    self._artifact_store.persist_review_video(media, video, now)
            elif video is None:
                reasons.append("视频缺失或尚未上传")
            if (
                video is None
                and media.encrypted_download_url
                and request.evidence_state.get("poll_count", 2) < 2
                and not request.evidence_state.get("manual_retry")
            ):
                raise MediaPending("视频获取失败，等待下一次每日轮询")
            if video is None and not images:
                raise MediaAcquisitionFailed("素材获取失败：" + "；".join(reasons))
            usable = replace(media, cleaning_images=images, evidence_errors=tuple(reasons))
            usable = replace(
                usable, encrypted_download_url=media.encrypted_download_url if video else None
            )
            version = input_version(usable)
            if version == request.evidence_state.get("analyzed_version"):
                raise UnchangedEvidence("没有新增可用素材，保留原鉴定")
            analysis = await self._analyzer.analyze_litter_evidence(
                video, usable, missing_reasons=tuple(reasons)
            )
            offsets = [
                offset
                for offset in (analysis.event_offset_seconds, analysis.screenshot_offset_seconds)
                if offset is not None
            ]
            if video is not None and offsets:
                duration = await self._video_processor.probe_duration(video)
                if max(offsets) > duration:
                    raise ValueError("Event offset is outside video duration")
            screenshot = None
            screenshot_file = None
            if video is not None and analysis.screenshot_offset_seconds is not None:
                screenshot_file = await self._video_processor.capture_cover_frame(
                    video,
                    second_offset=analysis.screenshot_offset_seconds,
                    destination=workspace.screenshot_path,
                )
            analysis = await self._analyzer.verify_litter_evidence(
                usable, analysis, screenshot_file
            )
            if screenshot_file is not None and analysis.screenshot_offset_seconds is not None:
                screenshot = await self._artifact_store.persist_screenshot(
                    task_id=media.dedupe_key, source_path=screenshot_file, captured_at=None
                )
            if request.evidence_state and analysis.occurrence != EliminationStatus.PENDING:
                self._artifact_store.remove_review_video(media)
            return PipelineOutcome(
                media_id=media.id, screenshot=screenshot, analysis=analysis, input_version=version
            )


class MediaAcquisitionFailed(ValueError):
    pass


class MediaPending(ValueError):
    pass


class UnchangedEvidence(ValueError):
    pass

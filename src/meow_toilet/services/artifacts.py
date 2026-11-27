from __future__ import annotations

import os
import shutil
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from meow_toilet.domain.entities import PetKitMedia, ScreenshotArtifact
from meow_toilet.services.evidence import REVIEW_WINDOW


class PersistentArtifactStore:
    def __init__(self, screenshots_root: Path, previews_root: Path | None = None) -> None:
        self._screenshots_root = screenshots_root
        self._previews_root = previews_root or screenshots_root.parent / "previews"
        self._review_videos_root = screenshots_root.parent / "review_videos"

    def load_review_video(self, media: PetKitMedia, now: datetime) -> Path | None:
        if now >= media.started_at + REVIEW_WINDOW:
            return None
        path = self._review_video_path(media)
        return path if path.is_file() else None

    def persist_review_video(self, media: PetKitMedia, source_path: Path, now: datetime) -> None:
        if now >= media.started_at + REVIEW_WINDOW:
            return
        destination = self._review_video_path(media)
        destination.parent.mkdir(parents=True, exist_ok=True)
        stamp = media.started_at.timestamp()
        with NamedTemporaryFile(dir=destination.parent, delete=False) as handle:
            staged = Path(handle.name)
        try:
            shutil.copyfile(source_path, staged)
            os.utime(staged, (stamp, stamp))
            staged.replace(destination)
        finally:
            staged.unlink(missing_ok=True)

    def remove_review_video(self, media: PetKitMedia) -> None:
        self._review_video_path(media).unlink(missing_ok=True)

    def prune_review_videos(self, now: datetime) -> None:
        expiry_timestamp = (now - REVIEW_WINDOW).timestamp()
        for path in self._review_videos_root.glob("*.mp4"):
            try:
                if path.stat().st_mtime <= expiry_timestamp:
                    path.unlink(missing_ok=True)
            except FileNotFoundError:
                continue

    def _review_video_path(self, media: PetKitMedia) -> Path:
        return self._review_videos_root / f"{self._safe_task_id(media.dedupe_key)}.mp4"

    async def persist_screenshot(
        self,
        *,
        task_id: str,
        source_path: Path,
        captured_at: datetime | None,
    ) -> ScreenshotArtifact:
        self._screenshots_root.mkdir(parents=True, exist_ok=True)
        destination = self._screenshots_root / f"{self._safe_task_id(task_id)}.jpg"
        shutil.copy2(source_path, destination)
        return ScreenshotArtifact(path=destination, captured_at=captured_at)

    async def persist_preview(
        self,
        *,
        task_id: str,
        source_path: Path,
    ) -> Path:
        self._previews_root.mkdir(parents=True, exist_ok=True)
        suffix = source_path.suffix or ".jpg"
        destination = self._previews_root / f"{self._safe_task_id(task_id)}{suffix}"
        shutil.copy2(source_path, destination)
        return destination

    async def persist_cleaning_image(
        self, *, task_id: str, image_id: str, source_path: Path
    ) -> Path:
        import hashlib

        root = self._screenshots_root.parent / "cleaning_images" / self._safe_task_id(task_id)
        root.mkdir(parents=True, exist_ok=True)
        name = hashlib.sha256(image_id.encode()).hexdigest()
        destination = root / f"{name}.jpg"
        shutil.copy2(source_path, destination)
        return destination

    @staticmethod
    def _safe_task_id(task_id: str) -> str:
        return task_id.replace("/", "_").replace(":", "_")

from __future__ import annotations

import asyncio
import json
import math
from pathlib import Path


class FfmpegVideoProcessor:
    """使用 ffmpeg 和 ffprobe 做视频标准化与截图提取。"""

    def __init__(
        self,
        *,
        ffmpeg_binary: str = "ffmpeg",
        ffprobe_binary: str = "ffprobe",
    ) -> None:
        self._ffmpeg_binary = ffmpeg_binary
        self._ffprobe_binary = ffprobe_binary

    async def decode(self, encrypted_video: Path) -> Path:
        output_path = encrypted_video.with_name("decoded.mp4")
        await self._run_command(
            [
                self._ffmpeg_binary,
                "-y",
                "-i",
                str(encrypted_video),
                "-map",
                "0:v:0",
                "-map",
                "0:a?",
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-movflags",
                "+faststart",
                str(output_path),
            ],
        )
        return output_path

    async def capture_cover_frame(
        self,
        decoded_video: Path,
        second_offset: float,
        destination: Path,
    ) -> Path:
        if not math.isfinite(second_offset) or second_offset < 0:
            raise ValueError("Screenshot offset must be finite and non-negative.")
        duration = await self.probe_duration(decoded_video)
        if not math.isfinite(duration) or duration <= 0 or second_offset > duration:
            raise ValueError(
                f"Screenshot offset {second_offset} is outside video duration {duration}.",
            )
        second_offset = min(second_offset, max(0.0, duration - 0.1))
        destination.parent.mkdir(parents=True, exist_ok=True)
        await self._run_command(
            [
                self._ffmpeg_binary,
                "-y",
                "-i",
                str(decoded_video),
                "-ss",
                f"{second_offset:.3f}",
                "-frames:v",
                "1",
                "-q:v",
                "2",
                str(destination),
            ],
        )
        if not destination.is_file() or destination.stat().st_size == 0:
            raise RuntimeError(f"ffmpeg did not produce a screenshot at {second_offset} seconds.")
        return destination

    async def probe_duration(self, video_path: Path) -> float:
        output = await self._run_command(
            [
                self._ffprobe_binary,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "json",
                str(video_path),
            ],
        )
        payload = json.loads(output)
        duration = payload.get("format", {}).get("duration")
        if duration is None:
            raise ValueError(f"ffprobe did not return duration for {video_path}.")
        return float(duration)

    async def _run_command(self, args: list[str]) -> str:
        process = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode != 0:
            raise RuntimeError(
                f"Command failed with exit code {process.returncode}: {' '.join(args)}\n"
                f"{stderr.decode('utf-8', errors='replace')}",
            )
        return stdout.decode("utf-8", errors="replace")

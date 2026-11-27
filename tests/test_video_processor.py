from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path

import pytest

from meow_toilet.adapters.video import FfmpegVideoProcessor


def test_ffmpeg_processor_normalizes_video_and_captures_frame(tmp_path: Path) -> None:
    source_video = tmp_path / "source.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=size=320x240:rate=25",
            "-t",
            "2",
            "-pix_fmt",
            "yuv420p",
            str(source_video),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    async def run_test() -> None:
        processor = FfmpegVideoProcessor()
        decoded = await processor.decode(source_video)
        duration = await processor.probe_duration(decoded)
        screenshot = await processor.capture_cover_frame(
            decoded_video=decoded,
            second_offset=1.0,
            destination=tmp_path / "frame.jpg",
        )

        assert decoded.exists()
        assert duration > 1.5
        assert screenshot.exists()
        assert screenshot.stat().st_size > 0

    asyncio.run(run_test())


def test_capture_uses_requested_scene_and_handles_end_of_video(tmp_path: Path) -> None:
    source = tmp_path / "scenes.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=red:s=64x64:r=25:d=1",
            "-f",
            "lavfi",
            "-i",
            "color=blue:s=64x64:r=25:d=1",
            "-filter_complex",
            "[0:v][1:v]concat=n=2:v=1:a=0",
            str(source),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    async def run_test() -> None:
        processor = FfmpegVideoProcessor()
        for offset, expected_channel in [(0.5, 0), (1.5, 2), (2.0, 2)]:
            screenshot = await processor.capture_cover_frame(
                source,
                offset,
                tmp_path / f"frame-{offset}.jpg",
            )
            pixels = subprocess.check_output(
                [
                    "ffmpeg",
                    "-v",
                    "error",
                    "-i",
                    str(screenshot),
                    "-vf",
                    "scale=1:1",
                    "-f",
                    "rawvideo",
                    "-pix_fmt",
                    "rgb24",
                    "-",
                ]
            )
            assert pixels[expected_channel] > 200
            assert pixels[2 - expected_channel] < 50

        for offset in [-1, float("nan"), float("inf"), 99]:
            with pytest.raises(ValueError):
                await processor.capture_cover_frame(source, offset, tmp_path / "invalid.jpg")
        assert not (tmp_path / "invalid.jpg").exists()

    asyncio.run(run_test())


def test_capture_rejects_successful_command_that_produces_no_image(tmp_path: Path) -> None:
    class EmptyFrameProcessor(FfmpegVideoProcessor):
        async def probe_duration(self, video_path: Path) -> float:
            return 2.0

        async def _run_command(self, args: list[str]) -> str:
            return ""

    async def run_test() -> None:
        with pytest.raises(RuntimeError, match="did not produce a screenshot"):
            await EmptyFrameProcessor().capture_cover_frame(
                tmp_path / "source.mp4",
                1.0,
                tmp_path / "empty.jpg",
            )

    asyncio.run(run_test())

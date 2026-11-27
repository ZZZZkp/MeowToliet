from __future__ import annotations

import asyncio
import base64
import json
import math
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import structlog

from meow_toilet.config import Settings
from meow_toilet.domain.entities import (
    AnalysisResult,
    EliminationStatus,
    EliminationType,
    PetKitMedia,
)
from meow_toilet.errors import ExternalServiceError

GEMINI_FILE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "event_offset_seconds": {
            "type": ["number", "null"],
            "description": "排泄物第一次清晰出现时，从视频开头开始计算的秒数偏移。",
        },
        "screenshot_offset_seconds": {
            "type": ["number", "null"],
            "description": (
                "用于截图的最佳视频秒数偏移，与事件时间独立。大便应选择实物最清晰、"
                "遮挡最少的一帧。小便、尿团、类型不明但可确认的排泄物也可以截图。"
                "全片没有清晰可见的本次排泄物时返回 null。"
            ),
        },
        "elimination_type": {
            "type": "string",
            "enum": ["poop", "pee", "both", "none", "unknown"],
        },
        "stool_shape_note": {
            "type": ["string", "null"],
            "description": (
                "如果是大便，只用中文描述直接可见的形态；不推断干燥程度或健康；"
                "如果看不清则返回“看不清”；如果是小便则返回 null。"
            ),
        },
        "confidence": {
            "type": "number",
            "description": "置信度，范围 0 到 1。",
        },
        "raw_summary": {
            "type": "string",
            "description": "中文简短总结，便于排查问题。",
        },
    },
    "required": [
        "event_offset_seconds",
        "screenshot_offset_seconds",
        "elimination_type",
        "stool_shape_note",
        "confidence",
        "raw_summary",
    ],
}

GEMINI_PROMPT = """鉴定同一次真实如厕事件的视频及全部关联清理图片。仅返回符合 schema 的 JSON。
五类结果：poop 大便；pee 小便；both 大小便都有；none 未见排泄；unknown 无法判断。
视频观察过程，清理图补充实物。结合全部证据，描述具体可见依据。
不要根据蹲姿、停留时间、清理动作、isShit 标记或常识推断排泄。
尿团、普通猫砂结块、阴影、原有残留不能直接当作本次新排出的大便。
证据不足、遮挡、模糊、证据矛盾无法解释时返回 unknown；高置信度不能替代证据。
none 仅表示完整录像支持未发生排泄。必须能看到猫进入、离开和关键区域的变化，
能排除录像期间发生排泄才返回 none。缺视频、截断、遮挡、仅有清理图均返回 unknown。
如果明确看见本次新产生的排泄物，但分不清类型，返回 unknown 和 untyped_waste。
event_offset_seconds 和 screenshot_offset_seconds 都允许 null。视频中不能定位实物则必须 null；
清理图支持分类也不能据此捏造视频时间。偏移为从视频开始的播放秒数，不能超出时长。
截图偏移独立于事件偏移，选择最清晰可见、遮挡最少的实物帧，不机械选择首次出现时间。
仅描述直接观察到的形态，不推断干燥程度或健康状态。pee 的 stool_shape_note 返回 null。
cleaning_image_ids 列出支持判断的清理图片标识，不得引用未提供的图片。
raw_summary 用中文说明具体依据、素材缺失或矛盾原因。confidence 在 0 到 1 之间。
"""
GEMINI_FILE_SCHEMA["properties"]["cleaning_image_ids"] = {
    "type": "array",
    "items": {"type": "string"},
}
GEMINI_FILE_SCHEMA["required"].append("cleaning_image_ids")
GEMINI_FILE_SCHEMA["properties"]["visual_evidence"] = {
    "type": "string",
    "enum": ["exposed_stool", "urine", "both", "untyped_waste", "no_waste", "indeterminate"],
    "description": (
        "能辨认排泄物本体才选 exposed_stool；仅砂粒包覆的结块或条状砂团为 "
        "indeterminate；urine 需可见尿液或能可靠区分的尿团。"
    ),
}
GEMINI_FILE_SCHEMA["properties"]["video_evidence_visible"] = {
    "type": "boolean",
    "description": "视频中可直接定位排泄物实物，不是姿势或刨砂动作",
}
GEMINI_FILE_SCHEMA["properties"]["full_visit_visible"] = {
    "type": "boolean",
    "description": "完整看到猫进盆、离盆，且关键时间和区域无足以掩盖排泄的缺失或遮挡。",
}
GEMINI_FILE_SCHEMA["required"].extend(
    ["visual_evidence", "video_evidence_visible", "full_visit_visible"]
)
POSITIVE_VISUAL_EVIDENCE = {
    EliminationType.POOP: "exposed_stool",
    EliminationType.PEE: "urine",
    EliminationType.BOTH: "both",
    EliminationType.UNKNOWN: "untyped_waste",
}
GEMINI_PROMPT += """
关键核对：砂粒完全包覆的条状、圆柱状或块状物，只能描述为结块；单靠轮廓不能区分大便和尿团。
只有能看清排泄物本体、足以排除砂团/尿团的证据才选 exposed_stool，并说明可见颜色、表面等实际依据；
不能因为结块是长条状就称为大便。仅看见结块且无法确定物质来源时，
visual_evidence=indeterminate，elimination_type=unknown。
尿液或尿团也需可靠视觉依据；不能用“发现结块，判断为小便”的默认规则。
视频中没有明确可见的排泄物时 video_evidence_visible=false，两个时间字段均为 null。
猫蹲下、排泄姿势、猫离开、刨砂开始或结束都不能作为排泄物可见时间。
如仅有清理图能辨认排泄物本体，允许分类但 video_evidence_visible=false，时间字段仍为 null。
"""


@dataclass(frozen=True, slots=True)
class UploadedGeminiFile:
    name: str
    uri: str
    mime_type: str
    state: str


class GeminiAnalyzer:
    """使用官方 REST API 调用 Gemini 进行视频分析。"""

    def __init__(
        self,
        *,
        api_key: str,
        model: str,
        client: httpx.AsyncClient | None = None,
        poll_interval_seconds: float = 2.0,
        processing_timeout_seconds: float = 120.0,
    ) -> None:
        self._api_key = api_key
        self._model = model
        self._client = client or httpx.AsyncClient(timeout=120.0)
        self._owns_client = client is None
        self._poll_interval_seconds = poll_interval_seconds
        self._processing_timeout_seconds = processing_timeout_seconds
        self._logger = structlog.get_logger(__name__).bind(service="gemini", model=model)

    @classmethod
    def from_settings(cls, settings: Settings) -> GeminiAnalyzer:
        return cls(
            api_key=settings.gemini_api_key,
            model=settings.gemini_model,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def analyze_litter_video(
        self,
        decoded_video: Path,
        media: PetKitMedia,
    ) -> AnalysisResult:
        return await self.analyze_litter_evidence(decoded_video, media)

    async def analyze_litter_evidence(
        self,
        decoded_video: Path | None,
        media: PetKitMedia,
        *,
        missing_reasons: tuple[str, ...] = (),
    ) -> AnalysisResult:
        from dataclasses import replace

        uploaded_file = None
        active_file = None
        try:
            if decoded_video is not None:
                uploaded_file = await self._upload_file(decoded_video)
                active_file = await self._wait_until_active(uploaded_file.name)
            payload = await self._generate_structured_response(active_file, media=media)
        finally:
            if uploaded_file is not None:
                try:
                    await self._delete_file(uploaded_file.name)
                except ExternalServiceError:
                    self._logger.warning("gemini_file_delete_failed", file_name=uploaded_file.name)
        try:
            result = self._payload_to_result(payload, media)
            if media.event_type == "pet_out":
                expected = {
                    EliminationType.POOP: "exposed_stool",
                    EliminationType.PEE: "urine",
                    EliminationType.BOTH: "both",
                    EliminationType.NONE: "no_waste",
                }
                if result.elimination_type != EliminationType.UNKNOWN and (
                    payload.get("visual_evidence") != expected[result.elimination_type]
                ):
                    result = replace(
                        result,
                        elimination_type=EliminationType.UNKNOWN,
                        stool_shape_note=None,
                        raw_summary="可见实物依据不足，无法判断。模型原说明：" + result.raw_summary,
                    )
                if payload.get("video_evidence_visible") is not True:
                    result = replace(
                        result, event_offset_seconds=None, screenshot_offset_seconds=None
                    )
                if result.elimination_type in {EliminationType.NONE, EliminationType.UNKNOWN}:
                    result = replace(result, stool_shape_note=None)

            supplied = {image.id for image in media.cleaning_images if image.local_path}
            if set(result.cleaning_image_ids) - supplied:
                raise ValueError("Gemini referenced cleaning images that were not provided")
            source = (
                "video_and_images"
                if decoded_video and supplied
                else "video_only"
                if decoded_video
                else "images_only"
            )
            return replace(
                result,
                evidence_source=source,
                missing_reasons=missing_reasons,
                video_supports_no_elimination=(
                    decoded_video is not None
                    and result.elimination_type == EliminationType.NONE
                    and payload.get("visual_evidence") == "no_waste"
                    and payload.get("full_visit_visible") is True
                    and payload.get("video_evidence_visible") is False
                ),
                event_offset_seconds=result.event_offset_seconds if decoded_video else None,
                screenshot_offset_seconds=result.screenshot_offset_seconds
                if decoded_video
                else None,
            )
        except ValueError as exc:
            raise self._format_error(operation="generate_content", message=str(exc)) from exc

    async def verify_litter_evidence(
        self, media: PetKitMedia, analysis: AnalysisResult, screenshot: Path | None
    ) -> AnalysisResult:
        """Independently check positive claims against still evidence, without priming the label."""
        from dataclasses import replace

        if analysis.elimination_type == EliminationType.NONE:
            return replace(
                analysis,
                elimination_type=EliminationType.UNKNOWN,
                event_offset_seconds=None,
                screenshot_offset_seconds=None,
                raw_summary=(
                    "完整录像未见排泄物，需核对清理照片状态。"
                    if analysis.video_supports_no_elimination
                    else "录像证据不足，无法确认是否排泄。"
                )
                + analysis.raw_summary,
            )
        if analysis.elimination_type == EliminationType.UNKNOWN and (
            analysis.model_payload.get("visual_evidence") != "untyped_waste"
        ):
            return analysis
        if screenshot is None and not any(i.local_path for i in media.cleaning_images):
            return replace(
                analysis,
                elimination_type=EliminationType.UNKNOWN,
                event_offset_seconds=None,
                screenshot_offset_seconds=None,
                stool_shape_note=None,
                raw_summary="没有可复核的实物截图或清理图，无法判断。" + analysis.raw_summary,
            )
        payload = await self._generate_structured_response(
            None, media=media, review_screenshot=screenshot, review=True
        )
        review = self._payload_to_result(payload, media)
        supplied = {i.id for i in media.cleaning_images if i.local_path}
        if set(review.cleaning_image_ids) - supplied:
            raise ValueError("Visual review referenced an image that was not supplied")
        supported = (
            payload.get("visual_evidence") == POSITIVE_VISUAL_EVIDENCE.get(review.elimination_type)
            and review.elimination_type in POSITIVE_VISUAL_EVIDENCE
        )
        video_visible = screenshot is not None and payload.get("video_evidence_visible") is True
        same_type = review.elimination_type == analysis.elimination_type
        if not same_type or analysis.elimination_type == EliminationType.UNKNOWN:
            shared_photo = bool(set(analysis.cleaning_image_ids) & set(review.cleaning_image_ids))
            supported = supported and (video_visible or shared_photo)
        model_payload = {**analysis.model_payload, "independent_visual_review": payload}
        if not supported:
            return replace(
                analysis,
                elimination_type=EliminationType.UNKNOWN,
                elimination_status=EliminationStatus.PENDING,
                stool_shape_note=None,
                event_offset_seconds=None,
                screenshot_offset_seconds=None,
                raw_summary="静态证据复核无法可靠支持初判：" + review.raw_summary,
                model_payload=model_payload,
            )
        return replace(
            analysis,
            elimination_type=analysis.elimination_type if same_type else EliminationType.UNKNOWN,
            elimination_status=EliminationStatus.CONFIRMED,
            cleaning_image_ids=review.cleaning_image_ids,
            stool_shape_note=analysis.stool_shape_note if same_type else None,
            stool_score=analysis.stool_score if same_type else None,
            raw_summary=analysis.raw_summary
            if same_type
            else ("初判和复核均看到本次排泄物，类型意见不一致。" + review.raw_summary),
            model_payload=model_payload,
            event_offset_seconds=analysis.event_offset_seconds if video_visible else None,
            screenshot_offset_seconds=analysis.screenshot_offset_seconds if video_visible else None,
        )

    async def _upload_file(self, video_path: Path) -> UploadedGeminiFile:
        metadata = {
            "file": {
                "display_name": video_path.name,
            },
        }
        start_response = await self._request(
            operation="upload_start",
            method="POST",
            url=f"https://generativelanguage.googleapis.com/upload/v1beta/files?key={self._api_key}",
            headers={
                "X-Goog-Upload-Protocol": "resumable",
                "X-Goog-Upload-Command": "start",
                "X-Goog-Upload-Header-Content-Length": str(video_path.stat().st_size),
                "X-Goog-Upload-Header-Content-Type": "video/mp4",
                "Content-Type": "application/json",
            },
            json=metadata,
        )
        upload_url = start_response.headers.get("X-Goog-Upload-URL")
        if not upload_url:
            raise self._format_error(
                operation="upload_start",
                message="Gemini upload start response did not include X-Goog-Upload-URL.",
            )

        finalize_response = await self._request(
            operation="upload_finalize",
            method="POST",
            url=upload_url,
            headers={
                "Content-Length": str(video_path.stat().st_size),
                "X-Goog-Upload-Offset": "0",
                "X-Goog-Upload-Command": "upload, finalize",
            },
            content=video_path.read_bytes(),
        )
        payload = self._parse_json_response(finalize_response, operation="upload_finalize")
        return self._parse_uploaded_file(self._unwrap_file_payload(payload))

    async def _wait_until_active(self, file_name: str) -> UploadedGeminiFile:
        deadline = asyncio.get_running_loop().time() + self._processing_timeout_seconds
        while True:
            response = await self._request(
                operation="file_status",
                method="GET",
                url=f"https://generativelanguage.googleapis.com/v1beta/{file_name}?key={self._api_key}",
            )
            file_data = self._parse_uploaded_file(
                self._unwrap_file_payload(
                    self._parse_json_response(response, operation="file_status"),
                ),
            )
            if file_data.state == "ACTIVE":
                return file_data
            if file_data.state == "FAILED":
                raise self._format_error(
                    operation="file_status",
                    message=f"Gemini file processing failed for {file_name}.",
                )
            if asyncio.get_running_loop().time() >= deadline:
                raise ExternalServiceError(
                    service="gemini",
                    operation="file_status",
                    kind="timeout",
                    retryable=True,
                    message=f"Timed out waiting for Gemini file {file_name} to become ACTIVE.",
                )
            await asyncio.sleep(self._poll_interval_seconds)

    async def _generate_structured_response(
        self,
        uploaded_file: UploadedGeminiFile | None,
        *,
        media: PetKitMedia | None = None,
        review_screenshot: Path | None = None,
        review: bool = False,
    ) -> dict[str, Any]:
        input_parts = []
        if uploaded_file:
            input_parts.append(
                {"file_data": {"mime_type": uploaded_file.mime_type, "file_uri": uploaded_file.uri}}
            )
        if media:
            input_parts.append(
                {
                    "text": json.dumps(
                        {
                            "event_id": media.raw_event_id,
                            "event_type": media.event_type,
                            "missing_reasons": media.evidence_errors,
                        },
                        ensure_ascii=False,
                    )
                }
            )
            for image in media.cleaning_images:
                if image.local_path:
                    content = Path(image.local_path).read_bytes()
                    mime = "image/png" if content.startswith(b"\x89PNG") else "image/jpeg"
                    input_parts.extend(
                        [
                            {
                                "text": (
                                    f"清理图片 {image.id}, 清理事件 {image.cleaning_event_id}, "
                                    f"relatedEvent {image.related_event}, 顺序 {image.order}"
                                )
                            },
                            {
                                "inline_data": {
                                    "mime_type": mime,
                                    "data": base64.b64encode(content).decode(),
                                }
                            },
                        ]
                    )
        if review_screenshot is not None:
            input_parts.extend(
                [
                    {"text": "独立复核用的视频候选截图，需核对是否有排泄物本体"},
                    {
                        "inline_data": {
                            "mime_type": "image/jpeg",
                            "data": base64.b64encode(review_screenshot.read_bytes()).decode(),
                        }
                    },
                ]
            )
        input_parts.append({"text": GEMINI_PROMPT})
        if review:
            input_parts.append(
                {
                    "text": "这是独立静态证据复核，未提供完整视频，不要推断视频过程。"
                    "只根据全部清理图及存在时的候选视频截图判断。砂粒包覆的圆柱/条状/块状物"
                    "不能单靠形状确认为大便，也不能因未见大便就默认尿团；"
                    "不能排除另一解释则 unknown。"
                    "所有视频时间字段均返回 null，full_visit_visible 返回 false。"
                    "video_evidence_visible "
                    "只表示候选截图里确有可辨认的"
                    "排泄物本体；仅猫的姿势、尾巴、身体、砂面或被砂包覆的结块应为 false。"
                    "说明直接可见依据和不能排除的解释。"
                }
            )
        response = await self._request(
            operation="generate_content",
            method="POST",
            url=(
                f"https://generativelanguage.googleapis.com/v1beta/models/"
                f"{self._model}:generateContent?key={self._api_key}"
            ),
            json={
                "contents": [
                    {
                        "parts": input_parts,
                    },
                ],
                "generationConfig": {
                    "responseMimeType": "application/json",
                    "responseJsonSchema": GEMINI_FILE_SCHEMA,
                },
            },
        )
        payload = self._parse_json_response(response, operation="generate_content")
        candidates = payload.get("candidates", [])
        if not candidates:
            raise self._format_error(
                operation="generate_content",
                message="Gemini returned no candidates.",
                response=response,
            )
        parts = candidates[0].get("content", {}).get("parts", [])
        texts = [part.get("text", "") for part in parts if part.get("text")]
        if not texts:
            raise self._format_error(
                operation="generate_content",
                message="Gemini candidate did not include JSON text.",
                response=response,
            )
        try:
            return self._parse_model_payload("".join(texts))
        except ValueError as exc:
            raise self._format_error(
                operation="generate_content",
                message=str(exc),
                response=response,
            ) from exc

    async def _delete_file(self, file_name: str) -> None:
        await self._request(
            operation="delete_file",
            method="DELETE",
            url=f"https://generativelanguage.googleapis.com/v1beta/{file_name}?key={self._api_key}",
        )

    async def _request(
        self,
        *,
        operation: str,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> httpx.Response:
        started = time.perf_counter()
        try:
            response = await self._client.request(method, url, **kwargs)
            response.raise_for_status()
            return response
        except httpx.TimeoutException as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._logger.warning(
                "external_request_timeout",
                operation=operation,
                elapsed_ms=elapsed_ms,
                url=url.split("?", 1)[0],
                error=str(exc),
            )
            raise ExternalServiceError(
                service="gemini",
                operation=operation,
                kind="timeout",
                retryable=True,
                message="Gemini request timed out.",
            ) from exc
        except httpx.HTTPStatusError as exc:
            response = exc.response
            status_code = response.status_code
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            request_id = self._extract_request_id(response)
            response_excerpt = self._response_excerpt(response)
            retryable = status_code == 429 or status_code >= 500
            kind = "rate_limit" if status_code == 429 else "http_status"
            self._logger.warning(
                "external_request_failed",
                operation=operation,
                elapsed_ms=elapsed_ms,
                url=str(response.request.url).split("?", 1)[0],
                status_code=status_code,
                request_id=request_id,
                retry_after=response.headers.get("Retry-After"),
                response_excerpt=response_excerpt,
            )
            raise ExternalServiceError(
                service="gemini",
                operation=operation,
                kind=kind,
                retryable=retryable,
                message="Gemini request failed.",
                status_code=status_code,
                request_id=request_id,
            ) from exc
        except httpx.RequestError as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._logger.warning(
                "external_request_error",
                operation=operation,
                elapsed_ms=elapsed_ms,
                url=url.split("?", 1)[0],
                error=str(exc),
            )
            raise ExternalServiceError(
                service="gemini",
                operation=operation,
                kind="network",
                retryable=True,
                message="Gemini request failed before receiving a response.",
            ) from exc

    def _parse_json_response(
        self,
        response: httpx.Response,
        *,
        operation: str,
    ) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            raise self._format_error(
                operation=operation,
                message="Gemini returned invalid JSON.",
                response=response,
            ) from exc
        if not isinstance(payload, dict):
            raise self._format_error(
                operation=operation,
                message="Gemini returned a non-object JSON payload.",
                response=response,
            )
        return payload

    def _format_error(
        self,
        *,
        operation: str,
        message: str,
        response: httpx.Response | None = None,
    ) -> ExternalServiceError:
        request_id = None if response is None else self._extract_request_id(response)
        if response is not None:
            self._logger.warning(
                "external_response_format_error",
                operation=operation,
                status_code=response.status_code,
                request_id=request_id,
                response_excerpt=self._response_excerpt(response),
                error=message,
            )
        else:
            self._logger.warning(
                "external_response_format_error",
                operation=operation,
                error=message,
            )
        return ExternalServiceError(
            service="gemini",
            operation=operation,
            kind="response_format",
            retryable=True,
            message=message,
            status_code=None if response is None else response.status_code,
            request_id=request_id,
        )

    @staticmethod
    def _extract_request_id(response: httpx.Response) -> str | None:
        for header_name in ("x-request-id", "x-goog-request-id", "x-cloud-trace-context"):
            if response.headers.get(header_name):
                return response.headers[header_name]
        return None

    @staticmethod
    def _response_excerpt(response: httpx.Response, limit: int = 400) -> str | None:
        try:
            text = response.text.strip()
        except Exception:
            return None
        if not text:
            return None
        return text[:limit]

    @staticmethod
    def _parse_uploaded_file(payload: dict[str, Any]) -> UploadedGeminiFile:
        state = payload.get("state")
        if isinstance(state, dict):
            state = state.get("name", "")
        return UploadedGeminiFile(
            name=str(payload["name"]),
            uri=str(payload["uri"]),
            mime_type=str(payload.get("mimeType", "video/mp4")),
            state=str(state or "STATE_UNSPECIFIED"),
        )

    @staticmethod
    def _unwrap_file_payload(payload: dict[str, Any]) -> dict[str, Any]:
        maybe_file = payload.get("file")
        if isinstance(maybe_file, dict):
            return maybe_file
        return payload

    @staticmethod
    def _payload_to_result(payload: dict[str, Any], media: PetKitMedia) -> AnalysisResult:
        elimination_type = GeminiAnalyzer._parse_elimination_type(payload.get("elimination_type"))
        event_offset_seconds = GeminiAnalyzer._parse_event_offset_seconds(
            payload.get("event_offset_seconds"),
        )
        confidence = GeminiAnalyzer._parse_confidence(payload.get("confidence"))
        event_time = media.started_at
        stool_score = payload.get("stool_score")
        stool_shape_note = GeminiAnalyzer._normalize_stool_shape_note(
            payload.get("stool_shape_note"),
            elimination_type=elimination_type,
        )
        raw_summary = GeminiAnalyzer._normalize_summary(payload.get("raw_summary"))
        screenshot_offset = payload.get("screenshot_offset_seconds")
        if screenshot_offset is not None:
            try:
                screenshot_offset = float(screenshot_offset)
            except (TypeError, ValueError) as exc:
                raise ValueError("Invalid screenshot_offset_seconds from Gemini.") from exc
            if not math.isfinite(screenshot_offset) or screenshot_offset < 0:
                raise ValueError("screenshot_offset_seconds must be finite and non-negative.")

        if (
            "screenshot_offset_seconds" in payload
            and screenshot_offset is None
            and elimination_type in {EliminationType.POOP, EliminationType.BOTH}
        ):
            stool_shape_note = stool_shape_note if media.cleaning_images else "看不清"
        return AnalysisResult(
            event_time=event_time,
            event_offset_seconds=event_offset_seconds,
            elimination_type=elimination_type,
            stool_score=None if stool_score is None else str(stool_score),
            stool_shape_note=None if stool_shape_note is None else str(stool_shape_note),
            confidence=confidence,
            raw_summary=raw_summary,
            screenshot_offset_seconds=screenshot_offset,
            cleaning_image_ids=tuple(payload.get("cleaning_image_ids") or ()),
            model_payload=payload,
        )

    @staticmethod
    def _parse_elimination_type(value: Any) -> EliminationType:
        normalized = GeminiAnalyzer._normalize_lookup_text(value)
        aliases = {
            "poop": EliminationType.POOP,
            "大便": EliminationType.POOP,
            "便便": EliminationType.POOP,
            "粑粑": EliminationType.POOP,
            "pee": EliminationType.PEE,
            "小便": EliminationType.PEE,
            "尿": EliminationType.PEE,
            "尿尿": EliminationType.PEE,
            "unknown": EliminationType.UNKNOWN,
            "看不清": EliminationType.UNKNOWN,
            "不清楚": EliminationType.UNKNOWN,
            "无法判断": EliminationType.UNKNOWN,
            "无法识别": EliminationType.UNKNOWN,
            "未知": EliminationType.UNKNOWN,
            "none": EliminationType.NONE,
            "未见排泄": EliminationType.NONE,
            "大小便都有": EliminationType.BOTH,
            "both": EliminationType.BOTH,
            "大小便": EliminationType.BOTH,
            "混合": EliminationType.BOTH,
        }
        if normalized in aliases:
            return aliases[normalized]
        try:
            return EliminationType(str(value))
        except ValueError:
            return EliminationType.UNKNOWN

    @staticmethod
    def _parse_model_payload(raw_text: str) -> dict[str, Any]:
        stripped = raw_text.strip()
        payload = GeminiAnalyzer._try_parse_json(stripped)
        if payload is None:
            payload = GeminiAnalyzer._extract_first_json_object(stripped)
        if payload is None:
            payload = GeminiAnalyzer._parse_key_value_lines(stripped)
        if payload is None:
            raise ValueError(f"Gemini response could not be parsed as structured data: {stripped}")
        return GeminiAnalyzer._canonicalize_payload(payload)

    @staticmethod
    def _try_parse_json(text: str) -> dict[str, Any] | None:
        candidates = [text]
        fenced_match = re.search(
            r"```(?:json)?\s*(.*?)\s*```",
            text,
            flags=re.DOTALL | re.IGNORECASE,
        )
        if fenced_match:
            candidates.append(fenced_match.group(1))
        for candidate in candidates:
            if not candidate:
                continue
            try:
                parsed = json.loads(candidate)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                return parsed
        return None

    @staticmethod
    def _extract_first_json_object(text: str) -> dict[str, Any] | None:
        decoder = json.JSONDecoder()
        for index, char in enumerate(text):
            if char != "{":
                continue
            try:
                parsed, _end = decoder.raw_decode(text[index:])
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                return parsed
        return None

    @staticmethod
    def _parse_key_value_lines(text: str) -> dict[str, Any] | None:
        key_aliases = {
            "screenshot_offset_seconds": ("screenshot_offset_seconds", "截图时间"),
            "event_offset_seconds": (
                "event_offset_seconds",
                "eventoffsetseconds",
                "排泄时间",
                "排泄物出现时间",
                "出现时间",
                "时间偏移",
                "秒数偏移",
            ),
            "elimination_type": (
                "elimination_type",
                "eliminationtype",
                "排泄类型",
                "类型",
            ),
            "stool_shape_note": (
                "stool_shape_note",
                "stoolshapenote",
                "大便描述",
                "大便状态",
                "便便描述",
                "便便状态",
            ),
            "confidence": (
                "confidence",
                "置信度",
            ),
            "raw_summary": (
                "raw_summary",
                "rawsummary",
                "总结",
                "摘要",
                "说明",
            ),
        }
        lookup = {
            GeminiAnalyzer._normalize_lookup_text(alias): key
            for key, aliases in key_aliases.items()
            for alias in aliases
        }
        payload: dict[str, Any] = {}
        for raw_line in text.splitlines():
            line = raw_line.strip().lstrip("-*").strip()
            if not line or ("：" not in line and ":" not in line):
                continue
            key_text, value_text = re.split(r"\s*[:：]\s*", line, maxsplit=1)
            canonical_key = lookup.get(GeminiAnalyzer._normalize_lookup_text(key_text))
            if canonical_key is None:
                continue
            payload[canonical_key] = value_text.strip().strip("`").strip()
        return payload or None

    @staticmethod
    def _canonicalize_payload(payload: dict[str, Any]) -> dict[str, Any]:
        aliases = {
            "visual_evidence": ("visual_evidence",),
            "full_visit_visible": ("full_visit_visible",),
            "video_evidence_visible": ("video_evidence_visible",),
            "cleaning_image_ids": ("cleaning_image_ids",),
            "screenshot_offset_seconds": ("screenshot_offset_seconds", "截图时间"),
            "event_offset_seconds": (
                "event_offset_seconds",
                "排泄时间",
                "排泄物出现时间",
                "出现时间",
                "时间偏移",
            ),
            "elimination_type": (
                "elimination_type",
                "排泄类型",
                "类型",
            ),
            "stool_score": (
                "stool_score",
                "大便评分",
            ),
            "stool_shape_note": (
                "stool_shape_note",
                "大便描述",
                "大便状态",
                "便便描述",
                "便便状态",
            ),
            "confidence": (
                "confidence",
                "置信度",
            ),
            "raw_summary": (
                "raw_summary",
                "总结",
                "摘要",
                "说明",
            ),
        }
        normalized_payload = {
            GeminiAnalyzer._normalize_lookup_text(key): value for key, value in payload.items()
        }
        result = {
            key: next(
                (
                    normalized_payload[GeminiAnalyzer._normalize_lookup_text(alias)]
                    for alias in supported_aliases
                    if GeminiAnalyzer._normalize_lookup_text(alias) in normalized_payload
                ),
                None,
            )
            for key, supported_aliases in aliases.items()
        }
        if not any(
            GeminiAnalyzer._normalize_lookup_text(alias) in normalized_payload
            for alias in aliases["screenshot_offset_seconds"]
        ):
            result.pop("screenshot_offset_seconds")
        return result

    @staticmethod
    def _parse_event_offset_seconds(value: Any) -> float | None:
        if value is None:
            return None
        if isinstance(value, (int, float)):
            parsed = float(value)
            if not math.isfinite(parsed) or parsed < 0:
                raise ValueError("Invalid event_offset_seconds")
            return parsed
        text = str(value or "").strip()
        if not text or text.lower() in {"null", "none", "unknown"}:
            return None
        time_text = text.removesuffix("秒").strip()
        if ":" in time_text:
            try:
                total = 0.0
                for segment in time_text.split(":"):
                    total = (total * 60) + float(segment)
                if not math.isfinite(total) or total < 0:
                    raise ValueError("Invalid event_offset_seconds")
                return total
            except ValueError:
                pass
        match = re.search(r"-?\d+(?:\.\d+)?", time_text)
        if not match:
            raise ValueError("Invalid event_offset_seconds")
        parsed = float(match.group(0))
        if parsed < 0:
            raise ValueError("Invalid event_offset_seconds")
        return parsed

    @staticmethod
    def _parse_confidence(value: Any) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            parsed = 0.0
        return min(1.0, max(0.0, parsed))

    @staticmethod
    def _normalize_stool_shape_note(
        value: Any,
        *,
        elimination_type: EliminationType,
    ) -> str | None:
        if value is None:
            return "看不清" if elimination_type == EliminationType.UNKNOWN else None
        text = str(value).strip()
        if not text:
            return "看不清" if elimination_type == EliminationType.UNKNOWN else None
        normalized = GeminiAnalyzer._normalize_lookup_text(text)
        if elimination_type == EliminationType.PEE:
            return None
        if elimination_type == EliminationType.UNKNOWN and normalized in {
            "null",
            "none",
            "n/a",
            "na",
            "无",
            "不适用",
            "无需描述",
        }:
            return "看不清"
        if normalized in {"null", "none", "n/a", "na", "无", "不适用", "无需描述"}:
            return None
        return text

    @staticmethod
    def _normalize_summary(value: Any) -> str:
        text = str(value or "").strip()
        return text or "看不清，无法稳定判断排泄情况。"

    @staticmethod
    def _normalize_lookup_text(value: Any) -> str:
        return re.sub(r"[\s_\-]+", "", str(value or "").strip()).lower()

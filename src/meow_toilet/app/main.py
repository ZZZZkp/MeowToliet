from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, HTMLResponse, Response
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from meow_toilet.app.dependencies import (
    get_dashboard_media_service,
    get_dashboard_snapshot_service,
    get_dashboard_video_service,
    get_job_dispatcher,
    get_manual_operations_service,
    get_task_store,
)
from meow_toilet.config import get_settings
from meow_toilet.domain.entities import EliminationStatus, EliminationType, MediaTask
from meow_toilet.observability import configure_logging
from meow_toilet.services.dashboard import (
    DashboardMediaService,
    DashboardSnapshotService,
    DashboardVideoService,
    format_dashboard_datetime,
)
from meow_toilet.services.interfaces import MediaTaskStore
from meow_toilet.services.operations import ManualOperationsService

configure_logging()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        yield
    finally:
        await get_dashboard_media_service().aclose()
        await get_dashboard_video_service().aclose()


app = FastAPI(title="MeowToliet 猫砂盆看板", version="0.1.0", lifespan=lifespan)
templates = Jinja2Templates(directory=str(Path(__file__).with_name("templates")))
templates.env.filters["dashboard_datetime"] = lambda value: format_dashboard_datetime(
    value,
    timezone_name=get_settings().app_timezone,
)

SnapshotServiceDep = Annotated[
    DashboardSnapshotService,
    Depends(get_dashboard_snapshot_service),
]
OperationsServiceDep = Annotated[
    ManualOperationsService,
    Depends(get_manual_operations_service),
]
MediaServiceDep = Annotated[
    DashboardMediaService,
    Depends(get_dashboard_media_service),
]
VideoServiceDep = Annotated[
    DashboardVideoService,
    Depends(get_dashboard_video_service),
]
TaskStoreDep = Annotated[MediaTaskStore, Depends(get_task_store)]


class ManualReview(BaseModel):
    status: EliminationStatus
    kind: EliminationType
    reason: str = Field(max_length=2000)
    image_ids: tuple[str, ...] = ()
    full_video_checked: bool = False


def _encode_operation_result(result: Any) -> Any:
    if isinstance(result, MediaTask):
        payload = jsonable_encoder(result)
        payload["task_id"] = payload["id"]
        payload["elimination_status"] = result.occurrence.value
        return payload
    return jsonable_encoder(result)


@app.get("/health")
async def health() -> dict[str, str | bool]:
    settings = get_settings()
    return {
        "status": "ok",
        "debug": settings.app_debug,
    }


@app.get("/", response_class=HTMLResponse)
async def dashboard(
    request: Request,
    snapshot_service: SnapshotServiceDep,
    review_page: Annotated[int | None, Query(ge=1)] = None,
) -> HTMLResponse:
    snapshot = (
        await snapshot_service.build_snapshot(pending_only=True, offset=(review_page - 1) * 8)
        if review_page
        else await snapshot_service.build_snapshot()
    )
    settings = get_settings()
    context = {
        "title": "MeowToliet 猫砂盆看板",
        "snapshot": snapshot,
        "task_store_backend": type(get_task_store()).__name__,
        "dispatcher_backend": type(get_job_dispatcher()).__name__,
        "dashboard_timezone": settings.app_timezone,
        "review_page": review_page,
    }
    return templates.TemplateResponse(request, "dashboard.html", context)


@app.get("/api/dashboard")
async def dashboard_api(
    snapshot_service: SnapshotServiceDep,
) -> dict[str, Any]:
    snapshot = await snapshot_service.build_snapshot()
    payload = jsonable_encoder(snapshot)
    for task, record in zip(snapshot.recent_tasks, payload["recent_tasks"], strict=True):
        record["elimination_status"] = task.occurrence.value
    return payload


@app.get("/api/media/cover/{task_id}")
async def dashboard_cover(
    task_id: str,
    media_service: MediaServiceDep,
) -> Response:
    asset = await media_service.load_cover_asset(task_id)
    if asset is None:
        raise HTTPException(status_code=404, detail="Cover not found.")
    content, media_type = asset
    return Response(
        content=content,
        media_type=media_type,
        headers={
            "Cache-Control": "no-store, max-age=0",
            "Pragma": "no-cache",
        },
    )


@app.get("/api/media/cleaning/{task_id}/{image_id}")
async def dashboard_cleaning_image(
    task_id: str, image_id: str, media_service: MediaServiceDep
) -> Response:
    asset = await media_service.load_cleaning_asset(task_id, image_id)
    if asset is None:
        raise HTTPException(status_code=404, detail="Cleaning image not found")
    return Response(content=asset[0], media_type=asset[1], headers={"Cache-Control": "no-store"})


@app.get("/tasks/{task_id}/player", response_class=HTMLResponse)
async def dashboard_video_player(
    request: Request,
    task_id: str,
    video_service: VideoServiceDep,
) -> HTMLResponse:
    task = await video_service.get_task(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found.")

    context = {
        "title": f"{task.media.device_id} 视频回放",
        "task": task,
        "video_url": f"/api/media/video/{task.id}",
    }
    return templates.TemplateResponse(request, "video_player.html", context)


@app.get("/api/media/video/{task_id}")
async def dashboard_video(
    task_id: str,
    video_service: VideoServiceDep,
) -> FileResponse:
    try:
        asset = await video_service.load_video_asset(task_id)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Video temporarily unavailable.") from exc
    if asset is None:
        raise HTTPException(status_code=404, detail="Video not found.")

    return FileResponse(
        path=asset.path,
        media_type=asset.media_type,
        headers={
            "Cache-Control": "no-store, max-age=0",
            "Pragma": "no-cache",
        },
    )


@app.post("/api/operations/poll")
async def poll_once(
    snapshot_service: SnapshotServiceDep,
    operations_service: OperationsServiceDep,
    source_day: str | None = None,
) -> dict[str, Any]:
    result = await operations_service.poll_once(source_day=source_day)
    snapshot = await snapshot_service.build_snapshot()
    return {
        "action": "poll",
        "result": _encode_operation_result(result),
        "snapshot": jsonable_encoder(snapshot),
    }


@app.post("/api/operations/process-next")
async def process_next_task(
    snapshot_service: SnapshotServiceDep,
    operations_service: OperationsServiceDep,
) -> dict[str, Any]:
    result = await operations_service.process_next_task()
    snapshot = await snapshot_service.build_snapshot()
    return {
        "action": "process-next",
        "result": _encode_operation_result(result),
        "snapshot": jsonable_encoder(snapshot),
    }


@app.post("/api/operations/process/{task_id}")
async def process_task(
    task_id: str,
    snapshot_service: SnapshotServiceDep,
    operations_service: OperationsServiceDep,
) -> dict[str, Any]:
    result = await operations_service.process_task(task_id)
    snapshot = await snapshot_service.build_snapshot()
    return {
        "action": "process-task",
        "result": _encode_operation_result(result),
        "snapshot": jsonable_encoder(snapshot),
    }


@app.post("/api/operations/review/{task_id}")
async def review_task(
    task_id: str, review: ManualReview, task_store: TaskStoreDep
) -> dict[str, str]:
    if review.status == EliminationStatus.NO_ELIMINATION and not review.full_video_checked:
        raise HTTPException(status_code=422, detail="请确认完整看过进出与关键过程的录像。")
    try:
        task = await task_store.record_manual_review(
            task_id, datetime.now(UTC), review.status, review.kind, review.reason, review.image_ids
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="未找到这次如厕事件。") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"task_id": task.id, "status": task.occurrence.label}

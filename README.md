# MeowToliet

PetKit -> Gemini -> Feishu 的猫砂盆事件流水线与轻量看板。

## Design documents

- [如厕视频与清理图片联合鉴定设计](docs/superpowers/specs/2026-10-27-toileting-video-cleaning-images-analysis-design.md) (2026-10-27，已实施，隔离验收见下文)

## 联合鉴定流程（2026-10-27）

新发现的真实如厕事件使用 `type=0` 查询，仅 `pet_out/eventType=10` 进入鉴定。
每个素材版本调用 Gemini 一次，输入为可用录像与通过 `relatedEvent` 明确关联的全部可用清理图片。自动确认排泄要求录像能定位到本次排泄物，清理图有助于判断类型。
「排泄确认状态」和「排泄类型」分别记录。确认排泄包括小便、大便、两者都有和类型不明。
证据不足时保留为「是否排泄待确认」，并记录遮挡、缺素材或冲突等原因。
「确认未排泄」要求完整录像覆盖进盆、离盆和关键过程且不见排泄物，并且七天追补到期后成功查询仍无关联清理照片或待上传条目。

- 保持每日轮询。有录像即可鉴定，清理图晚到时补判。录像缺失或下载失败时，等待下一次有效每日轮询，再使用可用的清理图。
- 按 `APP_TIMEZONE` 查询当天及前 7 天；任务保存等待轮次、事件发生后 7 天的截止时间和已分析素材版本。
- 新素材补判更新原任务，保留前后结论；相同可用素材不会重复调用 AI。
- 本地保留所有明确关联的清理照片，并标出支持结论的照片。待复核或需要追补素材的录像保存至事件发生后七天，随后清理；照片和判定历史继续保留。
- 看板显示完整图组、可放大图片、素材缺失说明和版本历史；无法定位实物时不编造截图或播放秒数。
- 飞书「正式排泄记录」和「是否排泄待复核」视图按排泄确认状态筛选，同一事件复核后更新原行。新判为未排泄的事件只留在本地，已有飞书行则更新状态并退出这两个视图。
- 飞书保留原截图栏和清理图片附件栏。确认排泄的记录上传支持结论的照片，待复核记录附上可用的关联照片。同步失败只重试同步。
- 新流程状态通过新增的可空 `evidence_state` 字段迁移，已有正式历史任务不会自动加入追补。
- 新写入的业务时间统一转 UTC 入库，避免 SQLite 丢失时区后产生 8 小时偏差。

开发与实测说明见 [联合鉴定验收记录](docs/superpowers/verification/2026-10-27-joint-evidence-verification.md)。

隔离复测入口（会下载小佩素材；`--analyze` 会上传 Gemini）：

```bash
PYTHONPATH=src python scripts/validate_joint_evidence.py \
  --source-day 2026-10-27 --output-dir ./tmp/joint-acceptance --analyze
```

可选 `--feishu-test-table-id` 仅接受不同于正式配置的测试表 ID；不指定则不写飞书。
数据库升级仍使用 `PYTHONPATH=src python -m alembic upgrade head`。

首次启用排泄确认视图时运行以下命令。补录只处理已使用 `pet_out` 流程完成鉴定的旧任务。

```bash
docker compose exec -T worker python -m meow_toilet.review_setup views
docker compose exec -T worker python -m meow_toilet.review_setup backfill
docker compose exec -T worker python -m meow_toilet.review_setup backfill --apply
```

## Current status

This repository now has the core `Phase 0` through `Phase 2` path working end to end and includes
a usable Dockerized dashboard:

- PetKit login, device discovery, and historical media lookup are working.
- Temporary video download and decryption are working.
- `ffmpeg` normalization, duration probing, and screenshot extraction are working.
- Gemini video analysis with Chinese structured JSON output and fallback parsing is working.
- Feishu Bitable record creation with screenshot attachment and single-select field mapping is working.
- Scheduler and worker can now run as long-lived Docker services.
- Scheduler CLI and worker CLI both support loop mode for long-running home deployments.
- Worker failures can now auto-retry with exponential backoff before becoming terminal failures.
- Analysis now persists screenshots to local storage before Feishu sync, so Feishu retries do not need to re-run Gemini.
- PetKit preview images are now persisted locally during polling, and the dashboard reads them back from the task database instead of fetching them on demand.
- Gemini and Feishu request failures now emit more detailed structured logs for timeout, rate limit, and response-format issues.
- Dashboard and `/api/dashboard` now read from a shared task snapshot flow.
- Manual poll, process-next, and per-task retry actions are wired through the dashboard.
- PetKit preview images are decrypted during polling, persisted locally, and then served back from the task database state.
- Docker `web` can start with PostgreSQL, Redis, Alembic migration, and the live dashboard on port `8000`.
- The repository has been initialized, committed, and pushed to GitHub.

## Planned flow

1. Login to PetKit and keep the session alive.
2. Poll two litter boxes for new media metadata.
3. Download media only when needed into a temporary workspace.
4. Decode video, ask Gemini for elimination details in Chinese, and capture a screenshot.
5. Delete temporary media after the result and screenshot are persisted.
6. Sync structured data and the screenshot into Feishu Bitable.

## What is in the repo now

- `src/meow_toilet/adapters/petkit.py`: PetKit adapter and historical-media probe support.
- `src/meow_toilet/adapters/video.py`: `ffmpeg` and `ffprobe` based media processing.
- `src/meow_toilet/adapters/gemini.py`: Gemini Files API upload, Chinese prompt control, and tolerant structured output parsing.
- `src/meow_toilet/adapters/feishu.py`: Feishu tenant token, image upload, field discovery, and type-aware Bitable record creation.
- `src/meow_toilet/services/dashboard.py`: dashboard snapshot building and database-backed cover-image delivery.
- `src/meow_toilet/services/sql_task_store.py`: persistent task storage backed by PostgreSQL or SQLite fallback.
- `src/meow_toilet/services/operations.py`: manual poll and retry actions exposed by the dashboard.
- `src/meow_toilet/app/main.py` and `src/meow_toilet/app/templates/dashboard.html`: FastAPI routes and the lightweight board UI.
- `src/meow_toilet/phase0_*.py`: real probe commands for each integration stage.
- `tests/`: isolated tests for config, dashboard, PetKit reload/decrypt behavior, pipeline, video processing, Gemini, and Feishu.

## Quick start

### Local Python mode

```bash
docker compose up -d postgres redis
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
PYTHONPATH=src python3 -m alembic upgrade head
pytest
uvicorn meow_toilet.app.main:app --reload
```

If PostgreSQL is unavailable during local development, the runtime task store now falls back to
`DATABASE_FALLBACK_URL`, which defaults to `sqlite:///./tmp/meow_toilet.db`.

### Docker dashboard mode

```bash
docker compose up --build -d
open http://127.0.0.1:8000/
```

This now starts `web`, `scheduler`, and `worker` alongside PostgreSQL and Redis. To inspect the
background services:

```bash
docker compose logs -f scheduler worker
```

Screenshots extracted from analyzed events are now persisted under `./tmp/screenshots` and reused by
the background Feishu sync stage. PetKit previews are persisted under `./tmp/previews` during
polling so the dashboard can serve them directly from local storage.

For legacy video-only tasks, the dashboard prefers the saved analysis screenshot, falling back to
the PetKit preview if the screenshot is missing or invalid. Gemini returns a separate `screenshot_offset_seconds` for the
clearest visible stool frame; the event timestamp still uses `event_offset_seconds`. When no stool
frame is clearly visible, the screenshot offset is null and the stool description is `看不清`.
In that case the event-time frame remains a context image, not proof that stool is visible.
Old responses without a screenshot offset also fall back to the event-time frame. Screenshot
extraction validates the offset against video duration and checks that an image was produced.
These changes affect new analyses; existing saved screenshots require reanalysis to change.

### Docker test mode

```bash
docker compose run --rm test
```

or:

```bash
make docker-test
```

The `test` service uses a dedicated Docker build target with `.[dev]` installed, starts against the
same Compose PostgreSQL and Redis services, and bind-mounts the repository so local code changes are
picked up immediately without rebuilding the runtime `web` container.

The current dashboard is intentionally optimized for a low-frequency home setup:

- PostgreSQL and Redis are kept for persistent state and dispatch compatibility.
- The UI still supports lightweight manual operation even though scheduler and worker now run in the background.
- Cover images are now cached locally and served from the database-backed task records, while videos
  are still temporary processing artifacts.

## Verified probe commands

After filling `.env`, run:

```bash
PYTHONPATH=src python3 -m meow_toilet.phase0_petkit --source-day 2026-04-09
PYTHONPATH=src python3 -m meow_toilet.phase0_petkit --source-day 2026-04-09 --download-sample
PYTHONPATH=src python3 -m meow_toilet.phase0_media --source-day 2026-04-09 --output-dir ./tmp/phase0
PYTHONPATH=src python3 -m meow_toilet.phase0_gemini --source-day 2026-04-09 --output-dir ./tmp/gemini
PYTHONPATH=src python3 -m meow_toilet.phase0_feishu_fields
PYTHONPATH=src python3 -m meow_toilet.phase0_feishu --source-day 2026-04-09 --output-dir ./tmp/feishu
```

## Current Feishu table

The current Bitable fields discovered from the configured table are:

- `eventId`
- `时间`
- `猫`
- `排泄类型`
- `大便描述`
- `大便照片`

The current successful write path uses these mappings:

```env
FEISHU_FIELD_MEDIA_ID=eventId
FEISHU_FIELD_EVENT_TIME=时间
FEISHU_FIELD_PET_NAME=猫
FEISHU_FIELD_ELIMINATION_TYPE=排泄类型
FEISHU_FIELD_STOOL_SHAPE_NOTE=大便描述
FEISHU_FIELD_SCREENSHOT=大便照片
```

Live field type inspection currently returns:

- `eventId`: `Text`
- `时间`: `Text`
- `猫`: `SingleSelect` with options `翠饼 / 酥酥 / 场长`
- `排泄类型`: `SingleSelect` with options `大便 / 小便 / 看不清`
- `大便描述`: `Text`
- `大便照片`: `Attachment`

Legacy ambiguous results retain `看不清`. New joint-evidence results use `无法判断`, and the existing
options remain available; the new workflow adds its five Chinese result names without rewriting old rows.

## Latest validated outcomes

- PetKit sample media probe succeeded for `2026-04-09`.
- Media processing probe succeeded and produced a screenshot from media `105874_1775664690`.
- Gemini probe succeeded and returned Chinese structured analysis for media `105874_1775664690`.
- Dockerized `phase0_feishu` succeeded for `2026-04-10`, created record `recvgnGuboHj1b`, and wrote:
  - `eventId=105874_1775763951`
  - `时间=2026-04-10 03:45:51`
  - `猫=翠饼`
  - `排泄类型=小便`
- Docker dashboard can render recent queue items and return decrypted PetKit preview JPEGs such as
  `108228:108228_1775777657`.
- Failed tasks can be retried from the dashboard even after the original in-memory media cache is gone.
- Feishu writes can resolve real table field names via configured names plus Chinese or English aliases, and can map single-select values to live option names.

## Next priorities

- Expand the dashboard with attempt counts, retry timing, sync-stage visibility, richer failure
  inspection, and replay tools.
- Add dedicated investigation views for task audit details, Gemini summaries, and persisted
  screenshots without assuming videos remain locally available.
- Tighten multi-worker claiming semantics further if we decide to scale beyond a single worker container.
- Evolve the Feishu table schema so more structured fields can be written directly.

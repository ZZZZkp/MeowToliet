from __future__ import annotations

import argparse
import asyncio
import json
from datetime import UTC, datetime

from meow_toilet.adapters.feishu import FeishuBitableSink
from meow_toilet.config import get_settings
from meow_toilet.services.sql_task_store import SqlAlchemyMediaTaskStore


async def setup_views() -> None:
    feishu = FeishuBitableSink.from_settings(get_settings())
    try:
        await feishu.ensure_occurrence_views()
    finally:
        await feishu.aclose()


def main() -> None:
    parser = argparse.ArgumentParser(description="Set up elimination review views and backfill.")
    subparsers = parser.add_subparsers(dest="action", required=True)
    subparsers.add_parser("views", help="Create or update the two filtered Feishu views.")
    backfill = subparsers.add_parser("backfill", help="Queue eligible historical findings.")
    backfill.add_argument("--apply", action="store_true", help="Queue the listed changes.")
    args = parser.parse_args()
    if args.action == "views":
        asyncio.run(setup_views())
        print("飞书排泄记录和待复核视图已配置。")
        return
    store = SqlAlchemyMediaTaskStore(get_settings().database_url)
    try:
        counts = store.queue_review_backfill(datetime.now(UTC), apply=args.apply)
        print(json.dumps({"applied": args.apply, "counts": counts}, ensure_ascii=False))
    finally:
        store.dispose()


if __name__ == "__main__":
    main()

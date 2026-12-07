import argparse
import asyncio
import json
import logging

import uvicorn

from app.config import settings
from app.storage import SyncStorage
from app.sync_service import SyncService
from app.wb_client import WBClient
from app.web import create_app

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)


def build_components():
    storage = SyncStorage(settings.db_path)
    wb_client = WBClient(
        token=settings.wb_token,
        content_base_url=settings.wb_content_api_url,
        marketplace_base_url=settings.wb_marketplace_api_url,
        http_log_path=settings.http_log_path,
    )
    sync_service = SyncService(
        settings=settings,
        storage=storage,
        wb_client=wb_client,
    )
    return storage, wb_client, sync_service


async def run_single_pass(confirm_zero: bool = False) -> None:
    _, wb_client, sync_service = build_components()
    try:
        result = await sync_service.run_once(mode="once", force_zero=confirm_zero)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    finally:
        await wb_client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="WB FBS Stocks Sync Service")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Выполнить один проход синхронизации и завершиться",
    )
    parser.add_argument(
        "--confirm-zero",
        action="store_true",
        help="Подтвердить обнуление всех остатков, если файл stocks.csv пуст или отсутствует",
    )
    args = parser.parse_args()

    if args.once:
        asyncio.run(run_single_pass(confirm_zero=args.confirm_zero))
        return

    storage, _, sync_service = build_components()
    app = create_app(
        settings=settings,
        storage=storage,
        sync_service=sync_service,
        enable_scheduler=True,
    )
    uvicorn.run(app, host=settings.host, port=settings.port)


if __name__ == "__main__":
    main()

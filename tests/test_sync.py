import json
import httpx
import pytest

from app.config import Settings
from app.csv_parser import parse_stocks_csv
from app.storage import SyncStorage
from app.sync_service import SyncService
from app.wb_client import WBClient


def test_parse_dirty_csv(tmp_path):
    csv_file = tmp_path / "stocks.csv"
    csv_file.write_text(
        "баркод;остаток\n"
        "2091738127006;21\n"
        "2060168150946;12,5\n"
        "2009688877186;\n"
        "2078805569693;н/д\n"
        "2075084411880;-1\n"
        "2091738127006;55\n",
        encoding="utf-8",
    )

    res = parse_stocks_csv(str(csv_file))
    assert not res.is_missing_or_empty
    assert res.total_rows == 6
    assert res.valid_stocks == {"2091738127006": 55}
    assert len(res.errors) == 5


@pytest.mark.asyncio
async def test_sync_with_batch_isolation_and_log_masking(tmp_path):
    csv_file = tmp_path / "stocks.csv"
    csv_file.write_text(
        "баркод;остаток\n"
        "1000000000001;10\n"
        "1000000000002;20\n"
        "9999999999999;5\n",  # неизвестный баркод
        encoding="utf-8",
    )

    sent_batches = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v3/warehouses":
            return httpx.Response(
                200,
                json=[
                    {"id": 111, "name": "Склад Люберцы"},
                    {"id": 222, "name": "Основной склад"},
                ],
            )
        if request.url.path == "/content/v2/get/cards/list":
            return httpx.Response(
                200,
                json={
                    "cards": [
                        {
                            "nmID": 1,
                            "sizes": [
                                {"chrtID": 101, "skus": ["1000000000001"]},
                                {"chrtID": 102, "skus": ["1000000000002"]},
                            ],
                        }
                    ],
                    "cursor": {"total": 1},
                },
            )
        if request.url.path == "/api/v3/stocks/222" and request.method == "PUT":
            body = json.loads(request.content.decode())
            stocks = body["stocks"]
            sent_batches.append([s["chrtId"] for s in stocks])
            # Имитируем ошибку, если в батче есть chrtId=102
            if any(s["chrtId"] == 102 for s in stocks):
                return httpx.Response(400, json={"code": "BadStock", "message": "Invalid chrtId"})
            return httpx.Response(204)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    log_path = tmp_path / "wb_http.log"
    db_path = tmp_path / "sync.db"

    cfg = Settings(
        wb_token="secret_token_1234567890",
        stocks_csv_path=str(csv_file),
        db_path=str(db_path),
        http_log_path=str(log_path),
        batch_size=10,
    )
    storage = SyncStorage(str(db_path))
    client = WBClient(
        token=cfg.wb_token,
        content_base_url=cfg.wb_content_api_url,
        marketplace_base_url=cfg.wb_marketplace_api_url,
        http_log_path=str(log_path),
        transport=transport,
    )
    service = SyncService(cfg, storage, client, max_retries=1, base_retry_delay=0.01)

    result = await service.run_once(mode="test")
    await client.close()

    assert result["status"] == "PARTIAL_SUCCESS"
    assert result["warehouse_id"] == 222
    assert result["updated_count"] == 1  # chrtId=101 прошёл после деления батча
    assert result["failed_count"] == 2   # 9999999999999 (не найден) + 1000000000002 (отклонён WB)

    # Проверяем маскировку токена в HTTP-логах
    log_text = log_path.read_text(encoding="utf-8")
    assert "secret_token_1234567890" not in log_text
    assert "secret_tok...***" in log_text


@pytest.mark.asyncio
async def test_zero_stocks_requires_confirmation_then_resets(tmp_path):
    missing_csv = tmp_path / "missing.csv"

    updated_zero_items = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v3/warehouses":
            return httpx.Response(200, json=[{"id": 222, "name": "Основной склад"}])
        if request.url.path == "/content/v2/get/cards/list":
            return httpx.Response(
                200,
                json={
                    "cards": [
                        {
                            "nmID": 1,
                            "sizes": [
                                {"chrtID": 101, "skus": ["1000000000001"]},
                                {"chrtID": 102, "skus": ["1000000000002"]},
                            ],
                        }
                    ],
                    "cursor": {"total": 1},
                },
            )
        if request.url.path == "/api/v3/stocks/222" and request.method == "PUT":
            body = json.loads(request.content.decode())
            updated_zero_items.extend(body["stocks"])
            return httpx.Response(204)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    cfg = Settings(
        wb_token="secret_token_1234567890",
        stocks_csv_path=str(missing_csv),
        db_path=str(tmp_path / "sync.db"),
        http_log_path=str(tmp_path / "wb_http.log"),
        auto_confirm_zero_stocks=False,
    )
    storage = SyncStorage(cfg.db_path)
    client = WBClient(
        token=cfg.wb_token,
        content_base_url=cfg.wb_content_api_url,
        marketplace_base_url=cfg.wb_marketplace_api_url,
        http_log_path=cfg.http_log_path,
        transport=transport,
    )
    service = SyncService(cfg, storage, client)

    # 1. Без подтверждения обнуление не идёт
    res1 = await service.run_once(mode="scheduled")
    assert res1["status"] == "PENDING_ZERO_CONFIRMATION"
    assert updated_zero_items == []

    # 2. После подтверждения — обнуляет все карточки
    storage.set_zero_confirmed(True)
    res2 = await service.run_once(mode="manual_zero_confirmed")
    await client.close()

    assert res2["status"] == "SUCCESS"
    assert res2["updated_count"] == 2
    assert updated_zero_items == [{"chrtId": 101, "amount": 0}, {"chrtId": 102, "amount": 0}]

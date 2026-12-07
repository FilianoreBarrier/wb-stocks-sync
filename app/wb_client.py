import json
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import httpx


class WBApiError(Exception):
    def __init__(
        self,
        status_code: int,
        message: str,
        payload: Any = None,
        retryable: bool = False,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(f"HTTP {status_code}: {message}")
        self.status_code = status_code
        self.message = message
        self.payload = payload
        self.retryable = retryable
        self.retry_after = retry_after


def _build_http_logger(log_path: str) -> logging.Logger:
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("wb_http_audit")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        handler = RotatingFileHandler(
            path,
            maxBytes=10 * 1024 * 1024,  # 10 МБ на файл
            backupCount=5,
            encoding="utf-8",
        )
        formatter = logging.Formatter("%(asctime)s | %(message)s")
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger


class WBClient:
    def __init__(
        self,
        token: str,
        content_base_url: str,
        marketplace_base_url: str,
        http_log_path: str,
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.token = token
        self.content_base_url = content_base_url.rstrip("/")
        self.marketplace_base_url = marketplace_base_url.rstrip("/")
        self.http_logger = _build_http_logger(http_log_path)
        self.client = httpx.AsyncClient(
            timeout=timeout,
            transport=transport,
            headers={
                "Authorization": self.token,
                "Content-Type": "application/json",
            },
        )

    async def close(self) -> None:
        await self.client.aclose()

    def _masked_headers(self, headers: httpx.Headers | dict[str, str]) -> dict[str, str]:
        result = dict(headers)
        for key in list(result.keys()):
            if key.lower() == "authorization":
                val = result[key]
                result[key] = f"{val[:10]}...***" if len(val) > 10 else "***"
        return result

    async def _request(
        self,
        method: str,
        url: str,
        json_body: dict[str, Any] | None = None,
    ) -> Any:
        req_headers = self._masked_headers(self.client.headers)
        req_dump = json.dumps(json_body, ensure_ascii=False) if json_body is not None else ""

        try:
            response = await self.client.request(method, url, json=json_body)
        except httpx.RequestError as exc:
            self.http_logger.info(
                "REQUEST %s %s | headers=%s | body=%s || NETWORK_ERROR: %s",
                method,
                url,
                json.dumps(req_headers, ensure_ascii=False),
                req_dump,
                str(exc),
            )
            raise WBApiError(
                status_code=0,
                message=f"Сетевая ошибка: {exc}",
                retryable=True,
            ) from exc

        resp_headers = dict(response.headers)
        resp_text = response.text

        self.http_logger.info(
            "REQUEST %s %s | headers=%s | body=%s || RESPONSE status=%s | headers=%s | body=%s",
            method,
            url,
            json.dumps(req_headers, ensure_ascii=False),
            req_dump,
            response.status_code,
            json.dumps(resp_headers, ensure_ascii=False),
            resp_text,
        )

        parsed_payload: Any = None
        if resp_text:
            try:
                parsed_payload = response.json()
            except ValueError:
                parsed_payload = resp_text

        if response.status_code in (200, 204):
            return parsed_payload

        retryable = response.status_code == 429 or response.status_code >= 500
        detail = resp_text
        if isinstance(parsed_payload, dict):
            detail = (
                parsed_payload.get("message")
                or parsed_payload.get("detail")
                or parsed_payload.get("title")
                or resp_text
            )

        retry_after: float | None = None
        if response.status_code == 429:
            raw_retry = (
                response.headers.get("Retry-After")
                or response.headers.get("X-Ratelimit-Retry")
            )
            if raw_retry:
                try:
                    retry_after = float(raw_retry)
                except ValueError:
                    retry_after = None

        raise WBApiError(
            status_code=response.status_code,
            message=str(detail),
            payload=parsed_payload,
            retryable=retryable,
            retry_after=retry_after,
        )

    async def get_warehouse_id_by_name(self, warehouse_name: str) -> int:
        url = f"{self.marketplace_base_url}/api/v3/warehouses"
        warehouses = await self._request("GET", url)
        if not isinstance(warehouses, list):
            raise WBApiError(500, "Неожиданный формат списка складов от WB API", warehouses)

        for wh in warehouses:
            if str(wh.get("name", "")).strip() == warehouse_name.strip():
                return int(wh["id"])

        available = [f"{w.get('name')} (id={w.get('id')})" for w in warehouses]
        raise WBApiError(
            404,
            f"Склад '{warehouse_name}' не найден. Доступные склады: {', '.join(available)}",
        )

    async def get_all_cards_mapping(self) -> tuple[dict[str, int], set[int]]:
        """
        Выгружает все карточки товаров по курсору и возвращает:
        1) словарь barcode (sku) -> chrtID
        2) множество всех chrtID магазина (для безопасного обнуления)
        """
        url = f"{self.content_base_url}/content/v2/get/cards/list"
        barcode_to_chrt: dict[str, int] = {}
        all_chrt_ids: set[int] = set()

        cursor: dict[str, Any] = {"limit": 100}

        while True:
            body = {
                "settings": {
                    "cursor": cursor,
                    "filter": {"withPhoto": -1},
                }
            }
            data = await self._request("POST", url, json_body=body)
            cards = data.get("cards", []) if isinstance(data, dict) else []

            for card in cards:
                for size in card.get("sizes", []):
                    chrt_id = size.get("chrtID")
                    if chrt_id is None:
                        continue
                    chrt_id_int = int(chrt_id)
                    all_chrt_ids.add(chrt_id_int)
                    for sku in size.get("skus", []):
                        barcode_to_chrt[str(sku).strip()] = chrt_id_int

            resp_cursor = data.get("cursor", {}) if isinstance(data, dict) else {}
            total = int(resp_cursor.get("total", 0))
            if total < 100 or not cards:
                break

            cursor = {
                "limit": 100,
                "updatedAt": resp_cursor["updatedAt"],
                "nmID": resp_cursor["nmID"],
            }

        return barcode_to_chrt, all_chrt_ids

    async def update_stocks_batch(
        self,
        warehouse_id: int,
        items: list[dict[str, int]],
    ) -> None:
        """
        items: список словарей вида [{"chrtId": 692819245, "amount": 174}, ...]
        """
        url = f"{self.marketplace_base_url}/api/v3/stocks/{warehouse_id}"
        await self._request("PUT", url, json_body={"stocks": items})

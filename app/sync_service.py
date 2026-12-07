import asyncio
import logging
from typing import Any

from app.config import Settings
from app.csv_parser import parse_stocks_csv
from app.storage import SyncStorage
from app.wb_client import WBApiError, WBClient

logger = logging.getLogger("sync_service")


class SyncService:
    def __init__(
        self,
        settings: Settings,
        storage: SyncStorage,
        wb_client: WBClient,
        max_retries: int = 4,
        base_retry_delay: float = 1.0,
    ) -> None:
        self.settings = settings
        self.storage = storage
        self.wb_client = wb_client
        self.max_retries = max_retries
        self.base_retry_delay = base_retry_delay
        self._lock = asyncio.Lock()

    async def _with_retry(self, coro_factory, context: str) -> Any:
        attempt = 0
        while True:
            try:
                return await coro_factory()
            except WBApiError as exc:
                if not exc.retryable or attempt >= self.max_retries:
                    raise
                attempt += 1
                if exc.retry_after is not None and exc.retry_after > 0:
                    delay = exc.retry_after + 0.5
                elif exc.status_code == 429:
                    delay = max(10.0, self.base_retry_delay * (2 ** attempt))
                else:
                    delay = self.base_retry_delay * (2 ** (attempt - 1))

                logger.warning(
                    "Временная ошибка WB API (%s), повтор %d/%d через %.1f сек: %s",
                    context,
                    attempt,
                    self.max_retries,
                    delay,
                    exc.message,
                )
                await asyncio.sleep(delay)


    def _extract_failed_chrt_ids(self, payload: Any) -> dict[int, str]:
        """
        Пытается извлечь конкретные chrtId и причины ошибок из тела ответа WB API.
        """
        failed: dict[int, str] = {}
        if isinstance(payload, list):
            for entry in payload:
                if isinstance(entry, dict) and "chrtId" in entry:
                    failed[int(entry["chrtId"])] = str(
                        entry.get("message") or entry.get("code") or "Ошибка валидации WB"
                    )
        elif isinstance(payload, dict):
            data = payload.get("data") or payload.get("errors")
            if isinstance(data, list):
                for entry in data:
                    if isinstance(entry, dict) and "chrtId" in entry:
                        failed[int(entry["chrtId"])] = str(
                            entry.get("message") or entry.get("code") or "Ошибка валидации WB"
                        )
        return failed

    async def _send_batch_with_isolation(
        self,
        warehouse_id: int,
        batch: list[dict[str, Any]],
        errors_out: list[dict[str, Any]],
    ) -> int:
        """
        Отправляет батч остатков. При 4xx ошибке изолирует проблемные товары
        (из ответа WB или бинарным делением батча) и сохраняет остальные.
        Возвращает количество успешно обновлённых позиций.
        """
        if not batch:
            return 0

        api_items = [{"chrtId": item["chrtId"], "amount": item["amount"]} for item in batch]
        try:
            await self._with_retry(
                lambda: self.wb_client.update_stocks_batch(warehouse_id, api_items),
                context=f"PUT stocks (batch={len(batch)})",
            )
            if self.base_retry_delay >= 0.1:
                await asyncio.sleep(1.1)
            return len(batch)
        except WBApiError as exc:
            if exc.retryable:
                for item in batch:
                    errors_out.append(
                        {
                            "row": item.get("row", "-"),
                            "barcode": item["barcode"],
                            "raw_value": item["amount"],
                            "reason": f"Временная ошибка WB после {self.max_retries} повторов: {exc.message}",
                        }
                    )
                return 0

            explicit_failed = self._extract_failed_chrt_ids(exc.payload)
            if explicit_failed:
                clean_batch = []
                for item in batch:
                    cid = item["chrtId"]
                    if cid in explicit_failed:
                        errors_out.append(
                            {
                                "row": item.get("row", "-"),
                                "barcode": item["barcode"],
                                "raw_value": item["amount"],
                                "reason": f"WB отклонил товар (chrtId={cid}): {explicit_failed[cid]}",
                            }
                        )
                    else:
                        clean_batch.append(item)
                return await self._send_batch_with_isolation(warehouse_id, clean_batch, errors_out)

            if len(batch) == 1:
                item = batch[0]
                errors_out.append(
                    {
                        "row": item.get("row", "-"),
                        "barcode": item["barcode"],
                        "raw_value": item["amount"],
                        "reason": f"WB отклонил товар (chrtId={item['chrtId']}): {exc.message}",
                    }
                )
                return 0

            mid = len(batch) // 2
            left_ok = await self._send_batch_with_isolation(warehouse_id, batch[:mid], errors_out)
            right_ok = await self._send_batch_with_isolation(warehouse_id, batch[mid:], errors_out)
            return left_ok + right_ok

    async def run_once(self, mode: str = "scheduled", force_zero: bool = False) -> dict[str, Any]:
        if self._lock.locked():
            logger.info("Пропуск запуска (%s): предыдущий проход ещё выполняется", mode)
            return {"status": "SKIPPED", "message": "Предыдущий проход ещё выполняется"}

        async with self._lock:
            run_id = self.storage.create_run(mode=mode)
            errors: list[dict[str, Any]] = []

            try:
                warehouse_id = await self._with_retry(
                    lambda: self.wb_client.get_warehouse_id_by_name(self.settings.wb_warehouse_name),
                    context="GET warehouses",
                )
                barcode_to_chrt, all_chrt_ids = await self._with_retry(
                    lambda: self.wb_client.get_all_cards_mapping(),
                    context="POST cards/list",
                )

                parse_res = parse_stocks_csv(self.settings.stocks_csv_path)
                errors.extend(parse_res.errors)

                items_to_send: list[dict[str, Any]] = []
                total_rows = parse_res.total_rows

                if parse_res.is_missing_or_empty:
                    confirmed = (
                        force_zero
                        or self.settings.auto_confirm_zero_stocks
                        or self.storage.is_zero_confirmed()
                    )
                    if not confirmed:
                        msg = (
                            "Файл stocks.csv отсутствует или пуст. Обнуление остатков приостановлено "
                            "до подтверждения (защита от случайного сбоя выгрузки)."
                        )
                        self.storage.finish_run(
                            run_id=run_id,
                            status="PENDING_ZERO_CONFIRMATION",
                            warehouse_id=warehouse_id,
                            warehouse_name=self.settings.wb_warehouse_name,
                            total_rows=0,
                            updated_count=0,
                            errors=errors,
                            message=msg,
                        )
                        return self.storage.get_latest_run() or {}

                    self.storage.set_zero_confirmed(False)

                    chrt_to_barcode: dict[int, str] = {}
                    for bc, cid in barcode_to_chrt.items():
                        chrt_to_barcode.setdefault(cid, bc)

                    for cid in sorted(all_chrt_ids):
                        items_to_send.append(
                            {
                                "chrtId": cid,
                                "amount": 0,
                                "barcode": chrt_to_barcode.get(cid, f"chrtId:{cid}"),
                                "row": "ZERO_RESET",
                            }
                        )
                    total_rows = len(items_to_send)
                else:
                    if self.storage.is_zero_confirmed():
                        self.storage.set_zero_confirmed(False)

                    chrt_payload_map: dict[int, dict[str, Any]] = {}
                    for barcode, amount in parse_res.valid_stocks.items():
                        chrt_id = barcode_to_chrt.get(barcode)
                        if chrt_id is None:
                            errors.append(
                                {
                                    "row": "-",
                                    "barcode": barcode,
                                    "raw_value": amount,
                                    "reason": "Баркод не найден в карточках товаров WB",
                                }
                            )
                            continue
                        chrt_payload_map[chrt_id] = {
                            "chrtId": chrt_id,
                            "amount": amount,
                            "barcode": barcode,
                            "row": "-",
                        }

                    items_to_send = list(chrt_payload_map.values())

                updated_count = 0
                batch_size = max(1, self.settings.batch_size)
                for idx in range(0, len(items_to_send), batch_size):
                    chunk = items_to_send[idx : idx + batch_size]
                    updated_count += await self._send_batch_with_isolation(
                        warehouse_id=warehouse_id,
                        batch=chunk,
                        errors_out=errors,
                    )

                status = "SUCCESS" if not errors else "PARTIAL_SUCCESS"
                if updated_count == 0 and errors:
                    status = "FAILED"

                msg = (
                    f"Обновлено {updated_count} позиций на складе '{self.settings.wb_warehouse_name}' "
                    f"(id={warehouse_id}). Ошибок/пропусков: {len(errors)}."
                )
                self.storage.finish_run(
                    run_id=run_id,
                    status=status,
                    warehouse_id=warehouse_id,
                    warehouse_name=self.settings.wb_warehouse_name,
                    total_rows=total_rows,
                    updated_count=updated_count,
                    errors=errors,
                    message=msg,
                )
                return self.storage.get_latest_run() or {}

            except Exception as exc:
                logger.exception("Критическая ошибка прохода синхронизации")
                self.storage.finish_run(
                    run_id=run_id,
                    status="ERROR",
                    message=f"Ошибка выполнения: {exc}",
                    errors=errors,
                )
                return self.storage.get_latest_run() or {}

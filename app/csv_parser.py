import csv
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class ParseResult:
    is_missing_or_empty: bool
    total_rows: int = 0
    valid_stocks: dict[str, int] = field(default_factory=dict)  # barcode -> amount
    errors: list[dict[str, Any]] = field(default_factory=list)


def parse_stocks_csv(file_path: str) -> ParseResult:
    path = Path(file_path)
    if not path.exists() or not path.is_file():
        return ParseResult(is_missing_or_empty=True)

    raw_bytes = path.read_bytes()
    if not raw_bytes.strip():
        return ParseResult(is_missing_or_empty=True)

    text: str | None = None
    for encoding in ("utf-8-sig", "cp1251"):
        try:
            text = raw_bytes.decode(encoding)
            break
        except UnicodeDecodeError:
            continue

    if text is None:
        raise ValueError(f"Не удалось декодировать файл {file_path} (ожидается UTF-8 или CP1251)")

    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        return ParseResult(is_missing_or_empty=True)

    delimiter = ";" if ";" in lines[0] else ","
    reader = csv.reader(lines, delimiter=delimiter)

    valid_stocks: dict[str, int] = {}
    errors: list[dict[str, Any]] = []
    total_rows = 0

    for row_idx, row in enumerate(reader, start=1):
        if row_idx == 1 and row and row[0].strip().lower() in ("баркод", "barcode", "sku"):
            continue

        total_rows += 1
        barcode = row[0].strip() if len(row) >= 1 else ""
        raw_amount = row[1].strip() if len(row) >= 2 else ""

        if not barcode or not barcode.isdigit():
            errors.append(
                {
                    "row": row_idx,
                    "barcode": barcode or "<пусто>",
                    "raw_value": raw_amount,
                    "reason": "Некорректный баркод (ожидается числовой штрихкод)",
                }
            )
            continue

        if raw_amount == "":
            errors.append(
                {
                    "row": row_idx,
                    "barcode": barcode,
                    "raw_value": "<пусто>",
                    "reason": "Пустое значение остатка",
                }
            )
            continue

        try:
            if "," in raw_amount or "." in raw_amount:
                raise ValueError("Дробное значение")
            amount = int(raw_amount)
        except ValueError:
            errors.append(
                {
                    "row": row_idx,
                    "barcode": barcode,
                    "raw_value": raw_amount,
                    "reason": f"Некорректное значение остатка: '{raw_amount}'",
                }
            )
            continue

        if amount < 0:
            errors.append(
                {
                    "row": row_idx,
                    "barcode": barcode,
                    "raw_value": raw_amount,
                    "reason": f"Отрицательный остаток: {amount}",
                }
            )
            continue

        if barcode in valid_stocks and valid_stocks[barcode] != amount:
            errors.append(
                {
                    "row": row_idx,
                    "barcode": barcode,
                    "raw_value": raw_amount,
                    "reason": f"Дубликат баркода в файле (было {valid_stocks[barcode]}, применено {amount})",
                }
            )

        valid_stocks[barcode] = amount

    if total_rows == 0:
        return ParseResult(is_missing_or_empty=True)

    return ParseResult(
        is_missing_or_empty=False,
        total_rows=total_rows,
        valid_stocks=valid_stocks,
        errors=errors,
    )

import csv
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List


def _parse_finite_decimal(value: str) -> Decimal:
    if "_" in value:
        raise InvalidOperation("Underscore not allowed in CSV numeric field")
    dec = Decimal(value)
    if not dec.is_finite():
        raise InvalidOperation("Non-finite numeric value")
    return dec


def run(input_path: Path) -> Dict[str, Any]:
    from processors import ProcessingError

    try:
        with input_path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            headers: List[str] = []
            col_values: List[List[str]] = []
            data_row_count = 0

            for raw_row in reader:
                # Tamamen boş satırları (alan içermeyen kayıtları) yoksay
                if len(raw_row) == 0:
                    continue

                if not headers:
                    trimmed_headers = [h.strip() for h in raw_row]
                    if any(h == "" for h in trimmed_headers):
                        raise ProcessingError(
                            "INVALID_CSV",
                            "CSV başlık satırında boş sütun adı bulunamaz."
                        )
                    if len(set(trimmed_headers)) != len(trimmed_headers):
                        raise ProcessingError(
                            "INVALID_CSV",
                            "CSV başlık satırındaki sütun adları benzersiz olmalıdır."
                        )
                    headers = trimmed_headers
                    col_values = [[] for _ in headers]
                    continue

                if len(raw_row) != len(headers):
                    raise ProcessingError(
                        "INVALID_CSV",
                        f"Veri satırı {data_row_count + 1} içinde {len(raw_row)} alan var; "
                        f"beklenen {len(headers)}."
                    )

                data_row_count += 1
                for idx, cell in enumerate(raw_row):
                    trimmed = cell.strip()
                    if trimmed != "":
                        col_values[idx].append(trimmed)

            if not headers:
                raise ProcessingError("INVALID_CSV", "CSV dosyası boş veya başlık satırı yok.")

    except UnicodeDecodeError as exc:
        raise ProcessingError("INVALID_UTF8", f"CSV dosyası geçerli UTF-8 değil: {exc}") from exc
    except csv.Error as exc:
        raise ProcessingError("INVALID_CSV", f"CSV ayrıştırma hatası: {exc}") from exc
    except OSError as exc:
        raise ProcessingError("IO_ERROR", f"Dosya okunamadı: {exc}") from exc

    columns_summary: List[Dict[str, Any]] = []
    for idx, name in enumerate(headers):
        non_empty = col_values[idx]
        if not non_empty:
            columns_summary.append({"name": name, "non_empty_count": 0})
            continue

        numeric_values: List[Decimal] = []
        all_numeric = True
        for val in non_empty:
            try:
                numeric_values.append(_parse_finite_decimal(val))
            except InvalidOperation:
                all_numeric = False
                break

        if all_numeric:
            mean_dec = (sum(numeric_values) / Decimal(len(numeric_values))).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            columns_summary.append({
                "name": name,
                "value_count": len(numeric_values),
                "min": float(min(numeric_values)),
                "max": float(max(numeric_values)),
                "mean": float(mean_dec),
            })
        else:
            columns_summary.append({
                "name": name,
                "non_empty_count": len(non_empty),
            })

    return {
        "data_row_count": data_row_count,
        "columns": columns_summary,
    }
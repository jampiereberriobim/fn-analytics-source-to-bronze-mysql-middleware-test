from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from src.domain.exceptions import DataCastingError


def cast_value(
    value: Any,
    lake_data_type: str,
    column: str,
) -> Any:
    """
    Convierte un valor al tipo definido para Bronze.
    """

    if value is None:
        return None

    target_type = lake_data_type.upper().strip()

    try:
        if target_type in {"STRING", "VARCHAR"}:
            return str(value)

        if target_type in {"INTEGER", "INT", "BIGINT"}:
            return int(value)

        if target_type in {"DOUBLE", "FLOAT"}:
            return float(value)

        if target_type == "DECIMAL":
            return Decimal(str(value))

        if target_type in {"BOOLEAN", "BOOL"}:
            return _cast_boolean(value)

        if target_type == "DATE":
            return _cast_date(value)

        if target_type in {"TIMESTAMP", "DATETIME"}:
            return _cast_datetime(value)

    except (ValueError, TypeError, InvalidOperation, OverflowError) as exc:
        raise DataCastingError(
            f"No se pudo convertir la columna "
            f"'{column}' con valor '{value}' "
            f"al tipo '{lake_data_type}'"
        ) from exc

    raise DataCastingError(
        f"LAKE_DATA_TYPE no soportado: "
        f"'{lake_data_type}' para columna '{column}'"
    )


def _cast_boolean(value: Any) -> bool:

    if isinstance(value, bool):
        return value

    if isinstance(value, int):
        if value in {0, 1}:
            return bool(value)

    normalized = str(value).strip().lower()

    if normalized in {"true", "1", "yes", "y", "si", "sí"}:
        return True

    if normalized in {"false", "0", "no", "n"}:
        return False

    raise ValueError(
        f"Valor booleano inválido: {value}"
    )


def _cast_date(value: Any) -> date:

    if isinstance(value, date) and not isinstance(value, datetime):
        return value

    if isinstance(value, datetime):
        return value.date()

    return date.fromisoformat(
        str(value).replace("Z", "+00:00")
    )


def _cast_datetime(value: Any) -> datetime:

    if isinstance(value, datetime):
        return value

    value_string = str(value).strip()

    if value_string.endswith("Z"):
        value_string = value_string[:-1] + "+00:00"

    return datetime.fromisoformat(value_string)
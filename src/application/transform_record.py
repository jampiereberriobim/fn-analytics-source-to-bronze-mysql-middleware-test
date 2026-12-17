from __future__ import annotations

from functools import lru_cache
from typing import Any

from src.domain.caster import cast_value
from src.domain.exceptions import SchemaConfigurationError
from src.domain.models import (
    ColumnConfig,
    KinesisEvent,
    ProcessedRecord,
    TableConfig,
)


@lru_cache(maxsize=1024)
def _compile_columns(
    columns: tuple[ColumnConfig, ...],
) -> tuple[tuple[ColumnConfig, ...], tuple[ColumnConfig, ...]]:
    """Precompila columnas habilitadas y claves para reutilizarlas entre eventos."""
    enabled_columns = tuple(column for column in columns if column.enabled)
    key_columns = tuple(column for column in enabled_columns if column.key)
    return enabled_columns, key_columns


def transform_record(
    event: KinesisEvent,
    config: TableConfig,
) -> ProcessedRecord:
    transformed_data: dict[str, Any] = {}
    configured_columns, key_columns = _compile_columns(config.columns)

    _validate_keys(event.data, config, key_columns)

    for column_config in configured_columns:
        column_name = column_config.column
        transformed_data[column_name] = cast_value(
            value=event.data.get(column_name),
            lake_data_type=column_config.lake_data_type,
            column=column_name,
        )

    return ProcessedRecord(
        source=config.source,
        schema=config.schema,
        table=config.table,
        operation=event.operation,
        schema_version=config.schema_version,
        event_timestamp=event.event_timestamp,
        transaction_id=event.transaction_id,
        sequence_number=event.sequence_number,
        data=transformed_data,
    )


def _validate_keys(
    data: dict[str, Any],
    config: TableConfig,
    key_columns: tuple[ColumnConfig, ...],
) -> None:
    if not key_columns:
        raise SchemaConfigurationError(
            f"La tabla {config.source}.{config.schema}.{config.table} no tiene PK configurada"
        )

    for column in key_columns:
        if column.column not in data:
            raise SchemaConfigurationError(
                f"La PK '{column.column}' no existe en el evento de {config.table}"
            )
        if data[column.column] is None:
            raise SchemaConfigurationError(
                f"La PK '{column.column}' es NULL en el evento de {config.table}"
            )

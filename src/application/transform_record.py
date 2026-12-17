from __future__ import annotations

from typing import Any

from src.domain.caster import cast_value
from src.domain.exceptions import SchemaConfigurationError
from src.domain.models import KinesisEvent, ProcessedRecord, TableConfig


def transform_record(
    event: KinesisEvent,
    config: TableConfig,
) -> ProcessedRecord:

    transformed_data: dict[str, Any] = {}

    configured_columns = {
        column.column: column
        for column in config.columns
    }

    _validate_keys(
        event.data,
        config,
    )

    for column_name, column_config in configured_columns.items():

        if not column_config.enabled:
            continue

        value = event.data.get(column_name)

        transformed_data[column_name] = cast_value(
            value=value,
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
) -> None:

    key_columns = tuple(
        column
        for column in config.columns
        if column.key and column.enabled
    )

    if not key_columns:
        raise SchemaConfigurationError(
            f"La tabla {config.source}."
            f"{config.schema}."
            f"{config.table} no tiene PK configurada"
        )

    for column in key_columns:

        if column.column not in data:
            raise SchemaConfigurationError(
                f"La PK '{column.column}' "
                f"no existe en el evento de "
                f"{config.table}"
            )

        if data[column.column] is None:
            raise SchemaConfigurationError(
                f"La PK '{column.column}' "
                f"es NULL en el evento de "
                f"{config.table}"
            )
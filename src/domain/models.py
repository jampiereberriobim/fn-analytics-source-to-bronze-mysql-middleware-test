from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class KinesisEvent:
    """
    Evento normalizado recibido desde Kinesis.
    """

    sequence_number: str
    partition_key: str
    data: dict[str, Any]

    schema: str
    table: str
    operation: str

    event_timestamp: str
    transaction_id: int | None


@dataclass(frozen=True, slots=True)
class ColumnConfig:
    """
    Configuración de una columna definida en DynamoDB.
    """

    column: str
    data_type: str
    lake_data_type: str
    key: bool
    schema_version: int
    enabled: bool


@dataclass(frozen=True, slots=True)
class TableConfig:
    """
    Contrato de una tabla para procesamiento Bronze.
    """

    source: str
    schema: str
    table: str
    schema_version: int
    columns: tuple[ColumnConfig, ...]


@dataclass(frozen=True, slots=True)
class ProcessedRecord:
    """
    Registro listo para ser persistido en Bronze.
    """

    source: str
    schema: str
    table: str
    operation: str
    schema_version: int
    event_timestamp: str
    transaction_id: int | None
    sequence_number: str
    data: dict[str, Any]
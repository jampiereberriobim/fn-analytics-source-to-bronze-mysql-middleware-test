from __future__ import annotations

from dataclasses import dataclass

import pytest

from src.application.process_kinesis_event import (
    ProcessKinesisEvent,
)
from src.application.processing_result import (
    ProcessingStatus,
)
from src.domain.models import (
    ColumnConfig,
    KinesisEvent,
    ProcessedRecord,
    TableConfig,
)
from src.infrastructure.cache import TableConfigCache


@dataclass
class FakeConfigurationRepository:

    config: TableConfig
    calls: int = 0

    def get_table_config(
        self,
        source: str,
        schema: str,
        table: str,
    ) -> TableConfig:

        self.calls += 1

        return self.config


@dataclass
class FakeRawStorage:

    paths: dict[tuple[str, str], str]

    def write_batch(
        self,
        events: list[KinesisEvent],
    ) -> dict[tuple[str, str], str]:

        groups: dict[
            tuple[str, str],
            list[KinesisEvent],
        ] = {}

        for event in events:

            groups.setdefault(
                (
                    event.schema,
                    event.table,
                ),
                [],
            ).append(event)

        result = {}

        for (
            schema,
            table,
        ), group in groups.items():

            path = (
                "s3://raw/"
                f"{schema}/"
                f"{table}/"
                f"batch-"
                f"{group[0].sequence_number}-"
                f"{group[-1].sequence_number}"
                ".json"
            )

            self.paths[
                (schema, table)
            ] = path

        return self.paths


@dataclass
class FakeBronzeStorage:

    records: list[
        list[ProcessedRecord]
    ]

    calls: list[dict]

    def write_batch(
        self,
        records: list[ProcessedRecord],
        source: str,
        schema: str,
        table: str,
        schema_version: int,
        first_sequence: str,
        last_sequence: str,
    ) -> str:

        self.records.append(
            records
        )

        self.calls.append(
            {
                "source": source,
                "schema": schema,
                "table": table,
                "schema_version": schema_version,
                "first_sequence": first_sequence,
                "last_sequence": last_sequence,
                "record_count": len(records),
            }
        )

        return (
            "s3://bronze/"
            f"{schema}/"
            f"{table}/"
            f"batch-"
            f"{first_sequence}-"
            f"{last_sequence}"
            ".parquet"
        )


@dataclass
class FakeProcessingQueue:

    messages: list[dict]

    def publish(
        self,
        message: dict,
    ) -> None:
        self.messages.append(message)

    def publish_batch(
        self,
        messages: list[dict],
    ) -> None:
        self.messages.extend(messages)


@dataclass
class FakeErrorManifestStorage:

    manifests: list[dict]

    def write(
        self,
        raw_path: str,
        source: str,
        schema: str,
        table: str,
        operation: str,
        sequence_number: str,
        transaction_id: int | None,
        schema_version: int | None,
        error_type: str,
        error_message: str,
    ) -> str:

        self.manifests.append(
            {
                "raw_path": raw_path,
                "source": source,
                "schema": schema,
                "table": table,
                "operation": operation,
                "sequence_number": sequence_number,
                "transaction_id": transaction_id,
                "schema_version": schema_version,
                "error_type": error_type,
                "error_message": error_message,
            }
        )

        return (
            "s3://error-manifest/"
            f"{sequence_number}.json"
        )


def build_config() -> TableConfig:

    return TableConfig(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        schema_version=1,
        columns=(
            ColumnConfig(
                column="id",
                data_type="INT",
                lake_data_type="INTEGER",
                key=True,
                schema_version=1,
                enabled=True,
            ),
            ColumnConfig(
                column="monto",
                data_type="VARCHAR(20)",
                lake_data_type="STRING",
                key=False,
                schema_version=1,
                enabled=True,
            ),
            ColumnConfig(
                column="created_at",
                data_type="TIMESTAMP",
                lake_data_type="TIMESTAMP",
                key=False,
                schema_version=1,
                enabled=True,
            ),
        ),
    )


def build_event(
    sequence_number: str = (
        "49677758916672205714088051703078498037192249860803264530"
    ),
    monto: str = "5.00",
) -> KinesisEvent:

    return KinesisEvent(
        sequence_number=sequence_number,
        partition_key=(
            "app_bim_prod_1.interop_trx"
        ),
        schema="app_bim_prod_1",
        table="interop_trx",
        operation="insert",
        event_timestamp=(
            "2026-08-26T23:44:16.102187Z"
        ),
        transaction_id=2832045600421327,
        data={
            "id": 3974,
            "monto": monto,
            "created_at": (
                "2026-04-28T23:08:59Z"
            ),
        },
    )


def build_processor(
    config: TableConfig,
):

    repository = (
        FakeConfigurationRepository(
            config=config,
        )
    )

    raw_storage = FakeRawStorage(
        paths={},
    )

    bronze_storage = FakeBronzeStorage(
        records=[],
        calls=[],
    )

    processing_queue = FakeProcessingQueue(
        messages=[],
    )

    error_manifest_storage = (
        FakeErrorManifestStorage(
            manifests=[],
        )
    )

    processor = ProcessKinesisEvent(
        configuration_repository=repository,
        raw_storage=raw_storage,
        bronze_storage=bronze_storage,
        error_manifest_storage=(
            error_manifest_storage
        ),
        processing_queue=processing_queue,
        config_cache=TableConfigCache(),
        source="mysql",
    )

    return (
        processor,
        repository,
        raw_storage,
        bronze_storage,
        processing_queue,
        error_manifest_storage,
    )


def test_process_interop_trx_success() -> None:

    (
        processor,
        repository,
        raw_storage,
        bronze_storage,
        processing_queue,
        error_manifest_storage,
    ) = build_processor(
        build_config()
    )

    event = build_event()

    result = processor.execute(
        [event]
    )

    assert (
        result.status
        == ProcessingStatus.SUCCESS
    )

    assert result.raw_path is not None
    assert result.bronze_path is not None

    assert (
        result.error_manifest_path
        is None
    )

    assert (
        len(raw_storage.paths)
        == 1
    )

    assert (
        len(bronze_storage.records)
        == 1
    )

    assert (
        len(bronze_storage.records[0])
        == 1
    )

    # Un mensaje SQS por cada Bronze.
    assert (
        len(processing_queue.messages)
        == 1
    )

    message = (
        processing_queue.messages[0]
    )

    assert (
        message["bronze_path"]
        == result.bronze_path
    )

    assert (
        message["source"]
        == "mysql"
    )

    assert (
        message["schema"]
        == "app_bim_prod_1"
    )

    assert (
        message["table"]
        == "interop_trx"
    )

    assert (
        message["schema_version"]
        == 1
    )

    assert (
        message["operation"]
        == "insert"
    )

    assert (
        message["bucket"]
        == "bronze"
    )

    assert (
        message["key"]
        == (
            "app_bim_prod_1/"
            "interop_trx/"
            "batch-"
            f"{event.sequence_number}-"
            f"{event.sequence_number}"
            ".parquet"
        )
    )

    assert (
        message["created_at"]
        is not None
    )

    assert (
        len(error_manifest_storage.manifests)
        == 0
    )

    processed = (
        bronze_storage.records[0][0]
    )

    assert processed.source == "mysql"

    assert (
        processed.schema
        == "app_bim_prod_1"
    )

    assert (
        processed.table
        == "interop_trx"
    )

    assert (
        processed.operation
        == "insert"
    )

    assert (
        processed.schema_version
        == 1
    )

    assert (
        processed.data["id"]
        == 3974
    )

    assert (
        processed.data["monto"]
        == "5.00"
    )

    assert (
        processed.data["created_at"].year
        == 2026
    )

    assert repository.calls == 1


def test_batch_processes_multiple_records_as_one_bronze() -> None:

    (
        processor,
        repository,
        raw_storage,
        bronze_storage,
        processing_queue,
        error_manifest_storage,
    ) = build_processor(
        build_config()
    )

    event_1 = build_event(
        sequence_number="100",
    )

    event_2 = build_event(
        sequence_number="200",
    )

    event_3 = build_event(
        sequence_number="300",
    )

    result = processor.execute(
        [
            event_1,
            event_2,
            event_3,
        ]
    )

    assert (
        result.status
        == ProcessingStatus.SUCCESS
    )

    # Un solo RAW para el grupo.
    assert (
        len(raw_storage.paths)
        == 1
    )

    # Un solo Parquet Bronze.
    assert (
        len(bronze_storage.records)
        == 1
    )

    # El Parquet contiene los 3 registros.
    assert (
        len(bronze_storage.records[0])
        == 3
    )

    # Un solo mensaje SQS.
    assert (
        len(processing_queue.messages)
        == 1
    )

    message = (
        processing_queue.messages[0]
    )

    assert (
        message["bronze_path"]
        == (
            "s3://bronze/"
            "app_bim_prod_1/"
            "interop_trx/"
            "batch-100-300.parquet"
        )
    )

    assert (
        message["source"]
        == "mysql"
    )

    assert (
        message["schema"]
        == "app_bim_prod_1"
    )

    assert (
        message["table"]
        == "interop_trx"
    )

    assert (
        message["schema_version"]
        == 1
    )

    assert (
        message["operation"]
        == "insert"
    )

    bronze_call = (
        bronze_storage.calls[0]
    )

    assert (
        bronze_call["record_count"]
        == 3
    )

    assert (
        bronze_call["first_sequence"]
        == "100"
    )

    assert (
        bronze_call["last_sequence"]
        == "300"
    )

    assert repository.calls == 1

    assert (
        len(error_manifest_storage.manifests)
        == 0
    )


def test_configuration_is_cached() -> None:

    (
        processor,
        repository,
        _raw_storage,
        _bronze_storage,
        _processing_queue,
        _error_manifest_storage,
    ) = build_processor(
        build_config()
    )

    event = build_event()

    processor.execute(
        [event]
    )

    processor.execute(
        [event]
    )

    assert repository.calls == 1


def test_business_error_creates_error_manifest() -> None:

    config = TableConfig(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        schema_version=1,
        columns=(
            ColumnConfig(
                column="id",
                data_type="INT",
                lake_data_type="INTEGER",
                key=True,
                schema_version=1,
                enabled=True,
            ),
            ColumnConfig(
                column="monto",
                data_type="VARCHAR(20)",
                lake_data_type="DECIMAL",
                key=False,
                schema_version=1,
                enabled=True,
            ),
        ),
    )

    event = build_event(
        monto="NO_ES_NUMERO"
    )

    (
        processor,
        _repository,
        raw_storage,
        bronze_storage,
        processing_queue,
        error_manifest_storage,
    ) = build_processor(config)

    result = processor.execute(
        [event]
    )

    assert (
        result.status
        == ProcessingStatus.BUSINESS_ERROR
    )

    assert result.raw_path is not None

    assert result.bronze_path is None

    assert (
        result.error_manifest_path
        is not None
    )

    assert (
        len(raw_storage.paths)
        == 1
    )

    assert (
        len(bronze_storage.records)
        == 0
    )

    # Un error de negocio no debe llegar a SQS.
    assert (
        len(processing_queue.messages)
        == 0
    )

    assert (
        len(error_manifest_storage.manifests)
        == 1
    )

    error = (
        error_manifest_storage.manifests[0]
    )

    assert error["source"] == "mysql"

    assert (
        error["schema"]
        == "app_bim_prod_1"
    )

    assert (
        error["table"]
        == "interop_trx"
    )

    assert (
        error["sequence_number"]
        == event.sequence_number
    )

    assert (
        error["transaction_id"]
        == event.transaction_id
    )

    assert (
        error["error_type"]
        == "DataCastingError"
    )
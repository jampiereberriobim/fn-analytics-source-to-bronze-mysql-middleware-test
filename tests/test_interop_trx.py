from __future__ import annotations

import base64
import json

from src.adapters.kinesis.event_parser import DmsKinesisEventParser
from src.application.transform_record import transform_record
from src.domain.models import ColumnConfig, TableConfig


def build_kinesis_record() -> dict:
    payload = {
        "data": {
            "id": 3974,
            "origin_msisdn": "51999999999",
            "monto": "5.00",
            "process_type": "ENVIO_DINERO_QR",
            "tipo_trx": "CASHOUT",
            "session": "999f98f16bb94c1883e031d4413202b4",
            "external_transaction_datetime": "2026-04-28T18:09:04Z",
            "id_transaction_external": "772125178973234",
            "id_transaction_pdp": "0191128372497113065",
            "trx_flow": "NIUBIZ",
            "id_transaction_provider": "3528a61b1eca44408c58a2293e80226b",
            "created_at": "2026-04-28T23:08:59Z",
            "updated_at": "2026-04-28T18:09:03Z",
            "id_transaction_core_pdp": "9852604281808589850560",
        },
        "metadata": {
            "timestamp": "2026-08-26T23:44:16.102187Z",
            "record-type": "data",
            "operation": "insert",
            "partition-key-type": "schema-table",
            "schema-name": "app_bim_prod_1",
            "table-name": "interop_trx",
            "transaction-id": 2832045600421327,
        },
    }

    encoded_data = base64.b64encode(
        json.dumps(payload).encode("utf-8")
    ).decode("utf-8")

    return {
        "eventSource": "aws:kinesis",
        "eventSourceARN": (
            "arn:aws:kinesis:us-east-1:"
            "992382450203:stream/"
            "pdp-analytics-kinesis-mysql-middleware"
        ),
        "kinesis": {
            "sequenceNumber": (
                "49677758916672205714088051703078498037192249860803264530"
            ),
            "partitionKey": "app_bim_prod_1.interop_trx",
            "data": encoded_data,
        },
    }


def build_interop_trx_config() -> TableConfig:
    columns = (
        ColumnConfig(
            column="id",
            data_type="INT",
            lake_data_type="INTEGER",
            key=True,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="destination_msisdn",
            data_type="VARCHAR(30)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="origin_msisdn",
            data_type="VARCHAR(30)",
            lake_data_type="STRING",
            key=False,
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
            column="process_type",
            data_type="VARCHAR(50)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="tipo_trx",
            data_type="VARCHAR(50)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="comentario",
            data_type="VARCHAR(100)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="session",
            data_type="VARCHAR(100)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="external_transaction_datetime",
            data_type="DATETIME",
            lake_data_type="TIMESTAMP",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="id_transaction_external_wallet",
            data_type="VARCHAR(50)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="id_transaction_external",
            data_type="VARCHAR(80)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="id_transaction_pdp",
            data_type="VARCHAR(80)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="id_reversal",
            data_type="VARCHAR(80)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="trx_flow",
            data_type="VARCHAR(50)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="id_transaction_provider",
            data_type="VARCHAR(100)",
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
        ColumnConfig(
            column="updated_at",
            data_type="DATETIME",
            lake_data_type="TIMESTAMP",
            key=False,
            schema_version=1,
            enabled=True,
        ),
        ColumnConfig(
            column="id_transaction_core_pdp",
            data_type="VARCHAR(50)",
            lake_data_type="STRING",
            key=False,
            schema_version=1,
            enabled=True,
        ),
    )

    return TableConfig(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        schema_version=1,
        columns=columns,
    )


def test_parse_interop_trx_kinesis_event() -> None:
    parser = DmsKinesisEventParser()

    record = build_kinesis_record()

    event = parser.parse(record)

    assert event.schema == "app_bim_prod_1"
    assert event.table == "interop_trx"
    assert event.operation == "insert"

    assert (
        event.partition_key
        == "app_bim_prod_1.interop_trx"
    )

    assert (
        event.sequence_number
        == "49677758916672205714088051703078498037192249860803264530"
    )

    assert (
        event.transaction_id
        == 2832045600421327
    )

    assert event.data["id"] == 3974
    assert event.data["monto"] == "5.00"


def test_transform_interop_trx() -> None:
    parser = DmsKinesisEventParser()

    event = parser.parse(
        build_kinesis_record()
    )

    config = build_interop_trx_config()

    processed = transform_record(
        event=event,
        config=config,
    )

    assert processed.source == "mysql"
    assert processed.schema == "app_bim_prod_1"
    assert processed.table == "interop_trx"
    assert processed.operation == "insert"
    assert processed.schema_version == 1

    assert processed.data["id"] == 3974

    assert (
        processed.data["origin_msisdn"]
        == "51999999999"
    )

    assert (
        processed.data["monto"]
        == "5.00"
    )

    assert (
        processed.data["external_transaction_datetime"].year
        == 2026
    )

    assert (
        processed.data["external_transaction_datetime"].month
        == 4
    )

    assert (
        processed.data["external_transaction_datetime"].day
        == 28
    )


def test_interop_trx_primary_key_is_validated() -> None:
    parser = DmsKinesisEventParser()

    event = parser.parse(
        build_kinesis_record()
    )

    config = build_interop_trx_config()

    assert any(
        column.key and column.column == "id"
        for column in config.columns
    )

    processed = transform_record(
        event=event,
        config=config,
    )

    assert processed.data["id"] == 3974
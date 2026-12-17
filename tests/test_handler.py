from __future__ import annotations

import base64
import json

from src.handler import lambda_handler


def build_payload() -> dict:
    return {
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


def build_kinesis_record() -> dict:
    payload = build_payload()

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


def test_lambda_handler_valid_event() -> None:

    event = {
        "Records": [
            build_kinesis_record()
        ]
    }

    result = lambda_handler(
        event,
        None,
    )

    assert result == {
        "batchItemFailures": []
    }
from __future__ import annotations

import io
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.domain.models import ProcessedRecord
from src.infrastructure.logger import logger
from src.ports.bronze_storage import BronzeStorage


class S3BronzeStorage(BronzeStorage):

    def __init__(
        self,
        bucket: str,
        s3_client: Any,
    ) -> None:

        self._bucket = bucket
        self._s3 = s3_client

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

        if not records:
            raise ValueError(
                "Cannot write an empty Bronze batch"
            )

        now = datetime.now(timezone.utc)

        # ----------------------------------------------
        # Identificador determinístico del batch
        # ----------------------------------------------

        batch_identifier = (
            f"{first_sequence}-"
            f"{last_sequence}"
        )

        key = (
            f"source={source}/"
            f"schema={schema}/"
            f"table={table}/"
            f"year={now.year:04d}/"
            f"month={now.month:02d}/"
            f"day={now.day:02d}/"
            f"batch-{batch_identifier}.parquet"
        )

        # ----------------------------------------------
        # Construcción de registros
        # ----------------------------------------------

        rows = []

        for record in records:

            row = dict(record.data)

            row["_operation"] = (
                record.operation
            )

            row["_schema_version"] = (
                record.schema_version
            )

            row["_event_timestamp"] = (
                record.event_timestamp
            )

            row["_transaction_id"] = (
                record.transaction_id
            )

            row["_sequence_number"] = (
                record.sequence_number
            )

            rows.append(row)

        logger.info(
            "Creating Bronze Parquet batch: "
            "source=%s schema=%s table=%s "
            "version=%s records=%s "
            "first_sequence=%s last_sequence=%s",
            source,
            schema,
            table,
            schema_version,
            len(rows),
            first_sequence,
            last_sequence,
        )

        # ----------------------------------------------
        # Crear Parquet
        # ----------------------------------------------

        table_data = pa.Table.from_pylist(
            rows
        )

        buffer = io.BytesIO()

        pq.write_table(
            table_data,
            buffer,
            compression="snappy",
        )

        buffer.seek(0)

        # ----------------------------------------------
        # S3
        # ----------------------------------------------

        self._s3.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )

        bronze_path = (
            f"s3://{self._bucket}/{key}"
        )

        logger.info(
            "Bronze batch written: "
            "path=%s records=%s",
            bronze_path,
            len(records),
        )

        return bronze_path
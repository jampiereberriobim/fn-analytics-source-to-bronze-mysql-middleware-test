from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

from src.infrastructure.logger import logger
from src.ports.error_manifest_storage import ErrorManifestStorage


class S3ErrorManifestStorage(ErrorManifestStorage):

    def __init__(
        self,
        bucket: str,
        s3_client: Any,
    ) -> None:
        self._bucket = bucket
        self._s3 = s3_client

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

        logger.error(
            "Creating error manifest: "
            "source=%s schema=%s table=%s "
            "operation=%s sequence_number=%s "
            "transaction_id=%s error_type=%s",
            source,
            schema,
            table,
            operation,
            sequence_number,
            transaction_id,
            error_type,
        )

        parsed = urlparse(raw_path)

        now = datetime.now(timezone.utc)

        payload = {
            "status": "ERROR",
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
            "created_at": now.isoformat(),
        }

        manifest_key = (
            f"pending/"
            f"source={source}/"
            f"schema={schema}/"
            f"table={table}/"
            f"year={now.year:04d}/"
            f"month={now.month:02d}/"
            f"day={now.day:02d}/"
            f"{sequence_number}.json"
        )

        self._s3.put_object(
            Bucket=self._bucket,
            Key=manifest_key,
            Body=json.dumps(
                payload,
                ensure_ascii=False,
            ).encode("utf-8"),
            ContentType="application/json",
        )

        manifest_path = (
            f"s3://{self._bucket}/{manifest_key}"
        )

        logger.error(
            "Error manifest written: path=%s",
            manifest_path,
        )

        return manifest_path
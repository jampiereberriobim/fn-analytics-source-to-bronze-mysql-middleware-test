from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

from src.infrastructure.logger import logger
from src.ports.manifest_storage import ManifestStorage


class S3ManifestStorage(ManifestStorage):

    def __init__(
        self,
        bucket: str,
        s3_client: Any,
    ) -> None:
        self._bucket = bucket
        self._s3 = s3_client

    def write(
        self,
        bronze_path: str,
        source: str,
        schema: str,
        table: str,
        schema_version: int,
        operation: str,
    ) -> str:

        logger.info(
            "Writing success manifest: "
            "source=%s schema=%s table=%s "
            "version=%s operation=%s bronze_path=%s",
            source,
            schema,
            table,
            schema_version,
            operation,
            bronze_path,
        )

        parsed = urlparse(bronze_path)

        key = parsed.path.lstrip("/")

        payload = {
            "bronze_path": bronze_path,
            "bucket": parsed.netloc,
            "key": key,
            "created_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "source": source,
            "schema": schema,
            "table": table,
            "version": schema_version,
            "operation": operation,
        }

        manifest_key = (
            f"pending/"
            f"source={source}/"
            f"schema={schema}/"
            f"table={table}/"
            f"{key.replace('/', '_')}.json"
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

        logger.info(
            "Success manifest written: path=%s",
            manifest_path,
        )

        return manifest_path
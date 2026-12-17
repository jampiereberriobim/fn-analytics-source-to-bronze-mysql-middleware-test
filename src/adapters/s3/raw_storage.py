from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from src.domain.models import KinesisEvent
from src.infrastructure.logger import logger
from src.ports.raw_storage import RawStorage


class S3RawStorage(RawStorage):

    def __init__(
        self,
        bucket: str,
        s3_client: Any,
    ) -> None:
        self._bucket = bucket
        self._s3 = s3_client

    def write_batch(
        self,
        events: list[KinesisEvent],
    ) -> dict[tuple[str, str], str]:

        if not events:
            raise ValueError(
                "Cannot write an empty RAW batch"
            )

        now = datetime.now(timezone.utc)

        # --------------------------------------------------
        # Agrupar por schema + table
        # --------------------------------------------------

        groups: dict[
            tuple[str, str],
            list[KinesisEvent],
        ] = defaultdict(list)

        for event in events:

            groups[
                (
                    event.schema,
                    event.table,
                )
            ].append(event)

        logger.info(
            "Writing RAW batch: records=%s groups=%s",
            len(events),
            len(groups),
        )

        raw_paths: dict[
            tuple[str, str],
            str,
        ] = {}

        # --------------------------------------------------
        # Escribir un RAW por grupo
        # --------------------------------------------------

        for (
            schema,
            table,
        ), group_events in groups.items():

            first_sequence = (
                group_events[0].sequence_number
            )

            last_sequence = (
                group_events[-1].sequence_number
            )

            key = (
                f"source=mysql/"
                f"schema={schema}/"
                f"table={table}/"
                f"year={now.year:04d}/"
                f"month={now.month:02d}/"
                f"day={now.day:02d}/"
                f"batch="
                f"{first_sequence}-"
                f"{last_sequence}.json"
            )

            payload = [
                {
                    "data": event.data,
                    "metadata": {
                        "schema-name": event.schema,
                        "table-name": event.table,
                        "operation": event.operation,
                        "timestamp": (
                            event.event_timestamp
                        ),
                        "transaction-id": (
                            event.transaction_id
                        ),
                    },
                    "kinesis": {
                        "sequence-number": (
                            event.sequence_number
                        ),
                        "partition-key": (
                            event.partition_key
                        ),
                    },
                }
                for event in group_events
            ]

            body = json.dumps(
                payload,
                ensure_ascii=False,
            ).encode("utf-8")

            logger.info(
                "Writing RAW object: "
                "schema=%s table=%s records=%s key=%s",
                schema,
                table,
                len(group_events),
                key,
            )

            self._s3.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=body,
                ContentType="application/json",
            )

            raw_path = (
                f"s3://{self._bucket}/{key}"
            )

            raw_paths[
                (schema, table)
            ] = raw_path

            logger.info(
                "RAW batch written: "
                "schema=%s table=%s records=%s path=%s",
                schema,
                table,
                len(group_events),
                raw_path,
            )

        return raw_paths
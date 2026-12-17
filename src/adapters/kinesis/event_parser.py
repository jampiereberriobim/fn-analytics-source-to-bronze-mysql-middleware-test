from __future__ import annotations

import base64
import json
from typing import Any

from src.domain.exceptions import NonDataEvent
from src.domain.models import KinesisEvent
from src.infrastructure.logger import logger
from src.ports.event_parser import EventParser


class DmsKinesisEventParser(EventParser):

    def parse(
        self,
        record: dict[str, Any],
    ) -> KinesisEvent:

        kinesis = record["kinesis"]

        sequence_number = str(
            kinesis["sequenceNumber"]
        )

        raw_data = base64.b64decode(
            kinesis["data"]
        ).decode("utf-8")

        payload = json.loads(
            raw_data
        )

        metadata = payload.get(
            "metadata",
            {},
        )

        record_type = str(
            metadata.get(
                "record-type",
                "",
            )
        ).lower()

        if record_type == "control":

            logger.info(
                "Skipping DMS control event: "
                "sequence_number=%s "
                "operation=%s "
                "table=%s",
                sequence_number,
                metadata.get(
                    "operation"
                ),
                metadata.get(
                    "table-name"
                ),
            )

            raise NonDataEvent()

        data = payload["data"]

        event = KinesisEvent(
            sequence_number=sequence_number,
            partition_key=str(
                kinesis["partitionKey"]
            ),
            data=data,
            schema=str(
                metadata["schema-name"]
            ),
            table=str(
                metadata["table-name"]
            ),
            operation=str(
                metadata["operation"]
            ).lower(),
            event_timestamp=str(
                metadata["timestamp"]
            ),
            transaction_id=(
                int(
                    metadata["transaction-id"]
                )
                if metadata.get(
                    "transaction-id"
                ) is not None
                else None
            ),
        )

        logger.info(
            "Kinesis event parsed: "
            "schema=%s table=%s operation=%s "
            "sequence_number=%s transaction_id=%s",
            event.schema,
            event.table,
            event.operation,
            event.sequence_number,
            event.transaction_id,
        )

        return event
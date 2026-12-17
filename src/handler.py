from __future__ import annotations

from typing import Any

from src.adapters.kinesis.event_parser import (
    DmsKinesisEventParser,
)
from src.domain.exceptions import NonDataEvent
from src.infrastructure.container import (
    build_processor,
)
from src.infrastructure.logger import logger


_parser = DmsKinesisEventParser()
_processor = build_processor()


def lambda_handler(
    event: dict[str, Any],
    context: object,
) -> dict[str, list[dict[str, str]]]:

    del context

    records = event.get(
        "Records",
        [],
    )

    logger.info(
        "Kinesis batch received: records=%s",
        len(records),
    )

    if not records:
        return {
            "batchItemFailures": []
        }

    kinesis_events = []

    for record in records:

        sequence_number = (
            _get_sequence_number(record)
        )

        try:

            kinesis_event = _parser.parse(
                record
            )

            kinesis_events.append(
                kinesis_event
            )

        except NonDataEvent:

            logger.info(
                "Kinesis control event ignored: "
                "sequence=%s",
                sequence_number,
            )

            continue

        except Exception as exc:

            logger.exception(
                "Error parsing Kinesis record: "
                "sequence=%s error=%s",
                sequence_number,
                exc,
            )

            # El processor aún no se ejecutó: ningún registro del batch
            # se ha persistido. Reintentar desde el primer registro evita pérdidas.
            batch_item_failures = [
                {
                    "itemIdentifier": _get_sequence_number(records[0])
                }
            ]

            return {
                "batchItemFailures": (
                    batch_item_failures
                )
            }

    logger.info(
        "Kinesis batch parsed successfully: "
        "records=%s",
        len(kinesis_events),
    )

    if not kinesis_events:

        logger.info(
            "Kinesis batch contains no data events. "
            "Nothing to process.",
        )

        return {
            "batchItemFailures": []
        }

    try:

        result = _processor.execute(
            kinesis_events
        )

        logger.info(
            "Kinesis batch processed: "
            "records=%s status=%s",
            len(kinesis_events),
            result.status,
        )

        return {
            "batchItemFailures": []
        }

    except Exception as exc:

        logger.exception(
            "Technical error processing Kinesis "
            "batch: records=%s error=%s",
            len(kinesis_events),
            exc,
        )

        return {
            "batchItemFailures": [
                {
                    "itemIdentifier": (
                        _get_sequence_number(
                            record
                        )
                    )
                }
                for record in records
            ]
        }


def _get_sequence_number(
    record: dict[str, Any],
) -> str:

    kinesis = record.get(
        "kinesis",
        {},
    )

    return str(
        kinesis.get(
            "sequenceNumber",
            "unknown",
        )
    )
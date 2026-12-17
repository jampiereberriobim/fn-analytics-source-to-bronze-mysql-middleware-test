from __future__ import annotations

import json
from typing import Any

from src.infrastructure.logger import logger
from src.ports.processing_queue import ProcessingQueue


class SQSProcessingQueue(ProcessingQueue):

    def __init__(
        self,
        queue_url: str,
        sqs_client: Any,
    ) -> None:
        self._queue_url = queue_url
        self._sqs = sqs_client

    @staticmethod
    def _entry(message: dict[str, Any], entry_id: str) -> dict[str, str]:
        return {
            "Id": entry_id,
            "MessageBody": json.dumps(message, ensure_ascii=False),
            "MessageGroupId": (
                f"{message['source']}#{message['schema']}#{message['table']}"
            ),
            "MessageDeduplicationId": str(message["batch_id"]),
        }

    def publish(
        self,
        message: dict[str, Any],
    ) -> None:
        self.publish_batch([message])

    def publish_batch(
        self,
        messages: list[dict[str, Any]],
    ) -> None:
        if not messages:
            return

        for offset in range(0, len(messages), 10):
            chunk = messages[offset:offset + 10]
            entries = [
                self._entry(message, str(index))
                for index, message in enumerate(chunk)
            ]

            logger.info(
                "Publishing SQS FIFO batch: queue=%s messages=%s",
                self._queue_url,
                len(entries),
            )

            response = self._sqs.send_message_batch(
                QueueUrl=self._queue_url,
                Entries=entries,
            )

            failed = response.get("Failed", [])
            if failed:
                raise RuntimeError(
                    "SQS batch publish partially failed: "
                    + json.dumps(failed, ensure_ascii=False)
                )

            logger.info(
                "SQS FIFO batch published: queue=%s successful=%s",
                self._queue_url,
                len(response.get("Successful", [])),
            )

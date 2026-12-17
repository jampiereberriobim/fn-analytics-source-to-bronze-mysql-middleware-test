from __future__ import annotations

from email import message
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

    def publish(
        self,
        message: dict[str, Any],
    ) -> None:

        logger.info(
            "Publishing Bronze message to SQS: "
            "queue=%s source=%s schema=%s table=%s "
            "schema_version=%s bronze_path=%s "
            "first_sequence_number=%s last_sequence_number=%s batch_id=%s",
            self._queue_url,
            message.get("source"),
            message.get("schema"),
            message.get("table"),
            message.get("schema_version"),
            message.get("bronze_path"),
            message.get("first_sequence_number"),
            message.get("last_sequence_number"),
            message.get("batch_id"),
        )

        response = self._sqs.send_message(
            QueueUrl=self._queue_url,
            MessageBody=json.dumps(message,ensure_ascii=False),
            MessageGroupId=f"{message['source']}#{message['schema']}#{message['table']}",
            MessageDeduplicationId=message["batch_id"],
        )

        logger.info(
            "Bronze message published to SQS: "
            "message_id=%s bronze_path=%s",
            response.get("MessageId"),
            message.get("bronze_path"),
        )
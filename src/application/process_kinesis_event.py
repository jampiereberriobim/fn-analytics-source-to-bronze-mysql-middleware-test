from __future__ import annotations

from datetime import datetime, timezone
from urllib.parse import urlparse

from src.application.processing_result import (
    ProcessingResult,
    ProcessingStatus,
)
from src.application.transform_record import transform_record
from src.domain.exceptions import (
    DataCastingError,
    SchemaConfigurationError,
)
from src.domain.models import KinesisEvent
from src.infrastructure.cache import TableConfigCache
from src.infrastructure.logger import logger
from src.ports.bronze_storage import BronzeStorage
from src.ports.configuration_repository import ConfigurationRepository
from src.ports.error_manifest_storage import ErrorManifestStorage
from src.ports.processing_queue import ProcessingQueue
from src.ports.raw_storage import RawStorage


class ProcessKinesisEvent:

    def __init__(
        self,
        configuration_repository: ConfigurationRepository,
        raw_storage: RawStorage,
        bronze_storage: BronzeStorage,
        error_manifest_storage: ErrorManifestStorage,
        processing_queue: ProcessingQueue,
        config_cache: TableConfigCache,
        source: str,
    ) -> None:

        self._configuration_repository = (
            configuration_repository
        )

        self._raw_storage = raw_storage
        self._bronze_storage = bronze_storage
        self._error_manifest_storage = (
            error_manifest_storage
        )
        self._processing_queue = processing_queue
        self._config_cache = config_cache
        self._source = source

    def execute(
        self,
        events: list[KinesisEvent],
    ) -> ProcessingResult:

        logger.info(
            "Starting batch processing: records=%s",
            len(events),
        )

        if not events:
            raise ValueError(
                "Cannot process an empty Kinesis batch"
            )

        # ----------------------------------------------
        # 1. RAW
        # ----------------------------------------------

        logger.info(
            "Writing RAW batch: records=%s",
            len(events),
        )

        raw_paths = self._raw_storage.write_batch(
            events
        )

        logger.info(
            "RAW batch written: groups=%s",
            len(raw_paths),
        )

        processed_records = []
        batch_configs = {}
        failed_sequences: list[str] = []
        error_manifest_paths: list[str] = []

        # ----------------------------------------------
        # 2. Configuración + transformación
        # ----------------------------------------------

        for event in events:

            try:

                logger.info(
                    "Processing record in batch: "
                    "schema=%s table=%s operation=%s "
                    "sequence_number=%s",
                    event.schema,
                    event.table,
                    event.operation,
                    event.sequence_number,
                )

                config_key = (event.schema, event.table)
                config = batch_configs.get(config_key)
                if config is None:
                    config = self._get_config(
                        schema=event.schema,
                        table=event.table,
                    )
                    batch_configs[config_key] = config

                processed_record = transform_record(
                    event=event,
                    config=config,
                )

                processed_records.append(
                    (
                        event,
                        processed_record,
                        config,
                    )
                )

            except (
                DataCastingError,
                SchemaConfigurationError,
            ) as exc:

                logger.error(
                    "Business error processing record: "
                    "schema=%s table=%s "
                    "sequence_number=%s "
                    "error_type=%s error=%s",
                    event.schema,
                    event.table,
                    event.sequence_number,
                    type(exc).__name__,
                    str(exc),
                )

                raw_path = raw_paths.get(
                    (
                        event.schema,
                        event.table,
                    )
                )

                if raw_path is None:

                    logger.error(
                        "RAW path not found for "
                        "business error: "
                        "schema=%s table=%s "
                        "sequence_number=%s",
                        event.schema,
                        event.table,
                        event.sequence_number,
                    )

                    raise

                error_manifest_path = (
                    self._error_manifest_storage.write(
                        raw_path=raw_path,
                        source=self._source,
                        schema=event.schema,
                        table=event.table,
                        operation=event.operation,
                        sequence_number=event.sequence_number,
                        transaction_id=event.transaction_id,
                        schema_version=None,
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                    )
                )

                error_manifest_paths.append(
                    error_manifest_path
                )

                failed_sequences.append(
                    event.sequence_number
                )

        # ----------------------------------------------
        # 3. Agrupar para Bronze
        # ----------------------------------------------

        groups = {}

        for (
            event,
            processed_record,
            config,
        ) in processed_records:

            group_key = (
                config.source,
                config.schema,
                config.table,
                config.schema_version,
            )

            groups.setdefault(
                group_key,
                [],
            ).append(
                (
                    event,
                    processed_record,
                    config,
                )
            )

        logger.info(
            "Batch records grouped: groups=%s "
            "processed=%s failed=%s",
            len(groups),
            len(processed_records),
            len(failed_sequences),
        )

        bronze_paths: list[str] = []
        queue_messages: list[dict] = []

        # ----------------------------------------------
        # 4. Bronze por grupo
        # ----------------------------------------------

        for group in groups.values():

            config = group[0][2]

            bronze_records = [
                item[1]
                for item in group
            ]

            first_sequence = (
                group[0][0].sequence_number
            )

            last_sequence = (
                group[-1][0].sequence_number
            )

            logger.info(
                "Writing Bronze batch: "
                "schema=%s table=%s version=%s "
                "records=%s first_sequence=%s "
                "last_sequence=%s",
                config.schema,
                config.table,
                config.schema_version,
                len(bronze_records),
                first_sequence,
                last_sequence,
            )

            bronze_path = (
                self._bronze_storage.write_batch(
                    records=bronze_records,
                    source=config.source,
                    schema=config.schema,
                    table=config.table,
                    schema_version=config.schema_version,
                    first_sequence=first_sequence,
                    last_sequence=last_sequence,
                )
            )

            bronze_paths.append(
                bronze_path
            )

            logger.info(
                "Bronze batch written: "
                "path=%s records=%s",
                bronze_path,
                len(bronze_records),
            )

            # ------------------------------------------
            # 5. Construir mensaje SQS
            # ------------------------------------------

            operations = {
                item[0].operation
                for item in group
            }

            operation = (
                next(iter(operations))
                if len(operations) == 1
                else "batch"
            )

            parsed = urlparse(bronze_path)

            queue_message = {
                "bronze_path": bronze_path,
                "bucket": parsed.netloc,
                "key": parsed.path.lstrip("/"),
                "created_at": datetime.now(
                    timezone.utc
                ).isoformat(),
                "source": config.source,
                "schema": config.schema,
                "table": config.table,
                "schema_version": config.schema_version,
                "operation": operation,
                "first_sequence_number": first_sequence,
                "last_sequence_number": last_sequence,
                "batch_id": f"{first_sequence}-{last_sequence}"
            }

            logger.info(
                "Publishing Bronze batch to SQS: "
                "schema=%s table=%s version=%s "
                "records=%s bronze_path=%s",
                config.schema,
                config.table,
                config.schema_version,
                len(bronze_records),
                bronze_path,
            )

            queue_messages.append(queue_message)

        # SQS FIFO admite hasta 10 mensajes por llamada.
        if queue_messages:
            self._processing_queue.publish_batch(queue_messages)

        # ----------------------------------------------
        # 6. Resultado
        # ----------------------------------------------

        if failed_sequences:

            logger.warning(
                "Batch completed with business errors: "
                "records=%s processed=%s failed=%s",
                len(events),
                len(processed_records),
                len(failed_sequences),
            )

            return ProcessingResult(
                sequence_number=events[-1].sequence_number,
                status=ProcessingStatus.BUSINESS_ERROR,
                raw_path=(
                    next(iter(raw_paths.values()))
                    if raw_paths
                    else None
                ),
                bronze_path=(
                    bronze_paths[0]
                    if bronze_paths
                    else None
                ),
                error_manifest_path=(
                    error_manifest_paths[-1]
                    if error_manifest_paths
                    else None
                ),
                failed_sequences=tuple(
                    failed_sequences
                ),
            )

        logger.info(
            "Batch processing completed successfully: "
            "records=%s",
            len(events),
        )

        return ProcessingResult(
            sequence_number=events[-1].sequence_number,
            status=ProcessingStatus.SUCCESS,
            raw_path=(
                next(iter(raw_paths.values()))
                if raw_paths
                else None
            ),
            bronze_path=(
                bronze_paths[0]
                if bronze_paths
                else None
            ),
            failed_sequences=(),
        )

    def _get_config(
        self,
        schema: str,
        table: str,
    ):

        cached_config = self._config_cache.get(
            self._source,
            schema,
            table,
        )

        if cached_config is not None:

            logger.info(
                "Configuration cache HIT: "
                "schema=%s table=%s version=%s",
                schema,
                table,
                cached_config.schema_version,
            )

            return cached_config

        logger.info(
            "Configuration cache MISS: "
            "schema=%s table=%s",
            schema,
            table,
        )

        config = (
            self._configuration_repository
            .get_table_config(
                source=self._source,
                schema=schema,
                table=table,
            )
        )

        self._config_cache.put(config)

        logger.info(
            "Configuration cached: "
            "schema=%s table=%s version=%s",
            schema,
            table,
            config.schema_version,
        )

        return config
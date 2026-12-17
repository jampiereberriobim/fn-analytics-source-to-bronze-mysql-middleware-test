from __future__ import annotations

from src.adapters.dynamodb.schema_repository import (
    DynamoDBConfigurationRepository,
)
from src.adapters.s3.bronze_storage import (
    S3BronzeStorage,
)
from src.adapters.s3.error_manifest_storage import (
    S3ErrorManifestStorage,
)
from src.adapters.s3.raw_storage import (
    S3RawStorage,
)
from src.adapters.sqs.processing_queue import (
    SQSProcessingQueue,
)
from src.application.process_kinesis_event import (
    ProcessKinesisEvent,
)
from src.infrastructure.boto3_clients import (
    get_dynamodb_resource,
    get_s3_client,
    get_sqs_client,
)
from src.infrastructure.cache import TableConfigCache
from src.infrastructure.settings import (
    BRONZE_BUCKET,
    CONFIG_CACHE_TTL_SECONDS,
    ERROR_BUCKET,
    PROCESSING_QUEUE_URL,
    RAW_BUCKET,
    SCHEMA_CONFIG_TABLE,
    SOURCE,
    TABLE_CONFIG_TABLE,
)


_config_cache = TableConfigCache(
    ttl_seconds=CONFIG_CACHE_TTL_SECONDS,
)


def build_processor() -> ProcessKinesisEvent:

    s3_client = get_s3_client()
    sqs_client = get_sqs_client()
    dynamodb = get_dynamodb_resource()

    configuration_repository = (
        DynamoDBConfigurationRepository(
            table_config_table=TABLE_CONFIG_TABLE,
            schema_config_table=SCHEMA_CONFIG_TABLE,
            dynamodb_resource=dynamodb,
        )
    )

    raw_storage = S3RawStorage(
        bucket=RAW_BUCKET,
        s3_client=s3_client,
    )

    bronze_storage = S3BronzeStorage(
        bucket=BRONZE_BUCKET,
        s3_client=s3_client,
    )

    error_manifest_storage = (
        S3ErrorManifestStorage(
            bucket=ERROR_BUCKET,
            s3_client=s3_client,
        )
    )

    processing_queue = SQSProcessingQueue(
        queue_url=PROCESSING_QUEUE_URL,
        sqs_client=sqs_client,
    )

    return ProcessKinesisEvent(
        configuration_repository=(
            configuration_repository
        ),
        raw_storage=raw_storage,
        bronze_storage=bronze_storage,
        error_manifest_storage=(
            error_manifest_storage
        ),
        processing_queue=processing_queue,
        config_cache=_config_cache,
        source=SOURCE,
    )
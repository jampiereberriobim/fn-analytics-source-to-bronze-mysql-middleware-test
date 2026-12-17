from __future__ import annotations

import os


SOURCE = os.environ.get(
    "SOURCE"
)

RAW_BUCKET = os.environ.get(
    "RAW_BUCKET"
)

BRONZE_BUCKET = os.environ.get(
    "BRONZE_BUCKET"
)

ERROR_BUCKET = os.environ.get(
    "ERROR_BUCKET"
)

TABLE_CONFIG_TABLE = os.environ.get(
    "TABLE_CONFIG_TABLE"
)

SCHEMA_CONFIG_TABLE = os.environ.get(
    "SCHEMA_CONFIG_TABLE"
)

CONFIG_CACHE_TTL_SECONDS = int(
    os.environ.get(
        "CONFIG_CACHE_TTL_SECONDS",
        "900"
    )
)

PROCESSING_QUEUE_URL = os.environ[
    "PROCESSING_QUEUE_URL"
]
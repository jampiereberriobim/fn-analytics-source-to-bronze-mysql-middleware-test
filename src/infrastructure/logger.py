from __future__ import annotations

import logging
import sys


logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | "
        "%(levelname)s | "
        "%(filename)s | "
        "%(message)s"
    ),
    stream=sys.stdout,
)

logger = logging.getLogger("nrt-source-to-bronze")
logger.setLevel(logging.INFO)
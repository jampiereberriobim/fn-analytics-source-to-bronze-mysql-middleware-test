from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class ProcessingStatus(str, Enum):
    SUCCESS = "SUCCESS"
    BUSINESS_ERROR = "BUSINESS_ERROR"


@dataclass(frozen=True, slots=True)
class ProcessingResult:
    sequence_number: str
    status: ProcessingStatus
    raw_path: str | None = None
    bronze_path: str | None = None
    manifest_path: str | None = None
    error_manifest_path: str | None = None
    failed_sequences: tuple[str, ...] = ()
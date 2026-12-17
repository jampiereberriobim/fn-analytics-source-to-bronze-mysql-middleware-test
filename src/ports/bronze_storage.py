from __future__ import annotations

from abc import ABC, abstractmethod

from src.domain.models import ProcessedRecord


class BronzeStorage(ABC):

    @abstractmethod
    def write_batch(
        self,
        records: list[ProcessedRecord],
        source: str,
        schema: str,
        table: str,
        schema_version: int,
        first_sequence: str,
        last_sequence: str,
    ) -> str:
        raise NotImplementedError
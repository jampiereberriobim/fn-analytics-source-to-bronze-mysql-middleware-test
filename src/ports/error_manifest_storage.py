from __future__ import annotations

from abc import ABC, abstractmethod


class ErrorManifestStorage(ABC):

    @abstractmethod
    def write(
        self,
        raw_path: str,
        source: str,
        schema: str,
        table: str,
        operation: str,
        sequence_number: str,
        transaction_id: int | None,
        schema_version: int | None,
        error_type: str,
        error_message: str,
    ) -> str:
        raise NotImplementedError
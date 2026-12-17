from __future__ import annotations

from abc import ABC, abstractmethod


class ManifestStorage(ABC):

    @abstractmethod
    def write(
        self,
        bronze_path: str,
        source: str,
        schema: str,
        table: str,
        schema_version: int,
        operation: str,
    ) -> str:
        raise NotImplementedError
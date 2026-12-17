from __future__ import annotations

from abc import ABC, abstractmethod

from src.domain.models import KinesisEvent


class RawStorage(ABC):

    @abstractmethod
    def write_batch(
        self,
        events: list[KinesisEvent],
    ) -> dict[tuple[str, str], str]:
        raise NotImplementedError
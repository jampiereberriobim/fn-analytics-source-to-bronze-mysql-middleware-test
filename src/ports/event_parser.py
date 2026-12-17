from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from src.domain.models import KinesisEvent


class EventParser(ABC):

    @abstractmethod
    def parse(
        self,
        record: dict[str, Any],
    ) -> KinesisEvent:
        raise NotImplementedError
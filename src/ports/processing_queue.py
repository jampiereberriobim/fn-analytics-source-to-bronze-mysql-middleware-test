from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class ProcessingQueue(ABC):

    @abstractmethod
    def publish(
        self,
        message: dict[str, Any],
    ) -> None:
        raise NotImplementedError

    @abstractmethod
    def publish_batch(
        self,
        messages: list[dict[str, Any]],
    ) -> None:
        raise NotImplementedError

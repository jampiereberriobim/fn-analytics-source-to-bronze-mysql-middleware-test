from __future__ import annotations

from src.domain.models import TableConfig
from src.infrastructure.cache import TableConfigCache
from src.ports.configuration_repository import ConfigurationRepository


class ConfigurationService:

    def __init__(
        self,
        repository: ConfigurationRepository,
        cache: TableConfigCache,
    ) -> None:
        self._repository = repository
        self._cache = cache

    def get_table_config(
        self,
        source: str,
        schema: str,
        table: str,
    ) -> TableConfig:

        cached_config = self._cache.get(
            source,
            schema,
            table,
        )

        if cached_config is not None:
            return cached_config

        config = self._repository.get_table_config(
            source,
            schema,
            table,
        )

        self._cache.put(config)

        return config
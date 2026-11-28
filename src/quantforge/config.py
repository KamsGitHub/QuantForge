"""Runtime configuration, read from environment variables (prefix ``QF_``).

All settings have safe local defaults so that unit tests and local-mode Spark run
without any configuration. Secrets are typed as ``SecretStr`` so that they are never
rendered in logs or ``repr`` output.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="QF_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        # `QF_ALPACA_API_KEY_ID=` (empty, as docker-compose passes unset vars) means "unset".
        env_ignore_empty=True,
    )

    environment: Literal["local", "ci", "cluster"] = "local"
    log_level: str = "INFO"
    log_format: Literal["json", "console"] = "console"

    # Root of the lakehouse (landing, bronze, silver, gold). In the Docker cluster this
    # is a volume mounted at the same path on the driver and on every worker.
    data_root: Path = Path("data")

    # Spark
    spark_master: str = "local[*]"
    spark_shuffle_partitions: int = Field(default=8, ge=1)
    spark_driver_memory: str = "1g"
    spark_executor_memory: str | None = None
    spark_event_log_dir: str | None = None
    spark_driver_host: str | None = None

    # Providers
    alpaca_api_key_id: SecretStr | None = None
    alpaca_api_secret_key: SecretStr | None = None
    alpaca_data_url: str = "https://data.alpaca.markets"
    # "iex" is free; "sip" (consolidated tape) requires a paid subscription.
    alpaca_feed: Literal["iex", "sip"] = "iex"
    provider_min_request_interval_s: float = Field(default=0.5, ge=0.0)
    provider_max_retries: int = Field(default=4, ge=0)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()

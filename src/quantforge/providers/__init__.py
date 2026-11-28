"""Market data provider adapters and the factory that builds them from settings."""

from __future__ import annotations

from quantforge.config import Settings
from quantforge.providers.base import MarketDataProvider, ProviderConfigurationError

PROVIDER_NAMES = ("yahoo", "alpaca")


def create_provider(name: str, settings: Settings) -> MarketDataProvider:
    if name == "yahoo":
        from quantforge.providers.yahoo import YahooFinanceProvider  # noqa: PLC0415

        return YahooFinanceProvider()
    if name == "alpaca":
        from quantforge.providers.alpaca import AlpacaProvider  # noqa: PLC0415

        if settings.alpaca_api_key_id is None or settings.alpaca_api_secret_key is None:
            raise ProviderConfigurationError(
                "alpaca requires QF_ALPACA_API_KEY_ID and QF_ALPACA_API_SECRET_KEY"
            )
        return AlpacaProvider.from_credentials(
            settings.alpaca_api_key_id.get_secret_value(),
            settings.alpaca_api_secret_key.get_secret_value(),
            settings.alpaca_data_url,
            settings.alpaca_feed,
        )
    raise ProviderConfigurationError(f"unknown provider {name!r}; choose from {PROVIDER_NAMES}")

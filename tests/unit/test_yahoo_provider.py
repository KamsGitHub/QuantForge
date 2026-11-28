from __future__ import annotations

import json
from datetime import UTC, date, datetime
from typing import Any

import numpy as np
import pandas as pd
import pytest

from quantforge.data_contracts.bars import PriceAdjustment, Timeframe
from quantforge.providers.base import (
    RateLimitedError,
    SymbolNotFoundError,
    TransientProviderError,
)
from quantforge.providers.yahoo import YahooFinanceProvider

FETCHED = datetime(2024, 6, 1, 12, 0, tzinfo=UTC)


def _frame() -> pd.DataFrame:
    """Shape of ``yfinance.Ticker.history(auto_adjust=False, actions=True)`` output."""
    index = pd.DatetimeIndex(["2020-08-28", "2020-08-31", "2020-09-01"], name="Date").tz_localize(
        "America/New_York"
    )
    return pd.DataFrame(
        {
            "Open": [126.01, 127.58, np.nan],
            "High": [126.44, 131.00, 134.80],
            "Low": [124.58, 126.00, 130.53],
            "Close": [124.81, 129.04, 134.18],
            "Adj Close": [120.86, 124.96, 129.94],
            "Volume": np.array([187630000, 225702700, 151948100], dtype="int64"),
            "Dividends": [0.0, 0.0, 0.0],
            "Stock Splits": [0.0, 4.0, 0.0],
        },
        index=index,
    )


class FakeTicker:
    def __init__(self, result: pd.DataFrame | Exception) -> None:
        self.result = result
        self.kwargs: dict[str, Any] = {}

    def history(self, **kwargs: Any) -> pd.DataFrame:
        self.kwargs = kwargs
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


def _provider(result: pd.DataFrame | Exception) -> tuple[YahooFinanceProvider, FakeTicker]:
    ticker = FakeTicker(result)
    return YahooFinanceProvider(ticker_factory=lambda _s: ticker, clock=lambda: FETCHED), ticker


def test_maps_rows_without_altering_values() -> None:
    provider, ticker = _provider(_frame())
    records = provider.fetch_bars(
        "AAPL", Timeframe.DAY_1, date(2020, 8, 28), date(2020, 9, 2), "r1"
    )

    assert ticker.kwargs == {
        "interval": "1d",
        "start": "2020-08-28",
        "end": "2020-09-02",
        "auto_adjust": False,
        "actions": True,
    }
    assert len(records) == 3
    first, split_day, missing_open = records
    assert first.bar_timestamp == "2020-08-28T00:00:00-04:00"
    assert first.exchange_timezone == "America/New_York"
    assert (first.open, first.close, first.adj_close) == (126.01, 124.81, 120.86)
    assert first.volume == 187630000.0
    assert first.price_adjustment is PriceAdjustment.SPLIT_ADJUSTED
    assert first.fetched_at == FETCHED.isoformat()
    assert first.split_ratio is None  # Yahoo's 0.0 means "no split"
    assert split_day.split_ratio == 4.0
    # NaN becomes null (to be quarantined downstream), never a filled value.
    assert missing_open.open is None
    # The provider-native record is preserved verbatim, including the 0.0 split code.
    raw = json.loads(first.raw_payload)
    assert raw["Stock Splits"] == 0.0 and raw["Volume"] == 187630000


def test_empty_frame_means_no_bars() -> None:
    provider, _ = _provider(pd.DataFrame())
    assert (
        provider.fetch_bars("AAPL", Timeframe.DAY_1, date(2024, 1, 1), date(2024, 1, 2), "r") == []
    )


def test_minute_bars_are_not_offered() -> None:
    provider, _ = _provider(_frame())
    with pytest.raises(ValueError, match="does not support"):
        provider.fetch_bars("AAPL", Timeframe.MINUTE_1, date(2024, 1, 1), date(2024, 1, 2), "r")


class YFRateLimitError(Exception):
    """Same class name as yfinance's rate-limit exception."""


class _HTTPError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"HTTP Error {status}")
        self.response = type("R", (), {"status_code": status})()


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (YFRateLimitError("slow down"), RateLimitedError),
        (_HTTPError(429), RateLimitedError),
        (_HTTPError(404), SymbolNotFoundError),
        (_HTTPError(503), TransientProviderError),
        (ConnectionError("reset"), TransientProviderError),
    ],
)
def test_errors_are_translated(exc: Exception, expected: type[Exception]) -> None:
    provider, _ = _provider(exc)
    with pytest.raises(expected):
        provider.fetch_bars("AAPL", Timeframe.DAY_1, date(2024, 1, 1), date(2024, 1, 2), "r")

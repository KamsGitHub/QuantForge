"""Yahoo Finance adapter (via ``yfinance``) — **for prototyping only**.

Licensing: Yahoo Finance data is provided for personal use under Yahoo's terms of
service; ``yfinance`` is an unofficial client, not an API product. Do not redistribute
the downloaded data. Use Alpaca (or another licensed source) for anything beyond
local research.

Adjustment semantics (verified empirically, see docs/architecture/data-sources.md):
Open/High/Low/Close/Volume are *retroactively split-adjusted*; ``Adj Close`` is also
dividend-adjusted. Re-downloading after a split therefore rewrites history; bronze
keeps every download so earlier versions remain auditable.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from datetime import UTC, date, datetime
from importlib.metadata import version
from typing import Any, Protocol

import pandas as pd

from quantforge.data_contracts.bars import LandingBarRecord, PriceAdjustment, Timeframe
from quantforge.providers.base import (
    ProviderError,
    RateLimitedError,
    SymbolNotFoundError,
    TransientProviderError,
)

_INTERVALS = {Timeframe.DAY_1: "1d"}
_HTTP_NOT_FOUND = 404
_HTTP_TOO_MANY_REQUESTS = 429


class _Ticker(Protocol):
    def history(self, **kwargs: Any) -> pd.DataFrame: ...


def _default_ticker_factory(symbol: str) -> _Ticker:
    import yfinance as yf  # noqa: PLC0415 - heavy import, only needed for live calls

    # Make yfinance raise instead of logging and returning an empty frame, so that
    # "unknown symbol" and "no bars in range" can be told apart.
    yf.config.debug.hide_exceptions = False
    ticker: _Ticker = yf.Ticker(symbol)
    return ticker


def _finite_or_none(value: Any) -> float | None:
    if value is None:
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _status_code(exc: BaseException) -> int | None:
    response = getattr(exc, "response", None)
    code = getattr(response, "status_code", None)
    return code if isinstance(code, int) else None


def _translate_error(symbol: str, exc: Exception) -> ProviderError:
    name = type(exc).__name__
    if name == "YFRateLimitError" or _status_code(exc) == _HTTP_TOO_MANY_REQUESTS:
        return RateLimitedError(f"yahoo rate limit for {symbol}: {exc}")
    if name in {"YFTickerMissingError", "YFPricesMissingError", "YFTzMissingError"}:
        return SymbolNotFoundError(f"yahoo has no data for {symbol}: {exc}")
    if _status_code(exc) == _HTTP_NOT_FOUND:
        return SymbolNotFoundError(f"yahoo does not know {symbol}: {exc}")
    return TransientProviderError(f"yahoo request failed for {symbol}: {name}: {exc}")


class YahooFinanceProvider:
    def __init__(
        self,
        ticker_factory: Callable[[str], _Ticker] = _default_ticker_factory,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._ticker_factory = ticker_factory
        self._clock = clock

    @property
    def name(self) -> str:
        return "yahoo"

    @property
    def supported_timeframes(self) -> frozenset[Timeframe]:
        return frozenset(_INTERVALS)

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: date,
        end: date,
        run_id: str,
    ) -> list[LandingBarRecord]:
        if timeframe not in _INTERVALS:
            raise ValueError(f"yahoo provider does not support timeframe {timeframe}")
        params: dict[str, Any] = {
            "interval": _INTERVALS[timeframe],
            "start": start.isoformat(),
            "end": end.isoformat(),  # exclusive in yfinance
            "auto_adjust": False,
            "actions": True,
        }
        try:
            frame = self._ticker_factory(symbol).history(**params)
        except Exception as exc:
            raise _translate_error(symbol, exc) from exc

        fetched_at = self._clock().astimezone(UTC).isoformat()
        request = json.dumps({**params, "symbol": symbol, "client": f"yfinance=={_yf_version()}"})
        if frame.empty:
            return []
        if not isinstance(frame.index, pd.DatetimeIndex) or frame.index.tz is None:
            raise TransientProviderError(f"yahoo returned a non tz-aware index for {symbol}")
        exchange_tz = str(frame.index.tz)

        records: list[LandingBarRecord] = []
        for ts, row in zip(frame.index, frame.to_dict("records"), strict=True):
            native: dict[str, Any] = {str(k): (None if pd.isna(v) else v) for k, v in row.items()}
            bar_timestamp = ts.isoformat()  # tz-aware, e.g. 2024-01-02T00:00:00-05:00
            native["Date"] = bar_timestamp
            split = _finite_or_none(native.get("Stock Splits"))
            volume = _finite_or_none(native.get("Volume"))
            records.append(
                LandingBarRecord(
                    run_id=run_id,
                    provider=self.name,
                    symbol=symbol,
                    timeframe=timeframe,
                    bar_timestamp=bar_timestamp,
                    exchange_timezone=exchange_tz,
                    open=_finite_or_none(native.get("Open")),
                    high=_finite_or_none(native.get("High")),
                    low=_finite_or_none(native.get("Low")),
                    close=_finite_or_none(native.get("Close")),
                    adj_close=_finite_or_none(native.get("Adj Close")),
                    volume=volume,
                    dividend=_finite_or_none(native.get("Dividends")),
                    # Yahoo encodes "no split" as 0.0; a ratio of 0 is meaningless, so it
                    # maps to null. The original value stays in raw_payload.
                    split_ratio=split if split else None,
                    price_adjustment=PriceAdjustment.SPLIT_ADJUSTED,
                    fetched_at=fetched_at,
                    request=request,
                    raw_payload=json.dumps(native, default=_json_default),
                )
            )
        return records


def _json_default(value: Any) -> Any:
    if hasattr(value, "item"):  # numpy scalar
        return value.item()
    return str(value)


def _yf_version() -> str:
    try:
        return version("yfinance")
    except Exception:  # pragma: no cover - metadata always present when installed
        return "unknown"

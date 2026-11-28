"""Alpaca Market Data v2 adapter (stock bars).

* Endpoint: ``GET {data_url}/v2/stocks/{symbol}/bars`` with ``page_token`` pagination.
* Auth: ``APCA-API-KEY-ID`` / ``APCA-API-SECRET-KEY`` headers (from ``QF_ALPACA_*``).
* ``adjustment=raw`` requests as-traded prices, so corporate actions are applied
  explicitly downstream rather than baked in by the vendor.
* ``feed=iex`` is the free feed: it covers IEX volume only, *not* consolidated volume.
  Volume-based features built on IEX data are not comparable with SIP/Yahoo volume.

Status: implemented and unit-tested against recorded-format responses; not yet
verified against the live API (requires credentials).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from quantforge.data_contracts.bars import LandingBarRecord, PriceAdjustment, Timeframe
from quantforge.providers.base import (
    ProviderAuthError,
    ProviderError,
    RateLimitedError,
    SymbolNotFoundError,
    TransientProviderError,
)

_TIMEFRAMES = {Timeframe.DAY_1: "1Day", Timeframe.MINUTE_1: "1Min"}
_EXCHANGE_TZ = "America/New_York"  # Alpaca stock data covers US equities only
_PAGE_LIMIT = 10_000
_MAX_PAGES = 10_000  # defensive bound against a provider pagination loop


class AlpacaProvider:
    def __init__(
        self,
        client: httpx.Client,
        feed: str = "iex",
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._client = client
        self._feed = feed
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    @classmethod
    def from_credentials(
        cls, key_id: str, secret_key: str, data_url: str, feed: str = "iex"
    ) -> AlpacaProvider:
        client = httpx.Client(
            base_url=data_url,
            headers={"APCA-API-KEY-ID": key_id, "APCA-API-SECRET-KEY": secret_key},
            timeout=httpx.Timeout(30.0, connect=10.0),
        )
        return cls(client, feed=feed)

    @property
    def name(self) -> str:
        return "alpaca"

    @property
    def supported_timeframes(self) -> frozenset[Timeframe]:
        return frozenset(_TIMEFRAMES)

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: date,
        end: date,
        run_id: str,
    ) -> list[LandingBarRecord]:
        tz = ZoneInfo(_EXCHANGE_TZ)
        # [start, end) in exchange-local calendar days, expressed as UTC instants.
        start_utc = datetime.combine(start, time.min, tzinfo=tz).astimezone(UTC)
        end_utc = datetime.combine(end, time.min, tzinfo=tz).astimezone(UTC)
        params: dict[str, Any] = {
            "timeframe": _TIMEFRAMES[timeframe],
            "start": start_utc.isoformat().replace("+00:00", "Z"),
            "end": end_utc.isoformat().replace("+00:00", "Z"),
            "adjustment": "raw",
            "feed": self._feed,
            "limit": _PAGE_LIMIT,
            "sort": "asc",
        }
        request = json.dumps({**params, "symbol": symbol, "endpoint": "/v2/stocks/{symbol}/bars"})

        records: list[LandingBarRecord] = []
        page_token: str | None = None
        for _ in range(_MAX_PAGES):
            page_params = {**params, **({"page_token": page_token} if page_token else {})}
            body = self._get(f"/v2/stocks/{symbol}/bars", page_params, symbol)
            fetched_at = self._clock().astimezone(UTC).isoformat()
            for bar in body.get("bars") or []:
                records.append(
                    self._to_record(
                        bar=bar,
                        symbol=symbol,
                        timeframe=timeframe,
                        run_id=run_id,
                        fetched_at=fetched_at,
                        request=request,
                    )
                )
            page_token = body.get("next_page_token")
            if not page_token:
                return records
        raise TransientProviderError(f"alpaca pagination did not terminate for {symbol}")

    def _get(self, path: str, params: dict[str, Any], symbol: str) -> dict[str, Any]:
        try:
            response = self._client.get(path, params=params)
        except httpx.TransportError as exc:
            raise TransientProviderError(f"alpaca transport error for {symbol}: {exc}") from exc
        if response.status_code == httpx.codes.OK:
            body: dict[str, Any] = response.json()
            return body
        raise _error_for(response, symbol)

    def _to_record(
        self,
        *,
        bar: dict[str, Any],
        symbol: str,
        timeframe: Timeframe,
        run_id: str,
        fetched_at: str,
        request: str,
    ) -> LandingBarRecord:
        return LandingBarRecord(
            run_id=run_id,
            provider=self.name,
            symbol=symbol,
            timeframe=timeframe,
            bar_timestamp=bar["t"],
            exchange_timezone=_EXCHANGE_TZ,
            open=bar.get("o"),
            high=bar.get("h"),
            low=bar.get("l"),
            close=bar.get("c"),
            volume=bar.get("v"),
            trade_count=bar.get("n"),
            vwap=bar.get("vw"),
            price_adjustment=PriceAdjustment.RAW,
            fetched_at=fetched_at,
            request=request,
            raw_payload=json.dumps(bar),
        )


def _error_for(response: httpx.Response, symbol: str) -> ProviderError:
    code = response.status_code
    detail = response.text[:300]
    if code in (httpx.codes.UNAUTHORIZED, httpx.codes.FORBIDDEN):
        return ProviderAuthError(f"alpaca rejected credentials ({code}): {detail}")
    if code == httpx.codes.TOO_MANY_REQUESTS:
        retry_after = response.headers.get("Retry-After")
        return RateLimitedError(
            f"alpaca rate limit for {symbol}",
            retry_after_s=float(retry_after) if retry_after else None,
        )
    if code in (httpx.codes.NOT_FOUND, httpx.codes.UNPROCESSABLE_ENTITY):
        return SymbolNotFoundError(f"alpaca rejected request for {symbol} ({code}): {detail}")
    if code >= httpx.codes.INTERNAL_SERVER_ERROR:
        return TransientProviderError(f"alpaca server error {code} for {symbol}")
    return ProviderError(f"alpaca unexpected status {code} for {symbol}: {detail}")

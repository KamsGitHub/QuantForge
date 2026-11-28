"""Test doubles and record factories shared across the test suite.

All data here is synthetic and exists only to exercise pipeline logic.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from quantforge.data_contracts.bars import (
    BarRequest,
    LandingBarRecord,
    PriceAdjustment,
    Timeframe,
)
from quantforge.ingestion.landing import LandingRun, ingest_to_landing
from quantforge.providers.base import ProviderError, RequestThrottle, RetryPolicy
from quantforge.storage import LakehousePaths

NY = "America/New_York"


def make_record(
    symbol: str = "TEST",
    day: date = date(2024, 1, 2),
    *,
    run_id: str = "run-a",
    provider: str = "fake",
    open_: float | None = 100.0,
    high: float | None = 101.0,
    low: float | None = 99.0,
    close: float | None = 100.5,
    volume: float | None = 1_000_000.0,
    adj_close: float | None = None,
    dividend: float | None = None,
    split_ratio: float | None = None,
    fetched_at: datetime = datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
    bar_timestamp: str | None = None,
    timeframe: Timeframe = Timeframe.DAY_1,
) -> LandingBarRecord:
    # Midnight New York time in winter is UTC-05:00 (matches Yahoo's daily index).
    ts = bar_timestamp or f"{day.isoformat()}T00:00:00-05:00"
    native = {"o": open_, "h": high, "l": low, "c": close, "v": volume, "t": ts}
    return LandingBarRecord(
        run_id=run_id,
        provider=provider,
        symbol=symbol,
        timeframe=timeframe,
        bar_timestamp=ts,
        exchange_timezone=NY,
        open=open_,
        high=high,
        low=low,
        close=close,
        adj_close=adj_close,
        volume=volume,
        dividend=dividend,
        split_ratio=split_ratio,
        price_adjustment=PriceAdjustment.RAW,
        fetched_at=fetched_at.isoformat(),
        request="{}",
        raw_payload=json.dumps(native),
    )


def business_days(start: date, count: int) -> list[date]:
    days: list[date] = []
    current = start
    while len(days) < count:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


RecordFactory = Callable[[str, str], list[LandingBarRecord]]


@dataclass
class FakeProvider:
    """Provider double: returns ``bars[symbol]`` (re-stamped with the run id) or raises."""

    bars: dict[str, list[LandingBarRecord]] = field(default_factory=dict)
    errors: dict[str, list[ProviderError]] = field(default_factory=dict)
    timeframes: frozenset[Timeframe] = frozenset({Timeframe.DAY_1})
    calls: list[str] = field(default_factory=list)

    @property
    def name(self) -> str:
        return "fake"

    @property
    def supported_timeframes(self) -> frozenset[Timeframe]:
        return self.timeframes

    def fetch_bars(
        self, symbol: str, timeframe: Timeframe, start: date, end: date, run_id: str
    ) -> list[LandingBarRecord]:
        self.calls.append(symbol)
        pending = self.errors.get(symbol)
        if pending:
            raise pending.pop(0)
        return [r.model_copy(update={"run_id": run_id}) for r in self.bars.get(symbol, [])]


def land(
    paths: LakehousePaths,
    records: Iterable[LandingBarRecord],
    *,
    run_id: str,
    now: datetime = datetime(2024, 6, 1, 12, 0, tzinfo=UTC),
) -> LandingRun:
    """Write ``records`` as one completed landing run via the real landing writer."""
    by_symbol: dict[str, list[LandingBarRecord]] = {}
    for r in records:
        by_symbol.setdefault(r.symbol, []).append(r)
    provider = FakeProvider(bars=by_symbol)
    request = BarRequest(symbols=tuple(by_symbol), start=date(2000, 1, 1), end=date(2030, 1, 1))
    return ingest_to_landing(
        provider,
        request,
        paths,
        throttle=RequestThrottle(0.0),
        retry=RetryPolicy(max_retries=0),
        clock=lambda: now,
        run_id=run_id,
    )


def run_dirs(*runs: LandingRun) -> dict[str, Path]:
    return {r.run_id: r.run_dir for r in runs}

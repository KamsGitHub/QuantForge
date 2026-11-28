"""Alpaca adapter against an in-process HTTP mock (no network, no credentials)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import httpx
import pytest

from quantforge.data_contracts.bars import PriceAdjustment, Timeframe
from quantforge.providers.alpaca import AlpacaProvider
from quantforge.providers.base import (
    ProviderAuthError,
    RateLimitedError,
    SymbolNotFoundError,
    TransientProviderError,
)

FETCHED = datetime(2024, 6, 1, 12, 0, tzinfo=UTC)


def _bar(t: str, c: float) -> dict[str, object]:
    return {"t": t, "o": c - 1, "h": c + 1, "l": c - 2, "c": c, "v": 1000, "n": 10, "vw": c}


def _provider(handler: httpx.MockTransport) -> AlpacaProvider:
    client = httpx.Client(base_url="https://data.example", transport=handler)
    return AlpacaProvider(client, feed="iex", clock=lambda: FETCHED)


def test_paginates_and_requests_raw_prices() -> None:
    seen: list[httpx.Request] = []
    pages = {
        None: {"bars": [_bar("2024-01-02T05:00:00Z", 100.0)], "next_page_token": "p2"},
        "p2": {"bars": [_bar("2024-01-03T05:00:00Z", 101.0)], "next_page_token": None},
    }

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=pages[request.url.params.get("page_token")])

    records = _provider(httpx.MockTransport(handle)).fetch_bars(
        "AAPL", Timeframe.DAY_1, date(2024, 1, 2), date(2024, 1, 4), "r1"
    )

    assert [r.close for r in records] == [100.0, 101.0]
    params = seen[0].url.params
    assert seen[0].url.path == "/v2/stocks/AAPL/bars"
    assert params["adjustment"] == "raw"
    assert params["feed"] == "iex"
    assert params["timeframe"] == "1Day"
    # [start, end) as exchange-local midnights: EST is UTC-5 in January.
    assert params["start"] == "2024-01-02T05:00:00Z"
    assert params["end"] == "2024-01-04T05:00:00Z"
    assert seen[1].url.params["page_token"] == "p2"
    first = records[0]
    assert first.price_adjustment is PriceAdjustment.RAW
    assert first.exchange_timezone == "America/New_York"
    assert (first.trade_count, first.vwap) == (10, 100.0)
    assert json.loads(first.raw_payload)["t"] == "2024-01-02T05:00:00Z"


def test_dst_is_respected_in_request_window() -> None:
    seen: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"bars": [], "next_page_token": None})

    _provider(httpx.MockTransport(handle)).fetch_bars(
        "AAPL", Timeframe.DAY_1, date(2024, 7, 1), date(2024, 7, 2), "r"
    )
    assert seen[0].url.params["start"] == "2024-07-01T04:00:00Z"  # EDT is UTC-4


@pytest.mark.parametrize(
    ("status", "headers", "expected"),
    [
        (401, {}, ProviderAuthError),
        (403, {}, ProviderAuthError),
        (422, {}, SymbolNotFoundError),
        (429, {"Retry-After": "3"}, RateLimitedError),
        (500, {}, TransientProviderError),
    ],
)
def test_status_codes_are_translated(
    status: int, headers: dict[str, str], expected: type[Exception]
) -> None:
    transport = httpx.MockTransport(lambda _r: httpx.Response(status, headers=headers, text="x"))
    with pytest.raises(expected) as info:
        _provider(transport).fetch_bars(
            "AAPL", Timeframe.DAY_1, date(2024, 1, 2), date(2024, 1, 3), "r"
        )
    if isinstance(info.value, RateLimitedError):
        assert info.value.retry_after_s == 3.0


def test_transport_errors_are_transient() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    with pytest.raises(TransientProviderError):
        _provider(httpx.MockTransport(handle)).fetch_bars(
            "AAPL", Timeframe.DAY_1, date(2024, 1, 2), date(2024, 1, 3), "r"
        )

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import pytest

from quantforge.data_contracts.bars import BarRequest, Timeframe
from quantforge.ingestion.landing import (
    MANIFEST_NAME,
    SUCCESS_MARKER,
    completed_landing_runs,
    ingest_to_landing,
    landing_filename,
)
from quantforge.providers.base import (
    ProviderAuthError,
    RequestThrottle,
    RetryPolicy,
    SymbolNotFoundError,
    TransientProviderError,
)
from quantforge.storage import LakehousePaths
from tests.helpers import FakeProvider, make_record

NOW = datetime(2024, 6, 1, 12, 0, tzinfo=UTC)


def _request(*symbols: str) -> BarRequest:
    return BarRequest(symbols=symbols, start=date(2024, 1, 1), end=date(2024, 2, 1))


def _ingest(provider: FakeProvider, request: BarRequest, lake: LakehousePaths, **kw: object):  # type: ignore[no-untyped-def]
    return ingest_to_landing(
        provider,
        request,
        lake,
        throttle=RequestThrottle(0.0),
        retry=RetryPolicy(max_retries=2, base_delay_s=0.0),
        clock=lambda: NOW,
        sleep=lambda _s: None,
        **kw,  # type: ignore[arg-type]
    )


def test_writes_one_jsonl_per_symbol_plus_manifest_and_marker(lake: LakehousePaths) -> None:
    provider = FakeProvider(
        bars={
            "AAA": [make_record("AAA", date(2024, 1, 2)), make_record("AAA", date(2024, 1, 3))],
            "BBB": [make_record("BBB", date(2024, 1, 2))],
        }
    )
    run = _ingest(provider, _request("AAA", "BBB"), lake, run_id="r1")

    assert run.run_dir == lake.landing / "fake/bars/ingest_date=2024-06-01/run_id=r1"
    lines = (run.run_dir / "bars-AAA.jsonl").read_text().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["run_id"] == "r1"
    manifest = json.loads((run.run_dir / MANIFEST_NAME).read_text())
    assert manifest["total_records"] == 3
    assert (run.run_dir / SUCCESS_MARKER).exists()
    assert not list(run.run_dir.glob(".*.tmp"))
    assert completed_landing_runs(lake) == {"r1": run.run_dir}


def test_partial_failures_are_recorded_not_hidden(lake: LakehousePaths) -> None:
    provider = FakeProvider(
        bars={"OK": [make_record("OK")], "FLAKY": [make_record("FLAKY")]},
        errors={
            "GONE": [SymbolNotFoundError("unknown")],
            "FLAKY": [TransientProviderError("blip")],  # succeeds on retry
            "DOWN": [TransientProviderError("x")] * 3,  # exhausts 2 retries
        },
    )
    run = _ingest(provider, _request("OK", "GONE", "FLAKY", "DOWN", "EMPTY"), lake)

    statuses = {o.symbol: o.status for o in run.outcomes}
    assert statuses == {
        "OK": "ok",
        "GONE": "not_found",
        "FLAKY": "ok",
        "DOWN": "failed",
        "EMPTY": "empty",
    }
    assert sorted(run.failed_symbols) == ["DOWN", "GONE"]
    assert provider.calls.count("DOWN") == 3
    assert not (run.run_dir / "bars-EMPTY.jsonl").exists()


def test_auth_errors_abort_the_run_without_success_marker(lake: LakehousePaths) -> None:
    provider = FakeProvider(errors={"AAA": [ProviderAuthError("bad key")]})
    with pytest.raises(ProviderAuthError):
        _ingest(provider, _request("AAA", "BBB"), lake, run_id="r1")
    assert completed_landing_runs(lake) == {}
    assert provider.calls == ["AAA"]


def test_completed_run_cannot_be_overwritten(lake: LakehousePaths) -> None:
    provider = FakeProvider(bars={"AAA": [make_record("AAA")]})
    _ingest(provider, _request("AAA"), lake, run_id="r1")
    with pytest.raises(FileExistsError):
        _ingest(provider, _request("AAA"), lake, run_id="r1")


def test_unsupported_timeframe_is_rejected_before_any_request(lake: LakehousePaths) -> None:
    provider = FakeProvider()
    request = BarRequest(
        symbols=("AAA",), timeframe=Timeframe.MINUTE_1, start=date(2024, 1, 1), end=date(2024, 1, 2)
    )
    with pytest.raises(ValueError, match="does not support"):
        _ingest(provider, request, lake)
    assert provider.calls == []


@pytest.mark.parametrize("symbol", ["^GSPC", "^VIX", "BRK.B", "EURUSD=X", "AAPL"])
def test_landing_filenames_are_never_hidden_from_hadoop(symbol: str) -> None:
    # Hadoop file listing skips names starting with "_" or "."; "^GSPC" -> "_GSPC.jsonl"
    # once silently dropped index data.
    name = landing_filename(symbol)
    assert not name.startswith(("_", "."))
    assert name.endswith(".jsonl")

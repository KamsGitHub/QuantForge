"""Fetch bars from a provider and persist them verbatim to the landing zone.

The landing zone is the only place where external I/O happens; everything downstream
is a deterministic Spark transformation of these files. Each run writes into its own
directory, files are written atomically (temp file + rename), and a ``_SUCCESS``
marker is written last, so the bronze job never reads a half-written run.

This step deliberately runs on the driver/client only — provider APIs are the
bottleneck (rate limits), not CPU — and its output volume is bounded by the request.
"""

from __future__ import annotations

import json
import logging
import os
import re
import secrets
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from quantforge.data_contracts.bars import BarRequest, LandingBarRecord
from quantforge.log import event
from quantforge.providers.base import (
    MarketDataProvider,
    ProviderAuthError,
    ProviderError,
    RequestThrottle,
    RetryPolicy,
    SymbolNotFoundError,
    call_with_retry,
)
from quantforge.storage import LakehousePaths

logger = logging.getLogger(__name__)

SUCCESS_MARKER = "_SUCCESS"
MANIFEST_NAME = "_manifest.json"

SymbolStatus = Literal["ok", "empty", "not_found", "failed"]


@dataclass
class SymbolOutcome:
    symbol: str
    status: SymbolStatus
    records: int = 0
    file: str | None = None
    error: str | None = None


@dataclass
class LandingRun:
    run_id: str
    provider: str
    ingest_date: str
    run_dir: Path
    request: BarRequest
    outcomes: list[SymbolOutcome] = field(default_factory=list)

    @property
    def total_records(self) -> int:
        return sum(o.records for o in self.outcomes)

    @property
    def failed_symbols(self) -> list[str]:
        return [o.symbol for o in self.outcomes if o.status in ("failed", "not_found")]


def new_run_id(now: datetime) -> str:
    return f"{now.astimezone(UTC):%Y%m%dT%H%M%SZ}-{secrets.token_hex(4)}"


def landing_filename(symbol: str) -> str:
    """File name for one symbol's bars within a run directory.

    The ``bars-`` prefix is load-bearing: Hadoop/Spark file listing silently skips
    names starting with ``_`` or ``.``, so mapping ``^GSPC`` to ``_GSPC.jsonl`` once
    made index data disappear without any error (caught by bronze reconciliation).
    """
    return "bars-" + re.sub(r"[^A-Za-z0-9.\-]", "_", symbol) + ".jsonl"


def _atomic_write(path: Path, content: str) -> None:
    tmp = path.with_name(f".{path.name}.tmp")
    with tmp.open("w", encoding="utf-8") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    tmp.replace(path)


def _to_jsonl(records: list[LandingBarRecord]) -> str:
    # allow_nan=False: NaN/inf must have been mapped to null by the adapter; emitting
    # the non-standard NaN token would make the files unreadable by strict parsers.
    return "".join(
        json.dumps(r.model_dump(mode="json"), allow_nan=False, sort_keys=True) + "\n"
        for r in records
    )


def ingest_to_landing(
    provider: MarketDataProvider,
    request: BarRequest,
    paths: LakehousePaths,
    *,
    throttle: RequestThrottle,
    retry: RetryPolicy,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    run_id: str | None = None,
    sleep: Callable[[float], None] | None = None,
) -> LandingRun:
    if request.timeframe not in provider.supported_timeframes:
        raise ValueError(f"{provider.name} does not support timeframe {request.timeframe}")

    started = clock()
    run = LandingRun(
        run_id=run_id or new_run_id(started),
        provider=provider.name,
        ingest_date=started.astimezone(UTC).date().isoformat(),
        run_dir=Path(),
        request=request,
    )
    run.run_dir = paths.landing_run_dir(provider.name, "bars", run.ingest_date, run.run_id)
    if (run.run_dir / SUCCESS_MARKER).exists():
        raise FileExistsError(f"landing run {run.run_id} already completed at {run.run_dir}")
    run.run_dir.mkdir(parents=True, exist_ok=True)
    event(
        logger,
        "landing_run_started",
        run_id=run.run_id,
        provider=provider.name,
        symbols=len(request.symbols),
        start=request.start,
        end=request.end,
    )

    retry_kwargs = {"sleep": sleep} if sleep else {}
    for symbol in request.symbols:

        def fetch(symbol: str = symbol) -> list[LandingBarRecord]:
            throttle.wait()
            return provider.fetch_bars(
                symbol, request.timeframe, request.start, request.end, run.run_id
            )

        try:
            records = call_with_retry(
                fetch, retry, description=f"{provider.name}:{symbol}", **retry_kwargs
            )
        except ProviderAuthError:
            raise  # every subsequent request would fail too; abort the run
        except SymbolNotFoundError as exc:
            run.outcomes.append(SymbolOutcome(symbol, "not_found", error=str(exc)))
            event(logger, "landing_symbol_not_found", logging.WARNING, symbol=symbol)
            continue
        except ProviderError as exc:
            run.outcomes.append(
                SymbolOutcome(symbol, "failed", error=f"{type(exc).__name__}: {exc}")
            )
            event(logger, "landing_symbol_failed", logging.ERROR, symbol=symbol, error=str(exc))
            continue

        if not records:
            run.outcomes.append(SymbolOutcome(symbol, "empty"))
            continue
        target = run.run_dir / landing_filename(symbol)
        _atomic_write(target, _to_jsonl(records))
        run.outcomes.append(SymbolOutcome(symbol, "ok", records=len(records), file=target.name))
        event(logger, "landing_symbol_written", symbol=symbol, records=len(records))

    manifest = {
        "run_id": run.run_id,
        "provider": run.provider,
        "ingest_date": run.ingest_date,
        "started_at": started.astimezone(UTC).isoformat(),
        "finished_at": clock().astimezone(UTC).isoformat(),
        "request": request.model_dump(mode="json"),
        "outcomes": [asdict(o) for o in run.outcomes],
        "total_records": run.total_records,
    }
    _atomic_write(run.run_dir / MANIFEST_NAME, json.dumps(manifest, indent=2))
    _atomic_write(run.run_dir / SUCCESS_MARKER, "")
    event(
        logger,
        "landing_run_finished",
        run_id=run.run_id,
        records=run.total_records,
        failed=run.failed_symbols,
    )
    return run


def read_manifest(run_dir: Path) -> dict[str, Any]:
    manifest: dict[str, Any] = json.loads((run_dir / MANIFEST_NAME).read_text())
    return manifest


def completed_landing_runs(paths: LakehousePaths, provider: str | None = None) -> dict[str, Path]:
    """Map run_id → run directory for every landing run that has a ``_SUCCESS`` marker."""
    pattern = f"{provider or '*'}/bars/ingest_date=*/run_id=*/{SUCCESS_MARKER}"
    runs: dict[str, Path] = {}
    for marker in sorted(paths.landing.glob(pattern)):
        run_dir = marker.parent
        runs[run_dir.name.removeprefix("run_id=")] = run_dir
    return runs

"""Command-line entry point: ``quantforge <command>`` (or ``python -m quantforge``).

Commands
--------
ingest      provider → landing zone (no Spark needed)
bronze      landing runs → bronze Delta table
silver      bronze → silver (validated, deduplicated) + quarantine
pipeline    ingest + bronze + silver for one request
dq          run silver data quality checks and print a coverage report
smoke-test  distributed Spark + Delta smoke test
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from quantforge.config import Settings, get_settings
from quantforge.data_contracts.bars import BarRequest, Timeframe
from quantforge.log import configure_logging, event
from quantforge.storage import LakehousePaths

logger = logging.getLogger("quantforge.cli")

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_PARTIAL = 2


def _now() -> datetime:
    return datetime.now(UTC)


def _read_symbols(args: argparse.Namespace) -> tuple[str, ...]:
    symbols: list[str] = []
    if args.symbols:
        symbols += [s for s in args.symbols.split(",") if s.strip()]
    if args.symbols_file:
        for raw_line in Path(args.symbols_file).read_text().splitlines():
            symbol = raw_line.split("#", 1)[0].strip()
            if symbol:
                symbols.append(symbol)
    if not symbols:
        raise SystemExit("provide --symbols and/or --symbols-file")
    return tuple(dict.fromkeys(s.strip().upper() for s in symbols))


def _spark(settings: Settings, app: str) -> Any:
    from quantforge.spark import create_spark_session  # noqa: PLC0415 - starts a JVM

    return create_spark_session(settings, f"quantforge-{app}")


def _print(payload: Any) -> None:
    print(json.dumps(payload, indent=2, default=str))


# --- commands -------------------------------------------------------------------------


def cmd_ingest(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, Any]]:
    from quantforge.ingestion.landing import ingest_to_landing  # noqa: PLC0415
    from quantforge.providers import create_provider  # noqa: PLC0415
    from quantforge.providers.base import RequestThrottle, RetryPolicy  # noqa: PLC0415

    # Today's bar may still be forming; [start, end) with end <= today excludes it.
    today_exchange = datetime.now(ZoneInfo("America/New_York")).date()
    if args.end > today_exchange:
        raise SystemExit(
            f"--end {args.end} is after today ({today_exchange}, New York): the current "
            "session's bar may be incomplete. Use --end <= today (end is exclusive)."
        )
    request = BarRequest(
        symbols=_read_symbols(args),
        timeframe=Timeframe(args.timeframe),
        start=args.start,
        end=args.end,
    )
    run = ingest_to_landing(
        create_provider(args.provider, settings),
        request,
        LakehousePaths.from_root(settings.data_root),
        throttle=RequestThrottle(settings.provider_min_request_interval_s),
        retry=RetryPolicy(max_retries=settings.provider_max_retries),
    )
    summary = {
        "run_id": run.run_id,
        "run_dir": str(run.run_dir),
        "records": run.total_records,
        "outcomes": [asdict(o) for o in run.outcomes],
    }
    return (EXIT_PARTIAL if run.failed_symbols else EXIT_OK), summary


def cmd_bronze(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, Any]]:
    from quantforge.ingestion.landing import completed_landing_runs  # noqa: PLC0415
    from quantforge.pipelines.audit import record_stage  # noqa: PLC0415
    from quantforge.pipelines.bronze import bronze_run_ids, load_runs_to_bronze  # noqa: PLC0415

    paths = LakehousePaths.from_root(settings.data_root)
    spark = _spark(settings, "bronze")
    started = _now()
    available = completed_landing_runs(paths)
    if args.run_id:
        missing = sorted(set(args.run_id) - set(available))
        if missing:
            raise SystemExit(f"no completed landing run(s): {missing}")
        selected = {r: available[r] for r in args.run_id}
    else:
        loaded = bronze_run_ids(spark, paths)
        selected = {r: d for r, d in available.items() if r not in loaded}
    result = load_runs_to_bronze(spark, paths, selected, started)
    record_stage(
        spark,
        paths,
        run_id=",".join(result.run_ids) or "none",
        stage="bronze",
        status="success",
        started_at=started,
        finished_at=_now(),
        metrics=asdict(result),
    )
    return EXIT_OK, asdict(result)


def cmd_silver(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, Any]]:
    from quantforge.ingestion.landing import new_run_id  # noqa: PLC0415
    from quantforge.pipelines.audit import record_stage  # noqa: PLC0415
    from quantforge.pipelines.silver import build_silver  # noqa: PLC0415

    paths = LakehousePaths.from_root(settings.data_root)
    spark = _spark(settings, "silver")
    started = _now()
    silver_run_id = new_run_id(started)
    result = build_silver(
        spark, paths, silver_run_id=silver_run_id, now=started, bronze_run_ids=args.run_id or None
    )
    record_stage(
        spark,
        paths,
        run_id=silver_run_id,
        stage="silver",
        status="success",
        started_at=started,
        finished_at=_now(),
        metrics=asdict(result),
    )
    return EXIT_OK, {"silver_run_id": silver_run_id, **asdict(result)}


def cmd_pipeline(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, Any]]:
    ingest_code, ingest = cmd_ingest(args, settings)
    args.run_id = [ingest["run_id"]]
    _, bronze = cmd_bronze(args, settings)
    _, silver = cmd_silver(args, settings)
    return ingest_code, {"ingest": ingest, "bronze": bronze, "silver": silver}


def cmd_dq(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, Any]]:
    from quantforge.quality.checks import (  # noqa: PLC0415
        checks_as_dicts,
        run_silver_checks,
        session_gap_report,
    )

    paths = LakehousePaths.from_root(settings.data_root)
    spark = _spark(settings, "dq")
    silver = spark.read.format("delta").load(str(paths.silver_market_bars))
    results = run_silver_checks(silver)
    # The coverage report has one row per series, so collecting it is bounded.
    coverage = [r.asDict() for r in session_gap_report(silver).collect()]
    quarantine = spark.read.format("delta").load(str(paths.silver_market_bars_quarantine))
    reasons = [
        r.asDict()
        for r in quarantine.selectExpr("explode(rejection_reasons) AS reason")
        .groupBy("reason")
        .count()
        .orderBy("reason")
        .collect()
    ]
    passed = all(r.passed for r in results)
    return (EXIT_OK if passed else EXIT_FAILED), {
        "passed": passed,
        "checks": checks_as_dicts(results),
        "quarantine_reasons": reasons,
        "coverage": coverage,
    }


def cmd_smoke_test(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, Any]]:
    from quantforge.jobs.smoke_test import run_smoke_test  # noqa: PLC0415

    spark = _spark(settings, "smoke-test")
    report = run_smoke_test(
        spark,
        LakehousePaths.from_root(settings.data_root),
        expected_executors=args.expect_executors,
        rows=args.rows,
    )
    payload = asdict(report)
    if not args.show_plan:
        payload["details"].pop("shuffle_plan", None)
    return EXIT_OK, payload


# --- parser -------------------------------------------------------------------------


def _add_request_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--provider", default="yahoo", choices=["yahoo", "alpaca"])
    p.add_argument("--symbols", help="comma-separated symbols, e.g. SPY,AAPL")
    p.add_argument("--symbols-file", help="file with one symbol per line (# comments)")
    p.add_argument("--timeframe", default="1d", choices=[t.value for t in Timeframe])
    p.add_argument("--start", type=date.fromisoformat, required=True, help="inclusive")
    p.add_argument("--end", type=date.fromisoformat, required=True, help="exclusive")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="quantforge", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest", help="fetch bars from a provider into the landing zone")
    _add_request_args(p)
    p.set_defaults(handler=cmd_ingest)

    p = sub.add_parser("bronze", help="load completed landing runs into bronze")
    p.add_argument("--run-id", action="append", help="specific run(s); default: all new runs")
    p.set_defaults(handler=cmd_bronze)

    p = sub.add_parser("silver", help="validate + deduplicate bronze into silver")
    p.add_argument("--run-id", action="append", help="limit to bronze run(s); default: all")
    p.set_defaults(handler=cmd_silver)

    p = sub.add_parser("pipeline", help="ingest → bronze → silver")
    _add_request_args(p)
    p.set_defaults(handler=cmd_pipeline)

    p = sub.add_parser("dq", help="silver data quality checks + coverage report")
    p.set_defaults(handler=cmd_dq)

    p = sub.add_parser("smoke-test", help="distributed Spark + Delta smoke test")
    p.add_argument("--expect-executors", type=int, default=3)
    p.add_argument("--rows", type=int, default=5_000_000)
    p.add_argument("--show-plan", action="store_true", help="include the physical plan")
    p.set_defaults(handler=cmd_smoke_test)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    handler: Callable[[argparse.Namespace, Settings], tuple[int, dict[str, Any]]]
    handler = args.handler
    try:
        code, payload = handler(args, settings)
    except Exception as exc:
        event(
            logger,
            "command_failed",
            logging.ERROR,
            command=args.command,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise
    _print(payload)
    return code


if __name__ == "__main__":
    sys.exit(main())

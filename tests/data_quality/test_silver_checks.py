from __future__ import annotations

from datetime import UTC, date, datetime

from pyspark.sql import SparkSession

from quantforge.pipelines.bronze import load_runs_to_bronze
from quantforge.pipelines.silver import build_silver
from quantforge.quality.checks import run_silver_checks, session_gap_report
from quantforge.storage import LakehousePaths
from tests.helpers import business_days, land, make_record, run_dirs

NOW = datetime(2024, 6, 2, tzinfo=UTC)


def _silver_for(spark: SparkSession, lake: LakehousePaths, days: list[date]):  # type: ignore[no-untyped-def]
    run = land(lake, [make_record("AAA", d) for d in days], run_id="r1")
    load_runs_to_bronze(spark, lake, run_dirs(run), NOW)
    build_silver(spark, lake, silver_run_id="s1", now=NOW)
    return spark.read.format("delta").load(str(lake.silver_market_bars))


def test_pipeline_output_satisfies_all_invariants(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    silver = _silver_for(spark, lake, business_days(date(2024, 1, 2), 10))
    results = run_silver_checks(silver)
    assert all(r.passed for r in results), results


def test_duplicate_keys_are_detected(spark: SparkSession, lake: LakehousePaths) -> None:
    silver = _silver_for(spark, lake, business_days(date(2024, 1, 2), 3))
    corrupted = silver.unionByName(silver.limit(1))
    failed = {r.name for r in run_silver_checks(corrupted) if not r.passed}
    assert failed == {"unique_natural_key", "one_daily_bar_per_session"}


def test_gap_report_flags_missing_sessions(spark: SparkSession, lake: LakehousePaths) -> None:
    days = [*business_days(date(2024, 1, 2), 3), *business_days(date(2024, 2, 1), 3)]
    report = session_gap_report(_silver_for(spark, lake, days)).collect()
    assert len(report) == 1
    row = report[0]
    assert row["sessions"] == 6
    assert row["max_gap_days"] == 28  # 2024-01-04 → 2024-02-01
    assert row["suspicious_gaps"] == 1

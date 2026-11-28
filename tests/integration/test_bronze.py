from __future__ import annotations

from datetime import UTC, date, datetime

import pytest
from pyspark.sql import SparkSession

from quantforge.pipelines.bronze import (
    LandingReconciliationError,
    bronze_run_ids,
    load_runs_to_bronze,
)
from quantforge.storage import LakehousePaths
from tests.helpers import business_days, land, make_record, run_dirs

LOADED = datetime(2024, 6, 1, 13, 0, tzinfo=UTC)


def _bronze(spark: SparkSession, lake: LakehousePaths):  # type: ignore[no-untyped-def]
    return spark.read.format("delta").load(str(lake.bronze_market_bars))


def test_loads_landing_run_with_lineage_columns(spark: SparkSession, lake: LakehousePaths) -> None:
    records = [make_record("AAA", d) for d in business_days(date(2024, 1, 2), 5)]
    run = land(lake, records, run_id="r1")

    result = load_runs_to_bronze(spark, lake, run_dirs(run), LOADED)

    assert (result.rows_read, result.rows_inserted) == (5, 5)
    row = _bronze(spark, lake).orderBy("bar_timestamp").first()
    assert row is not None
    assert row["run_id"] == "r1"
    assert row["ingest_date"] == date(2024, 6, 1)
    assert row["fetched_at_utc"] == datetime(2024, 6, 1, 12, 0)  # session TZ is UTC
    assert row["landing_file"].endswith("bars-AAA.jsonl")
    assert len(row["record_hash"]) == 64
    assert bronze_run_ids(spark, lake) == {"r1"}


def test_reloading_the_same_run_is_a_no_op(spark: SparkSession, lake: LakehousePaths) -> None:
    run = land(
        lake, [make_record("AAA", d) for d in business_days(date(2024, 1, 2), 3)], run_id="r1"
    )
    load_runs_to_bronze(spark, lake, run_dirs(run), LOADED)
    again = load_runs_to_bronze(spark, lake, run_dirs(run), LOADED)

    assert again.rows_read == 3
    assert again.rows_inserted == 0
    assert _bronze(spark, lake).count() == 3


def test_identical_content_from_different_runs_is_kept(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    """Bronze is the full download history: a re-download is a new observation."""
    record = make_record("AAA", date(2024, 1, 2))
    r1 = land(lake, [record], run_id="r1")
    r2 = land(lake, [record], run_id="r2")
    load_runs_to_bronze(spark, lake, run_dirs(r1, r2), LOADED)

    rows = _bronze(spark, lake).select("run_id", "record_hash").collect()
    assert sorted(r["run_id"] for r in rows) == ["r1", "r2"]
    assert len({r["record_hash"] for r in rows}) == 1  # content hash ignores the run


def test_bronze_is_append_only(spark: SparkSession, lake: LakehousePaths) -> None:
    run = land(lake, [make_record("AAA")], run_id="r1")
    load_runs_to_bronze(spark, lake, run_dirs(run), LOADED)
    with pytest.raises(Exception, match=r"(?i)append.?only|DELTA_CANNOT_MODIFY_APPEND_ONLY"):
        spark.sql(f"DELETE FROM delta.`{lake.bronze_market_bars}` WHERE run_id = 'r1'")


def test_no_runs_is_a_no_op(spark: SparkSession, lake: LakehousePaths) -> None:
    result = load_runs_to_bronze(spark, lake, {}, LOADED)
    assert result.rows_inserted == 0
    assert not lake.bronze_market_bars.exists()


def test_index_symbols_are_loaded_completely(spark: SparkSession, lake: LakehousePaths) -> None:
    """Regression: '^GSPC' landed as '_GSPC.jsonl' was silently skipped by Spark."""
    records = [
        make_record(s, d)
        for s in ("^GSPC", "^VIX", "SPY")
        for d in business_days(date(2024, 1, 2), 4)
    ]
    run = land(lake, records, run_id="r1")

    result = load_runs_to_bronze(spark, lake, run_dirs(run), LOADED)

    assert result.rows_inserted == 12
    symbols = {r["symbol"] for r in _bronze(spark, lake).select("symbol").distinct().collect()}
    assert symbols == {"^GSPC", "^VIX", "SPY"}


def test_rows_missing_from_landing_files_fail_reconciliation(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    run = land(
        lake, [make_record("AAA", d) for d in business_days(date(2024, 1, 2), 3)], run_id="r1"
    )
    path = run.run_dir / "bars-AAA.jsonl"
    path.write_text("".join(path.read_text().splitlines(keepends=True)[:-1]))

    with pytest.raises(LandingReconciliationError, match="manifest"):
        load_runs_to_bronze(spark, lake, run_dirs(run), LOADED)
    assert _bronze(spark, lake).count() == 0

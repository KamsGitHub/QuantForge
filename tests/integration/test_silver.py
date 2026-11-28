from __future__ import annotations

from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession

from quantforge.pipelines.bronze import load_runs_to_bronze
from quantforge.pipelines.silver import SilverResult, build_silver
from quantforge.storage import LakehousePaths
from tests.helpers import business_days, land, make_record, run_dirs

T0 = datetime(2024, 6, 1, 12, 0, tzinfo=UTC)
T1 = datetime(2024, 6, 2, 12, 0, tzinfo=UTC)


def _to_bronze(spark: SparkSession, lake: LakehousePaths, *runs) -> None:  # type: ignore[no-untyped-def]
    load_runs_to_bronze(spark, lake, run_dirs(*runs), T1)


def _silver(spark: SparkSession, lake: LakehousePaths) -> DataFrame:
    return spark.read.format("delta").load(str(lake.silver_market_bars))


def _quarantine(spark: SparkSession, lake: LakehousePaths) -> DataFrame:
    return spark.read.format("delta").load(str(lake.silver_market_bars_quarantine))


def _build(spark: SparkSession, lake: LakehousePaths, **kw: object) -> SilverResult:
    return build_silver(spark, lake, silver_run_id="s1", now=T1, **kw)  # type: ignore[arg-type]


def test_valid_bars_reach_silver_with_session_dates(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    days = business_days(date(2024, 1, 2), 4)
    yahoo_style = [make_record("AAA", d) for d in days]  # midnight New York, -05:00
    alpaca_style = make_record("BBB", date(2024, 1, 2), bar_timestamp="2024-01-02T05:00:00Z")
    _to_bronze(spark, lake, land(lake, [*yahoo_style, alpaca_style], run_id="r1"))

    result = _build(spark, lake)

    assert (result.rows_in, result.rows_rejected, result.rows_inserted) == (5, 0, 5)
    rows = {(r["symbol"], r["session_date"]) for r in _silver(spark, lake).collect()}
    assert rows == {("AAA", d) for d in days} | {("BBB", date(2024, 1, 2))}
    first = _silver(spark, lake).filter("symbol = 'AAA'").orderBy("bar_start_utc").first()
    assert first is not None
    assert first["bar_start_utc"] == datetime(2024, 1, 2, 5, 0)  # stored as UTC


def test_invalid_rows_are_quarantined_with_every_reason(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    bad = [
        make_record("AAA", date(2024, 1, 2), close=None),
        make_record("AAA", date(2024, 1, 3), high=90.0, low=95.0, open_=-1.0),
        make_record("AAA", date(2024, 1, 4), volume=-5.0),
        make_record("AAA", date(2024, 1, 5), bar_timestamp="not-a-time"),
        # Bar dated after the download: impossible, would leak future information.
        make_record("AAA", date(2024, 7, 1), fetched_at=T0),
        make_record("AAA", date(2024, 1, 8)),  # the only valid row
    ]
    _to_bronze(spark, lake, land(lake, bad, run_id="r1"))

    result = _build(spark, lake)

    assert (result.rows_in, result.rows_rejected, result.rows_valid) == (6, 5, 1)
    reasons = {
        r["bar_timestamp"][:10]: set(r["rejection_reasons"])
        for r in _quarantine(spark, lake).collect()
    }
    assert reasons["2024-01-02"] == {"missing_close"}
    assert reasons["2024-01-03"] == {
        "non_positive_price",
        "high_below_open_close_low",
        "low_above_open_close_high",
    }
    assert reasons["2024-01-04"] == {"negative_volume"}
    assert reasons["not-a-time"] == {"unparseable_bar_timestamp"}
    assert reasons["2024-07-01"] == {"bar_starts_after_fetch"}
    assert _silver(spark, lake).count() == 1


def test_float_rounding_tolerance_is_tiny(spark: SparkSession, lake: LakehousePaths) -> None:
    rounding = make_record("AAA", date(2024, 1, 2), high=100.0, close=100.0000001, low=99.0)
    real_error = make_record("AAA", date(2024, 1, 3), high=100.0, close=100.02, low=99.0)
    _to_bronze(spark, lake, land(lake, [rounding, real_error], run_id="r1"))

    result = _build(spark, lake)

    assert (result.rows_valid, result.rows_rejected) == (1, 1)


def test_latest_fetch_wins_and_conflicts_are_counted(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    day = date(2024, 1, 2)
    original = land(lake, [make_record("AAA", day, close=100.5, fetched_at=T0)], run_id="r1")
    revised = land(lake, [make_record("AAA", day, close=100.7, fetched_at=T1)], run_id="r2")
    _to_bronze(spark, lake, original, revised)

    result = _build(spark, lake)

    assert (result.keys_deduplicated, result.conflicting_keys) == (1, 1)
    row = _silver(spark, lake).first()
    assert row is not None
    assert (row["close"], row["source_run_id"]) == (100.7, "r2")


def test_rebuilding_is_idempotent(spark: SparkSession, lake: LakehousePaths) -> None:
    records = [make_record("AAA", d) for d in business_days(date(2024, 1, 2), 5)]
    records.append(make_record("AAA", date(2024, 2, 1), close=None))
    _to_bronze(spark, lake, land(lake, records, run_id="r1"))

    first = _build(spark, lake)
    second = _build(spark, lake)

    assert (first.rows_inserted, first.quarantine_rows_inserted) == (5, 1)
    assert (second.rows_inserted, second.rows_updated, second.quarantine_rows_inserted) == (
        0,
        0,
        0,
    )
    assert _silver(spark, lake).count() == 5
    assert _quarantine(spark, lake).count() == 1


def test_processing_an_older_batch_later_never_regresses_silver(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    day = date(2024, 1, 2)
    old = land(lake, [make_record("AAA", day, close=100.5, fetched_at=T0)], run_id="r1")
    new = land(lake, [make_record("AAA", day, close=100.7, fetched_at=T1)], run_id="r2")
    _to_bronze(spark, lake, old, new)

    _build(spark, lake, bronze_run_ids=["r2"])
    stale = _build(spark, lake, bronze_run_ids=["r1"])

    assert stale.rows_updated == 0
    row = _silver(spark, lake).first()
    assert row is not None
    assert row["close"] == 100.7


def test_identical_redownload_does_not_rewrite_silver(
    spark: SparkSession, lake: LakehousePaths
) -> None:
    day = date(2024, 1, 2)
    first = land(lake, [make_record("AAA", day, fetched_at=T0)], run_id="r1")
    again = land(lake, [make_record("AAA", day, fetched_at=T1)], run_id="r2")
    _to_bronze(spark, lake, first, again)

    _build(spark, lake, bronze_run_ids=["r1"])
    second = _build(spark, lake, bronze_run_ids=["r2"])

    assert second.rows_updated == 0
    row = _silver(spark, lake).first()
    assert row is not None
    assert row["source_run_id"] == "r1"  # lineage points at the first fetch of this content

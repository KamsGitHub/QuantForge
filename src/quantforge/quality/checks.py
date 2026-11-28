"""Table-level data quality checks on the silver bars table.

Row-level rules (:mod:`quantforge.quality.rules`) decide what enters silver; these
checks verify the *table invariants* afterwards. They are cheap aggregate queries —
nothing is collected to the driver except a handful of counts.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from quantforge.data_contracts.bars import SILVER_BAR_KEY, SILVER_BAR_SCHEMA
from quantforge.quality.rules import PRICE_RELATIVE_TOLERANCE

# Longest plausible gap between consecutive US-equity sessions in calendar days. A
# normal long weekend is 4 days; the post-9/11 closure produced a 6-day gap. Longer
# gaps usually indicate missing data and are *reported*, not "fixed".
MAX_EXPECTED_SESSION_GAP_DAYS = 6


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    observed: int
    detail: str


def run_silver_checks(silver: DataFrame) -> list[CheckResult]:
    results: list[CheckResult] = []

    duplicates = silver.groupBy(*SILVER_BAR_KEY).count().filter(F.col("count") > 1).count()
    results.append(
        CheckResult(
            "unique_natural_key",
            duplicates == 0,
            duplicates,
            f"keys with more than one row on {SILVER_BAR_KEY}",
        )
    )

    required = [f.name for f in SILVER_BAR_SCHEMA.fields if not f.nullable]
    null_counts = silver.select(
        *[F.sum(F.col(c).isNull().cast("long")).alias(c) for c in required]
    ).first()
    nulls = {c: int(null_counts[c] or 0) for c in required} if null_counts else {}
    total_nulls = sum(nulls.values())
    results.append(
        CheckResult(
            "required_columns_not_null",
            total_nulls == 0,
            total_nulls,
            ", ".join(f"{k}={v}" for k, v in nulls.items() if v) or "none",
        )
    )

    o, h, low, c = (F.col(x) for x in ("open", "high", "low", "close"))
    bad_ohlc = silver.filter(
        (h * (1 + PRICE_RELATIVE_TOLERANCE) < F.greatest(o, c, low))
        | (low * (1 - PRICE_RELATIVE_TOLERANCE) > F.least(o, c, h))
        | (F.least(o, h, low, c) <= 0)
        | (F.col("volume") < 0)
    ).count()
    results.append(
        CheckResult(
            "ohlcv_consistency",
            bad_ohlc == 0,
            bad_ohlc,
            "rows violating OHLC ordering, positivity, or volume >= 0",
        )
    )

    daily = silver.filter(F.col("timeframe") == "1d")
    dup_sessions = (
        daily.groupBy("provider", "symbol", "session_date")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    results.append(
        CheckResult(
            "one_daily_bar_per_session",
            dup_sessions == 0,
            dup_sessions,
            "daily bars sharing an exchange-local session date",
        )
    )
    return results


def session_gap_report(silver: DataFrame) -> DataFrame:
    """Per-series coverage profile, including the longest gap between daily sessions.

    Returns a small DataFrame (one row per provider/symbol series) for display; gaps
    above :data:`MAX_EXPECTED_SESSION_GAP_DAYS` are flagged for investigation.
    """
    daily = silver.filter(F.col("timeframe") == "1d")
    series = Window.partitionBy("provider", "symbol").orderBy("session_date")
    gaps = daily.withColumn(
        "gap_days", F.datediff("session_date", F.lag("session_date").over(series))
    )
    return (
        gaps.groupBy("provider", "symbol", "price_adjustment")
        .agg(
            F.count("*").alias("sessions"),
            F.min("session_date").alias("first_session"),
            F.max("session_date").alias("last_session"),
            F.max("gap_days").alias("max_gap_days"),
            F.sum((F.col("gap_days") > MAX_EXPECTED_SESSION_GAP_DAYS).cast("int")).alias(
                "suspicious_gaps"
            ),
            F.sum((F.coalesce(F.col("dividend"), F.lit(0.0)) > 0).cast("int")).alias(
                "dividend_events"
            ),
            F.sum(F.col("split_ratio").isNotNull().cast("int")).alias("split_events"),
        )
        .orderBy("provider", "symbol")
    )


def checks_as_dicts(results: list[CheckResult]) -> list[dict[str, Any]]:
    return [r.__dict__ for r in results]

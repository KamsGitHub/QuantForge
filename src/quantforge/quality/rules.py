"""Row-level validation rules for OHLCV bars, as native Spark expressions.

Each rule is a ``(reason_code, condition)`` pair where ``condition`` is TRUE when the
row *violates* the rule. Rules are evaluated together into an array of reason codes,
so a rejected row records every problem it has, not just the first one. No Python
UDFs are involved: the whole check is planned and optimised by Catalyst.

Rows that violate any rule are quarantined with their reasons — never repaired,
imputed, or silently dropped.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

from quantforge.data_contracts.bars import (
    LANDING_SCHEMA_VERSION,
    PriceAdjustment,
    Timeframe,
)

# Relative tolerance for OHLC ordering checks. Vendors that adjust historical prices
# (e.g. Yahoo split adjustment) round the adjusted values independently, which can put
# e.g. Close a few parts-per-billion above High. One part per million of the price is
# far below the minimum US equity tick ($0.01 on a $100 stock = 100 ppm), so this only
# absorbs floating-point rounding and never hides a genuinely inconsistent bar.
PRICE_RELATIVE_TOLERANCE = 1e-6

_PRICE_COLS = ("open", "high", "low", "close")


def _missing(col: str) -> tuple[str, Column]:
    return f"missing_{col}", F.col(col).isNull()


def bar_rules() -> list[tuple[str, Column]]:
    """Validation rules; expects the columns ``bar_start_utc`` and ``fetched_at_utc``."""
    o, h, low, c = (F.col(x) for x in _PRICE_COLS)
    upper_tol = F.lit(1.0 + PRICE_RELATIVE_TOLERANCE)
    lower_tol = F.lit(1.0 - PRICE_RELATIVE_TOLERANCE)
    return [
        (
            "unsupported_schema_version",
            F.col("schema_version") != F.lit(LANDING_SCHEMA_VERSION),
        ),
        ("unknown_timeframe", ~F.col("timeframe").isin([t.value for t in Timeframe])),
        (
            "unknown_price_adjustment",
            F.col("price_adjustment").isNull()
            | ~F.col("price_adjustment").isin([p.value for p in PriceAdjustment]),
        ),
        _missing("bar_timestamp"),
        (
            "unparseable_bar_timestamp",
            F.col("bar_timestamp").isNotNull() & F.col("bar_start_utc").isNull(),
        ),
        _missing("exchange_timezone"),
        ("unparseable_fetched_at", F.col("fetched_at_utc").isNull()),
        *(_missing(col) for col in (*_PRICE_COLS, "volume")),
        ("non_positive_price", F.least(o, h, low, c) <= 0),
        ("negative_volume", F.col("volume") < 0),
        ("high_below_open_close_low", h * upper_tol < F.greatest(o, c, low)),
        ("low_above_open_close_high", low * lower_tol > F.least(o, c, h)),
        ("non_positive_adj_close", F.col("adj_close") <= 0),
        ("negative_dividend", F.col("dividend") < 0),
        ("non_positive_split_ratio", F.col("split_ratio") <= 0),
        # A bar that starts after it was downloaded cannot be genuine market data and
        # would introduce look-ahead into any feature computed from it.
        ("bar_starts_after_fetch", F.col("bar_start_utc") > F.col("fetched_at_utc")),
    ]


def rejection_reasons(rules: list[tuple[str, Column]] | None = None) -> Column:
    """Array of violated rule codes (empty array when the row is valid).

    A NULL condition (e.g. comparing NULL prices) yields no reason here; NULLs are
    reported by the dedicated ``missing_*`` rules instead.
    """
    rules = rules if rules is not None else bar_rules()
    return F.array_compact(F.array(*[F.when(cond, F.lit(code)) for code, cond in rules]))

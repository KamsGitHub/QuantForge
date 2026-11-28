"""Contracts for OHLCV market bars across the landing, bronze, and silver layers.

Design notes
------------
* The landing contract is deliberately *unvalidated*: a provider adapter maps native
  field names onto it but never fixes, fills, or drops values. Missing numeric values
  (e.g. ``NaN`` from pandas) become JSON ``null`` and are quarantined by the silver
  job with an explicit reason, never silently imputed.
* ``raw_payload`` keeps the provider-native record verbatim so that bronze can always
  be re-derived without calling the provider again.
* ``price_adjustment`` records *how the provider adjusted prices*. This matters:
  Yahoo's Open/High/Low/Close are retroactively split-adjusted (and ``adj_close`` is
  additionally dividend-adjusted), while Alpaca with ``adjustment=raw`` returns
  as-traded prices. Mixing the two without this column would corrupt returns.
"""

from __future__ import annotations

import re
from datetime import date
from enum import StrEnum
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LANDING_SCHEMA_VERSION = 1

# Equities (AAPL, BRK-B, BRK.B), indexes (^GSPC), FX/futures (EURUSD=X, ES=F).
_SYMBOL_RE = re.compile(r"^\^?[A-Z0-9][A-Z0-9.\-=]{0,19}$")


def _normalise_symbol(value: str) -> str:
    symbol = value.strip().upper()
    if not _SYMBOL_RE.fullmatch(symbol):
        raise ValueError(f"invalid symbol {value!r}")
    return symbol


Symbol = Annotated[str, AfterValidator(_normalise_symbol)]


class Timeframe(StrEnum):
    DAY_1 = "1d"
    MINUTE_1 = "1m"


class PriceAdjustment(StrEnum):
    RAW = "raw"  # as traded
    SPLIT_ADJUSTED = "split_adjusted"  # retroactively adjusted for splits only
    ALL_ADJUSTED = "all_adjusted"  # splits and dividends


class BarRequest(BaseModel):
    """A request for bars over the half-open date interval ``[start, end)``."""

    model_config = ConfigDict(frozen=True)

    symbols: tuple[Symbol, ...] = Field(min_length=1)
    timeframe: Timeframe = Timeframe.DAY_1
    start: date
    end: date

    @model_validator(mode="after")
    def _check_interval(self) -> BarRequest:
        if self.end <= self.start:
            raise ValueError("end must be after start (interval is [start, end))")
        if len(set(self.symbols)) != len(self.symbols):
            raise ValueError("duplicate symbols in request")
        return self


class LandingBarRecord(BaseModel):
    """One provider bar as written to the landing zone (one JSON line)."""

    # NaN/inf are rejected at construction: adapters must map them to None (JSON null)
    # so the landing files are strict JSON and the gap is visible downstream.
    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    schema_version: int = LANDING_SCHEMA_VERSION
    run_id: str
    provider: str
    dataset: str = "bars"
    symbol: Symbol
    timeframe: Timeframe
    # Timestamp exactly as the provider reported it, ISO-8601 *with* UTC offset.
    bar_timestamp: str
    exchange_timezone: str
    open: float | None
    high: float | None
    low: float | None
    close: float | None
    adj_close: float | None = None
    volume: float | None
    trade_count: int | None = None
    vwap: float | None = None
    dividend: float | None = None
    split_ratio: float | None = None
    price_adjustment: PriceAdjustment
    fetched_at: str  # ISO-8601 UTC
    request: str  # JSON of the provider request parameters
    raw_payload: str  # JSON of the provider-native record


# --- Spark schemas -------------------------------------------------------------------
# Landing JSON is read with an explicit schema: schema inference would scan the data,
# could silently widen types, and would differ between runs.

LANDING_BAR_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType(), nullable=False),
        StructField("run_id", StringType(), nullable=False),
        StructField("provider", StringType(), nullable=False),
        StructField("dataset", StringType(), nullable=False),
        StructField("symbol", StringType(), nullable=False),
        StructField("timeframe", StringType(), nullable=False),
        StructField("bar_timestamp", StringType(), nullable=True),
        StructField("exchange_timezone", StringType(), nullable=True),
        StructField("open", DoubleType(), nullable=True),
        StructField("high", DoubleType(), nullable=True),
        StructField("low", DoubleType(), nullable=True),
        StructField("close", DoubleType(), nullable=True),
        StructField("adj_close", DoubleType(), nullable=True),
        StructField("volume", DoubleType(), nullable=True),
        StructField("trade_count", LongType(), nullable=True),
        StructField("vwap", DoubleType(), nullable=True),
        StructField("dividend", DoubleType(), nullable=True),
        StructField("split_ratio", DoubleType(), nullable=True),
        StructField("price_adjustment", StringType(), nullable=True),
        StructField("fetched_at", StringType(), nullable=False),
        StructField("request", StringType(), nullable=True),
        StructField("raw_payload", StringType(), nullable=True),
    ]
)

BRONZE_EXTRA_FIELDS = [
    StructField("fetched_at_utc", TimestampType(), nullable=True),
    StructField("ingest_date", DateType(), nullable=True),
    StructField("record_hash", StringType(), nullable=False),
    StructField("landing_file", StringType(), nullable=True),
    StructField("bronze_loaded_at", TimestampType(), nullable=False),
]

BRONZE_BAR_SCHEMA = StructType([*LANDING_BAR_SCHEMA.fields, *BRONZE_EXTRA_FIELDS])

# Natural key of a silver bar. Provider is part of the key: two vendors may disagree
# about the same bar and the choice between them belongs in the gold layer.
SILVER_BAR_KEY = ("provider", "symbol", "timeframe", "bar_start_utc")

SILVER_BAR_SCHEMA = StructType(
    [
        StructField("provider", StringType(), nullable=False),
        StructField("symbol", StringType(), nullable=False),
        StructField("timeframe", StringType(), nullable=False),
        StructField("bar_start_utc", TimestampType(), nullable=False),
        StructField("session_date", DateType(), nullable=False),
        StructField("exchange_timezone", StringType(), nullable=False),
        StructField("open", DoubleType(), nullable=False),
        StructField("high", DoubleType(), nullable=False),
        StructField("low", DoubleType(), nullable=False),
        StructField("close", DoubleType(), nullable=False),
        StructField("adj_close", DoubleType(), nullable=True),
        StructField("volume", DoubleType(), nullable=False),
        StructField("trade_count", LongType(), nullable=True),
        StructField("vwap", DoubleType(), nullable=True),
        StructField("dividend", DoubleType(), nullable=True),
        StructField("split_ratio", DoubleType(), nullable=True),
        StructField("price_adjustment", StringType(), nullable=False),
        StructField("source_run_id", StringType(), nullable=False),
        StructField("source_record_hash", StringType(), nullable=False),
        StructField("source_fetched_at", TimestampType(), nullable=False),
        StructField("silver_updated_at", TimestampType(), nullable=False),
    ]
)

QUARANTINE_EXTRA_FIELDS = [
    StructField("rejection_reasons", ArrayType(StringType(), containsNull=False), False),
    StructField("quarantined_at", TimestampType(), nullable=False),
    StructField("silver_run_id", StringType(), nullable=False),
]

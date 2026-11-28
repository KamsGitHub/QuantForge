"""Bronze → silver: parse, validate, quarantine, deduplicate, and upsert.

Semantics
---------
* **Validation** — every row is checked by :mod:`quantforge.quality.rules`. Rows with
  any violation go to ``silver/market_bars_quarantine`` together with *all* reasons.
* **Deduplication** — the natural key is ``(provider, symbol, timeframe,
  bar_start_utc)``. When several bronze rows share a key (re-downloads, vendor
  revisions), the most recently *fetched* one wins; ties are broken by ``run_id`` and
  then ``record_hash`` so the result is deterministic.
* **Upsert** — a ``MERGE`` only replaces an existing silver row if the incoming row has
  *different content* (``record_hash``) and was fetched strictly later (with the same
  tie-breakers). Identical re-downloads are no-ops, avoiding Delta write amplification.
  Re-running the job, or running it on an *older* bronze batch, never regresses silver.

Silver is a "latest known version" view. The full revision history stays in bronze;
point-in-time reconstruction ("what did we know on date D?") reads bronze.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from quantforge.data_contracts.bars import (
    BRONZE_BAR_SCHEMA,
    QUARANTINE_EXTRA_FIELDS,
    SILVER_BAR_KEY,
    SILVER_BAR_SCHEMA,
)
from quantforge.log import event
from quantforge.pipelines.delta_utils import (
    commit_metrics_since,
    current_version,
    ensure_delta_table,
)
from quantforge.quality.rules import rejection_reasons
from quantforge.storage import LakehousePaths

logger = logging.getLogger(__name__)

QUARANTINE_SCHEMA_FIELDS = [*BRONZE_BAR_SCHEMA.fields, *QUARANTINE_EXTRA_FIELDS]


@dataclass(frozen=True)
class SilverResult:
    rows_in: int
    rows_rejected: int
    rows_valid: int
    keys_deduplicated: int
    conflicting_keys: int
    rows_inserted: int
    rows_updated: int
    quarantine_rows_inserted: int
    table_version: int | None


def parse_bars(bronze: DataFrame) -> DataFrame:
    """Add parsed UTC instant and exchange-local session date."""
    return bronze.withColumn(
        "bar_start_utc", F.try_to_timestamp(F.col("bar_timestamp"))
    ).withColumn(
        "session_date",
        F.to_date(F.from_utc_timestamp(F.col("bar_start_utc"), F.col("exchange_timezone"))),
    )


def split_valid_rejected(parsed: DataFrame) -> tuple[DataFrame, DataFrame]:
    checked = parsed.withColumn("rejection_reasons", rejection_reasons())
    valid = checked.filter(F.size("rejection_reasons") == 0).drop("rejection_reasons")
    rejected = checked.filter(F.size("rejection_reasons") > 0)
    return valid, rejected


def _recency_order() -> list[Column]:
    # Built lazily: Column objects need an active SparkContext.
    return [F.col("fetched_at_utc").desc(), F.col("run_id").desc(), F.col("record_hash").desc()]


def latest_per_key(valid: DataFrame) -> DataFrame:
    """Keep exactly one row per natural key: the most recently fetched version."""
    window = Window.partitionBy(*SILVER_BAR_KEY).orderBy(*_recency_order())
    return (
        valid.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def conflicting_key_count(valid: DataFrame) -> int:
    """Number of keys whose versions disagree on content (vendor revisions)."""
    return (
        valid.groupBy(*SILVER_BAR_KEY)
        .agg(F.countDistinct("record_hash").alias("versions"))
        .filter(F.col("versions") > 1)
        .count()
    )


def to_silver_rows(latest: DataFrame, updated_at: datetime) -> DataFrame:
    return latest.select(
        "provider",
        "symbol",
        "timeframe",
        "bar_start_utc",
        "session_date",
        "exchange_timezone",
        "open",
        "high",
        "low",
        "close",
        "adj_close",
        "volume",
        "trade_count",
        "vwap",
        "dividend",
        "split_ratio",
        "price_adjustment",
        F.col("run_id").alias("source_run_id"),
        F.col("record_hash").alias("source_record_hash"),
        F.col("fetched_at_utc").alias("source_fetched_at"),
        F.lit(updated_at).cast("timestamp").alias("silver_updated_at"),
    )


def ensure_silver_tables(spark: SparkSession, paths: LakehousePaths) -> None:
    from pyspark.sql.types import StructType  # noqa: PLC0415

    ensure_delta_table(
        spark,
        paths.silver_market_bars,
        SILVER_BAR_SCHEMA,
        comment="Validated, deduplicated OHLCV bars (latest known version per bar).",
    )
    ensure_delta_table(
        spark,
        paths.silver_market_bars_quarantine,
        StructType(QUARANTINE_SCHEMA_FIELDS),
        comment="Bronze bars rejected by silver validation, with all rejection reasons.",
    )


def build_silver(
    spark: SparkSession,
    paths: LakehousePaths,
    *,
    silver_run_id: str,
    now: datetime,
    bronze_run_ids: list[str] | None = None,
) -> SilverResult:
    """Process bronze rows (optionally only from ``bronze_run_ids``) into silver."""
    from delta.tables import DeltaTable  # noqa: PLC0415 - requires an active JVM

    ensure_silver_tables(spark, paths)
    bronze = spark.read.format("delta").load(str(paths.bronze_market_bars))
    if bronze_run_ids is not None:
        bronze = bronze.filter(F.col("run_id").isin(bronze_run_ids))

    # Cached because it feeds four actions (counts, quarantine merge, silver merge).
    parsed = parse_bars(bronze).cache()
    try:
        valid, rejected = split_valid_rejected(parsed)
        rows_in = parsed.count()
        rows_valid = valid.count()

        quarantine = DeltaTable.forPath(spark, str(paths.silver_market_bars_quarantine))
        q_before = current_version(quarantine)
        (
            quarantine.alias("t")
            .merge(
                rejected.select(*BRONZE_BAR_SCHEMA.fieldNames(), "rejection_reasons")
                .withColumn("quarantined_at", F.lit(now).cast("timestamp"))
                .withColumn("silver_run_id", F.lit(silver_run_id))
                .alias("s"),
                "t.run_id = s.run_id AND t.record_hash = s.record_hash",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        q_metrics = commit_metrics_since(quarantine, q_before)

        latest = latest_per_key(valid)
        conflicts = conflicting_key_count(valid)
        source = to_silver_rows(latest, now)

        silver = DeltaTable.forPath(spark, str(paths.silver_market_bars))
        s_before = current_version(silver)
        key_match = " AND ".join(f"t.{k} = s.{k}" for k in SILVER_BAR_KEY)
        newer = (
            "(s.source_fetched_at > t.source_fetched_at) OR "
            "(s.source_fetched_at = t.source_fetched_at AND s.source_run_id > t.source_run_id) "
            "OR (s.source_fetched_at = t.source_fetched_at AND s.source_run_id = t.source_run_id"
            " AND s.source_record_hash > t.source_record_hash)"
        )
        # A re-download with identical content leaves the row (and its lineage, i.e.
        # the first fetch of this content) untouched instead of rewriting files.
        changed_and_newer = f"s.source_record_hash <> t.source_record_hash AND ({newer})"
        (
            silver.alias("t")
            .merge(source.alias("s"), key_match)
            .whenMatchedUpdateAll(condition=changed_and_newer)
            .whenNotMatchedInsertAll()
            .execute()
        )
        s_metrics = commit_metrics_since(silver, s_before)
        rows_latest = latest.count()
    finally:
        parsed.unpersist()

    result = SilverResult(
        rows_in=rows_in,
        rows_rejected=rows_in - rows_valid,
        rows_valid=rows_valid,
        keys_deduplicated=rows_valid - rows_latest,
        conflicting_keys=conflicts,
        rows_inserted=int(s_metrics.get("numTargetRowsInserted", 0)),
        rows_updated=int(s_metrics.get("numTargetRowsUpdated", 0)),
        quarantine_rows_inserted=int(q_metrics.get("numTargetRowsInserted", 0)),
        table_version=s_metrics.get("version"),
    )
    event(logger, "silver_build_finished", **result.__dict__)
    return result

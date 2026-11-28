"""Landing JSONL → bronze Delta table (immutable raw history).

Bronze keeps *every* record from *every* landing run, including exact re-downloads,
so that the silver layer can always be rebuilt and provider revisions (e.g. Yahoo
re-adjusting history after a split) remain auditable.

Idempotency: rows are inserted with an insert-only ``MERGE`` keyed on
``(ingest_date, run_id, record_hash)``. Re-loading a run that is already in bronze
inserts nothing. The table is also marked ``delta.appendOnly`` so that accidental
updates or deletes fail loudly.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from quantforge.data_contracts.bars import BRONZE_BAR_SCHEMA, LANDING_BAR_SCHEMA
from quantforge.ingestion.landing import read_manifest
from quantforge.log import event
from quantforge.pipelines.delta_utils import (
    commit_metrics_since,
    current_version,
    ensure_delta_table,
)
from quantforge.storage import LakehousePaths

logger = logging.getLogger(__name__)

# Separator for hashed fields; a control character cannot occur in symbols/timestamps.
_HASH_SEP = "\u0001"


@dataclass(frozen=True)
class BronzeLoadResult:
    run_ids: tuple[str, ...]
    rows_read: int
    rows_inserted: int
    table_version: int | None


def record_hash(*cols: str) -> Column:
    """Content hash of a landing record (independent of which run fetched it)."""
    return F.sha2(F.concat_ws(_HASH_SEP, *[F.coalesce(F.col(c), F.lit("")) for c in cols]), 256)


class LandingReconciliationError(RuntimeError):
    """Spark read a different number of rows than the landing manifests declare."""


def landing_manifest_counts(run_dirs: Mapping[str, Path]) -> tuple[list[str], dict[str, int]]:
    """Files to read and expected row count per run, taken from the run manifests.

    Reading the exact files a manifest lists (instead of globbing the directory) means
    a stray, partial, or hidden file can never be silently included or skipped.
    """
    files: list[str] = []
    expected: dict[str, int] = {}
    for run_id, run_dir in run_dirs.items():
        manifest = read_manifest(run_dir)
        expected[run_id] = int(manifest["total_records"])
        files += [str(run_dir / o["file"]) for o in manifest["outcomes"] if o.get("file")]
    return files, expected


def reconcile(source: DataFrame, expected: Mapping[str, int]) -> None:
    # One row per run: safe to collect.
    actual = {r["run_id"]: int(r["count"]) for r in source.groupBy("run_id").count().collect()}
    mismatches = {
        run_id: {"manifest": n, "read": actual.get(run_id, 0)}
        for run_id, n in expected.items()
        if actual.get(run_id, 0) != n
    }
    unexpected = sorted(set(actual) - set(expected))
    if mismatches or unexpected:
        raise LandingReconciliationError(
            f"landing rows do not match manifests: {mismatches}; unexpected runs: {unexpected}"
        )


def read_landing(spark: SparkSession, files: list[str]) -> DataFrame:
    return (
        spark.read.schema(LANDING_BAR_SCHEMA)
        # Landing files are written by our own adapters; a malformed line is a bug
        # that must stop the pipeline, not a row to drop.
        .option("mode", "FAILFAST")
        .json(files)
    )


def to_bronze(landing: DataFrame, loaded_at: datetime) -> DataFrame:
    file_path = F.col("_metadata.file_path")
    bronze = (
        landing.withColumn("fetched_at_utc", F.try_to_timestamp(F.col("fetched_at")))
        .withColumn(
            "ingest_date",
            F.to_date(F.regexp_extract(file_path, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)),
        )
        .withColumn(
            "record_hash",
            record_hash("provider", "symbol", "timeframe", "bar_timestamp", "raw_payload"),
        )
        .withColumn("landing_file", file_path)
        .withColumn("bronze_loaded_at", F.lit(loaded_at).cast("timestamp"))
    )
    return bronze.select(*BRONZE_BAR_SCHEMA.fieldNames())


def ensure_bronze_table(spark: SparkSession, paths: LakehousePaths) -> None:
    ensure_delta_table(
        spark,
        paths.bronze_market_bars,
        BRONZE_BAR_SCHEMA,
        partition_by=("ingest_date",),
        properties={"delta.appendOnly": "true"},
        comment="Raw provider bars, one row per landing record per ingestion run.",
    )


def bronze_run_ids(spark: SparkSession, paths: LakehousePaths) -> set[str]:
    """Distinct run ids already loaded (small: one value per ingestion run)."""
    if not (paths.bronze_market_bars / "_delta_log").exists():
        return set()
    rows = spark.read.format("delta").load(str(paths.bronze_market_bars)).select("run_id")
    return {r["run_id"] for r in rows.distinct().collect()}


def load_runs_to_bronze(
    spark: SparkSession,
    paths: LakehousePaths,
    run_dirs: Mapping[str, Path],
    loaded_at: datetime,
) -> BronzeLoadResult:
    from delta.tables import DeltaTable  # noqa: PLC0415 - requires an active JVM

    if not run_dirs:
        return BronzeLoadResult((), 0, 0, None)
    ensure_bronze_table(spark, paths)

    files, expected = landing_manifest_counts(run_dirs)
    if not files:
        return BronzeLoadResult(tuple(sorted(run_dirs)), 0, 0, None)
    source = to_bronze(read_landing(spark, files), loaded_at).cache()
    try:
        rows_read = source.count()
        reconcile(source, expected)
        target = DeltaTable.forPath(spark, str(paths.bronze_market_bars))
        version_before = current_version(target)
        (
            target.alias("t")
            .merge(
                source.alias("s"),
                "t.ingest_date = s.ingest_date AND t.run_id = s.run_id "
                "AND t.record_hash = s.record_hash",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        metrics = commit_metrics_since(target, version_before)
    finally:
        source.unpersist()

    result = BronzeLoadResult(
        run_ids=tuple(sorted(run_dirs)),
        rows_read=rows_read,
        rows_inserted=int(metrics.get("numTargetRowsInserted", 0)),
        table_version=metrics.get("version"),
    )
    event(
        logger,
        "bronze_load_finished",
        runs=len(result.run_ids),
        rows_read=rows_read,
        rows_inserted=result.rows_inserted,
        version=result.table_version,
    )
    return result

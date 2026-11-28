"""Small helpers around the Delta Lake Python API."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType


def ensure_delta_table(
    spark: SparkSession,
    path: Path,
    schema: StructType,
    *,
    partition_by: Sequence[str] = (),
    properties: Mapping[str, str] | None = None,
    comment: str | None = None,
) -> DeltaTable:
    """Create the table at ``path`` with an explicit schema if it does not exist yet.

    Creating tables up-front (instead of letting the first ``write`` infer a schema)
    keeps nullability, column order, and partitioning under version control.
    """
    builder = DeltaTable.createIfNotExists(spark).location(str(path)).addColumns(schema)
    if partition_by:
        builder = builder.partitionedBy(*partition_by)
    for key, value in (properties or {}).items():
        builder = builder.property(key, value)
    if comment:
        builder = builder.comment(comment)
    return builder.execute()


def current_version(table: DeltaTable) -> int:
    row = table.history(1).select("version").first()
    return int(row["version"]) if row is not None else -1


def commit_metrics_since(table: DeltaTable, version_before: int) -> dict[str, Any]:
    """Return ``operationMetrics`` of the commit made after ``version_before``.

    If the operation produced no new commit (a no-op), the metrics are empty rather
    than silently reporting the *previous* operation's numbers.
    """
    row = table.history(1).select("version", "operation", "operationMetrics").first()
    if row is None or int(row["version"]) <= version_before:
        return {"version": version_before, "operation": None}
    metrics = {k: int(v) for k, v in (row["operationMetrics"] or {}).items() if v.isdigit()}
    return {"version": int(row["version"]), "operation": row["operation"], **metrics}

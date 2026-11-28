"""Append-only audit log of pipeline stage executions (a small Delta table)."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from quantforge.storage import LakehousePaths

AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("stage", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("started_at", TimestampType(), nullable=False),
        StructField("finished_at", TimestampType(), nullable=False),
        StructField("metrics", StringType(), nullable=True),
    ]
)


def record_stage(
    spark: SparkSession,
    paths: LakehousePaths,
    *,
    run_id: str,
    stage: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    metrics: dict[str, Any],
) -> None:
    row = (run_id, stage, status, started_at, finished_at, json.dumps(metrics, default=str))
    (
        spark.createDataFrame([row], AUDIT_SCHEMA)
        .write.format("delta")
        .mode("append")
        .save(str(paths.audit_pipeline_runs))
    )

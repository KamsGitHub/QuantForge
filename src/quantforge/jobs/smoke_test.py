"""Distributed Spark smoke test.

Verifies, with assertions rather than eyeballing, that:

1. the expected number of executors registered with the driver;
2. a JVM-side computation with a shuffle returns the mathematically correct answer;
3. Python tasks actually ran on more than one executor host (so Python environments
   on workers are compatible with the driver);
4. Delta Lake can write, append, read back, and time-travel on the shared volume
   from executors on different containers.
"""

from __future__ import annotations

import logging
import shutil
import socket
import time
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quantforge.log import event
from quantforge.storage import LakehousePaths

logger = logging.getLogger(__name__)


class SmokeTestError(RuntimeError):
    pass


@dataclass
class SmokeTestReport:
    master: str
    spark_version: str
    executors: int
    executor_hosts: list[str]
    default_parallelism: int
    checks: dict[str, bool] = field(default_factory=dict)
    timings_s: dict[str, float] = field(default_factory=dict)
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(self.checks.values())


def registered_executors(spark: SparkSession) -> int:
    """Executors currently registered (the driver's own block manager is excluded)."""
    status = spark.sparkContext._jsc.sc().getExecutorMemoryStatus()
    return int(status.size()) - 1


def wait_for_executors(spark: SparkSession, expected: int, timeout_s: float) -> int:
    deadline = time.monotonic() + timeout_s
    count = registered_executors(spark)
    while count < expected and time.monotonic() < deadline:
        time.sleep(1.0)
        count = registered_executors(spark)
    return count


def _hostname(_: object) -> str:
    return socket.gethostname()


def run_smoke_test(
    spark: SparkSession,
    paths: LakehousePaths,
    *,
    expected_executors: int,
    rows: int = 5_000_000,
    executor_timeout_s: float = 60.0,
) -> SmokeTestReport:
    sc = spark.sparkContext
    master = sc.master or "unknown"
    local_mode = master.startswith("local")
    report = SmokeTestReport(
        master=master,
        spark_version=spark.version,
        executors=0,
        executor_hosts=[],
        default_parallelism=sc.defaultParallelism,
    )

    # 1. Executors ---------------------------------------------------------------
    if local_mode:
        report.checks["executors_registered"] = True
        report.details["executors_note"] = "local mode: tasks run inside the driver JVM"
    else:
        report.executors = wait_for_executors(spark, expected_executors, executor_timeout_s)
        report.checks["executors_registered"] = report.executors >= expected_executors

    partitions = max(sc.defaultParallelism * 2, 4)

    # 2. JVM computation with a shuffle -------------------------------------------
    t0 = time.perf_counter()
    numbers = spark.range(0, rows, numPartitions=partitions)
    total = numbers.agg(F.sum("id").alias("s"), F.count("*").alias("n")).first()
    buckets = numbers.groupBy((F.col("id") % 97).alias("bucket")).count()
    bucket_stats = buckets.agg(F.count("*").alias("k"), F.sum("count").alias("n")).first()
    report.timings_s["sum_and_shuffle"] = round(time.perf_counter() - t0, 3)
    expected_sum = rows * (rows - 1) // 2
    report.checks["sum_correct"] = total is not None and total["s"] == expected_sum
    report.checks["count_correct"] = total is not None and total["n"] == rows
    report.checks["shuffle_groupby_correct"] = (
        bucket_stats is not None and bucket_stats["k"] == 97 and bucket_stats["n"] == rows
    )
    report.details["shuffle_plan"] = buckets._jdf.queryExecution().executedPlan().toString()

    # 3. Python tasks on executors --------------------------------------------------
    t0 = time.perf_counter()
    hosts = sorted(
        set(sc.parallelize(range(partitions * 4), partitions * 4).map(_hostname).collect())
    )
    report.timings_s["python_tasks"] = round(time.perf_counter() - t0, 3)
    report.executor_hosts = hosts
    report.checks["python_tasks_distributed"] = local_mode or len(hosts) >= min(
        2, expected_executors
    )

    # 4. Delta Lake round trip on shared storage -------------------------------------
    t0 = time.perf_counter()
    table = paths.root / "_smoke" / f"delta_roundtrip_{int(time.time() * 1000)}"
    try:
        spark.range(0, 1000, numPartitions=partitions).write.format("delta").save(str(table))
        spark.range(1000, 1500, numPartitions=partitions).write.format("delta").mode("append").save(
            str(table)
        )
        current = spark.read.format("delta").load(str(table)).count()
        v0 = spark.read.format("delta").option("versionAsOf", 0).load(str(table)).count()
        report.checks["delta_roundtrip"] = current == 1500 and v0 == 1000
        report.details["delta_counts"] = {"current": current, "version_0": v0}
    finally:
        shutil.rmtree(table, ignore_errors=True)
    report.timings_s["delta_roundtrip"] = round(time.perf_counter() - t0, 3)

    event(
        logger,
        "smoke_test_finished",
        passed=report.passed,
        executors=report.executors,
        hosts=len(hosts),
        checks=report.checks,
        timings=report.timings_s,
    )
    if not report.passed:
        failed = [name for name, ok in report.checks.items() if not ok]
        raise SmokeTestError(f"smoke test failed: {failed}; report={report}")
    return report

"""SparkSession factory shared by every job, test, and the smoke test.

The Delta jars are pre-installed into ``$SPARK_HOME/jars`` (see
``scripts/install_delta_jars.py``), so no ``spark.jars.packages`` resolution happens
at runtime and local and cluster sessions see the same classpath.
"""

from __future__ import annotations

import os
import time
from collections.abc import Mapping

from pyspark.sql import SparkSession

from quantforge.config import Settings


def build_spark_conf(settings: Settings, app_name: str) -> dict[str, str]:
    conf: dict[str, str] = {
        "spark.app.name": app_name,
        "spark.master": settings.spark_master,
        # Delta Lake
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        # Financial timestamps are stored and compared in UTC; exchange-local dates are
        # derived explicitly with from_utc_timestamp(..., exchange_timezone).
        "spark.sql.session.timeZone": "UTC",
        # JVM default zones too, so nothing falls back to the host's local time.
        "spark.driver.extraJavaOptions": "-Duser.timezone=UTC",
        "spark.executor.extraJavaOptions": "-Duser.timezone=UTC",
        # Python workers convert TimestampType using the *process* time zone.
        "spark.executorEnv.TZ": "UTC",
        # Adaptive Query Execution (default on in Spark 4, stated explicitly because
        # benchmarks in later milestones toggle it).
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.shuffle.partitions": str(settings.spark_shuffle_partitions),
        "spark.driver.memory": settings.spark_driver_memory,
        # ANSI mode turns silent overflow / invalid casts into errors.
        "spark.sql.ansi.enabled": "true",
        "spark.ui.showConsoleProgress": "false",
    }
    if settings.spark_executor_memory:
        conf["spark.executor.memory"] = settings.spark_executor_memory
    if settings.spark_event_log_dir:
        conf["spark.eventLog.enabled"] = "true"
        conf["spark.eventLog.dir"] = settings.spark_event_log_dir
    if settings.spark_driver_host:
        # Client-mode driver inside a container: executors connect back to this host.
        conf["spark.driver.host"] = settings.spark_driver_host
        conf["spark.driver.bindAddress"] = "0.0.0.0"  # noqa: S104 - container-internal bind
    return conf


def pin_process_timezone_to_utc() -> None:
    """Make this Python process use UTC as its local time zone.

    PySpark converts ``TimestampType`` values to naive ``datetime`` objects in the
    Python process's *local* zone on ``collect()``, regardless of
    ``spark.sql.session.timeZone``. On a host in New York, a bar at 05:00 UTC would
    come back as 00:00. Pinning ``TZ=UTC`` before the JVM starts keeps driver-side
    values, executor Python workers (which inherit the environment), and the stored
    data consistent.
    """
    os.environ["TZ"] = "UTC"
    time.tzset()


def create_spark_session(
    settings: Settings,
    app_name: str,
    extra_conf: Mapping[str, str] | None = None,
) -> SparkSession:
    pin_process_timezone_to_utc()
    builder = SparkSession.builder
    for key, value in {**build_spark_conf(settings, app_name), **(extra_conf or {})}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

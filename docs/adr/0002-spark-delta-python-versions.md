# ADR-0002: Version pinning and one image for every Spark role

* Status: accepted (Milestone 1)

## Context

* Delta Lake JVM jars are compiled against a specific Spark version. `delta-spark`
  4.4.1 declares `pyspark>=4.0.1,<=4.2.0`, and its Maven POM depends on Spark 4.2.0.
* PySpark refuses to run if the driver and the executor Python workers have
  different minor versions.
* PySpark 4.2 prints a warning that pandas ≥ 3.0 is not fully supported.
* No system Java was available, and no sudo.

## Decision

| Component | Version | Why |
|-----------|---------|-----|
| Python | 3.12 (host 3.12.3, image Ubuntu 24.04 3.12.3) | matches on host and image |
| Apache Spark / PySpark | 4.2.0 (pinned exactly) | newest version supported by the newest Delta |
| Delta Lake | 4.4.1 (`delta-spark_2.13`, pinned exactly) | built against Spark 4.2.0 |
| Scala | 2.13 | Spark 4 binary |
| Java | Temurin 17 (17.0.21.1 on host; same major in image) | supported by Spark 4.x |
| pandas | < 3 | PySpark 4.2 compatibility warning |
| Kafka | not used until Milestone 8 | to be pinned against `spark-sql-kafka-0-10_2.13:4.2.0` then |

Everything else is locked in `uv.lock`.

* Spark is **not** downloaded as a separate distribution. Every container runs Spark
  from the pinned PySpark wheel (`bin/spark-class`), so the master, workers, driver,
  and host tests use byte-identical Spark.
* Delta jars are resolved once, with Spark's own Ivy resolver, and copied into
  `$SPARK_HOME/jars` (`scripts/install_delta_jars.py`). Jars whose artifact Spark
  already ships (jackson, hadoop-client, parquet, log4j, …) are skipped so Spark's
  versions win. The bootstrap script and the Dockerfile use the same script.
* Host toolchain: `scripts/bootstrap.sh` downloads a pinned uv and Temurin JRE with
  SHA-256 verification into `.tools/`.

## Consequences

* No Maven resolution at job start-up: jobs run offline and executor start-up is
  deterministic.
* The image is large (~2.65 GB) because it carries the full PySpark distribution and
  the analytics dependencies on every node. Accepted for now; slimming is a later task.
* Upgrading Spark means upgrading Delta in the same change and re-running the bootstrap.

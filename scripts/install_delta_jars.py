"""Install the Delta Lake JVM jars into the active PySpark distribution.

Delta's Python package (`delta-spark`) is only a thin wrapper; the storage engine
lives in JVM jars that must be on the classpath of the driver *and* every executor.
Instead of resolving them from Maven at job start-up (`spark.jars.packages`), which
needs network access on every run and makes executor start-up non-deterministic,
we resolve them once with Spark's own Ivy resolver and copy them into
``$SPARK_HOME/jars``. The same script is used by the host bootstrap and by the
cluster Docker image, so local and distributed runs share an identical classpath.

Jars whose artifact already ships with Spark (e.g. scala-library, jackson) are
skipped so that Spark's own version always wins; this avoids classpath conflicts.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path

import pyspark

SCALA_BINARY = "2.13"
_JAR_RE = re.compile(r"^(?P<org>.+?)_(?P<artifact>.+)-(?P<version>\d[^-]*(?:-[^-]+)?)\.jar$")


def artifact_name(jar_name: str) -> str:
    """Return the artifact id of a jar, without its version.

    Ivy names resolved jars ``<org>_<artifact>-<version>.jar`` while Spark ships
    ``<artifact>-<version>.jar``; both are normalised to ``<artifact>``.
    """
    match = _JAR_RE.match(jar_name)
    if match:
        return match.group("artifact")
    return re.sub(r"-\d[\w.\-]*$", "", jar_name.removesuffix(".jar"))


def main() -> int:
    delta_version = version("delta-spark")
    coordinate = f"io.delta:delta-spark_{SCALA_BINARY}:{delta_version}"
    spark_jars = Path(pyspark.__file__).parent / "jars"
    manifest_path = spark_jars / "quantforge-delta-manifest.json"

    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        if manifest.get("coordinate") == coordinate and all(
            (spark_jars / jar).exists() for jar in manifest["installed"]
        ):
            print(f"Delta jars already installed for {coordinate}")
            return 0

    existing = {artifact_name(p.name) for p in spark_jars.glob("*.jar")}

    from pyspark.sql import SparkSession  # noqa: PLC0415 - imported after path checks

    with tempfile.TemporaryDirectory(prefix="qf-ivy-") as ivy_dir:
        spark = (
            SparkSession.builder.master("local[1]")
            .appName("quantforge-delta-jar-resolution")
            .config("spark.jars.packages", coordinate)
            .config("spark.jars.ivy", ivy_dir)
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.stop()

        resolved = sorted((Path(ivy_dir) / "jars").glob("*.jar"))
        if not resolved:
            print(f"Ivy resolved no jars for {coordinate}", file=sys.stderr)
            return 1

        installed: list[str] = []
        skipped: list[str] = []
        for jar in resolved:
            if artifact_name(jar.name) in existing:
                skipped.append(jar.name)
                continue
            # Strip the Ivy organisation prefix to match Spark's own naming.
            target_name = re.sub(r"^[^_]+_", "", jar.name)
            shutil.copy2(jar, spark_jars / target_name)
            installed.append(target_name)

    manifest_path.write_text(
        json.dumps(
            {
                "coordinate": coordinate,
                "pyspark": pyspark.__version__,
                "installed": installed,
                "skipped_already_provided_by_spark": skipped,
            },
            indent=2,
        )
    )
    print(f"Installed {len(installed)} jars for {coordinate} into {spark_jars}")
    for name in installed:
        print(f"  + {name}")
    for name in skipped:
        print(f"  = {name} (provided by Spark)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

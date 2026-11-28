from __future__ import annotations

import os
import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

from quantforge.storage import LakehousePaths


def _java_available() -> bool:
    java_home = os.environ.get("JAVA_HOME")
    if java_home and (Path(java_home) / "bin" / "java").exists():
        return True
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark() -> Iterator[object]:
    """One local SparkSession (with Delta) for the whole test session.

    Two cores and two shuffle partitions keep tests fast while still exercising real
    shuffles and multi-partition behaviour.
    """
    if not _java_available():
        pytest.skip("Java is not available; run `source scripts/env.sh` first")
    from quantforge.config import Settings  # noqa: PLC0415
    from quantforge.spark import create_spark_session  # noqa: PLC0415

    settings = Settings(spark_master="local[2]", spark_shuffle_partitions=2)
    session = create_spark_session(
        settings,
        "quantforge-tests",
        extra_conf={
            "spark.ui.enabled": "false",
            "spark.sql.warehouse.dir": str(Path(os.environ.get("TMPDIR", "/tmp")) / "qf-wh"),
            "spark.databricks.delta.snapshotPartitions": "2",
        },
    )
    yield session
    session.stop()


@pytest.fixture
def lake(tmp_path: Path) -> LakehousePaths:
    return LakehousePaths.from_root(tmp_path / "lake")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "spark" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.spark)

"""Physical layout of the lakehouse.

Centralising paths here keeps every job agreeing on where each layer lives and makes
tests trivially relocatable to a temporary directory.

    <root>/landing/<provider>/<dataset>/ingest_date=YYYY-MM-DD/run_id=<id>/*.jsonl
    <root>/bronze/market_bars          (Delta, append-only, partitioned by ingest_date)
    <root>/silver/market_bars          (Delta, deduplicated, validated)
    <root>/silver/market_bars_quarantine  (Delta, rejected rows + reasons)
    <root>/audit/pipeline_runs         (Delta, one row per job stage execution)
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class LakehousePaths:
    root: Path

    @classmethod
    def from_root(cls, root: Path | str) -> LakehousePaths:
        return cls(Path(root).resolve())

    @property
    def landing(self) -> Path:
        return self.root / "landing"

    def landing_run_dir(self, provider: str, dataset: str, ingest_date: str, run_id: str) -> Path:
        return self.landing / provider / dataset / f"ingest_date={ingest_date}" / f"run_id={run_id}"

    @property
    def bronze_market_bars(self) -> Path:
        return self.root / "bronze" / "market_bars"

    @property
    def silver_market_bars(self) -> Path:
        return self.root / "silver" / "market_bars"

    @property
    def silver_market_bars_quarantine(self) -> Path:
        return self.root / "silver" / "market_bars_quarantine"

    @property
    def audit_pipeline_runs(self) -> Path:
        return self.root / "audit" / "pipeline_runs"

    @property
    def spark_events(self) -> Path:
        return self.root / "spark-events"

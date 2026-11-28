# QuantForge

A distributed financial analytics platform built on **Apache Spark** and **Delta
Lake**. It is planned to cover financial feature engineering, volatility forecasting,
market-regime detection, and portfolio risk, with walk-forward validation and an
explicit guard against look-ahead bias in every step.

> **Status: Milestone 1 (Foundation) complete.** Data ingestion, the Bronze/Silver
> lakehouse, data validation, and the Dockerized Spark cluster are implemented and
> verified. Features, models, API, dashboard, and streaming are **not built yet**;
> see the [roadmap](docs/ROADMAP.md).

## What works today

* **Provider abstraction**: Yahoo Finance (prototyping, verified live) and Alpaca
  Market Data v2 (unit-tested, *not yet verified live*), with request pacing, retries
  with exponential backoff, and an error taxonomy that separates retryable from
  permanent failures.
* **Landing → Bronze → Silver** on Delta Lake:
  * raw JSONL landing runs with manifests and `_SUCCESS` markers;
  * an append-only Bronze table loaded idempotently, with row counts reconciled
    against each run's manifest;
  * a Silver table that is validated (17 rule codes, native Spark expressions),
    deduplicated, and upserted with a latest-version MERGE; rejected rows go to
    quarantine with every reason;
  * an audit table of pipeline runs, plus table-level data quality checks.
* **Spark standalone cluster** in Docker Compose: 1 master, 3 workers (configurable),
  a History Server, and a client/driver container on a shared lakehouse volume.
  Every role runs one image built from the same pinned PySpark/Delta versions as the
  host environment.
* **62 automated tests** (unit, Spark integration, data quality), Ruff, strict mypy,
  and a GitHub Actions workflow.

Verified on real data (20 symbols, 2005-01-03 → 2026-11-26): 110,203 daily bars
with matching counts in landing, bronze, and silver, 0 rows quarantined, and all
data quality invariants passing.

## Architecture

```mermaid
flowchart LR
    Y[Yahoo Finance] --> P
    A[Alpaca] --> P
    P[Provider adapters<br/>throttle · retry] --> L[(Landing<br/>JSONL + manifest)]
    L -->|reconcile · insert-only MERGE| B[(Bronze<br/>Delta, append-only)]
    B -->|validate · dedupe · MERGE| S[(Silver<br/>Delta)]
    B -->|rejected + reasons| Q[(Quarantine)]
    S -.->|M2| G[(Gold features)]
    G -.->|M3–M6| M[MLlib · MLflow]
    M -.->|M7| API[FastAPI · React]
    subgraph Spark cluster
      direction TB
      SM[Master] --- W1[Worker] & W2[Worker] & W3[Worker]
    end
```

Details: [architecture overview](docs/architecture/overview.md) ·
[data sources & caveats](docs/architecture/data-sources.md) ·
[ADRs](docs/adr/).

## Technology (Milestone 1)

| | Version | |
|-|---------|-|
| Python | 3.12 | driver and executors must match |
| Apache Spark / PySpark | 4.2.0 | pinned exactly |
| Delta Lake | 4.4.1 | built against Spark 4.2.0 |
| Java | Temurin 17 | |
| uv | 0.13.10 | lockfile: `uv.lock` |
| Docker Compose | v2+ | |

Why these exact versions: [ADR-0002](docs/adr/0002-spark-delta-python-versions.md).

## Getting started

Prerequisites: Linux x86_64, Docker with about 8 GB of memory available to containers,
`curl`, and Python 3.12. No sudo or system Java is needed.

```bash
# 1. Toolchain: pinned uv + Java 17 JRE in .tools/, Python env in .venv/, Delta jars
make bootstrap
cp .env.example .env          # optional; set QF_UID/QF_GID to `id -u`/`id -g` if not 1000

# 2. Tests (local Spark, no Docker needed)
make check                    # ruff + mypy + pytest

# 3. Start the cluster
make cluster-up               # builds quantforge/spark:dev once, starts 5 containers
make cluster-status           # expect: alive workers: 3 | cores: 6

# 4. Distributed smoke test
make smoke-test

# 5. First real pipeline run: Yahoo daily bars → landing → bronze → silver
make pipeline START=2005-01-03            # END defaults to today (exclusive)
make dq                                   # invariants + per-symbol coverage report
```

UIs: Spark master <http://localhost:8080>, History Server <http://localhost:18080>,
driver UI <http://localhost:4040> (while a job is running).

### Running individual stages

```bash
# Inside the cluster (driver in a container, executors on the workers)
docker compose run --rm spark-client python -m quantforge ingest \
    --provider yahoo --symbols SPY,AAPL,^GSPC --start 2020-01-02 --end 2024-01-02
docker compose run --rm spark-client python -m quantforge bronze     # all new landing runs
docker compose run --rm spark-client python -m quantforge silver
docker compose run --rm spark-client python -m quantforge dq

# Locally (single JVM) with the host toolchain
source scripts/env.sh
QF_SPARK_MASTER='local[*]' python -m quantforge pipeline \
    --symbols-file config/universes/us_sample.txt --start 2015-01-02 --end 2024-01-02
```

Exit codes: `0` success, `1` failure (including failed DQ checks), `2` partial
ingestion (some symbols failed or were not found).

Scale the cluster with `QF_SPARK_WORKERS=2 make cluster-up`, and run the smoke test
with `--expect-executors` set to match.

## Data rules

* Nothing is fabricated or imputed. Missing values become `null` and are quarantined.
* Yahoo prices are **retroactively split-adjusted** (verified); Alpaca prices are
  requested **raw**. Every row carries `price_adjustment`.
* The sample universe is **survivor-only**. Yahoo has no delisted symbols (`LEH` →
  not found). Results built on it inherit survivorship bias.
* Yahoo data is for personal use; `data/` is git-ignored and must not be redistributed.

## Known limitations

* Alpaca adapter not verified against the live API (requires credentials).
* The cluster runs on **one machine**: it shows Spark's distributed execution model,
  not horizontal scaling.
* No trading calendar yet. Gaps are flagged with a calendar-day heuristic, and
  instruments with different calendars (e.g. `^VIX` on US holidays) are not aligned yet.
* The Docker image is ~2.65 GB; Delta commits on a Docker Desktop bind mount are slow.
* Yahoo's `Adj Close` changes by about 10⁻⁶ between downloads, so a full re-ingest
  rewrites most silver rows (detected and explained; the fix is planned for M2).
* CI workflow is written but has not run on GitHub yet.

## Project layout

```text
src/quantforge/
  config.py  log.py  storage.py  spark.py  cli.py
  data_contracts/   landing/bronze/silver schemas
  providers/        base (errors, throttle, retry), yahoo, alpaca
  ingestion/        landing-zone writer
  pipelines/        bronze, silver, audit, Delta helpers
  quality/          row rules, table checks
  jobs/             distributed smoke test
infrastructure/spark/   Dockerfile, entrypoint, spark-defaults, log4j2
config/universes/       symbol lists
scripts/                bootstrap, env, Delta jar installer
tests/                  unit/ integration/ data_quality/
docs/                   ROADMAP, architecture/, adr/
```

## License

Not yet chosen. All rights reserved until a license is added.

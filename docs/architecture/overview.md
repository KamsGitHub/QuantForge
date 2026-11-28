# Architecture Overview

## Phase 1 (batch) — what exists after Milestone 1

```mermaid
flowchart LR
    subgraph Providers
        Y[Yahoo Finance<br/>prototyping only]
        A[Alpaca Market Data v2]
    end

    subgraph Driver["Driver / client container (python -m quantforge)"]
        P[Provider adapters<br/>throttle + retry]
        L[Landing writer<br/>atomic JSONL + manifest + _SUCCESS]
    end

    subgraph Lakehouse["Shared lakehouse volume (/data)"]
        LZ[(landing/<br/>raw JSONL)]
        BR[(bronze/market_bars<br/>Delta, append-only)]
        SV[(silver/market_bars<br/>Delta, latest version)]
        Q[(silver/market_bars_quarantine)]
        AU[(audit/pipeline_runs)]
        EV[(spark-events/)]
    end

    subgraph Cluster["Spark standalone cluster (Docker, one host)"]
        M[Master :7077 / UI :8080]
        W1[Worker 1]
        W2[Worker 2]
        W3[Worker 3]
        H[History Server :18080]
    end

    Y --> P
    A --> P
    P --> L --> LZ
    LZ -- "bronze job: read manifest files,<br/>reconcile counts, insert-only MERGE" --> BR
    BR -- "silver job: parse, validate,<br/>dedupe, conditional MERGE" --> SV
    BR -- rejected rows + reasons --> Q
    SV -. dq checks .-> AU
    M --- W1 & W2 & W3
    EV --> H
```

Planned later: Gold features (M2), MLlib + MLflow (M3–M4), PostgreSQL + FastAPI +
React (M7), and Kafka + Structured Streaming (M8). See [ROADMAP](../ROADMAP.md).

## Layers and contracts

| Layer | Location | Format | Semantics |
|-------|----------|--------|-----------|
| Landing | `landing/<provider>/bars/ingest_date=D/run_id=R/` | JSONL, one file per symbol (`bars-<SYMBOL>.jsonl`), `_manifest.json`, `_SUCCESS` | Exactly what the adapter produced; immutable; a run is visible only after `_SUCCESS`. |
| Bronze | `bronze/market_bars` | Delta, partitioned by `ingest_date`, `delta.appendOnly=true` | Every record of every run. Key `(ingest_date, run_id, record_hash)`; re-loading a run inserts nothing. |
| Silver | `silver/market_bars` | Delta | One row per `(provider, symbol, timeframe, bar_start_utc)`: the latest fetched *content*. |
| Quarantine | `silver/market_bars_quarantine` | Delta | Rejected bronze rows with **all** violated rule codes. |
| Audit | `audit/pipeline_runs` | Delta | One row per stage execution with metrics. |

Contracts live in `src/quantforge/data_contracts/bars.py`: a pydantic model for the
landing record and explicit Spark `StructType`s for every table. A unit test asserts the
pydantic and Spark landing schemas have the same fields.

### Why a landing zone

Network I/O against rate-limited providers is separated from deterministic Spark
transformations. Landing files can be replayed into bronze any number of times without
calling the provider again, and the provider step does not need a JVM.

### Integrity guarantees (and how they are enforced)

| Guarantee | Mechanism | Test |
|-----------|-----------|------|
| No half-written runs are read | temp file + `rename`, `_SUCCESS` written last | `test_landing.py` |
| Bronze reads exactly what was landed | read the files listed in the manifest; per-run row count reconciled against the manifest, else `LandingReconciliationError` | `test_rows_missing_from_landing_files_fail_reconciliation` |
| No file is invisible to Spark | landing names start with `bars-` (Hadoop skips `_*`/`.*`; `^GSPC` → `_GSPC.jsonl` once dropped data silently) | `test_index_symbols_are_loaded_completely` |
| Re-runs are idempotent | insert-only MERGE (bronze, quarantine); conditional MERGE (silver) | `test_reloading_the_same_run_is_a_no_op`, `test_rebuilding_is_idempotent` |
| Stale batches never overwrite newer data | silver updates only if content differs **and** the source was fetched later | `test_processing_an_older_batch_later_never_regresses_silver` |
| Invalid data is never silently fixed or dropped | rules produce reason codes; failing rows go to quarantine | `test_invalid_rows_are_quarantined_with_every_reason` |

## Time semantics

* All timestamps are stored as UTC instants (`bar_start_utc`, `source_fetched_at`).
* `session_date` is the exchange-local calendar date: `to_date(from_utc_timestamp(bar_start_utc, exchange_timezone))`. Yahoo reports daily bars at local midnight with an offset (`2024-01-02T00:00:00-05:00`) and Alpaca in UTC (`2024-01-02T05:00:00Z`); both map to session `2024-01-02` (tested).
* The Spark session time zone, the driver/executor JVM default zone, **and the Python process `TZ`** are pinned to UTC. Without the last one, `collect()` converts timestamps to the host's local zone (this was observed on a New York-time host: 05:00 UTC came back as 00:00).
* A bar that starts after it was fetched is rejected (`bar_starts_after_fetch`): it cannot be real and would leak future information.
* Ingestion refuses `--end` later than today in New York: today's bar may still be forming.

## Validation rules (silver)

Native Spark expressions in `quality/rules.py` (no Python UDFs). Codes:
`unsupported_schema_version`, `unknown_timeframe`, `unknown_price_adjustment`,
`missing_{bar_timestamp,exchange_timezone,open,high,low,close,volume}`,
`unparseable_bar_timestamp`, `unparseable_fetched_at`, `non_positive_price`,
`negative_volume`, `high_below_open_close_low`, `low_above_open_close_high`,
`non_positive_adj_close`, `negative_dividend`, `non_positive_split_ratio`,
`bar_starts_after_fetch`.

OHLC ordering uses a relative tolerance of 1e-6 (one part per million), far below
the minimum tick ($0.01 on a $100 stock is 100 ppm), to absorb floating-point
rounding in vendor-adjusted prices without hiding a real inconsistency.

## Cluster topology

| Service | Count | Role | Memory limit |
|---------|------:|------|-------------:|
| `spark-master` | 1 | standalone master, UI :8080 | 768 MiB |
| `spark-worker` | `QF_SPARK_WORKERS` (3) | 2 cores, 1 GiB executor budget each; daemon heap 256 MiB | 1536 MiB |
| `spark-history` | 1 | History Server :18080 reading `/data/spark-events` | 768 MiB |
| `spark-client` | on demand | client-mode driver (`docker compose run`) | 1792 MiB |

Total: ≈7 GiB worst case, sized for an 8 GiB Docker Desktop VM. Executors use 768 MiB heap.

* **Same image everywhere.** Spark comes from the pinned PySpark wheel, so the driver, executors, and host tests run identical Spark, Delta, and Python versions (ADR-0002).
* **Client-mode networking.** The driver advertises its container IP (`spark.driver.host`) on fixed ports 7078/7079; executors connect back to it over the compose network.
* **Shared storage.** `./data` is bind-mounted at `/data` in every container. Delta's log and Spark's file listing use absolute paths, so the path must be identical on every node. With a real multi-machine cluster this becomes object storage (S3/MinIO/ADLS); only `QF_DATA_ROOT` changes.
* **Source code.** `./src` is mounted read-only and placed first on `PYTHONPATH`, so code changes reach executors without rebuilding the image. The image also contains an installed copy, so it works without the mount.

### Single-machine caveat

All containers share one laptop's CPUs, memory, disk, and page cache. The cluster
exercises real distributed mechanics: separate executor JVMs, network shuffles,
task scheduling, executor registration and loss, and event logs. It cannot show
real horizontal scaling: three workers on 8 cores do not have three times the
hardware. Benchmarks (M5) report this explicitly.

## Execution plan example (from the smoke test)

```
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[_groupingexpression], functions=[count(1)])        <- final aggregate
   +- Exchange hashpartitioning(_groupingexpression, 12)                 <- shuffle
      +- HashAggregate(keys=[_groupingexpression], functions=[partial_count(1)])  <- map-side combine
         +- Project [(id % 97) AS _groupingexpression]
            +- Range (0, 5000000, step=1, splits=12)
```

The partial aggregation before the `Exchange` means each executor shuffles at most
97 rows per partition instead of 5M rows. AQE (`isFinalPlan=false` before execution)
may coalesce the 12 post-shuffle partitions at runtime.

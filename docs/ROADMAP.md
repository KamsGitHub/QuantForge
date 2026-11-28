# QuantForge Roadmap

QuantForge is built in milestones. Each milestone ends with verified functionality, a
report of what was and was not tested, and known limitations. A milestone is not
"done" because code exists; it is done when its exit criteria have been demonstrated.

Status legend: ✅ done (verified) · 🟡 in progress · ⬜ not started

---

## Architectural assumptions

| # | Assumption | Consequence if wrong |
|---|-----------|----------------------|
| A1 | Daily bars for a few hundred to a few thousand symbols fit easily on one machine; Spark is justified by **scale experiments** (minute bars, synthetic 10⁷–10⁸ row benchmarks, Monte Carlo), not by the daily sample itself. | Milestone 5 must prove empirically where Spark beats pandas, not assume it. |
| A2 | The Docker cluster is **one physical machine**. It demonstrates the distributed execution model, not true horizontal scaling. | Benchmarks must report hardware and must not claim multi-machine speedups. |
| A3 | Free data sources (Yahoo, Alpaca IEX, FRED) are sufficient for methodology, **not** for production-grade results. | Survivorship bias, vendor adjustment, and partial-volume caveats are carried into every result. |
| A4 | Spark MLlib covers the tree/linear models; GARCH and some risk statistics run outside MLlib (`arch`, NumPy) on bounded per-series data. | Statistical benchmarks run via grouped pandas UDFs or on the driver over small, aggregated data, never over raw history. |
| A5 | The API serves **precomputed** results from PostgreSQL/Delta, it does not launch Spark jobs per request. | Latency and freshness are governed by batch/stream schedules. |
| A6 | Batch and streaming share one feature-definition module. | Training–serving skew is prevented by construction, tested by parity tests in M8. |

## Key technical challenges (tracked)

1. **Point-in-time correctness.** Yahoo retroactively split-adjusts OHLCV; FRED series are revised after publication. Bronze keeps every download; point-in-time features (M2) and ALFRED vintages (M2/M6) are required to avoid look-ahead.
2. **Overlapping labels.** A 5-day forward volatility target overlaps adjacent samples; walk-forward splits need purging and an embargo (M4).
3. **Survivorship bias.** Yahoo has no delisted symbols (verified: `LEH` → not found). Mitigation needs a point-in-time constituent list and a source that keeps delisted history; until then results are labelled as survivor-only.
4. **Calendar alignment.** Different instruments have different calendars (verified: `^VIX` has bars on Memorial Day, Labor Day, and Thanksgiving 2026 when NYSE was closed). Cross-asset features must align to an explicit trading calendar.
5. **Resource limits.** One laptop, ~8 GB for Docker. Cluster sizing, benchmarks, and the 100M-row tier are constrained accordingly.
6. **Spark/Delta/Python version coupling.** Delta jars are compiled against a specific Spark version; PySpark requires identical Python minor versions on driver and executors (ADR-0002).

---

## Milestone 1 — Foundation ✅

**Delivered**
- Repository, `pyproject.toml` + `uv.lock`, pinned toolchain bootstrap (uv, Temurin 17 JRE) without sudo.
- Docker Compose Spark standalone cluster: 1 master, N workers (default 3), History Server, client/driver container, shared bind-mounted lakehouse.
- Single image for all roles built from the pinned PySpark wheel + Delta jars (identical to the host environment).
- Provider abstraction with Yahoo Finance (verified live) and Alpaca (unit-tested, **not verified live**).
- Landing zone (raw JSONL + manifest + `_SUCCESS`) → Bronze Delta (append-only, idempotent) → Silver Delta (validated, deduplicated, latest-version MERGE) + quarantine + audit table.
- Row-level validation as native Spark expressions; table-level DQ checks and coverage report.
- 62 automated tests (unit, Spark integration, data quality); ruff + strict mypy; CI workflow.
- Distributed smoke test verified on the 3-worker cluster.

**Exit criteria (all demonstrated)**: cluster starts with 3 registered workers; distributed smoke test passes with tasks on 3 executor hosts; real data ingested end-to-end with row counts reconciled at every layer; re-runs are idempotent; DQ checks pass.

## Milestone 2 — Financial feature engineering ⬜

- `feature_definitions` package: each feature as a pure function `DataFrame → Column/DataFrame` usable by batch (M2) and streaming (M8).
- Returns (simple, log), rolling mean/std, realized volatility (daily and annualized, explicitly labelled), EWMA volatility, SMA/EMA, RSI, MACD, Bollinger Bands, ATR, volume anomaly z-scores, drawdown, momentum.
- Market beta and cross-asset correlation against `^GSPC`/`SPY` on an **explicit equity trading calendar**.
- FRED provider (rates, yields, CPI, GDP) with ALFRED vintages / publication dates for point-in-time joins; yield-curve spreads.
- Corporate actions: compute dividend adjustment factors ourselves (Yahoo `Adj Close` is not reproducible between downloads; see data-sources.md) and build a consistent total-return series from raw or split-adjusted inputs; document which input each feature uses.
- Gold layer: `gold/features_daily` partitioned by year.
- `docs/mathematics/features.md`: definition, units, interpretation, implementation for every feature.
- Tests: hand-computed fixtures for every indicator; look-ahead tests (perturbing future rows must not change past features).

## Milestone 3 — First predictive model: 5-day volatility ⬜

- Target: realized volatility over the next 5 sessions (daily units; annualized only for display).
- Baselines: historical rolling vol, EWMA (RiskMetrics λ=0.94), GARCH(1,1) via `arch` (outside MLlib, per series).
- MLlib: linear regression, random forest, GBT.
- Metrics: MAE, RMSE, QLIKE; out-of-sample only. Baselines reported even when they win.

## Milestone 4 — Evaluation, backtesting, MLflow ⬜

- Chronological train/validation/test; expanding and rolling walk-forward.
- Purging + embargo sized to the label horizon.
- Preprocessing fitted on training folds only (Spark ML `Pipeline` per fold).
- MLflow tracking (params, metrics, data versions = Delta table versions, git SHA) and model registry.
- Backtesting engine with transaction costs and slippage; strategy P&L reported separately from model accuracy.
- `docs/experiments/`: every experiment, including failures.

## Milestone 5 — Distributed benchmarking ⬜

- Synthetic data generator (explicitly labelled), 10⁵ → 10⁸ rows (10⁸ only if hardware permits).
- pandas vs Spark `local[*]` vs 3-worker cluster for ingestion, aggregations, joins, window features, ML training.
- Metrics: wall time, throughput, peak memory, CPU, shuffle read/write (from the Spark REST API / event logs), scaling efficiency.
- Experiments: broadcast vs sort-merge joins, AQE on/off, skew handling, partition pruning, caching, executor-loss recovery.
- Report hardware; state clearly that the containers share one machine.

## Milestone 6 — Advanced models ⬜

- Direction classification (logistic, RF, GBT) with accuracy/precision/recall/F1/ROC-AUC/Brier and calibration curves vs naive and historical-frequency baselines.
- Regime detection: K-means on interpretable features; clusters labelled post hoc from their statistics, never assumed.
- Return forecasting vs a zero-return baseline.
- Portfolio risk: historical/parametric/Monte Carlo VaR, Expected Shortfall, covariance/correlation, volatility, max drawdown, Sharpe, Sortino; distributed Monte Carlo.

## Milestone 7 — API and dashboard ⬜

- PostgreSQL for app metadata and serving tables; FastAPI `/api/v1/...` endpoints with validation, structured errors, DI, OpenAPI, integration tests.
- React + TypeScript dashboard (terminal-inspired), clearly separating observed, predicted, and simulated data.

## Milestone 8 — Kafka and Structured Streaming ⬜

- Kafka topics (`market.bars`, `market.features`, `market.predictions`, `market.risk-alerts`, `market.dead-letter`, ...), versioned schemas.
- Historical **replay** producer, labelled as simulated streaming.
- Structured Streaming: event time, watermarks, late data, checkpointing, idempotent sinks, streaming inference reusing M2 feature definitions; batch/stream parity tests.

## Milestone 9 — Production hardening ⬜

- Prometheus + Grafana (Spark metrics sink, API metrics), alerting.
- Airflow DAGs for scheduled ingestion → features → training → scoring (only if a scheduler is genuinely needed by then).
- Data quality monitoring over time, model drift detection, failure-recovery drills, image publishing in CI.

---

## Carried-forward issues from Milestone 1

- Alpaca adapter is not verified against the live API (needs credentials).
- No trading calendar yet; gap detection is a calendar-day heuristic (`max_gap_days > 6` flagged).
- Yahoo's `Adj Close` jitters at about 10⁻⁶ relative between downloads, so a full re-ingest rewrites about 64% of silver rows. Fix in M2: compute adjustment factors from raw `close` + `dividend` and stop depending on vendor `Adj Close`, or compare silver content with a documented tolerance.
- Silver is unpartitioned (≈110k rows); partitioning/clustering is revisited with minute bars and benchmarks.
- The image is ~2.65 GB (full PySpark distribution + pandas/yfinance on every node); slimming is deferred.
- Delta on a Docker Desktop bind mount is slow for small commits (smoke test round trip ≈25 s); fine for M1, measured properly in M5.

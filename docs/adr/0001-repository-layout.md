# ADR-0001: One installable Python package instead of many top-level code directories

* Status: accepted (Milestone 1)

## Context

The initial brief sketched top-level `packages/`, `pipelines/`, `models/`, and
`backtesting/` directories. In Python, several sibling top-level source roots need
path manipulation or several installable distributions. Spark executors also need
the same importable code as the driver.

## Decision

All Python code lives in a single package, `src/quantforge/`, with subpackages for
each concern:

| Brief | Implemented as |
|-------|----------------|
| `packages/common` | `quantforge.config`, `quantforge.log`, `quantforge.storage`, `quantforge.spark` |
| `packages/data_contracts` | `quantforge.data_contracts` |
| `apps/market-ingestion`, `pipelines/ingestion` | `quantforge.providers`, `quantforge.ingestion` |
| `pipelines/batch` | `quantforge.pipelines` |
| data quality | `quantforge.quality` |
| `packages/feature_definitions`, `models/*`, `backtesting` | `quantforge.features`, `quantforge.models.*`, `quantforge.backtesting` (added when implemented) |

Non-Python parts keep top-level homes: `infrastructure/`, `docs/`, `config/`,
`tests/`, and later `apps/dashboard` (TypeScript) and `apps/api` if the API needs its
own deployable.

Directories are created when they get content. There are no empty placeholder trees.

## Consequences

* One `pyproject.toml`, one lockfile, one mypy/ruff configuration.
* The same package is installed in the cluster image and mounted for development.
* If a component later needs independent deployment (e.g. the API), it can depend on
  `quantforge` as a library.

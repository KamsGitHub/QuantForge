SHELL := /bin/bash
.DEFAULT_GOAL := help

ENV := source scripts/env.sh &&
COMPOSE := docker compose
CLIENT := $(COMPOSE) run --rm spark-client python -m quantforge
UNIVERSE ?= config/universes/us_sample.txt
START ?= 2005-01-03
# End is exclusive; default to today in New York (excludes today's possibly partial bar).
END ?= $(shell TZ=America/New_York date +%F)

.PHONY: help
help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# --- local toolchain -----------------------------------------------------------------
.PHONY: bootstrap
bootstrap: ## Install pinned uv, Java 17 JRE, Python env, and Delta jars (no sudo)
	./scripts/bootstrap.sh

.PHONY: lint
lint: ## Ruff lint + format check
	$(ENV) ruff check src tests scripts && ruff format --check src tests scripts

.PHONY: format
format: ## Auto-format and fix lint
	$(ENV) ruff format src tests scripts && ruff check --fix src tests scripts

.PHONY: typecheck
typecheck: ## mypy (strict)
	$(ENV) mypy

.PHONY: test-unit
test-unit: ## Fast tests without Spark
	$(ENV) pytest -m "not spark" tests

.PHONY: test
test: ## All tests (local Spark + Delta)
	$(ENV) pytest tests

.PHONY: check
check: lint typecheck test ## Everything CI runs

.PHONY: smoke-test-local
smoke-test-local: ## Smoke test in local mode (no Docker)
	$(ENV) QF_SPARK_MASTER='local[*]' python -m quantforge smoke-test --rows 2000000

# --- Docker Spark cluster ------------------------------------------------------------------
.PHONY: image
image: ## Build the Spark image (once; all services share it)
	$(COMPOSE) build spark-master

.PHONY: cluster-up
cluster-up: image ## Start master, workers (QF_SPARK_WORKERS, default 3), history server
	mkdir -p data
	$(COMPOSE) up -d
	@echo "Master UI:  http://localhost:$${QF_SPARK_MASTER_UI_PORT:-8080}"
	@echo "History UI: http://localhost:$${QF_SPARK_HISTORY_UI_PORT:-18080}"

.PHONY: cluster-status
cluster-status: ## Show containers and registered workers
	$(COMPOSE) ps
	@curl -fsS http://localhost:$${QF_SPARK_MASTER_UI_PORT:-8080}/json/ | python3 -c 'import sys,json; d=json.load(sys.stdin); print("alive workers:", d["aliveworkers"], "| cores:", d["cores"], "| memory MB:", d["memory"])'

.PHONY: cluster-down
cluster-down: ## Stop and remove the cluster (data/ is kept)
	$(COMPOSE) down

.PHONY: smoke-test
smoke-test: ## Distributed smoke test against the cluster
	$(CLIENT) smoke-test --expect-executors $${QF_SPARK_WORKERS:-3}

.PHONY: pipeline
pipeline: ## Ingest UNIVERSE from Yahoo [START, END) → bronze → silver on the cluster
	$(CLIENT) pipeline --provider yahoo --symbols-file $(UNIVERSE) --start $(START) --end $(END)

.PHONY: dq
dq: ## Silver data quality checks + coverage report on the cluster
	$(CLIENT) dq

.PHONY: client-shell
client-shell: ## Interactive shell in a driver container
	$(COMPOSE) run --rm spark-client

.PHONY: clean-data
clean-data: ## DELETE all local lakehouse data (landing/bronze/silver/audit/event logs)
	@read -p "Delete ./data entirely? [y/N] " ok && [ "$$ok" = "y" ] && rm -rf data

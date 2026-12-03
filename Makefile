# HireStream's task runner. Targets are filled in by the tasks noted below (docs/PROGRESS.md).
.DEFAULT_GOAL := help
.PHONY: help setup fmt lint test e2e smoke up down ps generate calibrate pipeline dashboards

PRESET ?= tiny
# Test processes (pytest-xdist): each starts its own Spark session. 0 runs in one process.
WORKERS ?= 4
COMPOSE := docker compose -f docker/docker-compose.yml --env-file .env

help: ## List targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

setup: ## Install the environment and git hooks
	uv sync
	uv run pre-commit install

fmt: ## Format code and apply safe lint fixes
	uv run ruff format .
	uv run ruff check --fix .

lint: ## Lint, check formatting, and type-check
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

# --dist loadfile keeps each test file on one worker, so a module-scoped fixture (often a
# whole Spark job) still builds once.
test: ## Run fast tests on WORKERS processes with a coverage report (gate arrives in T2.15)
	uv run pytest -m "not slow" -n $(WORKERS) --dist loadfile \
		--cov --cov-report=term-missing --cov-report=xml

e2e: ## End-to-end pipeline at tiny (T2.15)
	@echo "e2e: not implemented yet (T2.15)"

# Metabase is the slow starter: ~1 min on a CI runner, ~4 min on a 4 GB WSL VM.
up: .env ## Start the local stack and wait until every service is healthy
	$(COMPOSE) up -d --wait --wait-timeout 600

down: ## Stop the local stack (data volumes are kept)
	$(COMPOSE) down

ps: ## Show local stack status
	$(COMPOSE) ps

.env:
	@echo "Missing .env. Run: cp .env.example .env  (then replace the change-me values)" >&2
	@exit 1

generate: .env ## Regenerate source data (replaces it; needs make up): make generate PRESET=tiny|dev|full [SEED=N]
	uv run --env-file .env hirestream generate backfill --preset $(PRESET) --overwrite $(if $(SEED),--seed $(SEED))

calibrate: ## Calibration over five seeds in throwaway lakes: make calibrate PRESET=dev [SEEDS="1 2"]
	uv run hirestream generate calibrate --preset $(PRESET) $(foreach s,$(SEEDS),--seed $(s))

dashboards: .env ## Set up Metabase and (re)build the WBR and Pipeline Health dashboards (needs make up)
	uv run --env-file .env hirestream dashboards bootstrap

# Replaces the lake's source data and the ats-db, then rebuilds silver, gold and the warehouse.
pipeline: .env ## Generate PRESET, run the whole pipeline on it, check the ground truth (needs make up)
	uv run --env-file .env hirestream generate backfill --preset $(PRESET) --overwrite $(if $(SEED),--seed $(SEED))
	uv run --env-file .env hirestream run pipeline --mode bulk
	uv run --env-file .env hirestream metrics check-ground-truth

smoke: .env ## Every job on PRESET in a lake and databases of its own, measured (needs make up)
	uv run --env-file .env hirestream run smoke --preset $(PRESET) $(if $(SEED),--seed $(SEED))

# HireStream's task runner. Targets are filled in by the tasks noted below (docs/PROGRESS.md).
.DEFAULT_GOAL := help
.PHONY: help setup fmt lint test e2e smoke up down ps generate live-tail calibrate pipeline \
	dashboards airflow-build airflow-test airflow-up airflow-check airflow-daily airflow-backfill \
	airflow-live-tail airflow-cli airflow-down equality drills infra infra-lint infra-test infra-synth \
	cloud-bootstrap cloud-guardrails cloud-deploy cloud-destroy cloud-salt aws-status

PRESET ?= tiny
# Test processes (pytest-xdist): each starts its own Spark session. 0 runs in one process.
WORKERS ?= 4
COMPOSE := docker compose -f docker/docker-compose.yml --env-file .env
# Airflow joins the stack's project from a file of its own (ADR-0044).
AIRFLOW := $(COMPOSE) -f docker/docker-compose.airflow.yml
AIRFLOW_IMAGE := hirestream-airflow:local
AIRFLOW_SERVICES := airflow-apiserver airflow-scheduler airflow-dag-processor airflow-init airflow-db
# The CDK CLI, pinned (ADR-0058); aws-cdk-lib is pinned by uv.lock in the infra group.
CDK_VERSION := 2.1151.0
CDK := npx --yes aws-cdk@$(CDK_VERSION)
# The CDK app needs the dev tools and aws-cdk-lib, not pyspark: CI's infra job never installs it.
INFRA := uv run --no-default-groups --group dev --group infra

help: ## List targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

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
# whole Spark job) still builds once. The coverage gate (85%) is in pyproject.toml.
test: ## Run fast tests on WORKERS processes, with coverage (fails under 85%)
	uv run pytest -m "not slow and not e2e" -n $(WORKERS) --dist loadfile \
		--cov --cov-report=term-missing --cov-report=xml

# The e2e test creates its databases on the test server, as the integration tests do (CI's
# e2e-tiny job sets it). PRESET=dev runs the slow dev variant. The drills and the equality
# test have targets of their own: e2e-tiny's budget is 10 minutes (SPEC §17).
e2e: ## The whole pipeline through the CLI at PRESET in throwaway databases (HIRESTREAM_TEST_ATS_DSN)
	@test -n "$$HIRESTREAM_TEST_ATS_DSN" || { echo "make e2e needs HIRESTREAM_TEST_ATS_DSN, a Postgres it can create throwaway databases on (RUNBOOK: End to end)" >&2; exit 1; }
	uv run pytest tests/e2e -m "e2e and not equality and not drill" -k $(PRESET) -p no:cacheprovider

# Tiny built in bulk, as hirestream_backfill builds it, against tiny built day by day, as
# hirestream_daily would (ADR-0049): every table must match. About 20 minutes on a laptop.
equality: ## Bulk against day by day at tiny: the same tables (HIRESTREAM_TEST_ATS_DSN)
	@test -n "$$HIRESTREAM_TEST_ATS_DSN" || { echo "make equality needs HIRESTREAM_TEST_ATS_DSN, a Postgres it can create throwaway databases on (RUNBOOK: End to end)" >&2; exit 1; }
	uv run pytest tests/e2e -m equality -s -p no:cacheprovider

# The incident drills (SPEC §19, RUNBOOK "Drills"), each injected by the generator and run
# through the daily chain: late_burst and hris_partial_file at tiny take about 9 minutes on a
# laptop together, at dev about 29. Each drill runs in a pytest process of its own,
# since a drill's steps share one Spark session: at dev, the second drill in the first one's
# JVM ran out of the default heap (T3.10b). Every drill runs, and the target fails if one did.
# CI runs them at tiny after the merge and every night (drills.yml, ADR-0057).
drills: ## The incident drills at PRESET through the daily chain (HIRESTREAM_TEST_ATS_DSN)
	@test -n "$$HIRESTREAM_TEST_ATS_DSN" || { echo "make drills needs HIRESTREAM_TEST_ATS_DSN, a Postgres it can create throwaway databases on (RUNBOOK: End to end)" >&2; exit 1; }
	@set -f; found=$$(uv run pytest tests/e2e -m drill -k $(PRESET) --collect-only -q -p no:cacheprovider 2>&1); \
	drills=$$(printf '%s\n' "$$found" | grep '^tests/.*::'); \
	test -n "$$drills" || { printf '%s\n' "$$found" >&2; echo "make drills: no drill at PRESET=$(PRESET)" >&2; exit 1; }; \
	failed=""; for drill in $$drills; do \
		echo "make drills: $$drill"; uv run pytest "$$drill" -s -p no:cacheprovider || failed="$$failed $$drill"; \
	done; \
	test -z "$$failed" || { echo "make drills: failed:$$failed" >&2; exit 1; }

# Metabase is the slow starter: ~1 min on a CI runner, ~4 min on a 4 GB WSL VM.
up: .env ## Start the local stack and wait until every service is healthy
	$(COMPOSE) up -d --wait --wait-timeout 600

# --remove-orphans takes Airflow's containers down too: its scheduler needs the databases.
down: ## Stop the local stack and Airflow (data volumes are kept)
	$(COMPOSE) down --remove-orphans

ps: ## Show local stack status
	$(COMPOSE) ps

.env:
	@echo "Missing .env. Run: cp .env.example .env  (then replace the change-me values)" >&2
	@exit 1

generate: .env ## Regenerate source data (replaces it; needs make up): make generate PRESET=tiny|dev|full [SEED=N] [HOLD_BACK=N]
	uv run --env-file .env hirestream generate backfill --preset $(PRESET) --overwrite $(if $(SEED),--seed $(SEED)) $(if $(HOLD_BACK),--hold-back-days $(HOLD_BACK))

# Continues a `make generate HOLD_BACK=N` run: one simulated day every PACE seconds (ADR-0052).
live-tail: .env ## Land the lake's next held-back days (needs make up): make live-tail DAYS=N [PACE=seconds]
	@test -n "$(DAYS)" || { echo "usage: make live-tail DAYS=N [PACE=seconds]" >&2; exit 2; }
	uv run --env-file .env hirestream generate live-tail --days $(DAYS) $(if $(PACE),--seconds-per-day $(PACE))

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

airflow-build: ## Build the Airflow image (airflow/Dockerfile: Airflow, Java 17, hirestream's venv)
	docker build -f airflow/Dockerfile -t $(AIRFLOW_IMAGE) .

airflow-test: airflow-build ## The DAG and image tests, run inside the image
	docker run --rm $(AIRFLOW_IMAGE) python /opt/hirestream/airflow-tests/test_dags.py

airflow-up: .env ## Start the stack and Airflow (localhost:8080) and wait until every service is healthy
	$(AIRFLOW) up -d --build --wait --wait-timeout 600

airflow-check: ## Run hirestream_check through the scheduler and wait for it (needs make airflow-up)
	$(AIRFLOW) exec -T airflow-scheduler bash -s hirestream_check < airflow/run-dag.sh

# A simulated day, as the DAG run's logical date (ADR-0046, ADR-0049): hirestream_daily runs it
# incrementally; hirestream_backfill rebuilds the lake in bulk up to it, as a freshly generated
# lake's first run. CLEAR=1 clears the day's latest run and waits for it to run again, under its
# run id; RERUN=1 runs the day again under a run id of its own, later on the same day, which
# reads what has landed since (ADR-0055). Either only for the latest day's run (ADR-0054).
airflow-daily: ## Run hirestream_daily for DATE, incrementally (CLEAR=1 or RERUN=1 to run it again)
	@test -n "$(DATE)" || { echo "make airflow-daily needs DATE=YYYY-MM-DD, a simulated day" >&2; exit 1; }
	$(AIRFLOW) exec -T airflow-scheduler bash -s hirestream_daily --date $(DATE) --timeout 3600 \
		$(if $(CLEAR),--clear) $(if $(RERUN),--rerun) < airflow/run-dag.sh

airflow-backfill: ## Run hirestream_backfill: the lake in bulk up to DATE (CLEAR=1 or RERUN=1 to run it again)
	@test -n "$(DATE)" || { echo "make airflow-backfill needs DATE=YYYY-MM-DD, a simulated day" >&2; exit 1; }
	$(AIRFLOW) exec -T airflow-scheduler bash -s hirestream_backfill --date $(DATE) --timeout 3600 \
		$(if $(CLEAR),--clear) $(if $(RERUN),--rerun) < airflow/run-dag.sh

airflow-live-tail: ## Run hirestream_live_tail through DATE (PACE=seconds a day), then wait for the daily runs it triggers
	@test -n "$(DATE)" || { echo "make airflow-live-tail needs DATE=YYYY-MM-DD, the last simulated day to land" >&2; exit 1; }
	$(AIRFLOW) exec -T airflow-scheduler bash -s hirestream_live_tail --date $(DATE) \
		--unpause hirestream_daily --then-wait hirestream_daily --logs --timeout $(or $(TIMEOUT),14400) \
		$(if $(PACE),--conf '{"seconds_per_day": $(PACE)}') $(if $(CLEAR),--clear) < airflow/run-dag.sh

airflow-cli: ## Run hirestream ARGS inside the scheduler, as a task does (needs make airflow-up)
	$(AIRFLOW) exec -T -w /opt/hirestream airflow-scheduler hirestream $(ARGS)

airflow-down: ## Stop Airflow, leaving the stack up (its volumes are kept)
	$(AIRFLOW) rm --stop --force $(AIRFLOW_SERVICES)

# --- Infra (T4.1, ADR-0058): no target here calls AWS; the billable ones are make cloud-* ---
infra: infra-lint infra-test infra-synth ## The CDK app: mypy, the stack tests, then cdk synth (needs Node)

infra-lint: ## Type-check the CDK app (strict)
	$(INFRA) mypy infra

infra-test: ## The stack tests: every template checked against SPEC §16
	$(INFRA) pytest infra/tests -p no:cacheprovider

infra-synth: ## Synthesize the six stacks into infra/cdk.out, with no credentials and no lookups
	cd infra && $(CDK) synth --quiet

# --- Cloud (T4.2, ADR-0059): every cloud-* target acts on the billable AWS account. Approve
# one before it runs: what it creates or removes, its cost, its teardown. aws-status only reads. ---
CLOUD_PROFILE ?= hirestream
CLOUD_CDK := cd infra && $(CDK) --profile $(CLOUD_PROFILE)
CLOUD_AWS := aws --profile $(CLOUD_PROFILE) --region us-east-1
SESSION_STACKS := HirestreamLake HirestreamStreaming HirestreamCompute HirestreamWarehouse
GUARDRAILS_UP = $(CLOUD_AWS) cloudformation describe-stacks --stack-name HirestreamMonitoring \
	>/dev/null 2>&1

cloud-bootstrap: ## Bootstrap CDK in us-east-1, once (CDKToolkit stays after cloud-destroy)
	$(CLOUD_CDK) bootstrap --tags project=hirestream --tags owner=logn1602 --tags env=demo

cloud-guardrails: ## Deploy HirestreamMonitoring: budgets and alerts (ALERT_EMAIL=... the first time)
	@$(GUARDRAILS_UP) || test -n "$(ALERT_EMAIL)" \
		|| { echo "the first deploy needs the address: make cloud-guardrails ALERT_EMAIL=..."; exit 2; }
	@echo "cdk deploy HirestreamMonitoring$(if $(ALERT_EMAIL), with the alert address given)"
	@$(CLOUD_CDK) deploy HirestreamMonitoring --require-approval never \
		$(if $(ALERT_EMAIL),--parameters HirestreamMonitoring:AlertEmail=$(ALERT_EMAIL))

cloud-deploy: ## Deploy STACKS="HirestreamLake ..." and what they need, once the budgets are up
	@test -n "$(STACKS)" || { echo 'name them: make cloud-deploy STACKS="HirestreamCompute"'; exit 2; }
	@$(GUARDRAILS_UP) || { echo "the budgets come first: make cloud-guardrails"; exit 2; }
	$(CLOUD_CDK) deploy $(STACKS) --require-approval never

cloud-destroy: ## Destroy a session's stacks (STACKS=..., default all four), then aws-status
	./infra/stop-emr.sh $(CLOUD_PROFILE)
	$(CLOUD_CDK) destroy $(or $(STACKS),$(SESSION_STACKS)) --force
	./infra/sweep-logs.sh $(CLOUD_PROFILE)
	./infra/sweep-secrets.sh $(CLOUD_PROFILE)
	./infra/status.sh $(CLOUD_PROFILE)

# The salt never appears in the command, the output or a template: `put-salt` reads it from the
# environment `.env` gives it and prints only its fingerprint (ADR-0060).
cloud-salt: ## Put .env's PII salt into SSM as a SecureString for EMR's jobs (free; stays)
	@AWS_PROFILE=$(CLOUD_PROFILE) uv run --env-file .env hirestream cloud put-salt

aws-status: ## Read-only: HireStream's stacks, budgets' spend, strays in any Region (exit 1)
	./infra/status.sh $(CLOUD_PROFILE)

SHELL := /bin/bash
.DEFAULT_GOAL := help

ifneq (,$(wildcard .env))
include .env
export
endif

PROFILES ?= lake
ALL_PROFILES := lake spark stream olap orch bi
COMPOSE := docker compose $(addprefix --profile ,$(PROFILES))

.PHONY: help setup lint format typecheck check test test-integration up up-all down down-all ps buckets topics ch-ddl build spark-smoke gate download chunk bronze test-spark month backfill live bench history slice-process slice-finalize month-sliced focus unfocus measure smoke export-results demo bench-cores site alert-test help-all start stop status open tour

help: ## The showcase commands (make help-all: every target)
	@echo "Lichess Analytics Platform: fresh clone -> running platform -> nothing left on disk"
	@echo ""
	@printf '  \033[36m%-14s\033[0m %s\n' \
		"make demo" "build and start it, process demo months and a 2026 sample, dashboards (~15 min)" \
		"make open" "open the dashboards, Prefect, Spark, ClickHouse and the results site" \
		"make status" "what is running, and the links" \
		"make stop" "stop it (data kept) and restart the other projects' containers" \
		"make start" "start it again after make stop" \
		"make destroy" "delete everything it created (0 GB left), restart the other containers"
	@echo ""
	@echo "  Other projects' containers are stopped while it runs (12 GB of Docker memory) and"
	@echo "  restarted afterwards. Every target: make help-all"

help-all: ## Every target
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

start: focus ## Start the platform again after make stop (stops other projects' containers)

stop: unfocus ## Stop the platform (data kept) and restart the other projects' containers

status: ## What is running, and the links
	@uv run python -m tools.focus status

TOUR_DEPS := --with playwright --with imageio-ffmpeg
tour: ## Record a ~1.5 min video tour of the running platform (after make demo) to ~/Downloads/lichess-tour.mp4 [SHOW=1: watch it]
	@uv run -q $(TOUR_DEPS) python -m playwright install ffmpeg
	uv run -q $(TOUR_DEPS) python -m tools.tour $(if $(SHOW),--show,)

open: ## Open the dashboards, Prefect, Spark, ClickHouse and the results site in the browser
	@uv run python -m tools.focus open

setup: ## Install deps and git hooks
	uv sync
	uv run pre-commit install

lint: ## Ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

format: ## Auto-format
	uv run ruff check --fix .
	uv run ruff format .

typecheck: ## mypy strict
	uv run mypy

check: ## Local gate before every push: lint + typecheck + unit tests
	@$(MAKE) --no-print-directory lint typecheck test

test: ## Run unit tests
	uv run pytest

test-integration: ## Run integration tests against running services
	uv run pytest -m integration

up: ## Start services: make up PROFILES="lake spark"
	@# Object store + bucket/markers first: Spark needs s3a://lake/_spark-events at startup.
	@if echo "$(PROFILES)" | grep -qw lake; then \
		docker compose --profile lake up -d --wait seaweedfs && $(MAKE) --no-print-directory buckets; \
	fi
	$(COMPOSE) up -d --wait
	@if echo "$(PROFILES)" | grep -qw stream; then $(MAKE) --no-print-directory topics; fi
	@if echo "$(PROFILES)" | grep -qw olap; then $(MAKE) --no-print-directory ch-ddl; fi

ch-ddl: ## Apply ClickHouse DDL in clickhouse/ddl/ (idempotent)
	@for f in clickhouse/ddl/*.sql; do \
		docker compose --profile olap exec -T clickhouse sh -c \
			'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --multiquery' < $$f \
		&& echo "ddl $$f: applied"; \
	done

buckets: ## Create the lake bucket and directory markers (idempotent)
	uv run python -m tools.bootstrap_lake

topics: ## Create Kafka topics declared in live/topics.py (idempotent)
	uv run python -m live.topics

SPARK_LOCK_CUTOFF ?= 2026-11-10
spark-lock: ## Lock Spark image Python deps with hashes (only releases before SPARK_LOCK_CUTOFF)
	uv pip compile spark/requirements.in --universal --python-version 3.12 --generate-hashes \
		--exclude-newer $(SPARK_LOCK_CUTOFF) -o spark/requirements.txt

build: ## Build local images (Spark)
	$(COMPOSE) build

spark-smoke: ## Delta round-trip on the cluster: make spark-smoke PROFILES="lake spark"
	$(COMPOSE) run --rm spark-submit spark/jobs/smoke_delta.py

gate: ## Phase 0 gate: Spark writes Delta, ClickHouse reads it (PROFILES="lake spark olap")
	$(COMPOSE) run --rm spark-submit spark/jobs/write_gate_table.py
	uv run pytest -m integration tests/integration/test_clickhouse.py

up-all: ## Start every service (all profiles)
	@$(MAKE) --no-print-directory up PROFILES="$(ALL_PROFILES)"

FOCUS_PROFILES ?= lake spark olap orch bi
focus: ## Only this project on Docker (demo, heavy jobs): stop all other containers (remembered), start ours: make focus [FOCUS_PROFILES="$(ALL_PROFILES)" for live]
	uv run python -m tools.focus pause
	@$(MAKE) --no-print-directory up PROFILES="$(FOCUS_PROFILES)"
	@uv run python -m tools.focus status

unfocus: ## Stop this project and restart exactly the containers `make focus` stopped
	docker compose $(addprefix --profile ,$(ALL_PROFILES)) --profile tools stop
	uv run python -m tools.focus resume

down-all: ## Stop every service (keeps data volumes)
	@$(MAKE) --no-print-directory down PROFILES="$(ALL_PROFILES)"

down: ## Stop services (keeps data volumes)
	$(COMPOSE) down

ps: ## Show service status
	$(COMPOSE) ps

download: ## Download + verify one month: make download M=2013-01
	uv run python -m ingest.download --month $(M)

slice: ## Stream a month into the lake slice by slice (Phase 5): make slice M=2026-10 [SLICE_CHUNKS=100] [AHEAD=1] [CHUNK_MB=256] [MAX_SLICES=n: a sample] [NO_WAIT=1]
	uv run python -m ingest.slicer --month $(M) --slice-chunks $(or $(SLICE_CHUNKS),100) --ahead $(or $(AHEAD),1) --chunk-mb $(or $(CHUNK_MB),256) $(if $(MAX_SLICES),--max-slices $(MAX_SLICES),) $(if $(NO_WAIT),--no-wait,)

chunk: ## Chunk a downloaded month into the lake: make chunk M=2013-01 [KEEP=1] [TARGET_MB=256]
	uv run python -m ingest.chunk --month $(M) --target-mb $(or $(TARGET_MB),256) $(if $(KEEP),--keep-download,)

bronze: preflight ## Bronze job on the cluster: make bronze M=2013-01 PROFILES="lake spark olap"
	$(COMPOSE) run --rm spark-submit spark/jobs/bronze.py --month $(M) --timeout-min $(TIMEOUT_MIN)

silver: preflight ## Silver job on the cluster: make silver M=2013-01 PROFILES="lake spark olap"
	$(COMPOSE) run --rm spark-submit spark/jobs/silver.py --month $(M) --timeout-min $(TIMEOUT_MIN)

golden-extract: ## Regenerate golden fixtures from the lake (review the diff before committing)
	$(COMPOSE) run --rm -T spark-submit spark/jobs/extract_golden.py --months 2013-01 2016-01 \
		| uv run python -m tools.write_golden

annotations: preflight ## Clock + eval stats for a month: make annotations M=2016-01 PROFILES="lake spark olap"
	$(COMPOSE) run --rm spark-submit spark/jobs/annotations.py --month $(M) --timeout-min $(TIMEOUT_MIN)

TIMEOUT_MIN ?= 90
preflight: ## Check the machine can run a Spark job (no other projects, memory, Spark idle)
	@uv run python -m tools.preflight

slice-process: preflight ## One slice of a sliced month, bronze to done (Phase 5): make slice-process M=2026-10 K=0
	@test -n "$(K)" || (echo "usage: make slice-process M=YYYY-MM K=<slice>" && exit 1)
	$(COMPOSE) run --rm spark-submit $(SPARK_CONF) spark/jobs/slice.py --month $(M) --slice $(K) --timeout-min $(TIMEOUT_MIN)

slice-finalize: preflight ## Month-level reconciliation of a sliced month (Phase 5): make slice-finalize M=2026-10
	$(COMPOSE) run --rm spark-submit spark/jobs/finalize.py --month $(M) --timeout-min $(TIMEOUT_MIN)

month-sliced: ## Large month, slice by slice, end to end with Prefect (Phase 5): make month-sliced M=2026-10 [SLICE_CHUNKS=100] [AHEAD=2] [FRESH=1: delete the month's raw/ first]
	@test -n "$(M)" || (echo "usage: make month-sliced M=YYYY-MM" && exit 1)
	@docker stop lichess-spark-history-1 > /dev/null 2>&1 && echo "spark-history stopped for the run (~0.4 GB of memory); start it again: make history" || true
	uv run python -m flows.sliced --month $(M) --slice-chunks $(or $(SLICE_CHUNKS),100) --ahead $(or $(AHEAD),2) $(if $(FRESH),--fresh,) $(if $(MAX_SLICES),--max-slices $(MAX_SLICES),)

history: ## Start the Spark History Server (month-sliced stops it to free memory during a run)
	docker compose --profile lake --profile spark up -d --wait spark-history

maintenance: preflight ## OPTIMIZE/Z-ORDER/VACUUM for a month: make maintenance M=2016-01 PROFILES="lake spark olap"
	$(COMPOSE) run --rm spark-submit spark/jobs/maintenance.py --month $(M) --timeout-min $(TIMEOUT_MIN)

codec-probe: preflight ## Parquet codec sizes for a month on the cluster: make codec-probe M=2016-01 [TABLE=bronze/games_raw]
	$(COMPOSE) run --rm spark-submit spark/jobs/codec_probe.py --month $(M) --table $(or $(TABLE),bronze/games_raw)

raw-cleanup: ## Delete a month's raw chunks once bronze reconciled: make raw-cleanup M=2016-01
	uv run python -m tools.raw_cleanup --month $(M)

recon-report: ## Reconciliation per month vs Lichess published counts: make recon-report FROM=2013-01 TO=2016-12
	uv run python -m tools.recon_report --from $(FROM) --to $(TO) $(if $(REQUIRE_CH),--require-clickhouse,)

bronze-retire: preflight ## Delete bronze of done months (silver reconciled, annotations ok): make bronze-retire FROM=2013-01 TO=2016-12 (or M=)
	$(COMPOSE) run --rm spark-submit spark/jobs/retire.py --from $(or $(FROM),$(M)) --to $(or $(TO),$(M)) --timeout-min $(TIMEOUT_MIN)

lake-compact: ## Make SeaweedFS reclaim deleted space now (volumes with > 20% garbage)
	@# weed shell needs the cluster lock for commands that change volumes
	docker compose --profile lake exec -T seaweedfs sh -c 'printf "lock\nvolume.vacuum -garbageThreshold 0.2\nunlock\n" | weed shell'

destroy: ## Export results, then delete ALL of this project's data: containers, volumes, images, data/ (asks to confirm; ADR-018)
	@read -p "Type 'lichess' to export results, then delete every container, volume and image of this project and data/: " a; \
		[ "$$a" = lichess ] || { echo aborted; exit 1; }
	@echo "== exporting results to docs/results/ first (ClickHouse is started if needed)"
	@$(MAKE) --no-print-directory up PROFILES=olap > /dev/null
	@$(MAKE) --no-print-directory export-results || { echo "export failed: nothing deleted"; exit 1; }
	@df -h . | tail -1 | awk '{print "disk free before: " $$4}'
	docker compose $(addprefix --profile ,$(ALL_PROFILES)) --profile tools down -v --rmi all --remove-orphans
	-@docker rm -f lichess-measure-probe > /dev/null 2>&1
	@# before data/ goes: it holds the list of containers make focus stopped
	-@uv run python -m tools.focus resume
	rm -rf data
	@uv run python -m tools.destroy_check
	@echo "destroyed. Commit docs/results/ if it changed. Rebuild: make demo"

DEMO_MONTHS ?= 2013-01 2013-02 2013-03
DEMO_SAMPLE ?= 2026-10
demo: ## The whole platform from a fresh clone: DEMO_MONTHS + one chunk of DEMO_SAMPLE (clocks, evals), marts, dashboards; LIVE=1 adds 5 min of live games (ADR-018)
	@test -f .env || { cp .env.example .env && echo "created .env from .env.example (local demo passwords)"; }
	uv sync -q
	@$(MAKE) --no-print-directory build PROFILES="lake spark bi"
	@$(MAKE) --no-print-directory focus FOCUS_PROFILES="lake spark olap orch bi$(if $(LIVE), stream,)"
	@for m in $(DEMO_MONTHS); do $(MAKE) --no-print-directory month-sliced M=$$m || exit 1; done
	@$(MAKE) --no-print-directory month-sliced M=$(DEMO_SAMPLE) SLICE_CHUNKS=1 MAX_SLICES=1
	@$(MAKE) --no-print-directory history
	@$(MAKE) --no-print-directory sqlmesh-prod
	@$(MAKE) --no-print-directory dashboards
	@if [ -n "$(LIVE)" ]; then $(MAKE) --no-print-directory live-tracked && $(MAKE) --no-print-directory live MINUTES=5; fi
	@uv run python -m tools.focus status
	@echo "demo ready: make open. When done: make stop (keeps data) or make destroy (0 GB left)"

export-results: ## Export run results, reconciliation, benchmarks, DQ and measure reports to docs/results/ (FR-RS1)
	uv run python -m tools.export_results $(if $(FORCE),--force,)

alert-test: ## Send a test Slack alert (SLACK_WEBHOOK_URL in .env; FR-PF4)
	uv run python -m ops.alerts

site: ## Build the results site from docs/results/ into site/ (published by CI on merge)
	uv run python -m tools.site --out site

ch-load: ## Load a month of silver into core.fct_games with DQ-12 reconciliation: make ch-load M=2016-01
	uv run python -m warehouse.load --month $(M) $(if $(FORCE),--force,)

load-warehouse: ## Prefect: load silver months into ClickHouse, skips loaded months: make load-warehouse FROM=2013-01 TO=2016-12
	uv run python -m flows.warehouse --from $(FROM) --to $(TO)

dashboards: ## Build or update the Superset dashboards from code (bi/dashboards.py)
	uv run python -m bi.dashboards

live-gate: ## Phase 4 gate: live latency p95 < 5 s, uptime >= 99%, replay passed: make live-gate HOURS=6
	uv run python -m tools.live_gate --hours $(or $(HOURS),6)

sample-month: ## Phase 5 planning: measure the first MIB of a month (one Range request): make sample-month M=2026-10 MIB=512 FILE_MIB=29547
	uv run python -m tools.sample_month --month $(M) --mib $(or $(MIB),512) --file-mib $(or $(FILE_MIB),0)

replay-test: ## FR-CH4: live rows replaced by the monthly dump on a scratch copy: make replay-test M=2016-01 N=1000
	uv run python -m tools.replay_test --month $(or $(M),2016-01) --n $(or $(N),1000)

bi-latency: ## Phase 3 gate: Superset query latency p95 < 2 s from ClickHouse query_log: make bi-latency MINUTES=10
	uv run python -m tools.bi_latency --minutes $(or $(MINUTES),10)

sqlmesh-audit: ## Run every SQLMesh audit against prod (FR-SM3)
	cd sqlmesh && uv run sqlmesh audit

sqlmesh-test: ## SQLMesh unit tests (on ClickHouse)
	cd sqlmesh && uv run sqlmesh test

sqlmesh-dev: ## SQLMesh: plan and apply in the dev environment (FR-SM4)
	cd sqlmesh && uv run sqlmesh plan dev --auto-apply --no-prompts

sqlmesh-prod: ## SQLMesh: promote to prod (virtual: unchanged models are not recomputed)
	cd sqlmesh && uv run sqlmesh plan --auto-apply --no-prompts

live: ## Run the live collectors -> Kafka (Ctrl+C stops; MINUTES=360 for a capture window)
	uv run python -m live.run $(if $(MINUTES),--minutes $(MINUTES),)

live-tracked: ## Refresh tracked players (top 100 per speed) -> Kafka + data/live/tracked.json
	uv run python -m live.tracked

profile-bronze: ## Profile bronze headers for a month (evidence for silver rules): make profile-bronze M=2013-01
	$(COMPOSE) run --rm spark-submit spark/jobs/profile_bronze.py --month $(M)

test-spark: ## Spark job tests in the Spark image (local mode, local files)
	@for t in spark/tests/test_*.py; do \
		echo "== $$t"; \
		docker compose --profile lake --profile spark --profile tools run --rm --no-deps spark-submit \
			--master 'local[2]' --conf spark.eventLog.enabled=false $$t || exit 1; \
	done

month: ## Whole pipeline for one month (so far: download -> chunk -> bronze -> silver -> annotations -> bronze-retire -> maintenance -> ch-load): make month M=2016-01
	@test -n "$(M)" || (echo "usage: make month M=YYYY-MM" && exit 1)
	@$(MAKE) --no-print-directory download M=$(M)
	@$(MAKE) --no-print-directory chunk M=$(M)
	@$(MAKE) --no-print-directory bronze M=$(M) PROFILES="lake spark olap"
	@$(MAKE) --no-print-directory raw-cleanup M=$(M)
	@$(MAKE) --no-print-directory silver M=$(M) PROFILES="lake spark olap"
	@$(MAKE) --no-print-directory annotations M=$(M) PROFILES="lake spark olap"
	@$(MAKE) --no-print-directory bronze-retire M=$(M) PROFILES="lake spark olap"
	@$(MAKE) --no-print-directory maintenance M=$(M) PROFILES="lake spark olap"
	@$(MAKE) --no-print-directory ch-load M=$(M)

backfill: ## Prefect backfill, one month at a time, skips complete months: make backfill FROM=2013-01 TO=2016-12
	uv run python -m flows.pipeline --from $(FROM) --to $(TO)


smoke: ## Quick end-to-end check (~3 min): small month, one chunk per slice (2013-01: 3 slices), from scratch, forced ClickHouse load: make smoke [M=2013-01]
	uv run python -m flows.sliced --month $(or $(M),2013-01) --slice-chunks 1 --chunk-mb 8 --fresh --force-load
	@$(MAKE) --no-print-directory recon-report FROM=$(or $(M),2013-01) TO=$(or $(M),2013-01) REQUIRE_CH=1

measure: ## Run a month end to end and measure peak memory, OOM kills, disk, reconciliation: make measure M=2017-01 [TARGET=month-sliced]
	@test -n "$(M)" || (echo "usage: make measure M=YYYY-MM" && exit 1)
	uv run python -m tools.measure --month $(M) --target $(or $(TARGET),month-sliced)

bench-cores: ## BM-4 throughput vs cores per worker, on a real sample of a recent month: make bench-cores [CORES="2 3 4"] [M=2026-10] [SLICE_CHUNKS=10] [LABEL=...]
	uv run python -m benchmarks.bm4_cores --cores $(or $(CORES),2 3 4) --month $(or $(M),2026-10) --slice-chunks $(or $(SLICE_CHUNKS),10) $(if $(LABEL),--label "$(LABEL)",)

bench: ## BM-1 throughput vs month size: make bench MONTHS="2013-01 2016-01" [VARIANT=baseline]
	uv run python -m benchmarks.bm1 --variant $(or $(VARIANT),baseline) $(MONTHS)

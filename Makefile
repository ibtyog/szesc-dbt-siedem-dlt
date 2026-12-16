DB_PATH ?= data/olist.duckdb
RAW_DIR ?= data/raw
BATCHES_DIR ?= data/batches
CUTOFF_DATE ?= 2018-01-01
DBT_FLAGS = --project-dir dbt_project --profiles-dir dbt_project

.PHONY: setup split-batches load-full profile run-batch1 run-batch2 verify demo-reset test-idempotency test

setup:
	uv sync
	uv run dbt deps $(DBT_FLAGS)

split-batches:
	uv run python -m pipelines.split_batches --raw-dir "$(RAW_DIR)" --batches-dir "$(BATCHES_DIR)" --cutoff-date "$(CUTOFF_DATE)"

load-full:
	rm -rf "$(DB_PATH)" "$(DB_PATH).wal" "$(dir $(DB_PATH)).dlt/pipelines"
	uv run python -m pipelines.load_olist --source-dir "$(RAW_DIR)" --db-path "$(DB_PATH)"
	OLIST_DB_PATH="$(abspath $(DB_PATH))" uv run dbt build --exclude source:raw --indirect-selection cautious $(DBT_FLAGS)

profile:
	OLIST_DB_PATH="$(abspath $(DB_PATH))" uv run dbt run --select profiling $(DBT_FLAGS)
	OLIST_DB_PATH="$(abspath $(DB_PATH))" uv run dbt test --select source:raw --indirect-selection cautious $(DBT_FLAGS)

run-batch1:
	uv run python -m pipelines.load_olist --source-dir "$(BATCHES_DIR)/batch_1" --db-path "$(DB_PATH)"
	OLIST_DB_PATH="$(abspath $(DB_PATH))" uv run dbt build --exclude source:raw --indirect-selection cautious $(DBT_FLAGS)

run-batch2:
	uv run python -m pipelines.load_olist --source-dir "$(BATCHES_DIR)/batch_2" --db-path "$(DB_PATH)"
	OLIST_DB_PATH="$(abspath $(DB_PATH))" uv run dbt build --exclude source:raw --indirect-selection cautious $(DBT_FLAGS)

verify:
	uv run python -m pipelines.verify_pipeline --db-path "$(DB_PATH)"

demo-reset:
	rm -rf "$(DB_PATH)" "$(DB_PATH).wal" "$(dir $(DB_PATH)).dlt/pipelines"
	$(MAKE) split-batches
	$(MAKE) run-batch1
	$(MAKE) verify

test-idempotency:
	rm -rf "$(DB_PATH)" "$(DB_PATH).wal" "$(dir $(DB_PATH)).dlt/pipelines" data/snapshots
	mkdir -p data/snapshots
	$(MAKE) split-batches
	$(MAKE) run-batch1
	uv run python -m pipelines.verify_pipeline --db-path "$(DB_PATH)" --save-snapshot data/snapshots/m1.json
	$(MAKE) run-batch2
	uv run python -m pipelines.verify_pipeline --db-path "$(DB_PATH)" --save-snapshot data/snapshots/m2.json
	$(MAKE) run-batch2
	uv run python -m pipelines.verify_pipeline --db-path "$(DB_PATH)" --compare-snapshot data/snapshots/m2.json
	rm -rf data/snapshots

test:
	uv run pytest -v

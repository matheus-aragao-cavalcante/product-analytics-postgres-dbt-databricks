PYTHON ?= .venv/bin/python
DBT ?= $(abspath .venv/bin/dbt)
MF ?= $(abspath .venv/bin/mf)
RUFF ?= .venv/bin/ruff
PYTEST ?= .venv/bin/pytest
DBT_DIR ?= dbt
TARGET ?= dev

.PHONY: setup synth extract upload deps stage build test ci docs clean

setup:
	uv venv .venv --python 3.12
	uv pip install --python $(PYTHON) -r requirements.txt -r requirements-dev.txt
	$(MAKE) deps

synth:
	$(PYTHON) -m ingestion synth --target landing

extract:
	$(PYTHON) -m ingestion extract --landing local

upload:
	$(PYTHON) -m ingestion upload

deps:
	cd $(DBT_DIR) && $(DBT) deps

stage:
	cd $(DBT_DIR) && $(DBT) run-operation stage_landing --target $(TARGET)

build:
	cd $(DBT_DIR) && $(DBT) run --empty --target $(TARGET) && $(DBT) build --target $(TARGET)

test:
	$(RUFF) check .
	$(PYTEST) -q

ci:
	$(RUFF) check .
	$(PYTHON) scripts/validate_bundle.py
	$(PYTEST) -q
	$(PYTHON) -m ingestion synth --target landing
	cd $(DBT_DIR) && $(DBT) deps
	cd $(DBT_DIR) && $(DBT) parse --target databricks --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
	cd $(DBT_DIR) && $(DBT) parse --target ci --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
	cd $(DBT_DIR) && $(DBT) run-operation stage_landing --target ci
	cd $(DBT_DIR) && $(DBT) run --empty --target ci
	cd $(DBT_DIR) && $(DBT) build --target ci
	cd $(DBT_DIR) && DBT_PROFILES_DIR=. DBT_TARGET=ci $(MF) validate-configs
	cd $(DBT_DIR) && DBT_PROFILES_DIR=. DBT_TARGET=ci $(MF) query --metrics activation_rate
	cd $(DBT_DIR) && $(DBT) docs generate --target ci
	# Keep compiled DuckDB unit-test SQL out of the Databricks SQL check.
	$(PYTHON) scripts/dbx_offline_compile.py --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR) --target databricks --target-path "$(abspath $(DBT_DIR)/target/databricks)"
	$(PYTHON) scripts/check_databricks_sql.py $(DBT_DIR)/target/databricks/compiled

docs:
	cd $(DBT_DIR) && $(DBT) docs generate --target $(TARGET)

clean:
	rm -rf data/ $(DBT_DIR)/target $(DBT_DIR)/logs $(DBT_DIR)/*.duckdb $(DBT_DIR)/*.duckdb.wal .pytest_cache .ruff_cache

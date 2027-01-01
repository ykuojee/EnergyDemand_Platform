.PHONY: setup setup-compliance test test-compliance test-ml test-delta-lock test-delta-recovery test-delta-airflow-lock test-spark test-postgres test-kafka-recovery migrate reader monitor-role dashboard-up up-orchestration up-nifi up-ml up-monitoring verify-monitoring verify-services verify-cube verify-catalog nifi-bridge delta-bronze delta-silver-chain verify-delta-silver delta-gold-chain delta-warehouse backfill refresh bronze silver silver-candidate gold warehouse-load verify-gold-warehouse reconcile reconcile-watch verify-silver stream sink structured watermark watermark-restore up down status
PYTHON ?= python3.11

setup:
	$(PYTHON) -m venv .venv
	.venv/bin/pip install -r requirements/phase1-lock.txt
	.venv/bin/pip install -r requirements/dashboard-lock.txt

setup-compliance:
	$(PYTHON) -m venv .venv-compliance
	.venv-compliance/bin/pip install -r requirements/compliance-lock.txt

test-compliance:
	PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_gx_quality.py tests/integration/test_spark_atl.py::test_gx_gate_prevents_publication_on_failure tests/integration/test_delta_bronze.py tests/integration/test_delta_bronze_silver.py tests/integration/test_delta_silver.py tests/integration/test_delta_gold.py tests/integration/test_delta_chain_gold.py tests/integration/test_delta_publication.py tests/integration/test_delta_warehouse.py

test-ml:
	PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_ml_features.py tests/integration/test_ml_backtest.py

.PHONY: forecast
forecast:
	PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 .venv-compliance/bin/python -m energy.ml.predict --run $(RUN) $(if $(ALLOW_PARTIAL),--allow-partial,)

test-delta-lock:
	RUN_POSTGRES_TEST=1 PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_delta_lock_live.py

test-delta-recovery:
	RUN_DELTA_MINIO_TEST=1 PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_delta_recovery_live.py

test-delta-airflow-lock:
	RUN_AIRFLOW_LOCK_TEST=1 PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_delta_lock_container_live.py

up:
	docker compose --profile core up -d --wait

up-orchestration:
	docker compose --profile core --profile orchestration up -d --build --wait
	$(MAKE) migrate

up-nifi:
	docker compose --profile core --profile nifi up -d nifi

up-ml:
	docker compose --profile ml up -d --build --wait mlflow

up-monitoring:
	docker compose --profile core up -d --wait postgres
	$(MAKE) migrate
	$(MAKE) reader
	$(MAKE) monitor-role
	docker compose --profile core --profile monitoring up -d grafana service-monitor

monitor-role:
	PYTHONPATH=src .venv/bin/python -m energy.warehouse.monitor_role

verify-monitoring:
	.venv/bin/python scripts/verify_grafana.py

verify-services:
	.venv/bin/python scripts/verify_services.py

verify-cube:
	.venv/bin/python scripts/verify_cube.py

verify-catalog:
	PYTHONPATH=src .venv/bin/python scripts/verify_catalog.py

nifi-bridge:
	PYTHONPATH=src .venv/bin/python -m energy.ingestion.nifi_bridge

delta-bronze:
	PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.delta_bronze

delta-silver-chain:
	PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.delta_bronze_silver --bronze $(BRONZE)

verify-delta-silver:
	PYTHONPATH=src .venv-compliance/bin/python scripts/verify_delta_silver.py --run $(SILVER_RUN) --reference $(REFERENCE)

delta-gold-chain:
	PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.delta_chain_gold --silver-run $(SILVER_RUN) --reference $(REFERENCE)

delta-warehouse:
	PYTHONPATH=src .venv-compliance/bin/python -m energy.warehouse.delta_loader --silver-run $(SILVER_RUN) --gold-prefix $(GOLD_PREFIX)

migrate:
	PYTHONPATH=src .venv/bin/python -m energy.warehouse.migrate

reader:
	PYTHONPATH=src .venv/bin/python -m energy.warehouse.reader

dashboard-up:
	docker compose --profile core up -d --wait postgres
	$(MAKE) migrate
	$(MAKE) reader
	docker compose --profile core --profile dashboard build api dashboard
	docker compose --profile core --profile dashboard up -d --wait api dashboard

down:
	docker compose --profile core down

test:
	PYTHONPATH=src .venv/bin/pytest -q tests/unit

test-spark:
	PYTHONPATH=src .venv/bin/pytest -q tests/integration/test_spark_atl.py tests/integration/test_gold.py tests/integration/test_ml_features.py

test-kafka-recovery:
	RUN_KAFKA_OUTAGE_TEST=1 PYTHONPATH=src .venv/bin/pytest -q -s tests/integration/test_kafka_recovery_live.py

test-postgres:
	RUN_POSTGRES_TEST=1 PYTHONPATH=src .venv/bin/pytest -q tests/integration/test_warehouse_live.py

backfill:
	PYTHONPATH=src $(PYTHON) -m energy.ingestion.backfill --start $(START) --end $(END)

refresh:
	PYTHONPATH=src $(PYTHON) -m energy.ingestion.refresh --overlap-hours $(or $(OVERLAP_HOURS),48)

bronze:
	PYTHONPATH=src .venv/bin/python -m energy.ingestion.bronze

silver-candidate:
	PYTHONPATH=src .venv/bin/python -m energy.processing.snapshot

silver: silver-candidate

reconcile:
	PYTHONPATH=src .venv/bin/python -m energy.processing.snapshot --include-stream

reconcile-watch:
	PYTHONPATH=src .venv/bin/python -m energy.processing.reconcile_worker --interval $(or $(INTERVAL),60) $(if $(ONCE),--once,)

.PHONY: delta-watch
delta-watch:
	PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.delta_worker --interval $(or $(INTERVAL),60) $(if $(ONCE),--once,) $(if $(CYCLES),--max-cycles $(CYCLES),)

verify-silver:
	PYTHONPATH=src .venv/bin/python scripts/verify_silver.py $(SNAPSHOT)

gold:
	PYTHONPATH=src .venv/bin/python -m energy.processing.publish_gold --snapshot $(SNAPSHOT)

warehouse-load:
	PYTHONPATH=src .venv/bin/python -m energy.warehouse.loader --snapshot $(SNAPSHOT)

verify-gold-warehouse:
	PYTHONPATH=src .venv/bin/python scripts/verify_gold_warehouse.py $(GOLD)

stream:
	PYTHONPATH=src .venv/bin/python -m energy.ingestion.stream --mode $(MODE) $(if $(FILE),--file $(FILE),)

sink:
	PYTHONPATH=src .venv/bin/python -m energy.ingestion.kafka_sink

structured:
	PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=$(CURDIR)/.venv/bin/python .venv/bin/spark-submit --conf spark.ui.enabled=false --conf spark.jars.ivy=$(CURDIR)/data/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 src/energy/processing/structured_stream.py $(if $(ONCE),--available-now,)

watermark:
	PYTHONPATH=src .venv/bin/python -m energy.processing.watermark --mode $(MODE) --hours $(or $(HOURS),24) $(if $(ONCE),--available-now,)

watermark-restore:
	PYTHONPATH=src .venv/bin/python -m energy.processing.watermark_restore

status:
	@cat STATUS.md

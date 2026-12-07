SHELL := /bin/bash
DC    := docker compose

JOB      ?= ingest_normalize
JOB_DIR  ?= jobs
RAW_CSV  ?= Global_Landslide_Catalog_Export_rows.csv
LANDING  ?= /landslide/landing/glc/export=2016-03-07
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo nogit)

ifndef RUN_ID
RUN_ID := $(shell date -u +%Y%m%dT%H%M%SZ)-$(GIT_COMMIT)
endif
export RUN_ID

ifndef GIT_DIRTY
GIT_DIRTY := $(shell test -z "$$(git status --porcelain -- . ':(exclude)results' 2>/dev/null)" && echo false || echo true)
endif
export GIT_DIRTY

-include .env
CONFIG_VARS := SPARK_BASE_IMAGE ICEBERG_VERSION HADOOP_VERSION HADOOP_JRE_IMAGE \
               CLICKHOUSE_IMAGE UV_VERSION NAMENODE_CPUS NAMENODE_MEM DATANODE_CPUS \
               DATANODE_MEM SPARK_MASTER_CPUS SPARK_MASTER_MEM SPARK_WORKER_CPUS \
               SPARK_WORKER_MEM SPARK_WORKER_CORES SPARK_WORKER_MEMORY CLICKHOUSE_CPUS \
               CLICKHOUSE_MEM
INPUT_SHA256 := $(shell awk '$$2=="$(RAW_CSV)"{print $$1}' data/raw/SHA256SUMS 2>/dev/null)
CONFIG_ENV := $(foreach v,$(CONFIG_VARS),-e $(v)=$($(v))) -e INPUT_SHA256=$(INPUT_SHA256)

BENCH_SFS   ?= 1 100
QUERIES     := $(shell sed -n 's/^-- \(Q[0-9a-z]*\):.*/\1/p' bench/queries.sql)
SPARK_ARMS  := arm_a arm_b
CH_ARMS     := arm_c arm_c_zstd arm_c_prime
SAMPLE      := .venv/bin/python bench/sample_stats.py
STARTUP     := PYTHONPATH=jobs .venv/bin/python bench/spark_startup.py
REPORT      := .venv/bin/python bench/report.py

.PHONY: init build up down nuke ps logs hdfs-init smoke fetch notebook test lint \
        submit land ingest scale verify smoke-iceberg load-a load-b load-c load-cz load-cp \
        parity row-parity footprint p2 verify-queries bench-spark bench-ch spark-startup ops report

init:
	@git rev-parse --git-dir >/dev/null 2>&1 || git init -q
	uv sync
	mkdir -p data/raw results/runs results/spark-events
	chmod a+rwx results/spark-events results/runs

build:
	$(DC) build

up:
	$(DC) up -d --build --wait
	$(MAKE) hdfs-init

down:
	$(DC) down

nuke:
	$(DC) down -v

ps:
	$(DC) ps

logs:
	$(DC) logs -f --tail=100

hdfs-init:
	$(DC) exec -T namenode bash -c '\
	  hdfs dfs -mkdir -p /tmp /landslide/landing /landslide/quarantine /landslide/canonical \
	                     /landslide/arm_a /landslide/warehouse && \
	  hdfs dfs -chmod 1777 /tmp && \
	  hdfs dfs -chown -R spark:spark /landslide'

smoke:
	./scripts/smoke.sh

fetch:
	./scripts/fetch_raw.sh

notebook:
	uv run jupyter lab notebooks/

test:
	uv run pytest

lint:
	uv run ruff check .

submit:
	$(DC) exec -e GIT_COMMIT=$(GIT_COMMIT) -e GIT_DIRTY=$(GIT_DIRTY) -e RUN_ID=$(RUN_ID) $(CONFIG_ENV) \
		-e CLICKHOUSE_USER=$(CLICKHOUSE_USER) -e CLICKHOUSE_PASSWORD=$(CLICKHOUSE_PASSWORD) \
		$(BENCH_ENV) spark-master /opt/spark/bin/spark-submit /workspace/$(JOB_DIR)/$(JOB).py

land:
	$(DC) exec -T namenode bash -c '\
	  hdfs dfs -mkdir -p "$(LANDING)" && \
	  hdfs dfs -put -f /staging/$(RAW_CSV) "$(LANDING)/glc.csv" && \
	  hdfs dfs -chmod -R a-w "$(LANDING)" && \
	  echo "hdfs sha256: $$(hdfs dfs -cat "$(LANDING)/glc.csv" | sha256sum)"'
	@echo "local sha256: $$(shasum -a 256 data/raw/$(RAW_CSV))"

ingest:
	$(MAKE) submit JOB=ingest_normalize

scale:
	$(MAKE) submit JOB=scale_up

verify:
	$(MAKE) submit JOB=verify

smoke-iceberg:
	./scripts/smoke_iceberg.sh

load-a:
	$(MAKE) submit JOB_DIR=loaders JOB=arm_a

load-b:
	$(MAKE) submit JOB_DIR=loaders JOB=arm_b

load-c:
	$(MAKE) submit JOB_DIR=loaders JOB=arm_c

load-cz:
	$(MAKE) submit JOB_DIR=loaders JOB=arm_c_zstd

load-cp:
	$(MAKE) submit JOB_DIR=loaders JOB=arm_c_prime

parity:
	$(MAKE) submit JOB_DIR=parity JOB=check_parity

row-parity:
	$(MAKE) submit JOB_DIR=parity JOB=row_parity

verify-queries:
	$(MAKE) submit JOB_DIR=bench JOB=verify_queries

bench-spark:
	@$(SAMPLE) sample $(RUN_ID) & trap "kill $$!" EXIT; \
	for sf in $(BENCH_SFS); do \
	  for arm in $(SPARK_ARMS); do for q in $(QUERIES); do \
	    $(DC) restart spark-worker && $(DC) up -d --wait spark-worker && \
	    $(MAKE) submit JOB_DIR=bench JOB=run_spark \
	      BENCH_ENV="-e BENCH_SF=$$sf -e BENCH_MODE=cold -e BENCH_ARMS=$$arm -e BENCH_QUERIES=$$q" \
	      || exit 1; \
	  done; done; \
	  $(MAKE) submit JOB_DIR=bench JOB=run_spark \
	    BENCH_ENV="-e BENCH_SF=$$sf -e BENCH_MODE=warm" || exit 1; \
	done; sleep 2
	$(SAMPLE) summarize $(RUN_ID)

spark-startup:
	$(STARTUP)

ops:
	$(MAKE) submit JOB_DIR=bench JOB=ops_tests

report:
	$(REPORT) --queries $(QUERIES_RUN) --phase2 $(PHASE2_RUN) --rowparity $(ROWPARITY_RUN) \
	  $(if $(OPS_RUN),--ops $(OPS_RUN))

bench-ch:
	@$(SAMPLE) sample $(RUN_ID) & trap "kill $$!" EXIT; \
	for sf in $(BENCH_SFS); do \
	  for arm in $(CH_ARMS); do for q in $(QUERIES); do \
	    $(DC) restart clickhouse && $(DC) up -d --wait clickhouse && \
	    $(MAKE) submit JOB_DIR=bench JOB=run_clickhouse \
	      BENCH_ENV="-e BENCH_SF=$$sf -e BENCH_MODE=cold -e BENCH_ARMS=$$arm -e BENCH_QUERIES=$$q" \
	      || exit 1; \
	  done; done; \
	  $(MAKE) submit JOB_DIR=bench JOB=run_clickhouse \
	    BENCH_ENV="-e BENCH_SF=$$sf -e BENCH_MODE=warm" || exit 1; \
	done; sleep 2
	$(SAMPLE) summarize $(RUN_ID)

footprint:
	$(MAKE) submit JOB_DIR=loaders JOB=footprint

p2:
	$(MAKE) smoke-iceberg
	$(MAKE) load-a
	$(MAKE) load-b
	$(MAKE) load-c
	$(MAKE) load-cz
	$(MAKE) load-cp
	$(MAKE) footprint
	$(MAKE) parity

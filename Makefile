SHELL := /bin/bash
DC    := docker compose

JOB      ?= ingest_normalize
RAW_CSV  ?= Global_Landslide_Catalog_Export_rows.csv
LANDING  ?= /landslide/landing/glc/export=2016-03-07
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo nogit)

ifndef RUN_ID
RUN_ID := $(shell date -u +%Y%m%dT%H%M%SZ)-$(GIT_COMMIT)
endif
export RUN_ID

-include .env
CONFIG_VARS := SPARK_BASE_IMAGE ICEBERG_VERSION HADOOP_VERSION HADOOP_JRE_IMAGE \
               CLICKHOUSE_IMAGE UV_VERSION NAMENODE_CPUS NAMENODE_MEM DATANODE_CPUS \
               DATANODE_MEM SPARK_MASTER_CPUS SPARK_MASTER_MEM SPARK_WORKER_CPUS \
               SPARK_WORKER_MEM SPARK_WORKER_CORES SPARK_WORKER_MEMORY CLICKHOUSE_CPUS \
               CLICKHOUSE_MEM
INPUT_SHA256 := $(shell awk '$$2=="$(RAW_CSV)"{print $$1}' data/raw/SHA256SUMS 2>/dev/null)
CONFIG_ENV := $(foreach v,$(CONFIG_VARS),-e $(v)=$($(v))) -e INPUT_SHA256=$(INPUT_SHA256)

.PHONY: init build up down nuke ps logs hdfs-init smoke fetch notebook test lint \
        submit land ingest scale verify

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
	$(DC) exec -e GIT_COMMIT=$(GIT_COMMIT) -e RUN_ID=$(RUN_ID) $(CONFIG_ENV) spark-master \
	  /opt/spark/bin/spark-submit /workspace/jobs/$(JOB).py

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

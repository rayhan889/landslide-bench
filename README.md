# Landslide Benchmark

Compares storage options for the NASA Global Landslide Catalog. Phase 1 turns the raw CSV into one clean Parquet dataset on HDFS at two sizes: SF1 (11,033 rows) and SF100 (1,103,300 rows). Phase 2 loads that same data into four storage arms and proves they hold identical data. Every arm loads from the canonical files only.

![Benchmark Architecture](image.png)

## Folder structure

```
compose.yaml    Starts all services on one machine
Makefile        Short commands: up, down, smoke, ingest, scale, verify, p2
.env.example    Template for .env: image versions and CPU and memory limits
pyproject.toml  Python packages, locked in uv.lock
conf/           Hadoop, Spark and ClickHouse settings
data/           Raw downloaded files, not stored in git
docker/         Dockerfiles for the Hadoop and Spark images
docs/           Data dictionary and the decisions log
jobs/           Spark jobs for ingest, scale up and verify, plus shared helpers
loaders/        One loader per storage arm, and the storage footprint job
parity/         Golden aggregates in Spark and ClickHouse SQL, the parity check and row-level parity
bench/          Phase 3 query suite, query runners and the host-side resource sampler
scripts/        Smoke tests that check the stack and Iceberg work
tests/          Unit tests, run with make test
results/        Run records and Spark event logs
```

Copy `.env.example` to `.env` before the first `make up`.

## Phase 2 arms

| Arm | Storage                                     | Loaded by      |
| --- | ------------------------------------------- | -------------- |
| A   | HDFS + Parquet, partitioned by `event_year` | `make load-a`  |
| B   | Iceberg + Parquet                           | `make load-b`  |
| C   | ClickHouse MergeTree                        | `make load-c`  |
| C-zstd | ClickHouse MergeTree, ZSTD(3) on every column | `make load-cz` |
| C′  | ClickHouse reading arm B's Iceberg files    | `make load-cp` |

`make footprint` measures storage size, `make parity` compares every arm with the Phase 1 golden files, and `make p2` runs everything in order. `make row-parity` compares every arm with the canonical files row by row.

## Phase 3 query suite

`bench/queries.sql` holds Q1–Q8 once, and both engines run the same text. `make verify-queries` runs every query on every arm and stores the agreed results as the `expected` block of `queries.json`. `make bench-spark` and `make bench-ch` then time each query once cold and 5 times warm. Every result is checked against `expected`, and a wrong result has its time dropped. Set `BENCH_SFS=1` for a quick dry run.

`make spark-startup` times 5 fresh `spark-submit` runs of Q1. `make ops` runs the operations tests T1 to T3 on `ops_*` copies at SF100. `make report QUERIES_RUN=... PHASE2_RUN=... ROWPARITY_RUN=... OPS_RUN=...` turns the run folders into `results/report/phase3_results.md` and two SVG charts. The Phase 3 decisions are in `docs/decisions_phase3.md`.

While a benchmark runs, `bench/sample_stats.py` runs on the host. It polls the Docker Engine API every 0.5 s and writes `resources.json`, with peak CPU and memory per query run.

## Tech stack

Docker and Docker Compose: run everything on one machine
Apache Hadoop 3.4.1 (HDFS): file storage
Apache Spark 4.0.2 with PySpark: data processing
Apache Iceberg 1.11.0: table format, used by arms B and C′
ClickHouse 26.8: database, used by arms C and C′
Python 3.12 with uv: language and package manager
h3, pandas and pyarrow: location cells and data handling
Make: short commands for each step

# Landslide Storage Benchmark: Phase 3 results

Run ids: `queries` = `20261207T070851Z-f060b94`, `phase2` = `20261207T121304Z-68cc8b5`, `rowparity` = `20261207T121911Z-68cc8b5`, `ops` = `20261207T125309Z-aa7143f`. Every number below comes from these folders under `results/runs/`.

## 1. Setup

One host. Docker VM with 8 GB. Spark and ClickHouse each get 4 CPUs and 6 GB (limits below). One engine runs at a time.

- CLICKHOUSE_CPUS: `4`
- CLICKHOUSE_IMAGE: `clickhouse/clickhouse-server:26.8`
- CLICKHOUSE_MEM: `6g`
- DATANODE_CPUS: `1`
- DATANODE_MEM: `1536m`
- HADOOP_JRE_IMAGE: `eclipse-temurin:11-jre-jammy`
- HADOOP_VERSION: `3.4.1`
- ICEBERG_VERSION: `1.11.0`
- NAMENODE_CPUS: `1`
- NAMENODE_MEM: `1g`
- SPARK_BASE_IMAGE: `apache/spark:4.0.2-scala2.13-java17-ubuntu`
- SPARK_MASTER_CPUS: `1`
- SPARK_MASTER_MEM: `2g`
- SPARK_VERSION: `4.0.2`
- SPARK_WORKER_CORES: `3`
- SPARK_WORKER_CPUS: `3`
- SPARK_WORKER_MEM: `4g`
- SPARK_WORKER_MEMORY: `3g`
- UV_VERSION: `0.11.32`
- git dirty flag of the suite run: `False`

## 2. Data and parity (run `20261207T121304Z-68cc8b5`, `20261207T121911Z-68cc8b5`)

| Arm | Aggregate SF1 | Aggregate SF100 | Row-level SF1 | Row-level SF100 |
| --- | --- | --- | --- | --- |
| A | pass | pass | pass | pass |
| B | pass | pass | pass | pass |
| C | pass | pass | pass | pass |
| C-zstd | pass | pass | pass | pass |
| C′ | pass | pass | pass | pass |

## 3. Load cost and footprint (run `20261207T121304Z-68cc8b5`)

Load seconds are the median of 3. Arm C and C-zstd show insert + optimize. C′ has no data of its own, so its footprint is zero.

| Arm | SF1 MB | SF100 MB | SF1 load s | SF100 load s |
| --- | --- | --- | --- | --- |
| Canonical | 2.0 | 27.7 | – | – |
| A | 2.3 | 26.5 | 2.05 | 3.20 |
| B | 2.4 | 26.6 | 3.25 | 4.64 |
| C | 3.7 | 47.3 | 0.05 + 0.04 | 0.80 + 0.51 |
| C-zstd | 2.5 | 28.2 | 0.05 + 0.05 | 0.90 + 0.60 |
| C′ | – | – | 0.00 | 0.00 |

![SF100 size on disk](footprint_sf100.svg)

## 4. Query latency (run `20261207T070851Z-f060b94`)

Each cell: warm median [min–max] / cold, in ms. Cold is process-cold (restart, then one run).

### SF100

![SF100 warm median latency](latency_sf100.svg)

| Query | A | B | C | C-zstd | C′ |
| --- | --- | --- | --- | --- | --- |
| Q1 | 100 [84–174] / 3046 | 54 [32–73] / 2668 | 1.0 [0.8–1.1] / 1.9 | 1.0 [0.8–1.8] / 1.9 | 1.8 [1.8–2.1] / 11 |
| Q2 | 208 [182–278] / 3743 | 226 [169–400] / 3855 | 4.7 [3.7–5.2] / 22 | 4.9 [4.6–7.4] / 19 | 13 [13–16] / 38 |
| Q3a | 159 [106–174] / 3598 | 116 [102–196] / 4190 | 3.2 [2.6–4.3] / 6.3 | 3.0 [2.7–3.3] / 9.4 | 6.7 [6.3–12] / 15 |
| Q3b | 111 [96–143] / 2946 | 52 [34–86] / 2600 | 1.0 [0.9–1.1] / 2.1 | 1.0 [0.9–1.1] / 2.2 | 3.5 [3.3–5.1] / 8.8 |
| Q4 | 162 [136–238] / 3720 | 189 [132–219] / 4104 | 5.9 [4.8–7.2] / 13 | 5.1 [4.7–5.4] / 14 | 14 [13–19] / 28 |
| Q5 | 146 [122–229] / 4035 | 134 [116–210] / 4325 | 3.3 [3.0–4.2] / 8.5 | 3.0 [2.8–3.3] / 6.6 | 8.8 [7.8–12] / 18 |
| Q6 | 295 [268–344] / 4641 | 222 [189–279] / 4569 | 31 [29–43] / 63 | 31 [29–32] / 67 | 39 [37–47] / 102 |
| Q7 | 126 [111–211] / 3302 | 118 [111–166] / 3303 | 25 [25–26] / 54 | 27 [26–35] / 40 | 22 [21–25] / 48 |
| Q8 | 133 [118–158] / 3499 | 140 [124–168] / 3764 | 3.7 [3.5–4.4] / 23 | 5.8 [5.2–5.9] / 26 | 11 [10–12] / 28 |

### SF1

| Query | A | B | C | C-zstd | C′ |
| --- | --- | --- | --- | --- | --- |
| Q1 | 121 [76–284] / 3229 | 62 [35–90] / 2581 | 0.9 [0.7–1.2] / 1.1 | 1.0 [0.7–1.1] / 1.2 | 1.7 [1.6–1.8] / 11 |
| Q2 | 164 [134–245] / 3267 | 193 [145–205] / 3814 | 1.8 [1.7–2.3] / 8.5 | 1.9 [1.7–2.4] / 9.5 | 5.8 [5.7–6.3] / 21 |
| Q3a | 147 [121–255] / 3405 | 145 [117–192] / 4001 | 1.8 [1.5–2.4] / 7.9 | 1.7 [1.5–2.6] / 4.9 | 4.6 [4.0–8.4] / 8.9 |
| Q3b | 122 [86–183] / 2850 | 34 [28–113] / 2801 | 0.9 [0.7–1.3] / 6.3 | 0.8 [0.7–1.4] / 2.9 | 3.1 [2.8–4.0] / 8.5 |
| Q4 | 167 [131–195] / 3357 | 161 [127–223] / 4202 | 2.1 [1.9–2.4] / 7.6 | 2.2 [2.0–2.8] / 4.8 | 8.3 [7.6–10] / 24 |
| Q5 | 202 [133–290] / 3791 | 130 [111–189] / 4150 | 2.1 [1.9–2.2] / 3.8 | 2.1 [1.9–2.3] / 5.1 | 5.6 [5.5–6.0] / 9.8 |
| Q6 | 189 [179–236] / 3717 | 189 [157–369] / 4464 | 3.3 [3.2–4.3] / 7.4 | 3.5 [2.9–4.4] / 8.5 | 9.0 [8.5–9.8] / 33 |
| Q7 | 103 [70–130] / 2902 | 101 [60–114] / 3682 | 9.2 [9.1–9.9] / 11 | 9.9 [9.5–12] / 11 | 12 [12–14] / 24 |
| Q8 | 150 [112–202] / 2955 | 104 [93–135] / 3525 | 2.7 [2.3–4.0] / 6.9 | 2.7 [2.5–3.3] / 8.0 | 6.5 [6.0–8.4] / 14 |

Spark start-up, reported once and kept out of the numbers above: Fresh `spark-submit` of Q1 on arm A, submit to exit, 5 runs each. SF1: median 7.7 s, SF100: median 7.8 s

## 5. Work and resources (run `20261207T070851Z-f060b94`)

Rows read by the scan (SF100, first warm run). Spark also shows files read. Spark Q2 shows more rows than the table holds (1,103,300). A final ORDER BY over the scan probably makes Spark read the input a second time to sample range bounds. This is not verified, so treat Spark rows read for Q2 as unreliable.

| Query | A | B | C | C-zstd | C′ |
| --- | --- | --- | --- | --- | --- |
| Q1 | 1,103,300 rows, 21 files | 1 rows, 0 files | 1 rows | 1 rows | 1 rows |
| Q2 | 1,699,600 rows, 21 files | 1,922,582 rows, 14 files | 1,100,100 rows | 1,100,100 rows | 282 rows |
| Q3a | 365,400 rows, 3 files | 365,400 rows, 4 files | 365,400 rows | 365,400 rows | 365,400 rows |
| Q3b | 2,700 rows, 6 files | 1 rows, 0 files | 6 rows | 6 rows | 2,700 rows |
| Q4 | 1,103,300 rows, 21 files | 1,103,300 rows, 23 files | 1,103,300 rows | 1,103,300 rows | 1,103,300 rows |
| Q5 | 221,300 rows, 21 files | 874,411 rows, 12 files | 132,372 rows | 132,372 rows | 35,500 rows |
| Q6 | 1,100,200 rows, 21 files | 1,103,300 rows, 23 files | 1,103,300 rows | 1,103,300 rows | 446,800 rows |
| Q7 | 153,600 rows, 1 files | 153,600 rows, 1 files | 291,543 rows | 291,543 rows | 154,600 rows |
| Q8 | 564,000 rows, 21 files | 1,098,800 rows, 13 files | 1,098,800 rows | 1,098,800 rows | 12,669 rows |

ClickHouse memory used by the query (SF100, MB, from `system.query_log`).

| Query | C MB | C-zstd MB | C′ MB |
| --- | --- | --- | --- |
| Q1 | 5 | 5 | 5 |
| Q2 | 5 | 6 | 37 |
| Q3a | 5 | 5 | 17 |
| Q3b | 5 | 5 | 5 |
| Q4 | 8 | 7 | 31 |
| Q5 | 5 | 5 | 26 |
| Q6 | 132 | 109 | 206 |
| Q7 | 22 | 22 | 11 |
| Q8 | 5 | 5 | 32 |

Peak CPU and container memory of the Spark worker during the cold run (SF100). A cold run lasts 3 to 5 s, so it spans several 0.5 s samples. ClickHouse queries are shorter than one sample, so container CPU is not reported per query. The memory table above is the per-query figure for ClickHouse.

| Query | A | B |
| --- | --- | --- |
| Q1 | 177% / 485 MB | 139% / 441 MB |
| Q2 | 256% / 602 MB | 287% / 513 MB |
| Q3a | 209% / 524 MB | 202% / 463 MB |
| Q3b | 152% / 469 MB | 103% / 384 MB |
| Q4 | 282% / 595 MB | 271% / 675 MB |
| Q5 | 281% / 539 MB | 244% / 619 MB |
| Q6 | 273% / 576 MB | 239% / 596 MB |
| Q7 | 189% / 483 MB | 200% / 473 MB |
| Q8 | 258% / 501 MB | 227% / 509 MB |

## 6. Operations (run `20261207T125309Z-aa7143f`)

Time of the change itself: median [min–max] of 3 repetitions, each on freshly built copies. Counts and footprint come from the last repetition.

| Test | A | B | C | C′ |
| --- | --- | --- | --- | --- |
| T1 add column | 3.60 s [3.41 s–3.93 s] · count correct | 0.46 s [88 ms–0.46 s] · count correct | 8 ms [8 ms–41 ms] · count correct | sees change after table is created again |
| T2 delete one country | 2.90 s [2.45 s–3.22 s] · count correct | 2.32 s [0.74 s–3.83 s] · count correct | 0.26 s [63 ms–0.94 s] · + 0.61 s [0.56 s–0.68 s] optimize · count correct | sees change as is |
| T3 read before T2 | not supported | 0.11 s [42 ms–0.12 s] · count correct | not supported | 4 ms [3 ms–4 ms] · count correct |

![Write operation time](ops_time_sf100.svg)

Change in footprint:

| Test | A | B | C |
| --- | --- | --- | --- |
| T1 | +26.5 MB, 21 files written | +0.00 MB, +0 files | +0.00 MB, +0 parts |
| T2 | -0.54 MB, -1 files | +0.06 MB, +14 files | -1.03 MB, +0 parts |

![Q1 latency after each operation](ops_read_q1_sf100.svg)
![Q4 latency after each operation](ops_read_q4_sf100.svg)

Warm median latency of Q1, Q4, Q5 after each test:

| Arm | Query | Baseline ms | After T1 ms | After T2 ms | After optimize ms |
| --- | --- | --- | --- | --- | --- |
| A | Q1 | 122 | 73 | 65 | – |
| A | Q4 | 179 | 138 | 125 | – |
| A | Q5 | 175 | 123 | 129 | – |
| B | Q1 | 28 | 31 | 208 | – |
| B | Q4 | 138 | 130 | 237 | – |
| B | Q5 | 109 | 98 | 179 | – |
| C | Q1 | 1.4 | 0.5 | 2.3 | 0.8 |
| C | Q4 | 11 | 6.8 | 8.5 | 7.9 |
| C | Q5 | 3.9 | 3.0 | 6.1 | 3.2 |
| C′ | Q1 | 1.4 | 1.5 | 62 | – |
| C′ | Q4 | 19 | 58 | 70 | – |
| C′ | Q5 | 9.7 | 22 | 28 | – |

## 7. Effects separated

### Table format (A vs B)

| Query | SF100 | SF1 |
| --- | --- | --- |
| Q1 | B 1.9× faster | within noise |
| Q2 | within noise | within noise |
| Q3a | within noise | within noise |
| Q3b | B 2.2× faster | within noise |
| Q4 | within noise | within noise |
| Q5 | within noise | within noise |
| Q6 | within noise | within noise |
| Q7 | within noise | within noise |
| Q8 | within noise | within noise |

### Query engine (B vs C′)

| Query | SF100 | SF1 |
| --- | --- | --- |
| Q1 | C′ 29.9× faster | C′ 36.5× faster |
| Q2 | C′ 17.5× faster | C′ 33.3× faster |
| Q3a | C′ 17.3× faster | C′ 31.4× faster |
| Q3b | C′ 14.7× faster | C′ 11.0× faster |
| Q4 | C′ 13.8× faster | C′ 19.4× faster |
| Q5 | C′ 15.3× faster | C′ 23.1× faster |
| Q6 | C′ 5.7× faster | C′ 21.0× faster |
| Q7 | C′ 5.4× faster | C′ 8.0× faster |
| Q8 | C′ 12.9× faster | C′ 16.0× faster |

### Storage layout (C vs C′)

| Query | SF100 | SF1 |
| --- | --- | --- |
| Q1 | C 1.8× faster | C 1.9× faster |
| Q2 | C 2.7× faster | C 3.2× faster |
| Q3a | C 2.1× faster | C 2.6× faster |
| Q3b | C 3.5× faster | C 3.4× faster |
| Q4 | C 2.3× faster | C 4.0× faster |
| Q5 | C 2.7× faster | C 2.7× faster |
| Q6 | within noise | C 2.7× faster |
| Q7 | within noise | C 1.4× faster |
| Q8 | C 2.9× faster | C 2.4× faster |

### Codec (C vs C-zstd)

| Query | SF100 | SF1 |
| --- | --- | --- |
| Q1 | within noise | within noise |
| Q2 | within noise | within noise |
| Q3a | within noise | within noise |
| Q3b | within noise | within noise |
| Q4 | within noise | within noise |
| Q5 | within noise | within noise |
| Q6 | within noise | within noise |
| Q7 | C 1.1× faster | within noise |
| Q8 | C 1.6× faster | within noise |

## 8. Limits

- **Dataset size.** SF100 is about 27 MB on disk. Every arm fits in memory, so the numbers show CPU, planning and per-file overhead more than I/O.
- **Synthetic text.** Scaled copies repeat the original text, so they compress better than real data.
- **Process-cold runs.** A restart does not clear the Docker VM page cache.
- **Single host, no concurrency.** One query at a time. No multi-user load.
- **Resource sampling.** Docker is polled every 0.5 s. A query shorter than that gets the CPU average of its window, and container memory is mostly the engine baseline.
- **Bytes read are not comparable across engines.** Spark counts the size of files selected. ClickHouse counts uncompressed bytes. Use rows read within one engine.
- **Few repetitions of the operations tests.** Times are the median of a few runs. Adding a column to B took 0.54 s in run `20261207T122603Z-68cc8b5` and 0.04 s in run `20261207T123050Z-fb3726b`, so read them as orders of magnitude.
- **Gaps inside the noise.** A gap counts only when the warm min-max ranges do not overlap.

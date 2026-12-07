# Decisions log, Phase 3

Continues D1 to D11 from Phases 1 and 2. D1 to D11 are not in `docs/` at this commit, so these four entries live in their own file. Move them into the main decisions log when it is restored.

## D12. Add arm C-zstd

Phase 2 showed arm C at 47.3 MB for SF100 against about 26.5 MB for arms A and B, which use zstd. The gap could come from the engine or from the codec, so Phase 3 adds a fourth arm that differs from C in the codec only.

- `loaders/arm_c_zstd.sql` is `arm_c.sql` with `CODEC(ZSTD(3))` on every column. Partition key, sort key and settings are the same.
- It loads like C: 3 repetitions, insert plus `OPTIMIZE ... FINAL`, `landslide.events_zstd_sf<n>`.
- Result, SF100, run `20261207T114400Z-867d1dc`: C is 47,292,060 bytes and C-zstd is 28,210,615 bytes. The size gap came from the codec, not the engine.
- C-zstd passes aggregate parity and row-level parity at both scale factors (runs `20261207T114400Z-867d1dc`, `20261207T114659Z-867d1dc`).

## D13. Query rules

The eight queries (Q1, Q2, Q3a, Q3b, Q4 to Q8) live once in `bench/queries.sql`. Both engines run the same text, with `${table}` filled in. The SQL avoids features that differ between Spark and ClickHouse.

- A query result is normalized (NULL to `"null"`, timestamps as text without a zero fraction, integral floats as integers, floats rounded to 5 places) and hashed. Arm A's result is the reference. A timing counts only when its result hash equals the reference. A wrong result is marked failed and its time is dropped.
- The reference results are agreed across all 5 arms at both scale factors before any timing starts (`make verify-queries`, run `20261207T050926Z-9cb2f96`).
- Fixed values, chosen from SF1: Q2 uses H3 cell `609062408824029183` (the busiest cell, in India: 15 events at SF1, 282 at SF100). Q5 uses country `ID`. Q8 uses a box of latitude -23.35 to -22.45 and longitude -43.59 to -42.61, about 50 km around Rio de Janeiro (127 events at SF1, 12,669 at SF100).
- Q3a covers 2010 to 2012. Q3b counts rows before 2000 (27 at SF1, 2,700 at SF100). Q6 uses a case-sensitive `LIKE '%rain%'`. Q7 orders by `event_ts, event_id` so the limit is deterministic.
- **Deviation from the plan:** Q5 returns only the trigger mix for Indonesia. The "top 10 countries by fatalities" part of the plan text is not in the query.

## D14. Measurement method

- **Cold** means process-cold. Before each cold query the engine container is restarted (`spark-worker` for A and B, `clickhouse` for C, C-zstd and C′), then the query runs once. The Docker VM page cache is not cleared, so the report calls these runs process-cold.
- **Warm** is one untimed warm-up round, then 5 timed rounds. The arm order is rotated every round. For Spark, A and B share one session per warm submit, so the rotation applies between them.
- Spark queries run in a fresh `spark-submit` for each cold query. Nothing is cached with `cache()` or `persist()`.
- ClickHouse runs with `use_query_cache = 0` and `use_query_condition_cache = 0`. Spark has no equivalent of the condition cache, so leaving it on would make the warm medians measure different work. C′ runs with `use_iceberg_partition_pruning = 1`. The settings in force are written to `queries.json`.
- Only one engine runs queries at a time: `make bench-spark` finishes before `make bench-ch` starts.
- Spark start-up is measured once and kept out of the per-query numbers: 5 fresh `spark-submit` runs of Q1 on arm A, per scale factor. Medians: 7.7 s at SF1 and 7.8 s at SF100 (run `20261207T070851Z-f060b94`, `spark_startup.json`).
- Resources: `bench/sample_stats.py` polls the Docker Engine API every 0.5 s on the host. A query run gets the peak CPU and memory of the windows that overlap it. A query shorter than 0.5 s gets the average of its window.
- Work done comes from Spark's scan metrics and from `system.query_log` in ClickHouse. Bytes read are defined differently in the two engines and are not compared across them.
- A gap between two arms counts as real only when their warm min-max ranges do not overlap.

## D15. Operations tests setup

The operations tests (T1 add a column, T2 delete one country, T3 read before T2) run at SF100 on copies named `ops_*`, so the parity-checked arms stay untouched. `make ops` runs them. Results go to `ops.json`.

- **A:** `ops/arm_a/sf=100` on HDFS, written by `arm_a.write` from the canonical files. T1 rewrites every file into a new folder. T2 rewrites only the year folders that hold the deleted country: it writes them to a staging folder, then swaps them in.
- **B:** `bench.landslide.ops_events_sf100`, loaded by `arm_b.load`, then `write.delete.mode` is set to `merge-on-read` and recorded in `ops.json`. ClickHouse reads position deletes, not equality deletes. T1 is `ALTER TABLE ... ADD COLUMN`. T2 is `DELETE FROM`. T3 is `VERSION AS OF` the snapshot taken just before T2.
- **C:** `landslide.ops_events_sf100`, created with `CREATE TABLE ... AS` from arm C, filled by `INSERT ... SELECT`, then `OPTIMIZE ... FINAL`. T1 is `ALTER TABLE ... ADD COLUMN`. T2 is a lightweight `DELETE FROM`, measured before and after `OPTIMIZE ... FINAL`. T3 is not possible.
- **C′:** `landslide.ops_events_sf100_iceberg`, an `IcebergHDFS` table over B's ops copy. Each test records whether C′ sees B's change as it is, and whether it needs the table to be created again. T3 uses the `iceberg_snapshot_id` setting.
- After every test the script measures Q1, Q4 and Q5 (one warm-up, then the median of 3) and checks the counts: T2 removes exactly the deleted rows, and T3 returns the count from before T2.
- A feature that an arm lacks is recorded as "not supported". It is a finding, not a failure.

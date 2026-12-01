# Decisions log

Short record of choices made in Phase 1, with the reason and the evidence behind each.

## D1. Use the CSV export, not the JSON

`Global_Landslide_Catalog_Export_rows.csv` is the primary input. The data is flat, one row per event, so CSV maps directly to the canonical table. The JSON export is only used to cross-check the row count. Both files contain 11,033 rows, 31 columns in the CSV, and no duplicate `event_id`.

## D2. Freeze `schema_v1` in code

The canonical schema lives in `jobs/common.py` as `CANONICAL_SCHEMA` (25 columns) and every job asserts it. Phase 2 loaders import this one definition so types cannot drift between storage arms. Dropped columns: `source_link`, `photo_link`, `notes`, `event_import_*`, `gazeteer_*`, `submitted_date`, `created_date`, `last_edited_date`, `admin_division_population`.

## D3. Replace the export-date rule with an event-after-last-edit rule

The plan quarantined events dated after the export date, 2016-03-07. On the real file this rejected 2,281 of 11,033 rows (20.67%), well above the 5% stop threshold. Investigation showed the rejects were exactly the events dated after 2016-03-07.

The file is not a March 2016 snapshot. Event dates run to 2017-09-28 and every `last_edited_date` is in February 2018. Date parsing was not the problem: all 11,033 dates match one pattern and parse.

The rule is now `event_after_last_edit`: reject a row only if its event date is later than its own last-edited date. The file contains zero such rows, so the quarantine rate is 0%. The 5% stop threshold is unchanged.

Other rules are unchanged. Blank optional fields stay null and are not rejected. Rows are rejected only for impossible values: null id or timestamp, out-of-range or null-island coordinates, negative counts, values outside the enum lists, and duplicate ids.

## D4. Scale factors: SF1 and SF100 only

SF1000 (about 11M rows) is dropped. The benchmark host is a MacBook Pro M4 with 16 GB RAM, and Docker Desktop is limited to an 8 GB VM. The H3 pandas UDF and the global sort in `scale_up.py` make SF1000 too slow and too tight on memory for this machine. `SCALE_FACTORS` in `jobs/scale_up.py` and `FACTORS` in `jobs/verify.py` hold the list. Adding 1000 back in both restores it.

This deviates from the plan's exit criteria and must be stated as a scope limit in the final report.

## D5. Scale-up design

- SF100 is 100 copies of SF1 (copy 0 is the untouched original), so it holds 1,103,300 rows.
- A copy's `event_id` is `event_id + copy * 2^32`. Original ids are unchanged and ids stay unique.
- Every random offset is derived from `xxhash64(event_id, copy, salt)`, never from a seeded random function, so reruns are identical whatever the Spark partitioning.
- Latitude and longitude are jittered within the row's location accuracy, capped at 25 km. Unknown accuracy uses the cap. Exact accuracy gets no jitter.
- The date shifts by up to 30 days either way. A shifted date is kept only if it stays in the same year and is no later than the latest SF1 event date. Otherwise the original timestamp is kept. The earlier bound, the export date 2016-03-07, was wrong for the same reason as D3.
- `verify.py` checks that the SF100 maximum event date does not exceed the SF1 maximum.

## D6. Partition key, sort order and H3 resolutions

- The canonical layer is not partitioned. Each Phase 2 arm chooses its own partitioning (by `event_year`).
- Every arm sorts by `(country_code, h3_r5, event_ts)`. The canonical files add `event_id` as a final tie-breaker.
- H3 resolutions 5 and 7, stored as 64-bit integers.

## D7. One run record per `make` invocation

`make ingest scale verify` shares one `RUN_ID`, so all steps write to one `results/runs/<run_id>/run.json`. The Makefile passes `RUN_ID`, the image tags and resource limits from `.env`, and the input SHA-256 from `data/raw/SHA256SUMS` into the container. A rerun with a new `RUN_ID` is compared with the latest earlier `golden_sf<n>.json` to prove the output is identical.

## D8. Known biases

- Synthetic rows repeat the original text fields, so they compress better than real data. SF100 is 26 MB on HDFS, far below the 190 MB a linear estimate from SF1 (1.96 MB) gives.
- The export is frozen in time, so it supports storage and query benchmarking, not current hazard analysis.

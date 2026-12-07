import hashlib
import json
import os
import re
import statistics
import time
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path

import ch
import common as C

QUERY_FILE = Path(__file__).with_name("queries.sql")
QUERY_ID = re.compile(r"^-- (Q\w+):")
ZERO_FRACTION = re.compile(r"(?<=^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\.0+$")
RESULTS = "queries.json"
SPARK_ARMS = ("arm_a", "arm_b")
CLICKHOUSE_ARMS = tuple(ch.TABLES)
WARM_RUNS = 5
SAMPLE_ROWS = 5
FLOAT_DIGITS = 5


def queries(table: str) -> dict[str, str]:
    found = {}
    for statement in ch.statements(QUERY_FILE, table=table):
        found[QUERY_ID.match(statement).group(1)] = statement
    return found


def spark_table(arm: str, sf: int) -> str:
    return {"arm_a": f"parquet.`{C.arm_a_path(sf)}`", "arm_b": C.arm_b_table(sf)}[arm]


def clickhouse_settings(arm: str) -> dict[str, int]:
    settings = {"use_query_cache": 0, "use_query_condition_cache": 0}
    if arm == "arm_c_prime":
        settings["use_iceberg_partition_pruning"] = 1
    return settings


def normalize_value(value: object) -> object:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, float):
        value = round(value, FLOAT_DIGITS)
        return int(value) if value.is_integer() else value
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        return ZERO_FRACTION.sub("", value)
    if isinstance(value, int):
        return value
    return str(value)


def normalize(rows: list[dict]) -> list[dict]:
    return [{key: normalize_value(value) for key, value in row.items()} for row in rows]


def fingerprint(rows: list[dict]) -> dict:
    body = json.dumps(rows, sort_keys=True).encode()
    return {
        "rows": len(rows),
        "sha256": hashlib.sha256(body).hexdigest(),
        "sample": rows[:SAMPLE_ROWS],
    }


def latest_expected(sf: int) -> dict[str, dict]:
    for path in sorted(C.RUNS_DIR.glob(f"*/{RESULTS}"), reverse=True):
        data = json.loads(path.read_text())
        if "expected" in data:
            return data["expected"][f"sf{sf}"]
    raise SystemExit("no expected results: run make verify-queries first")


def rotate(arms: list[str], shift: int) -> list[str]:
    shift %= len(arms)
    return arms[shift:] + arms[:shift]


def env_list(name: str, default: tuple[str, ...]) -> list[str]:
    value = os.environ.get(name, "")
    return value.split(",") if value else list(default)


def timed_run(fn: Callable[[], list[dict]]) -> dict:
    started = time.time()
    t0 = time.perf_counter()
    rows = fn()
    sec = round(time.perf_counter() - t0, 4)
    return {"sec": sec, "started": started, "ended": time.time(), "result": rows}


def checked(run: dict, want: dict) -> dict:
    got = fingerprint(normalize(run.pop("result")))
    ok = got["sha256"] == want["sha256"]
    return {**run, "pass": ok, "sec": run["sec"] if ok else None, "result_rows": got["rows"]}


def summary(runs: list[dict]) -> dict:
    secs = [r["sec"] for r in runs if r["pass"]]
    return {
        "pass": len(secs) == len(runs),
        "median_sec": statistics.median(secs) if secs else None,
        "min_sec": min(secs, default=None),
        "max_sec": max(secs, default=None),
        "runs": runs,
    }


def timed_rounds(
    prefix: str,
    mode: str,
    arms: list[str],
    qids: list[str],
    execute: Callable[[str, str, str], dict],
    expected: dict[str, dict],
) -> dict[tuple[str, str], list[dict]]:
    rounds = 1 if mode == "cold" else WARM_RUNS
    runs: dict[tuple[str, str], list[dict]] = {(a, q): [] for a in arms for q in qids}
    for round_no in range(rounds):
        for arm in rotate(arms, round_no):
            for qid in qids:
                label = f"{prefix}-{arm}-{qid}-{mode}{round_no}"
                run = checked(execute(arm, qid, label), expected[qid])
                runs[arm, qid].append({"label": label, **run})
    return runs


def run_suite(
    sf: int,
    all_arms: tuple[str, ...],
    execute: Callable[[str, str, str], dict],
    enrich: Callable[[list[dict]], None] = lambda _: None,
) -> list[str]:
    """Run BENCH_MODE and record queries.json.

    cold: each query once. warm: one untimed warm-up round, then WARM_RUNS timed rounds,
    with the arm order rotated every round.
    """
    run_id = C.new_run_id()
    mode = os.environ["BENCH_MODE"]
    arms = env_list("BENCH_ARMS", all_arms)
    expected = latest_expected(sf)
    qids = env_list("BENCH_QUERIES", tuple(expected))
    prefix = f"{run_id}-sf{sf}"
    if mode == "warm":
        for arm in arms:
            for qid in qids:
                execute(arm, qid, f"{prefix}-{arm}-{qid}-warmup")
    runs = timed_rounds(prefix, mode, arms, qids, execute, expected)
    enrich([run for found in runs.values() for run in found])
    failed = []
    for (arm, qid), found in runs.items():
        entry = found[0] if mode == "cold" else summary(found)
        C.update_record(run_id, RESULTS, [arm, f"sf{sf}", qid, mode], entry)
        if not entry["pass"]:
            failed.append(f"{arm} sf{sf} {qid} {mode}")
    print(f"{','.join(arms)} sf{sf} {mode}: {len(qids)} queries done")
    return failed

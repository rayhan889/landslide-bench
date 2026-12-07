import json
import statistics
import subprocess
import time
from pathlib import Path

import common as C

RUNS_PER_SF = 5
SFS = (1, 100)
JOB = "/workspace/bench/startup_q1.py"
CHECK_PREFIX = "STARTUP_CHECK "


def submit_once(sf: int) -> dict:
    t0 = time.perf_counter()
    proc = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "-e",
            f"BENCH_SF={sf}",
            "spark-master",
            "/opt/spark/bin/spark-submit",
            JOB,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    sec = round(time.perf_counter() - t0, 3)
    line = next((ln for ln in proc.stdout.splitlines() if ln.startswith(CHECK_PREFIX)), "")
    passed = proc.returncode == 0 and line == f"{CHECK_PREFIX}PASS"
    entry = {"sec": sec, "pass": passed}
    if not passed:
        entry["error"] = (proc.stderr or proc.stdout)[-500:]
    return entry


def summarize(entries: list[dict]) -> dict:
    secs = [e["sec"] for e in entries if e["pass"]]
    return {
        "pass": len(secs) == len(entries),
        "median_sec": statistics.median(secs) if secs else None,
        "min_sec": min(secs, default=None),
        "max_sec": max(secs, default=None),
        "runs": entries,
    }


def main() -> None:
    run_id = C.new_run_id()
    result = {
        "run_id": run_id,
        "config": C.run_config(),
        "query": "Q1",
        "arm": "arm_a",
        "note": "submit to exit, one fresh spark-submit per run",
    }
    for sf in SFS:
        result[f"sf{sf}"] = summarize([submit_once(sf) for _ in range(RUNS_PER_SF)])
        print(
            f"sf{sf}: median {result[f'sf{sf}']['median_sec']} s, pass {result[f'sf{sf}']['pass']}"
        )
    folder = Path("results/runs") / run_id
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "spark_startup.json").write_text(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()

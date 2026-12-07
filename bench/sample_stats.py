"""Container CPU and memory per query run. Runs on the host, not in a container.

sample <run_id>     poll the Docker Engine API every INTERVAL_SEC into samples.jsonl
summarize <run_id>  join samples with the query runs in queries.json into resources.json

Samples carry the Docker daemon's read time and query runs carry time.time() inside the
Spark container. Both come from the same Docker VM clock, so runs are matched by time.
"""

import http.client
import itertools
import json
import re
import signal
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

RUNS_DIR = Path(__file__).resolve().parent.parent / "results" / "runs"
INTERVAL_SEC = 0.5
PROJECT = "landslide"
SPARK = ("spark-master", "spark-worker")
CLICKHOUSE = ("clickhouse",)
ARM_SERVICES = {
    "arm_a": SPARK,
    "arm_b": SPARK,
    "arm_c": CLICKHOUSE,
    "arm_c_zstd": CLICKHOUSE,
    "arm_c_prime": CLICKHOUSE,
}
READ_TIME = re.compile(r"^(.{19})(?:\.(\d+))?Z$")


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path: str):
        super().__init__("localhost")
        self.socket_path = path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self.socket_path)


def docker_socket() -> str:
    host = subprocess.run(
        ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    return host.removeprefix("unix://")


def get(conn: UnixConnection, path: str) -> Any:
    conn.request("GET", path)
    return json.loads(conn.getresponse().read())


def containers(conn: UnixConnection) -> dict[str, str]:
    filters = quote(json.dumps({"label": [f"com.docker.compose.project={PROJECT}"]}))
    wanted = set(SPARK + CLICKHOUSE)
    return {
        c["Labels"]["com.docker.compose.service"]: c["Id"]
        for c in get(conn, f"/containers/json?filters={filters}")
        if c["Labels"].get("com.docker.compose.service") in wanted
    }


def epoch(read: str) -> float:
    whole, fraction = READ_TIME.match(read).groups()
    base = datetime.fromisoformat(whole).replace(tzinfo=UTC).timestamp()
    return base + float(f"0.{fraction or 0}")


def sample(conn: UnixConnection, service: str, container: str) -> dict | None:
    stats = get(conn, f"/containers/{container}/stats?stream=false&one-shot=true")
    memory = stats.get("memory_stats", {})
    if "usage" not in memory:
        return None
    return {
        "service": service,
        "read": epoch(stats["read"]),
        "cpu_ns": stats["cpu_stats"]["cpu_usage"]["total_usage"],
        "mem_bytes": memory["usage"] - memory.get("stats", {}).get("inactive_file", 0),
    }


def run_sampler(run_id: str) -> None:
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    path = RUNS_DIR / run_id / "samples.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = UnixConnection(docker_socket())
    ids = containers(conn)
    next_tick = time.monotonic()
    with path.open("a", buffering=1) as out:
        while True:
            for service, container in ids.items():
                try:
                    found = sample(conn, service, container)
                except (OSError, http.client.HTTPException, KeyError, json.JSONDecodeError):
                    conn = UnixConnection(docker_socket())
                    ids = containers(conn)
                    break
                if found:
                    out.write(json.dumps(found) + "\n")
            next_tick += INTERVAL_SEC
            time.sleep(max(0.0, next_tick - time.monotonic()))


def windows(samples: list[dict]) -> dict[str, list[dict]]:
    """Per service, consecutive sample pairs as (start, end, cpu %, memory at end)."""
    by_service: dict[str, list[dict]] = {}
    for s in sorted(samples, key=lambda s: s["read"]):
        by_service.setdefault(s["service"], []).append(s)
    found = {}
    for service, points in by_service.items():
        found[service] = [
            {
                "start": a["read"],
                "end": b["read"],
                "cpu_pct": 100 * (b["cpu_ns"] - a["cpu_ns"]) / ((b["read"] - a["read"]) * 1e9),
                "mem_bytes": b["mem_bytes"],
            }
            for a, b in itertools.pairwise(points)
            if b["read"] > a["read"] and b["cpu_ns"] >= a["cpu_ns"]
        ]
    return found


def peaks(service_windows: list[dict], started: float, ended: float) -> dict:
    hit = [w for w in service_windows if w["start"] < ended and w["end"] > started]
    if not hit:
        return {"peak_cpu_pct": None, "peak_mem_bytes": None, "windows": 0}
    return {
        "peak_cpu_pct": round(max(w["cpu_pct"] for w in hit), 1),
        "peak_mem_bytes": max(w["mem_bytes"] for w in hit),
        "windows": len(hit),
    }


def query_runs(queries: dict) -> list[tuple[str, dict]]:
    found = []
    for arm in ARM_SERVICES:
        for by_query in queries.get(arm, {}).values():
            for by_mode in by_query.values():
                for mode, entry in by_mode.items():
                    runs = [entry] if mode == "cold" else entry["runs"]
                    found += [(arm, run) for run in runs]
    return found


def summarize(run_id: str) -> None:
    folder = RUNS_DIR / run_id
    queries = json.loads((folder / "queries.json").read_text())
    samples = [json.loads(line) for line in (folder / "samples.jsonl").read_text().splitlines()]
    by_service = windows(samples)
    resources = {
        run["label"]: {
            service: peaks(by_service.get(service, []), run["started"], run["ended"])
            for service in ARM_SERVICES[arm]
        }
        for arm, run in query_runs(queries)
    }
    missing = [
        label
        for label, found in resources.items()
        if any(p["windows"] == 0 for p in found.values())
    ]
    out = {"run_id": run_id, "interval_sec": INTERVAL_SEC, "runs": resources, "missing": missing}
    (folder / "resources.json").write_text(json.dumps(out, indent=2))
    print(f"resources: {len(resources)} query runs, {len(missing)} without samples")


if __name__ == "__main__":
    command, run_id = sys.argv[1], sys.argv[2]
    {"sample": run_sampler, "summarize": summarize}[command](run_id)

"""Phase 3 report (plan step 10): run JSON files to Markdown tables and SVG charts.

Reads only results/runs/<run_id>/*.json. Every table names the run it comes from.
Writes results/report/phase3_results.md and two SVG charts.
"""

import argparse
import json
import math
import statistics
from pathlib import Path

RUNS = Path("results/runs")
OUT = Path("results/report")
ARMS = ("arm_a", "arm_b", "arm_c", "arm_c_zstd", "arm_c_prime")
LABEL = {
    "arm_a": "A",
    "arm_b": "B",
    "arm_c": "C",
    "arm_c_zstd": "C-zstd",
    "arm_c_prime": "C′",
}
PRIMARY_SERVICE = {
    "arm_a": "spark-worker",
    "arm_b": "spark-worker",
    "arm_c": "clickhouse",
    "arm_c_zstd": "clickhouse",
    "arm_c_prime": "clickhouse",
}
SFS = ("sf100", "sf1")
EFFECTS = (
    ("Table format (A vs B)", "arm_a", "arm_b"),
    ("Query engine (B vs C′)", "arm_b", "arm_c_prime"),
    ("Storage layout (C vs C′)", "arm_c", "arm_c_prime"),
    ("Codec (C vs C-zstd)", "arm_c", "arm_c_zstd"),
)
OBSERVED = ("Q1", "Q4", "Q5")
LIGHT = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac")
DARK = ("#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b")
TICKS_MS = (0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000)
TICKS_S = (0.001, 0.003, 0.01, 0.03, 0.1, 0.3, 1, 3, 10, 30)
OPS_ARMS = ("arm_a", "arm_b", "arm_c", "arm_c_prime")
READ_STATES = ("Baseline", "After T1", "After T2", "After optimize")
READ_QUERIES = ("Q1", "Q4")


def load(run: str | None, name: str) -> dict | None:
    path = RUNS / (run or "") / name
    return json.loads(path.read_text()) if run and path.exists() else None


def fmt_ms(sec: float | None) -> str:
    if sec is None:
        return "–"
    ms = sec * 1000
    return f"{ms:.1f}" if ms < 10 else f"{ms:.0f}"


def fmt_sec(sec: float) -> str:
    return f"{sec * 1000:.0f} ms" if sec < 0.1 else f"{sec:.2f} s"


def fmt_mb(size: float | None) -> str:
    return "–" if size is None else f"{size / 1e6:.1f}"


def md_table(headers: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "| " + " | ".join("---" for _ in headers) + " |"]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines)


def overlaps(a: dict, b: dict) -> bool:
    return a["min_sec"] <= b["max_sec"] and b["min_sec"] <= a["max_sec"]


def ratio_text(name_a: str, a: dict, name_b: str, b: dict) -> str:
    if a["median_sec"] is None or b["median_sec"] is None:
        return "–"
    if overlaps(a, b):
        return "within noise"
    fast = name_a if a["median_sec"] < b["median_sec"] else name_b
    quick = min(a["median_sec"], b["median_sec"])
    gap = max(a["median_sec"], b["median_sec"]) / quick
    return f"{fast} {gap:.1f}× faster"


def warm(q: dict, arm: str, sf: str, qid: str) -> dict:
    return q[arm][sf][qid]["warm"]


def latency_cell(entry: dict) -> str:
    w = entry["warm"]
    spread = f"{fmt_ms(w['min_sec'])}–{fmt_ms(w['max_sec'])}"
    return f"{fmt_ms(w['median_sec'])} [{spread}] / {fmt_ms(entry['cold']['sec'])}"


def query_ids(q: dict) -> list[str]:
    return list(q["arm_a"]["sf100"])


def latency_table(q: dict, sf: str) -> str:
    rows = [[qid, *[latency_cell(q[arm][sf][qid]) for arm in ARMS]] for qid in query_ids(q)]
    return md_table(["Query", *[LABEL[a] for a in ARMS]], rows)


def effects_table(q: dict, effect: tuple[str, str, str]) -> str:
    _, left, right = effect
    rows = []
    for qid in query_ids(q):
        cells = [
            ratio_text(LABEL[left], warm(q, left, sf, qid), LABEL[right], warm(q, right, sf, qid))
            for sf in SFS
        ]
        rows.append([qid, *cells])
    return md_table(["Query", "SF100", "SF1"], rows)


def rows_read(entry: dict, arm: str) -> str:
    m = entry["warm"]["runs"][0]["metrics"]
    if arm in ("arm_a", "arm_b"):
        return f"{m['scan_rows']:,} rows, {m['files_read']} files"
    return f"{m['read_rows']:,} rows"


def work_table(q: dict, sf: str) -> str:
    rows = [[qid, *[rows_read(q[arm][sf][qid], arm) for arm in ARMS]] for qid in query_ids(q)]
    return md_table(["Query", *[LABEL[a] for a in ARMS]], rows)


def clickhouse_memory_table(q: dict, sf: str) -> str:
    arms = [a for a in ARMS if a.startswith("arm_c")]
    rows = []
    for qid in query_ids(q):
        cells = [
            f"{q[a][sf][qid]['warm']['runs'][0]['metrics']['memory_usage'] / 2**20:.0f}"
            for a in arms
        ]
        rows.append([qid, *cells])
    return md_table(["Query", *[f"{LABEL[a]} MB" for a in arms]], rows)


def resource_cell(res: dict, entry: dict, arm: str) -> str:
    label = entry["cold"]["label"]
    found = res["runs"][label][PRIMARY_SERVICE[arm]]
    if found["peak_cpu_pct"] is None:
        return "–"
    return f"{found['peak_cpu_pct']:.0f}% / {found['peak_mem_bytes'] / 2**20:.0f} MB"


def resource_table(q: dict, res: dict, sf: str) -> str:
    arms = ("arm_a", "arm_b")
    rows = [
        [qid, *[resource_cell(res, q[arm][sf][qid], arm) for arm in arms]] for qid in query_ids(q)
    ]
    return md_table(["Query", *[LABEL[a] for a in arms]], rows)


def parity_table(parity: dict, row_parity: dict) -> str:
    def cell(data: dict, arm: str, sf: str) -> str:
        return "pass" if data[arm][sf]["pass"] else "FAIL"

    rows = [
        [
            LABEL[arm],
            *[cell(parity, arm, sf) for sf in ("sf1", "sf100")],
            *[cell(row_parity, arm, sf) for sf in ("sf1", "sf100")],
        ]
        for arm in ARMS
    ]
    return md_table(
        ["Arm", "Aggregate SF1", "Aggregate SF100", "Row-level SF1", "Row-level SF100"], rows
    )


def load_text(entry: dict) -> str:
    if "insert" in entry:
        return f"{entry['insert']['median_sec']:.2f} + {entry['optimize']['median_sec']:.2f}"
    return f"{entry['median_sec']:.2f}"


def footprint_table(footprint: dict, loads: dict) -> str:
    rows = []
    for arm in ("canonical", *ARMS):
        cells = [arm_name(arm)]
        for sf in ("sf1", "sf100"):
            size = footprint[arm][sf]
            cells.append(fmt_mb(size["bytes"]) if size["bytes"] else "–")
        for sf in ("sf1", "sf100"):
            cells.append(load_text(loads[arm][sf]) if arm in loads else "–")
        rows.append(cells)
    headers = ["Arm", "SF1 MB", "SF100 MB", "SF1 load s", "SF100 load s"]
    return md_table(headers, rows)


def arm_name(arm: str) -> str:
    return "Canonical" if arm == "canonical" else LABEL[arm]


def fmt_s(sec: float | None) -> str:
    return "failed" if sec is None else f"{sec:.1f} s"


def startup_text(startup: dict | None) -> str:
    if not startup:
        return "Not measured in the run set."
    found = [f"SF{sf[2:]}: median {fmt_s(startup[sf]['median_sec'])}" for sf in ("sf1", "sf100")]
    return "Fresh `spark-submit` of Q1 on arm A, submit to exit, 5 runs each. " + ", ".join(found)


def fp_delta(entry: dict) -> str:
    before, after = entry.get("footprint_before"), entry.get("footprint_after")
    if entry.get("files_before") is not None:
        keys = ("files_before", "files_after")
        files = [sum(c["files"] for c in entry[k].values()) for k in keys]
        size = [sum(c.get("bytes", 0) for c in entry[k].values()) for k in keys]
        return f"{(size[1] - size[0]) / 1e6:+.2f} MB, {files[1] - files[0]:+d} files"
    if entry.get("footprint_added"):
        added = entry["footprint_added"]
        return f"+{fmt_mb(added['bytes'])} MB, {added['files']} files written"
    if not before or not after:
        return "–"
    unit = "parts" if "parts" in after else "files"
    return (
        f"{(after['bytes'] - before['bytes']) / 1e6:+.2f} MB, "
        f"{after[unit] - before[unit]:+d} {unit}"
    )


def spread_text(values: list[float]) -> str:
    if len(values) < 2:
        return fmt_sec(values[0])
    middle = fmt_sec(statistics.median(values))
    return f"{middle} [{fmt_sec(min(values))}–{fmt_sec(max(values))}]"


def repeat_times(ops: dict, test: str, arm: str) -> dict[str, list[float]]:
    found = (ops.get("repeats") or {}).get("times", {})
    return {
        key: found[f"{test}/{arm}/{key}"]
        for key in ("sec", "optimize_sec")
        if f"{test}/{arm}/{key}" in found
    }


def ops_cell(entry: dict | None, times: dict[str, list[float]] | None = None) -> str:
    if entry is None:
        return "–"
    if entry.get("supported") is False:
        return "not supported"
    times = times or {}
    parts = []
    if "sec" in entry:
        parts.append(spread_text(times.get("sec") or [entry["sec"]]))
    if "optimize_sec" in entry:
        parts.append(
            f"+ {spread_text(times.get('optimize_sec') or [entry['optimize_sec']])} optimize"
        )
    if "sees_without_recreate" in entry:
        if entry["sees_without_recreate"]:
            parts.append("sees change as is")
        elif entry.get("sees_after_recreate"):
            parts.append("sees change after table is created again")
        else:
            parts.append("does not see change")
    elif "rows_ok" in entry:
        parts.append("count correct" if entry["rows_ok"] else "COUNT WRONG")
    return " · ".join(parts) or "–"


def ops_matrix(ops: dict) -> str:
    arms = ("arm_a", "arm_b", "arm_c", "arm_c_prime")
    names = {"T1": "T1 add column", "T2": "T2 delete one country", "T3": "T3 read before T2"}
    rows = [
        [names[t], *[ops_cell(ops[t].get(arm), repeat_times(ops, t, arm)) for arm in arms]]
        for t in names
    ]
    return md_table(
        [
            "Test",
            *[LABEL[a] for a in arms],
        ],
        rows,
    )


def ops_footprint(ops: dict) -> str:
    arms = ("arm_a", "arm_b", "arm_c")
    rows = [[t, *[fp_delta(ops[t].get(arm, {})) for arm in arms]] for t in ("T1", "T2")]
    return md_table(["Test", "A", "B", "C"], rows)


def ops_latency(ops: dict) -> str:
    def ms(observed: dict | None, qid: str) -> str:
        found = (observed or {}).get("latency_sec", {}).get(qid)
        return fmt_ms(found)

    rows = []
    for arm in ("arm_a", "arm_b", "arm_c", "arm_c_prime"):
        for qid in OBSERVED:
            t2 = ops["T2"].get(arm, {})
            after_t2 = t2.get("after_delete", t2)
            cells = [
                ms(ops["baseline"]["observed"].get(arm), qid),
                ms(ops["T1"].get(arm), qid),
                ms(after_t2, qid),
                ms(t2.get("after_optimize"), qid) if arm == "arm_c" else "–",
            ]
            rows.append([LABEL[arm], qid, *cells])
    headers = ["Arm", "Query", "Baseline ms", "After T1 ms", "After T2 ms", "After optimize ms"]
    return md_table(headers, rows)


def tick_positions(low: float, high: float, ticks: tuple = TICKS_MS) -> list[float]:
    return [t for t in ticks if low <= t <= high]


def log_scale(value: float, low: float, high: float, left: float, width: float) -> float:
    return (
        left + (math.log10(value) - math.log10(low)) / (math.log10(high) - math.log10(low)) * width
    )


def svg_style() -> str:
    light = ";".join(f"--s{i}:{c}" for i, c in enumerate(LIGHT))
    dark = ";".join(f"--s{i}:{c}" for i, c in enumerate(DARK))
    classes = " ".join(f".s{i}{{fill:var(--s{i})}}" for i in range(len(LIGHT)))
    classes += " " + " ".join(
        f".l{i}{{stroke:var(--s{i});stroke-width:2}}" for i in range(len(LIGHT))
    )
    return (
        "<style>"
        f"svg{{--surface:#ffffff;--text:#191919;--muted:#666666;--grid:#e5e5e5;{light}}}"
        "@media (prefers-color-scheme: dark){"
        f"svg{{--surface:#191919;--text:#efefef;--muted:#9c9c9c;--grid:#383838;{dark}}}}}"
        ".bg{fill:var(--surface)} .t{fill:var(--text);font:13px sans-serif}"
        ".m{fill:var(--muted);font:12px sans-serif} .h{fill:var(--text);font:600 14px sans-serif}"
        ".g{stroke:var(--grid);stroke-width:1} .ring{stroke:var(--surface);stroke-width:2} "
        f"{classes}</style>"
    )


def latency_svg(q: dict, sf: str) -> str:
    qids = query_ids(q)
    values = [warm(q, a, sf, qid)["median_sec"] * 1000 for a in ARMS for qid in qids]
    low, high = min(values) * 0.8, max(values) * 1.25
    left, width, top, row = 64, 640, 70, 34
    height = top + row * len(qids) + 40
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 {height}" role="img">',
        svg_style(),
        f'<rect class="bg" width="760" height="{height}"/>',
        f'<text class="h" x="16" y="24">{sf.upper()} warm median latency, ms (log scale)</text>',
    ]
    for i, arm in enumerate(ARMS):
        x = 16 + i * 110
        out.append(f'<circle class="s{i} ring" cx="{x + 5}" cy="46" r="5"/>')
        out.append(f'<text class="t" x="{x + 16}" y="50">{LABEL[arm]}</text>')
    axis_y = top + row * len(qids)
    for tick in tick_positions(low, high):
        x = log_scale(tick, low, high, left, width)
        out.append(f'<line class="g" x1="{x:.1f}" y1="{top - 8}" x2="{x:.1f}" y2="{axis_y}"/>')
        out.append(
            f'<text class="m" x="{x:.1f}" y="{axis_y + 18}" text-anchor="middle">{tick:g}</text>'
        )
    for r, qid in enumerate(qids):
        y = top + r * row + row / 2
        out.append(f'<text class="t" x="16" y="{y + 4:.1f}">{qid}</text>')
        for i, arm in enumerate(ARMS):
            w = warm(q, arm, sf, qid)
            x = log_scale(w["median_sec"] * 1000, low, high, left, width)
            tip = f"{qid} · {LABEL[arm]} · {fmt_ms(w['median_sec'])} ms ({fmt_ms(w['min_sec'])}–{fmt_ms(w['max_sec'])})"
            out.append(
                f'<circle class="s{i} ring" cx="{x:.1f}" cy="{y:.1f}" r="5"><title>{tip}</title></circle>'
            )
    out.append("</svg>")
    return "\n".join(out)


def bar_path(x: float, y: float, width: float, height: float, radius: float = 4) -> str:
    """Bar from a square baseline edge to a 4px rounded data end."""
    r = min(radius, width, height / 2)
    return (
        f"M{x:.1f},{y:.1f} h{width - r:.1f} a{r},{r} 0 0 1 {r},{r} v{height - 2 * r:.1f} "
        f"a{r},{r} 0 0 1 -{r},{r} h-{width - r:.1f} z"
    )


def footprint_svg(footprint: dict, sf: str) -> str:
    names = ("canonical", "arm_a", "arm_b", "arm_c", "arm_c_zstd")
    sizes = [footprint[a][sf]["bytes"] for a in names]
    left, width, top, row = 110, 560, 50, 36
    height = top + row * len(names) + 16
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 {height}" role="img">',
        svg_style(),
        f'<rect class="bg" width="760" height="{height}"/>',
        f'<text class="h" x="16" y="24">{sf.upper()} size on disk, MB</text>',
    ]
    for r, (name, size) in enumerate(zip(names, sizes, strict=True)):
        y = top + r * row
        bar = width * size / max(sizes)
        out.append(f'<text class="t" x="16" y="{y + 15}">{arm_name(name)}</text>')
        out.append(
            f'<path class="s0" d="{bar_path(left, y, bar, 22)}">'
            f"<title>{arm_name(name)}: {fmt_mb(size)} MB</title></path>"
        )
        out.append(f'<text class="t" x="{left + bar + 8:.1f}" y="{y + 16}">{fmt_mb(size)}</text>')
    out.append("</svg>")
    return "\n".join(out)


SETUP_NOTE = (
    "One host. Docker VM with 8 GB. Spark and ClickHouse each get 4 CPUs and 6 GB (limits below). "
    "One engine runs at a time."
)
LIMITS = (
    (
        "- **Dataset size.** SF100 is about 27 MB on disk. Every arm fits in memory, so the numbers "
        "show CPU, planning and per-file overhead more than I/O."
    ),
    (
        "- **Synthetic text.** Scaled copies repeat the original text, so they compress better than "
        "real data."
    ),
    "- **Process-cold runs.** A restart does not clear the Docker VM page cache.",
    "- **Single host, no concurrency.** One query at a time. No multi-user load.",
    (
        "- **Resource sampling.** Docker is polled every 0.5 s. A query shorter than that gets the "
        "CPU average of its window, and container memory is mostly the engine baseline."
    ),
    (
        "- **Bytes read are not comparable across engines.** Spark counts the size of files "
        "selected. ClickHouse counts uncompressed bytes. Use rows read within one engine."
    ),
    (
        "- **Three repetitions of the operations tests.** Write times can vary by 5× or more between "
        "repetitions, for example B delete took 0.74 s to 3.83 s. Read the median and the range, "
        "not one number."
    ),
    (
        "- **Read latency after each operation comes from one repetition.** Each point is the "
        "median of 3 timed runs after one warm-up. Arm A gets faster after T1 and T2 even though nothing "
        "made it faster, so differences under about 2× between steps are not reliable. "
        "Only the rise of B and C′ after T2 is large and repeats in both ops runs."
    ),
    "- **Gaps inside the noise.** A gap counts only when the warm min-max ranges do not overlap.",
)


def axis_sec(value: float) -> str:
    return f"{value * 1000:g} ms" if value < 1 else f"{value:g} s"


def range_dot_svg(
    title: str,
    rows: list[tuple[str, list[tuple[int, str, float, float, float]]]],
    ticks: tuple,
    tick_label,
    unit: str,
) -> str:
    """Dot per point at its median, 2px line from min to max. Point = (slot, name, med, lo, hi)."""
    values = [v for _, points in rows for _, _, med, lo, hi in points for v in (lo, hi, med)]
    low, high = min(values) * 0.7, max(values) * 1.4
    left, width, top, row = 190, 540, 70, 34
    height = top + row * len(rows) + 44
    legend = {}
    for _, points in rows:
        for slot, name, *_ in points:
            legend.setdefault(slot, name)
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 {height}" role="img">',
        svg_style(),
        f'<rect class="bg" width="760" height="{height}"/>',
        f'<text class="h" x="16" y="24">{title}</text>',
    ]
    for n, (slot, name) in enumerate(sorted(legend.items())):
        x = 16 + n * 120
        out.append(f'<circle class="s{slot} ring" cx="{x + 5}" cy="46" r="5"/>')
        out.append(f'<text class="t" x="{x + 16}" y="50">{name}</text>')
    axis_y = top + row * len(rows)
    for tick in tick_positions(low, high, ticks):
        x = log_scale(tick, low, high, left, width)
        out.append(f'<line class="g" x1="{x:.1f}" y1="{top - 8}" x2="{x:.1f}" y2="{axis_y}"/>')
        label = tick_label(tick)
        out.append(
            f'<text class="m" x="{x:.1f}" y="{axis_y + 18}" text-anchor="middle">{label}</text>'
        )
    out.append(
        f'<text class="m" x="{left + width}" y="{axis_y + 36}" text-anchor="end">{unit}</text>'
    )
    for r, (label, points) in enumerate(rows):
        y = top + r * row + row / 2
        out.append(f'<text class="t" x="16" y="{y + 4:.1f}">{label}</text>')
        for slot, name, med, lo, hi in points:
            x0, x1 = (log_scale(v, low, high, left, width) for v in (lo, hi))
            if hi > lo:
                out.append(
                    f'<line class="l{slot}" x1="{x0:.1f}" y1="{y:.1f}" x2="{x1:.1f}" y2="{y:.1f}"/>'
                )
            x = log_scale(med, low, high, left, width)
            tip = f"{label} · {name} · {tick_label(med)} ({tick_label(lo)} to {tick_label(hi)})"
            out.append(
                f'<circle class="s{slot} ring" cx="{x:.1f}" cy="{y:.1f}" r="5">'
                f"<title>{tip}</title></circle>"
            )
    out.append("</svg>")
    return "\n".join(out)


def time_points(ops: dict, test: str, key: str, arms: tuple[str, ...]) -> list:
    found = []
    for arm in arms:
        values = repeat_times(ops, test, arm).get(key)
        if values is None and ops[test].get(arm, {}).get(key) is not None:
            values = [ops[test][arm][key]]
        if values:
            slot = ARMS.index(arm)
            found.append((slot, LABEL[arm], statistics.median(values), min(values), max(values)))
    return found


def ops_time_svg(ops: dict) -> str:
    plan = (
        ("T1 add column", "T1", "sec", ("arm_a", "arm_b", "arm_c")),
        ("T2 delete one country", "T2", "sec", ("arm_a", "arm_b", "arm_c")),
        ("T2 optimize (C)", "T2", "optimize_sec", ("arm_c",)),
        ("T3 read before T2", "T3", "sec", ("arm_b", "arm_c_prime")),
    )
    rows = [(label, time_points(ops, t, key, arms)) for label, t, key, arms in plan]
    count = (ops.get("repeats") or {}).get("count", 1)
    title = f"Write operation time, SF100 (median, line = min to max of {count})"
    return range_dot_svg(title, rows, TICKS_S, axis_sec, "seconds (log scale)")


def observed_latency(ops: dict, arm: str, qid: str) -> list[float | None]:
    t2 = ops["T2"].get(arm, {})
    states = [
        ops["baseline"]["observed"].get(arm),
        ops["T1"].get(arm),
        t2.get("after_delete", t2),
        t2.get("after_optimize"),
    ]
    return [(state or {}).get("latency_sec", {}).get(qid) for state in states]


def ops_read_svg(ops: dict, qid: str) -> str:
    rows = []
    for arm in OPS_ARMS:
        found = observed_latency(ops, arm, qid)
        points = [
            (slot, READ_STATES[slot], sec * 1000, sec * 1000, sec * 1000)
            for slot, sec in enumerate(found)
            if sec is not None
        ]
        rows.append((LABEL[arm], points))
    title = f"{qid} warm median latency after each operation, SF100"
    return range_dot_svg(title, rows, TICKS_MS, lambda v: f"{v:.3g} ms", "ms (log scale)")


def config_block(q: dict) -> str:
    images = q["config"]["images"]
    limits = q["config"]["limits"]
    lines = [f"- {k}: `{v}`" for k, v in sorted({**images, **limits}.items())]
    return "\n".join(lines)


def build(runs: dict[str, str | None]) -> tuple[str, dict[str, str]]:
    q = load(runs["queries"], "queries.json")
    res = load(runs["queries"], "resources.json")
    startup = load(runs["queries"], "spark_startup.json")
    parity = load(runs["phase2"], "parity.json")
    footprint = load(runs["phase2"], "footprint.json")
    loads = load(runs["phase2"], "loads.json")
    row_parity = load(runs["rowparity"], "row_parity.json")
    ops = load(runs["ops"], "ops.json")
    out = [
        "# Landslide Storage Benchmark: Phase 3 results",
        "",
        "Run ids: "
        + ", ".join(f"`{k}` = `{v}`" for k, v in runs.items() if v)
        + ". Every number below comes from these folders under `results/runs/`.",
        "",
        "## 1. Setup",
        "",
        SETUP_NOTE,
        "",
        config_block(q),
        f"- git dirty flag of the suite run: `{q['config'].get('git_dirty')}`",
        "",
        f"## 2. Data and parity (run `{runs['phase2']}`, `{runs['rowparity']}`)",
        "",
        parity_table(parity, row_parity),
        "",
        f"## 3. Load cost and footprint (run `{runs['phase2']}`)",
        "",
        (
            "Load seconds are the median of 3. Arm C and C-zstd show insert + optimize. "
            "C′ has no data of its own, so its footprint is zero."
        ),
        "",
        footprint_table(footprint, loads),
        "",
        "![SF100 size on disk](footprint_sf100.svg)",
        "",
        f"## 4. Query latency (run `{runs['queries']}`)",
        "",
        "Each cell: warm median [min–max] / cold, in ms. Cold is process-cold (restart, then one run).",
        "",
        "### SF100",
        "",
        "![SF100 warm median latency](latency_sf100.svg)",
        "",
        latency_table(q, "sf100"),
        "",
        "### SF1",
        "",
        latency_table(q, "sf1"),
        "",
        f"Spark start-up, reported once and kept out of the numbers above: {startup_text(startup)}",
        "",
        f"## 5. Work and resources (run `{runs['queries']}`)",
        "",
        (
            "Rows read by the scan (SF100, first warm run). Spark also shows files read. "
            "Spark Q2 shows more rows than the table holds (1,103,300). A final ORDER BY over the "
            "scan probably makes Spark read the input a second time to sample range bounds. "
            "This is not verified, so treat Spark rows read for Q2 as unreliable."
        ),
        "",
        work_table(q, "sf100"),
        "",
        "ClickHouse memory used by the query (SF100, MB, from `system.query_log`).",
        "",
        clickhouse_memory_table(q, "sf100"),
        "",
        (
            "Peak CPU and container memory of the Spark worker during the cold run (SF100). "
            "A cold run lasts 3 to 5 s, so it spans several 0.5 s samples. ClickHouse queries are "
            "shorter than one sample, so container CPU is not reported per query. "
            "The memory table above is the per-query figure for ClickHouse."
        ),
        "",
        resource_table(q, res, "sf100"),
        "",
    ]
    out += ["## 6. Operations (run `" + str(runs["ops"]) + "`)", ""]
    if ops:
        count = (ops.get("repeats") or {}).get("count", 1)
        out += [
            (
                f"Time of the change itself: median [min–max] of {count} repetitions, each on "
                "freshly built copies. Counts and footprint come from the last repetition."
            ),
            "",
            ops_matrix(ops),
            "",
            "![Write operation time](ops_time_sf100.svg)",
            "",
            "Change in footprint:",
            "",
            ops_footprint(ops),
            "",
        ]
        out += [
            f"![{q_} latency after each operation](ops_read_{q_.lower()}_sf100.svg)"
            for q_ in READ_QUERIES
        ]
        out += [""]
        out += ["Warm median latency of Q1, Q4, Q5 after each test:", "", ops_latency(ops), ""]
    else:
        out += ["Not run yet.", ""]
    out += ["## 7. Effects separated", ""]
    for effect in EFFECTS:
        out += [f"### {effect[0]}", "", effects_table(q, effect), ""]
    out += ["## 8. Limits", "", *LIMITS, ""]
    charts = {
        "latency_sf100.svg": latency_svg(q, "sf100"),
        "footprint_sf100.svg": footprint_svg(footprint, "sf100"),
    }
    if ops:
        charts["ops_time_sf100.svg"] = ops_time_svg(ops)
        for qid in READ_QUERIES:
            charts[f"ops_read_{qid.lower()}_sf100.svg"] = ops_read_svg(ops, qid)
    return "\n".join(out), charts


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queries", required=True, help="run with queries.json, resources.json")
    parser.add_argument("--phase2", required=True, help="run with parity, footprint, loads")
    parser.add_argument("--rowparity", required=True, help="run with row_parity.json")
    parser.add_argument("--ops", help="run with ops.json")
    args = parser.parse_args()
    text, charts = build(vars(args))
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "phase3_results.md").write_text(text)
    for name, svg in charts.items():
        (OUT / name).write_text(svg)
    print(f"wrote {OUT / 'phase3_results.md'} and {len(charts)} charts")


if __name__ == "__main__":
    main()

from pathlib import Path

import ch
import common as C

SQL_FILE = Path(__file__).with_name("arm_c.sql")


def parts(table: str) -> int:
    return int(ch.scalar(
        f"SELECT count() FROM system.parts WHERE database = 'landslide' "
        f"AND table = '{table}' AND active"
    ))


def once(sf: int) -> dict:
    table = f"events_sf{sf}"
    *setup, insert = ch.statements(SQL_FILE, sf=sf)
    for statement in setup:
        ch.query(statement)
    insert_sec = C.timed(lambda: ch.query(insert))
    before = parts(table)
    optimize_sec = C.timed(lambda: ch.query(f"OPTIMIZE TABLE landslide.{table} FINAL"))
    return {
        "insert_sec": insert_sec, "optimize_sec": optimize_sec,
        "parts_before": before, "parts_after": parts(table),
    }


def check(sf: int, rows: int, last: dict) -> None:
    table = f"landslide.events_sf{sf}"
    assert int(ch.scalar(f"SELECT count() FROM {table}")) == rows, f"arm_c sf{sf}: rows differ"
    years = int(ch.scalar(f"SELECT uniqExact(event_year) FROM {table}"))
    assert last["parts_after"] == years, f"arm_c sf{sf}: {last['parts_after']} parts, {years} years"


def main() -> None:
    run_id = C.new_run_id()
    for sf in C.FACTORS:
        rows = ch.canonical_rows(sf)
        reps = [once(sf) for _ in range(C.REPETITIONS)]
        check(sf, rows, reps[-1])
        entry = {
            "insert": C.load_entry([r["insert_sec"] for r in reps], rows),
            "optimize": C.load_entry([r["optimize_sec"] for r in reps], rows),
            "parts_before": [r["parts_before"] for r in reps],
            "parts_after": [r["parts_after"] for r in reps],
        }
        C.record(run_id, "loads.json", "arm_c", sf, entry)
        print(f"arm_c sf{sf}: {entry['insert']['seconds']} {entry['optimize']['seconds']}")


if __name__ == "__main__":
    main()

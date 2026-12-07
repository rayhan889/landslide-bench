from pathlib import Path

import ch
import common as C

SQL_FILE = Path(__file__).with_name("arm_c.sql")


def parts(arm: str, sf: int) -> int:
    return int(ch.scalar(
        f"SELECT count() FROM system.parts WHERE database = '{ch.DATABASE}' "
        f"AND table = '{ch.table_name(arm, sf)}' AND active"
    ))


def once(arm: str, sql_file: Path, sf: int) -> dict:
    *setup, insert = ch.statements(sql_file, sf=sf)
    for statement in setup:
        ch.query(statement)
    insert_sec = C.timed(lambda: ch.query(insert))
    before = parts(arm, sf)
    optimize_sec = C.timed(lambda: ch.query(f"OPTIMIZE TABLE {ch.table(arm, sf)} FINAL"))
    return {
        "insert_sec": insert_sec, "optimize_sec": optimize_sec,
        "parts_before": before, "parts_after": parts(arm, sf),
    }


def check(arm: str, sf: int, rows: int, last: dict) -> None:
    table = ch.table(arm, sf)
    assert int(ch.scalar(f"SELECT count() FROM {table}")) == rows, f"{arm} sf{sf}: rows differ"
    years = int(ch.scalar(f"SELECT uniqExact(event_year) FROM {table}"))
    assert last["parts_after"] == years, f"{arm} sf{sf}: {last['parts_after']} parts, {years} years"


def load(arm: str, sql_file: Path) -> None:
    run_id = C.new_run_id()
    for sf in C.FACTORS:
        rows = ch.canonical_rows(sf)
        reps = [once(arm, sql_file, sf) for _ in range(C.REPETITIONS)]
        check(arm, sf, rows, reps[-1])
        entry = {
            "insert": C.load_entry([r["insert_sec"] for r in reps], rows),
            "optimize": C.load_entry([r["optimize_sec"] for r in reps], rows),
            "parts_before": [r["parts_before"] for r in reps],
            "parts_after": [r["parts_after"] for r in reps],
        }
        C.record(run_id, "loads.json", arm, sf, entry)
        print(f"{arm} sf{sf}: {entry['insert']['seconds']} {entry['optimize']['seconds']}")


def main() -> None:
    load("arm_c", SQL_FILE)


if __name__ == "__main__":
    main()

from pathlib import Path

import ch
import common as C

SQL_FILE = Path(__file__).with_name("arm_c_prime.sql")


def once(sf: int) -> float:
    *setup, create = ch.statements(SQL_FILE, sf=sf)
    for statement in setup:
        ch.query(statement)
    return C.timed(lambda: ch.query(create))


def main() -> None:
    run_id = C.new_run_id()
    for sf in C.FACTORS:
        rows = ch.canonical_rows(sf)
        seconds = [once(sf) for _ in range(C.REPETITIONS)]
        got = int(ch.scalar(f"SELECT count() FROM landslide.events_sf{sf}_iceberg"))
        assert got == rows, f"arm_c_prime sf{sf}: read {got} rows, expected {rows}"
        C.record(run_id, "loads.json", "arm_c_prime", sf, C.load_entry(seconds, rows))
        print(f"arm_c_prime sf{sf}: {seconds}")


if __name__ == "__main__":
    main()

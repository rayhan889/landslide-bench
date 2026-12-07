from pathlib import Path

from arm_c import load

SQL_FILE = Path(__file__).with_name("arm_c_zstd.sql")


def main() -> None:
    load("arm_c_zstd", SQL_FILE)


if __name__ == "__main__":
    main()

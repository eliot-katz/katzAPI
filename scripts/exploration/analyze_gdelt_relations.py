import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "exploration" / "gdelt"

TIMESTAMP = "20261210154500"


def read_event_ids(path: Path) -> set[str]:
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(
            file,
            delimiter="\t",
            quoting=csv.QUOTE_NONE,
        )

        return {row[0] for row in reader if row and row[0]}


def main() -> None:
    events = read_event_ids(DATA_DIR / f"{TIMESTAMP}.export.CSV")

    mentions = read_event_ids(DATA_DIR / f"{TIMESTAMP}.mentions.CSV")

    common = events & mentions
    external = mentions - events
    without_mentions = events - mentions

    print(f"Unique event IDs: {len(events)}")
    print(f"Unique mentioned event IDs: {len(mentions)}")
    print(f"Common IDs: {len(common)}")
    print(f"Mentions referencing other events: {len(external)}")
    print(f"Events without matching mentions: {len(without_mentions)}")

    if mentions:
        print(f"Local join coverage: {len(common) / len(mentions):.2%}")


if __name__ == "__main__":
    main()

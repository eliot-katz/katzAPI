import csv
import sys
from collections import Counter
from pathlib import Path

csv.field_size_limit(sys.maxsize)
ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "exploration" / "gdelt"

DATASETS = {
    "events": ("*.export.CSV", 61),
    "mentions": ("*.mentions.CSV", 16),
    "gkg": ("*.gkg.csv", 27),
}


def analyze_file(path: Path, expected_columns: int) -> None:
    column_counts = Counter()
    missing_counts = Counter()

    total_rows = 0
    valid_rows = 0
    invalid_rows = 0

    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(
            file,
            delimiter="\t",
            quoting=csv.QUOTE_NONE,
        )

        for row in reader:
            total_rows += 1
            column_counts[len(row)] += 1

            if len(row) != expected_columns:
                invalid_rows += 1
                continue

            valid_rows += 1

            for index, value in enumerate(row):
                if not value.strip():
                    missing_counts[index + 1] += 1

    print(f"\nFile: {path.name}")
    print(f"Size: {path.stat().st_size / 1024**2:.2f} MiB")
    print(f"Total rows: {total_rows}")
    print(f"Valid rows: {valid_rows}")
    print(f"Invalid rows: {invalid_rows}")
    print(f"Column distribution: {dict(column_counts)}")

    print("\nMost incomplete columns:")

    for column, count in missing_counts.most_common(10):
        percentage = count / valid_rows * 100

        print(f"  Column {column:2d}: {count:6d} missing ({percentage:.2f}%)")


def main() -> None:
    for dataset, (pattern, expected_columns) in DATASETS.items():
        print(f"\n{'=' * 60}")
        print(f"DATASET: {dataset.upper()}")
        print(f"{'=' * 60}")

        files = sorted(DATA_DIR.glob(pattern))

        if not files:
            print("No files found.")
            continue

        for path in files:
            analyze_file(path, expected_columns)


if __name__ == "__main__":
    main()

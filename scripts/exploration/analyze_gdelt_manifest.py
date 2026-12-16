"""Analyze the structure, completeness and volume of a GDELT manifest."""

import argparse
import json
import re
import statistics
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

DATASETS = ("events", "mentions", "gkg")

DATASET_SUFFIXES = {
    "export.CSV.zip": "events",
    "mentions.CSV.zip": "mentions",
    "gkg.csv.zip": "gkg",
}

DATASET_BITS = {
    "events": 1,
    "mentions": 2,
    "gkg": 4,
}

COMPLETE_MASK = 7

PUBLICATION_INTERVAL = timedelta(minutes=15)

FILENAME_PATTERN = re.compile(
    r"(?P<timestamp>\d{14})\."
    r"(?P<suffix>export\.CSV\.zip|mentions\.CSV\.zip|gkg\.csv\.zip)"
)

CHECKSUM_PATTERN = re.compile(r"[a-fA-F0-9]{32}")


def parse_line(line):
    """Parse and validate a historical manifest entry."""
    fields = line.split()

    if len(fields) != 3:
        raise ValueError("invalid_field_count")

    raw_size, checksum, url = fields

    if not raw_size.isascii() or not raw_size.isdecimal():
        raise ValueError("invalid_size")

    size = int(raw_size)

    if size <= 0:
        raise ValueError("invalid_size")

    if not CHECKSUM_PATTERN.fullmatch(checksum):
        raise ValueError("invalid_checksum")

    parsed_url = urlsplit(url)

    if (
        parsed_url.scheme not in {"http", "https"}
        or parsed_url.netloc != "data.gdeltproject.org"
        or parsed_url.query
        or parsed_url.fragment
    ):
        raise ValueError("invalid_url")

    filename = parsed_url.path.rsplit("/", 1)[-1]

    if parsed_url.path != f"/gdeltv2/{filename}":
        raise ValueError("invalid_path")

    match = FILENAME_PATTERN.fullmatch(filename)

    if match is None:
        raise ValueError("invalid_filename")

    try:
        timestamp = datetime.strptime(
            match.group("timestamp"),
            "%Y%m%d%H%M%S",
        ).replace(tzinfo=UTC)
    except ValueError as exc:
        raise ValueError("invalid_timestamp") from exc

    dataset = DATASET_SUFFIXES[match.group("suffix")]

    return timestamp, dataset, size, checksum.lower(), url


def size_statistics(sizes):
    """Compute descriptive statistics for compressed archive sizes."""
    if not sizes:
        return {}

    total = sum(sizes)

    return {
        "count": len(sizes),
        "total_bytes": total,
        "min_bytes": min(sizes),
        "max_bytes": max(sizes),
        "mean_bytes": statistics.mean(sizes),
        "median_bytes": statistics.median(sizes),
        "total_gib": round(total / 1024**3, 3),
        "total_tib": round(total / 1024**4, 3),
    }


def analyze_manifest(path):
    """Analyze a manifest without downloading any referenced archive."""
    started_at = time.perf_counter()

    counters = Counter()
    invalid_reasons = Counter()
    invalid_examples = []
    conflict_examples = []

    dataset_sizes = defaultdict(list)
    yearly_counts = defaultdict(Counter)
    yearly_bytes = defaultdict(Counter)
    daily_bytes = defaultdict(Counter)

    publications = defaultdict(int)
    publication_bytes = defaultdict(int)

    seen_files = {}

    first_timestamp = None
    last_timestamp = None
    previous_timestamp = None

    with path.open("rb") as stream:
        for line_number, raw_line in enumerate(stream, start=1):
            counters["total_lines"] += 1

            if not raw_line.strip():
                counters["empty_lines"] += 1
                continue

            try:
                line = raw_line.decode("utf-8").strip()

                timestamp, dataset, size, checksum, url = parse_line(line)

            except (UnicodeDecodeError, ValueError) as exc:
                counters["invalid_lines"] += 1
                reason = "invalid_encoding" if isinstance(exc, UnicodeDecodeError) else str(exc)
                invalid_reasons[reason] += 1

                if len(invalid_examples) < 20:
                    invalid_examples.append(
                        {
                            "line_number": line_number,
                            "reason": reason,
                            "content": raw_line[:300].decode("utf-8", errors="replace"),
                        }
                    )

                continue

            counters["valid_lines"] += 1

            if previous_timestamp is not None and timestamp < previous_timestamp:
                counters["chronological_inversions"] += 1

            previous_timestamp = timestamp

            if timestamp.minute % 15 != 0 or timestamp.second != 0:
                counters["off_grid_entries"] += 1

            identity = (timestamp, dataset)

            metadata = (size, checksum, url)

            if identity in seen_files:
                if seen_files[identity] == metadata:
                    counters["exact_duplicates"] += 1
                else:
                    counters["conflicting_duplicates"] += 1

                    if len(conflict_examples) < 20:
                        conflict_examples.append(
                            {
                                "line_number": line_number,
                                "timestamp": timestamp.isoformat(),
                                "dataset": dataset,
                                "original": seen_files[identity],
                                "conflicting": metadata,
                            }
                        )

                continue

            seen_files[identity] = metadata
            counters["unique_files"] += 1

            first_timestamp = (
                timestamp if first_timestamp is None else min(first_timestamp, timestamp)
            )

            last_timestamp = timestamp if last_timestamp is None else max(last_timestamp, timestamp)

            dataset_sizes[dataset].append(size)

            yearly_counts[timestamp.year][dataset] += 1
            yearly_bytes[timestamp.year][dataset] += size
            daily_bytes[timestamp.date().isoformat()][dataset] += size

            publications[timestamp] |= DATASET_BITS[dataset]
            publication_bytes[timestamp] += size

    if not seen_files:
        raise ValueError("No valid archive references found")

    complete_publications = sum(mask == COMPLETE_MASK for mask in publications.values())

    partial_publications = len(publications) - complete_publications

    missing_datasets = Counter()

    for mask in publications.values():
        for dataset, bit in DATASET_BITS.items():
            if not mask & bit:
                missing_datasets[dataset] += 1

    ordered_timestamps = sorted(publications)

    on_grid_timestamps = [
        timestamp
        for timestamp in ordered_timestamps
        if timestamp.minute % 15 == 0 and timestamp.second == 0
    ]

    gaps = []
    expected_publications = 0
    missing_publications = 0

    if on_grid_timestamps:
        expected_publications = (
            on_grid_timestamps[-1] - on_grid_timestamps[0]
        ) // PUBLICATION_INTERVAL + 1

        missing_publications = expected_publications - len(on_grid_timestamps)

        for previous, current in zip(
            on_grid_timestamps,
            on_grid_timestamps[1:],
            strict=False,
        ):
            interval = current - previous

            if interval > PUBLICATION_INTERVAL:
                missing_slots = interval // PUBLICATION_INTERVAL - 1

                gaps.append(
                    {
                        "previous_publication": previous.isoformat(),
                        "next_publication": current.isoformat(),
                        "first_missing": (previous + PUBLICATION_INTERVAL).isoformat(),
                        "last_missing": (current - PUBLICATION_INTERVAL).isoformat(),
                        "missing_publications": missing_slots,
                        "gap_hours": interval.total_seconds() / 3600,
                    }
                )

    gaps.sort(
        key=lambda gap: gap["missing_publications"],
        reverse=True,
    )

    yearly_summary = {}

    for year in sorted(yearly_counts):
        counts = yearly_counts[year]
        volumes = yearly_bytes[year]

        yearly_summary[str(year)] = {
            "files": dict(counts),
            "total_files": sum(counts.values()),
            "bytes": dict(volumes),
            "total_bytes": sum(volumes.values()),
            "total_gib": round(sum(volumes.values()) / 1024**3, 3),
        }

    backfill = {}

    window_end = last_timestamp + PUBLICATION_INTERVAL

    for days in (1, 7, 30, 90, 365):
        window_start = window_end - timedelta(days=days)

        counts = Counter()
        volumes = Counter()

        for (timestamp, dataset), metadata in seen_files.items():
            if window_start <= timestamp < window_end:
                counts[dataset] += 1
                volumes[dataset] += metadata[0]

        observed = [
            timestamp for timestamp in ordered_timestamps if window_start <= timestamp < window_end
        ]

        total_bytes = sum(volumes.values())

        backfill[str(days)] = {
            "start": window_start.isoformat(),
            "end_exclusive": window_end.isoformat(),
            "observed_publications": len(observed),
            "expected_publications": days * 96,
            "complete_publications": sum(
                publications[timestamp] == COMPLETE_MASK for timestamp in observed
            ),
            "files": dict(counts),
            "total_files": sum(counts.values()),
            "bytes": dict(volumes),
            "total_bytes": total_bytes,
            "total_gib": round(total_bytes / 1024**3, 3),
        }

    total_archive_bytes = sum(sum(sizes) for sizes in dataset_sizes.values())

    return {
        "manifest": {
            "filename": path.name,
            "size_bytes": path.stat().st_size,
            "first_publication": first_timestamp.isoformat(),
            "last_publication": last_timestamp.isoformat(),
        },
        "structure": dict(counters),
        "invalid_reasons": dict(invalid_reasons),
        "invalid_examples": invalid_examples,
        "conflict_examples": conflict_examples,
        "datasets": {dataset: size_statistics(dataset_sizes[dataset]) for dataset in DATASETS},
        "publications": {
            "observed": len(publications),
            "complete": complete_publications,
            "partial": partial_publications,
            "on_grid": len(on_grid_timestamps),
            "off_grid": (len(publications) - len(on_grid_timestamps)),
            "expected_on_grid": expected_publications,
            "missing_on_grid": missing_publications,
            "missing_datasets_in_observed": {
                dataset: missing_datasets[dataset] for dataset in DATASETS
            },
            "gap_count": len(gaps),
            "largest_gaps": gaps[:20],
        },
        "yearly_summary": yearly_summary,
        "daily_summary": {day: dict(volumes) for day, volumes in sorted(daily_bytes.items())},
        "backfill": backfill,
        "total_archive_bytes": total_archive_bytes,
        "total_archive_gib": round(total_archive_bytes / 1024**3, 3),
        "total_archive_tib": round(total_archive_bytes / 1024**4, 3),
        "analysis_duration_seconds": round(time.perf_counter() - started_at, 3),
    }


def print_summary(report):
    """Print the main analytical results."""
    print("\n=== MANIFEST ===")
    for key, value in report["manifest"].items():
        print(f"{key}: {value}")

    print("\n=== STRUCTURE ===")
    structure = report["structure"]

    for key in (
        "total_lines",
        "empty_lines",
        "valid_lines",
        "invalid_lines",
        "unique_files",
        "exact_duplicates",
        "conflicting_duplicates",
        "chronological_inversions",
        "off_grid_entries",
    ):
        print(f"{key}: {structure.get(key, 0):,}")

    print("\n=== INVALID REASONS ===")
    print(json.dumps(report["invalid_reasons"], indent=2))

    print("\n=== DATASETS ===")

    for dataset, values in report["datasets"].items():
        print(f"\n{dataset.upper()}")

        for key, value in values.items():
            print(f"  {key}: {value:,.3f}")

    print("\n=== PUBLICATIONS ===")

    for key, value in report["publications"].items():
        if key != "largest_gaps":
            print(f"{key}: {value}")

    print("\n=== LARGEST HISTORICAL GAPS ===")

    for gap in report["publications"]["largest_gaps"][:10]:
        print(
            f"{gap['first_missing']} -> "
            f"{gap['last_missing']} | "
            f"missing={gap['missing_publications']:,}"
        )

    print("\n=== YEARLY SUMMARY ===")

    for year, values in report["yearly_summary"].items():
        print(
            f"{year}: "
            f"files={values['total_files']:,} | "
            f"volume={values['total_gib']:,.3f} GiB | "
            f"datasets={values['files']}"
        )

    print("\n=== BACKFILL ESTIMATES ===")

    for days, values in report["backfill"].items():
        print(
            f"{days:>3} days | "
            f"publications={values['observed_publications']:,} | "
            f"files={values['total_files']:,} | "
            f"volume={values['total_gib']:,.3f} GiB"
        )

    print("\n=== TOTAL ARCHIVE VOLUME ===")
    print(f"Bytes: {report['total_archive_bytes']:,}")
    print(f"GiB: {report['total_archive_gib']:,.3f}")
    print(f"TiB: {report['total_archive_tib']:,.3f}")

    print(
        "\nAnalysis duration:",
        report["analysis_duration_seconds"],
        "seconds",
    )


def main():
    parser = argparse.ArgumentParser(description="Analyze a local GDELT historical manifest.")

    parser.add_argument(
        "manifest",
        type=Path,
        help="Path to the downloaded manifest snapshot.",
    )

    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Path to the generated JSON report.",
    )

    args = parser.parse_args()

    if not args.manifest.is_file():
        parser.error(f"Manifest not found: {args.manifest}")

    if args.manifest.resolve() == args.output.resolve():
        parser.error("Output must not overwrite the manifest")

    report = analyze_manifest(args.manifest)

    args.output.parent.mkdir(parents=True, exist_ok=True)

    temporary_output = args.output.with_suffix(args.output.suffix + ".part")

    temporary_output.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    temporary_output.replace(args.output)

    print_summary(report)

    print("\nJSON report saved:", args.output)


if __name__ == "__main__":
    main()

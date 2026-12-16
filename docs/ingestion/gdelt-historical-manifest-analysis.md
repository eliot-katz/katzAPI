# GDELT Historical Manifest Analysis

## 1. Overview

- Project: IndustriaScope
- Milestone: M1.8.4 — Historical Manifest Discovery
- Phase: M1.8.4.2 — Manifest Format & Volume Analysis
- Analysis date: 2026-12-16
- Status: Completed
- Source: GDELT 2.0 non-translated datasets

This document records the exploratory analysis of the GDELT historical manifest and establishes the technical requirements for the historical discovery component.

No referenced archive was downloaded during this investigation.

## 2. Source endpoints

| Endpoint | Purpose |
|---|---|
| `lastupdate.txt` | Latest publication discovery |
| `masterfilelist.txt` | Historical archive discovery |
| `lastupdate-translation.txt` | Latest translated datasets |
| `masterfilelist-translation.txt` | Historical translated datasets |

Base URL: `https://data.gdeltproject.org/gdeltv2/`

Translated datasets remain outside the current ingestion scope.

## 3. HTTP behavior

The investigation confirmed:

- HTTP range requests return HTTP 206.
- Conditional requests using a matching `If-None-Match` return HTTP 304.
- An invalid `If-Range` validator still returned HTTP 206.
- The historical manifest changes as new references become available.
- Independent reads of the latest and historical manifests may observe different versions.

The implementation must not assume that the historical manifest is append-only or that `If-Range` guarantees snapshot consistency.

The preferred initial strategy is a complete streamed download, conditional refresh using ETag, integrity validation and atomic local publication.

## 4. Reference snapshot

| Property | Value |
|---|---|
| Filename | `masterfilelist_20261216T212517Z.txt` |
| Size | 130,481,183 bytes |
| First publication | 2015-02-18 23:00 UTC |
| Last publication | 2026-12-16 21:30 UTC |
| MD5 | `db02549f9a8e433a637646f6e0f7acc5` |
| Generation | `1797456035368982` |
| Download duration | 6.59 seconds |

SHA256:

`e1405d51d04fd06a1e83ed99c69029ed7a2f9a878ea9d2ca53d48c05acf73fff`

The snapshot size, MD5 and locally recorded SHA256 were verified.

The raw snapshot and generated reports are stored outside the Git repository.

## 5. Manifest structure

Each valid reference contains three whitespace-separated fields:

`<archive_size> <md5_checksum> <archive_url>`

Archive identity is determined by the publication timestamp and dataset.

Supported datasets:

- Events: `.export.CSV.zip`
- Mentions: `.mentions.CSV.zip`
- GKG: `.gkg.csv.zip`

### 5.1. Structural statistics

| Metric | Value |
|---|---:|
| Total lines | 1,222,050 |
| Valid lines | 1,221,989 |
| Invalid lines | 61 |
| Empty lines | 0 |
| Unique archive identities | 1,221,989 |
| Exact duplicates | 0 |
| Conflicting duplicates | 0 |
| Chronological inversions | 1,133 |
| Off-grid entries | 0 |
| Valid line rate | 99.995008% |

### 5.2. Invalid entries

All 61 invalid lines contain only the following URL:

`http://data.gdeltproject.org/gdeltv2/`

Each line contains one field and occupies 38 bytes, including the newline.

These entries contain no archive size, checksum, filename or publication timestamp.

Their intended archive identities cannot be reconstructed deterministically.

Historical discovery must reject malformed references, record rejection statistics and continue within configured error limits.

Automatic reconstruction of missing metadata is prohibited.

The latest manifest retains its existing strict parsing behavior.

### 5.3. Chronological ordering

The historical manifest is not strictly chronological.

| Inversion amplitude | Count |
|---|---:|
| Up to 15 minutes | 912 |
| 15 minutes to 1 hour | 119 |
| 1 hour to 1 day | 85 |
| 1 day to 7 days | 17 |
| 7 days to 30 days | 0 |
| Over 30 days | 0 |

Dataset transitions:

- GKG to Events: 1,132
- GKG to GKG: 1

The largest adjacent inversion was approximately 5.865 days.

Historical filtering must scan the complete snapshot. Early termination based on publication timestamps is unsafe.

Adjacent inversion amplitudes do not establish an upper bound on the delay of historical corrections.

## 6. Publication completeness

| Metric | Value |
|---|---:|
| Observed publications | 407,333 |
| Complete publications | 407,328 |
| Partial publications | 5 |
| Expected 15-minute slots | 414,619 |
| Missing slots | 7,286 |
| Historical gap count | 2,244 |
| Temporal coverage | 98.242724% |
| Complete observed publications | 99.998773% |

The expected publication count assumes a continuous 15-minute cadence between the first and last observed timestamps.

### 6.1. Partial publications

The following publications contain GKG references but no Events or Mentions references:

| Publication timestamp (UTC) | Available | Missing |
|---|---|---|
| 2016-04-25 15:30 | GKG | Events, Mentions |
| 2017-05-10 07:45 | GKG | Events, Mentions |
| 2017-07-21 09:00 | GKG | Events, Mentions |
| 2017-07-21 10:45 | GKG | Events, Mentions |
| 2017-08-20 21:00 | GKG | Events, Mentions |

No reliable relationship between these missing references and the malformed manifest entries has been established.

### 6.2. Historical gaps

The largest observed gap extends from 2025-06-14 18:00 UTC to 2025-07-02 02:00 UTC, inclusive, representing 1,665 missing publication slots.

The 7,286 missing slots represent approximately 75.9 days of cumulative nominal publication time.

A missing manifest reference does not prove that the corresponding archive never existed or that GDELT was entirely unavailable.

Downstream analytics must distinguish:

- Missing publication references.
- Partial publications.
- Referenced but unavailable archives.
- Successfully ingested archives.
- Archives intentionally excluded by ingestion scope.

Missing data must not be interpreted as zero geopolitical activity.

## 7. Archive volume

All volumes represent compressed archive sizes advertised by the manifest.

| Dataset | Archive count | Total bytes | Total GiB |
|---|---:|---:|---:|
| Events | 407,328 | 40,442,370,091 | 37.665 |
| Mentions | 407,328 | 68,400,923,715 | 63.703 |
| GKG | 407,333 | 2,904,273,734,498 | 2,704.816 |
| Total | 1,221,989 | 3,013,117,028,304 | 2,806.184 |

The total historical volume is approximately 2.740 TiB.

GKG accounts for approximately 96.39% of the total compressed volume.

Events and Mentions together account for approximately 101.368 GiB.

### 7.1. Archive size statistics

| Metric | Events | Mentions | GKG |
|---|---:|---:|---:|
| Minimum bytes | 200 | 204 | 194 |
| Maximum bytes | 2,839,107 | 3,225,779 | 57,277,170 |
| Mean bytes | 99,286.988 | 167,925.907 | 7,129,974.086 |
| Median bytes | 91,569 | 148,038 | 6,484,075 |

All valid advertised archive sizes are below the current 100 MiB compressed archive limit.

The manifest does not provide uncompressed sizes. Therefore, this analysis does not validate the current 500 MiB uncompressed archive limit.

### 7.2. Annual volume

| Year | Archive count | Compressed GiB |
|---|---:|---:|
| 2015 | 90,420 | 264.899 |
| 2016 | 105,274 | 388.477 |
| 2017 | 102,142 | 335.913 |
| 2018 | 102,144 | 301.240 |
| 2019 | 105,087 | 251.059 |
| 2020 | 97,653 | 208.807 |
| 2021 | 103,290 | 180.174 |
| 2022 | 105,105 | 159.369 |
| 2023 | 104,625 | 206.971 |
| 2024 | 105,402 | 196.935 |
| 2025 | 100,077 | 167.247 |
| 2026 | 100,770 | 145.092 |

The years 2015 and 2026 are partial years in this snapshot.

Changes in compressed volume do not directly establish changes in news coverage or geopolitical activity.

## 8. Backfill volume estimates

The following windows are relative to the final publication in the reference snapshot.

| Window | Observed publications | Archives | Compressed GiB |
|---|---:|---:|---:|
| 1 day | 96 | 288 | 0.457 |
| 7 days | 672 | 2,016 | 2.616 |
| 30 days | 2,880 | 8,640 | 11.445 |
| 90 days | 8,640 | 25,920 | 35.140 |
| 365 days | 35,039 | 105,117 | 150.758 |
| Full history | 407,333 | 1,221,989 | 2,806.184 |

These values are reference estimates, not guaranteed future ingestion volumes.

A complete historical backfill exceeds the available local disk capacity and is incompatible with the current AWS budget.

Historical ingestion must support explicit temporal boundaries, dataset selection, archive count limits and byte limits.

## 9. Exploration tooling

Script:

`scripts/exploration/analyze_gdelt_manifest.py`

The script uses the Python standard library and provides:

- Structural validation.
- Duplicate detection.
- Chronological inversion detection.
- Publication completeness analysis.
- Historical gap detection.
- Exact archive size statistics.
- Annual and daily volume aggregation.
- Backfill volume estimates.
- JSON report generation.

Usage:

```bash
python scripts/exploration/analyze_gdelt_manifest.py \
    /path/to/masterfilelist.txt \
    --output /path/to/analysis.json
```

### 9.1. Performance

| Metric | Result |
|---|---:|
| Initial analysis duration | 28.302 seconds |
| Benchmark duration | 30.630 seconds |
| User CPU time | 27.903 seconds |
| System CPU time | 2.765 seconds |
| Peak RSS | 648.79 MiB |
| Processing throughput | 39,898 lines/second |
| Manifest processing throughput | 4.06 MiB/second |

Peak RSS was measured using Python's `resource` module under Linux.

The script reads the input progressively but retains archive identities and statistical structures in memory.

Its memory complexity grows with the number of unique references. It is an exploratory tool, not a bounded-memory production parser.

### 9.2. Validation

The following checks succeeded:

- Ruff linting and formatting.
- Python compilation.
- Snapshot SHA256 verification.
- Successful analysis execution.
- Structural count consistency.
- Dataset count consistency.
- Publication completeness consistency.
- Temporal coverage consistency.
- Annual and daily volume consistency.
- Independent inversion count verification.
- Independent partial publication verification.

These checks do not replace dedicated automated parser tests.

## 10. Production architecture requirements

The historical discovery implementation must:

1. Download manifests progressively with explicit resource limits.
2. Validate snapshot integrity before exposing references.
3. Support conditional refresh using ETag.
4. Preserve the previous validated snapshot when refresh fails.
5. Scan the entire snapshot without assuming chronological ordering.
6. Apply explicit UTC temporal filters.
7. Support dataset-specific selection.
8. Bound memory consumption independently of the full historical archive count.
9. Reject malformed entries with observable error statistics.
10. Detect conflicting metadata for selected archive identities.
11. Produce deterministic discovery results.
12. Enforce archive count and byte limits before backfill execution.
13. Reuse existing ingestion contracts, repository and storage abstractions.
14. Preserve independent archive ingestion and retry behavior.
15. Keep discovery separate from archive download execution.
16. Distinguish publication completeness from dataset selection.

## 11. Limitations

This analysis describes one verified historical manifest snapshot.

It does not establish:

- Permanent availability of referenced archives.
- The cause of historical publication gaps.
- The origin of malformed manifest entries.
- Append-only behavior across all manifest versions.
- A guaranteed maximum historical correction delay.
- Future archive sizes.
- Uncompressed archive volume.
- Actual AWS ingestion or storage costs.

The production implementation must remain robust to changes in source behavior.

## 12. Conclusion

The historical GDELT manifest is suitable for controlled historical discovery.

Its size, chronological disorder, isolated malformed entries and archive volume require a dedicated discovery component rather than direct reuse of the latest-manifest parsing strategy.

The next phase is M1.8.4.3 — Historical Discovery Architecture.
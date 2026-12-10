# ADR-004 — Independent File Ingestion and Partial Batch Recovery

## Status

Accepted — 2026-12-10

## Context

During the initial exploration of GDELT 2.0, a file referenced by the latest publication manifest returned an HTTP 404 error.

The Events archive associated with publication timestamp `20261210161500` could not be downloaded, although its URL was present in `lastupdate.txt`.

An earlier complete publication, `20261210154500`, was successfully retrieved and used for exploratory analysis.

The exact cause of the missing archive has not been established.

This observation demonstrates that the presence of a file in a source manifest does not guarantee its immediate availability.

## Empirical Validation

The complete GDELT publication `20261210154500` was analyzed to evaluate structural consistency, archive integrity, missing values, storage requirements and cross-dataset relationships.

### Structural validation

| Dataset | Rows | Expected columns | Invalid rows |
|---|---:|---:|---:|
| Events | 1,245 | 61 | 0 |
| Mentions | 3,488 | 16 | 0 |
| GKG | 1,330 | 27 | 0 |

All three ZIP archives passed internal integrity checks. Source-level checksum and exact file size verification against the corresponding historical manifest remain to be completed.

Several optional fields exhibited high missing-value rates. Missing optional attributes must not be treated as structural ingestion failures.

### Cross-dataset relationships

The analysis identified:

- 1,245 unique event identifiers in Events.
- 2,325 unique event identifiers referenced by Mentions.
- 1,245 identifiers shared by both datasets.
- 1,080 referenced event identifiers absent from the current Events publication.
- No local event identifiers without a matching mention.

The local join coverage was 53.55% of distinct referenced event identifiers.

These results demonstrate that a complete publication batch does not guarantee complete referential coverage. Historical event partitions and reconciliation mechanisms are required to resolve references across publication boundaries.

### Storage observations

The three compressed archives occupied approximately 5.71 MiB, compared with approximately 18.93 MiB of uncompressed data.

GKG represented the majority of the observed storage volume.

These measurements support preserving compressed source archives in the Bronze layer and deferring decompression to downstream processing.

The results are based on a single publication and must not be considered representative of long-term GDELT data quality or volume.

## Decision

IndustriaScope will ingest each GDELT archive independently rather than requiring all three datasets to be available simultaneously.

The ingestion service will:

- Track individual files using their dataset, publication timestamp and source URL.
- Support partially available publication batches.
- Validate file size, checksum and archive integrity.
- Retry potentially transient download failures using configurable retry policies.
- Persist file-level ingestion metadata and checkpoints.
- Avoid redundant downloads and storage operations.
- Recover missing publications through historical manifest discovery.
- Track batch completeness separately from individual file ingestion status.
- Preserve compressed source archives without modifying their contents.
- Distinguish publication completeness from cross-dataset referential completeness.
- Preserve unresolved event references for downstream reconciliation.

Raw files will be partitioned using their publication timestamps rather than their extracted event dates.

## Consequences

### Advantages

- Improved resilience to upstream failures.
- Reduced risk of data loss.
- Support for partial ingestion and historical recovery.
- Improved observability and traceability.
- Independent processing of available datasets.

### Trade-offs

- Additional checkpoint and metadata management.
- Increased orchestration complexity.
- Potentially incomplete cross-dataset joins.
- Additional reconciliation and retry mechanisms.

## Future considerations

- Configurable retry intervals and maximum retry windows.
- Historical backfill and reconciliation jobs.
- Monitoring of incomplete publication batches.
- Idempotent storage operations.
- Cross-partition joins between Events, Mentions and GKG.
- Alerts for persistent source availability failures.
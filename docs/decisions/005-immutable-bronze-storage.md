# ADR-005 — Immutable and Idempotent Bronze Storage

## Status

Accepted — 2026-12-13

## Context

IndustriaScope requires a reliable storage layer for raw datasets collected from external data providers.

The Bronze layer must preserve original source archives without transformation, support reproducible downstream processing, and prevent redundant downloads or accidental overwrites.

The ingestion service must operate consistently across local development infrastructure and AWS cloud environments.

Previous GDELT exploration demonstrated that publication manifests may reference temporarily unavailable archives, as documented in ADR-004.

Storage operations must therefore remain independent at the file level and support partially available publication batches.

## Decision

IndustriaScope adopts an immutable, idempotent and S3-compatible Bronze storage architecture.

### Storage abstraction

The ingestion service uses a dedicated storage abstraction to separate collection logic from object storage implementation.

The architecture includes:

- A `StorageBackend` abstraction.
- An `S3StorageBackend` implementation.
- A shared S3 client factory.
- Environment-based storage configuration.
- Dedicated storage exceptions.

The same ingestion pipeline supports both local S3-compatible storage and Amazon S3 without requiring changes to the collection logic.

### Storage backends

Two storage environments are supported:

| Environment | Backend | Authentication |
|---|---|---|
| Local development | Silo | Local development credentials |
| AWS development | Amazon S3 | AWS IAM Identity Center and SSO |
| Future cloud workloads | Amazon S3 | IAM execution roles |

Permanent AWS access keys are not required for local development.

### Object naming and partitioning

Raw archives are stored using deterministic object keys based on the source, dataset and publication timestamp.

Example:

```text
gdelt/mentions/year=2026/month=12/day=13/hour=22/
    20261213220000.mentions.CSV.zip
```

Publication timestamps are interpreted in UTC.

Partitioning is based on publication time rather than extracted event dates.

This approach provides:

- Deterministic object identification.
- Efficient time-based data discovery.
- Compatibility with future Spark processing.
- Separation between source publication time and event occurrence time.

### Archive preservation

Original compressed archives are preserved in the Bronze layer.

Before storage, downloaded archives are validated against:

- Expected file size.
- Source-provided MD5 checksum.
- ZIP archive integrity.

Raw archives are not transformed or decompressed into persistent Bronze objects.

Temporary local files are removed after processing.

### Idempotency

Before downloading an archive, the ingestion service checks whether the corresponding object already exists.

Existing valid objects are skipped.

Storage operations use conditional writes to prevent accidental overwrites during concurrent ingestion attempts.

Conflicting object metadata must be treated as a storage error rather than silently replacing an existing object.

Immutability is currently enforced at the application level. Infrastructure-level retention enforcement and S3 Object Lock are outside the current scope.

### Error handling and observability

Storage failures are handled independently from source download failures.

Storage error messages include relevant diagnostic information:

- Source file identifier.
- Target bucket.
- HTTP status code.
- AWS error code.
- AWS error message.

An invalid bucket configuration must be distinguishable from authentication, authorization and object consistency failures.

Partial ingestion failures do not prevent the processing of other available archives.

The ingestion process reports stored, skipped and failed archives, together with missing manifest references.

## Validation

Validation performed on 2026-12-13 confirmed:

- Successful ingestion into local S3-compatible storage.
- Successful ingestion into Amazon S3.
- AWS authentication through IAM Identity Center.
- Deterministic object partitioning.
- Idempotent ingestion across repeated executions.
- Independent handling of unavailable GDELT archives.
- Improved storage error diagnostics.

The AWS Bronze bucket contained the following validated object:

```text
gdelt/mentions/year=2026/month=12/day=13/hour=22/
    20261213220000.mentions.CSV.zip
```

Object size: approximately 45.9 KiB.

A subsequent ingestion attempt correctly skipped the existing Mentions archive while reporting HTTP 404 errors for the Events and GKG archives.

### Automated tests

| Metric | Result |
|---|---|
| Unit tests passed | 72 |
| Tests deselected | 12 |
| Global statement coverage | 90% |
| S3 storage backend coverage | 93% |
| Ingestion orchestration coverage | 69% |
| Shared S3 factory coverage | 20% |
| Ruff linting | Passed |
| Ruff formatting | Passed |

## Consequences

### Advantages

- Reproducible raw data processing.
- Reduced redundant downloads and storage operations.
- Protection against accidental application-level overwrites.
- Consistent local and cloud ingestion workflows.
- Improved storage error diagnostics.
- Compatibility with future distributed processing.
- Independent recovery of partially available publications.

### Trade-offs

- Additional storage metadata validation.
- Additional object existence requests.
- Increased complexity when handling concurrent writes.
- Dependence on correct storage configuration and IAM permissions.
- No atomic transaction across object storage and the future ingestion registry.

## Current limitations

- Ingestion state is not yet persisted in PostgreSQL.
- Missing archives may no longer be discovered once the latest source manifest changes.
- Historical backfill and automated reconciliation are not yet implemented.
- Infrastructure-level immutability is not enforced.
- Dedicated shared S3 factory test coverage remains limited.
- The full integration test suite has not been validated during the latest test run.
- Local persistence after a service restart has not been explicitly revalidated during this milestone.

## Future considerations

- PostgreSQL-based ingestion metadata registry.
- Persistent file-level checkpoints.
- Retry scheduling and historical recovery.
- Reconciliation between PostgreSQL and object storage.
- Infrastructure-level immutability policies.
- Storage lifecycle management.
- Monitoring of ingestion completeness.
- Additional integration and concurrency testing.

## Related decisions

- ADR-002 — S3-Compatible Object Storage
- ADR-003 — Hybrid AWS Storage
- ADR-004 — Independent File Ingestion and Partial Batch Recovery

# Cache-Aware Retry — Implementation and Live Validation Report

## 1. Executive Summary

**Validation date:** December 16, 2026

**Milestone:** M1.8.3 — Cache-Aware Retry Policy

**Project:** IndustriaScope

**Result:** Accepted within the defined validation scope.

IndustriaScope's persistent ingestion retry mechanism was extended to account for HTTP cache freshness information associated with temporarily unavailable GDELT archives.

The implementation was validated using automated tests, PostgreSQL integration tests, local Silo object storage, live GDELT responses, and AWS S3.

The validation demonstrated:

- Correct extraction of HTTP cache metadata.
- Source-aware retry scheduling.
- Persistent retry decisions.
- Prevention of premature archive downloads.
- Preservation of technical failure budgets.
- Historical recovery after natural cache expiration.
- Compatibility with previously registered archives.
- Successful AWS S3 ingestion.
- Binary integrity of all seven registered AWS archives.
- Logical isolation between local and AWS storage targets.

## 2. Implementation History

The implementation was delivered through seven incremental commits.

| Commit | Responsibility |
|---|---|
| 01c51a2 | HTTP cache freshness parser |
| c612628 | Cache-aware configuration and error contracts |
| d17c103 | GDELT HTTP cache metadata propagation |
| 1658d68 | Cache-aware retry scheduling |
| bd13159 | Persistent cache observations and retry decisions |
| 3f91d4b | Orchestrator integration |
| 115959a | End-to-end cache-aware retry validation |

The implementation builds upon the existing persistent ingestion architecture, including file registration, run tracking, attempt tracking, leases, historical backlog recovery, and retry scheduling.

## 3. Validation Environment

| Component | Configuration |
|---|---|
| Compute | Local WSL2 environment |
| Python | Python 3.11 |
| PostgreSQL | PostgreSQL 16 |
| Local object storage | Silo |
| Cloud object storage | AWS S3 |
| AWS region | eu-north-1 |
| AWS authentication | IAM Identity Center |
| Database migration | 0005 |
| Source | Live GDELT 2.0 |
| Environment | dev |

The collector and orchestrator were executed locally for both storage configurations.

The AWS validation therefore demonstrates cloud storage integration, not deployment of the ingestion compute workload to AWS.

## 4. Automated Validation

### 4.1 Unit and Integration Tests

The latest completed automated regression run before documentation reported:

| Metric | Result |
|---|---:|
| Successful tests | 959 |
| Failed tests | 0 |
| Aggregate coverage | 97% |
| Unit tests | 764 |
| PostgreSQL repository integration tests | 160 |
| Crash recovery integration tests | 4 |
| Retry integration tests | 31 |

AWS-specific automated tests were excluded from this regression run.

### 4.2 Validation Coverage

The automated test suite covers:

- HTTP cache parsing.
- Header normalization.
- Freshness source precedence.
- Invalid and missing metadata.
- Expired observations.
- Configuration validation.
- Error classification.
- Cache metadata propagation.
- Exponential backoff.
- Jitter.
- Cache delay computation.
- Delay caps.
- Failure budget exhaustion.
- Retry decision validation.
- PostgreSQL constraints.
- Persistence rollback scenarios.
- Orchestrator integration.
- Premature retry prevention.
- Historical backlog recovery.
- Renewed cache observations.
- Concurrent file claims.
- Crash recovery.

Integration tests use simulated HTTP responses and may explicitly modify test-only retry eligibility timestamps.

Live validation does not modify production registry retry timestamps.

## 5. Database Migration Validation

Before applying migration 0005 to the development ingestion registry:

- A PostgreSQL backup was created.
- The backup checksum was verified.
- The backup archive was inspected.
- A temporary database restoration was performed.
- Restored table counts were compared.
- The temporary restoration database was removed.

The migration was then applied successfully.

### Registry Baseline

| Table | Before migration | After migration |
|---|---:|---:|
| Publications | 6 | 6 |
| Files | 18 | 18 |
| Runs | 8 | 8 |
| Attempts | 29 | 29 |

All six new columns were confirmed nullable.

All three new database constraints were validated.

Historical attempts retained NULL values for the newly introduced cache metadata.

The test database also underwent an upgrade, downgrade, and re-upgrade validation.

The backup covers the PostgreSQL registry, not the physical Bronze object storage.

## 6. Runtime Configuration

The effective live retry configuration was:

| Parameter | Value |
|---|---:|
| Maximum technical failures | 10 |
| Initial delay | 60 seconds |
| Maximum backoff | 3600 seconds |
| Backoff factor | 2.0 |
| Jitter ratio | 0.2 |
| Cache-aware enabled | true |
| Cache safety margin | 30 seconds |
| Maximum cache delay | 86400 seconds |

The runtime environment was verified before live ingestion.

PostgreSQL, the local API, and Silo were operational.

## 7. Initial Live Local Ingestion

### 7.1 Run Summary

The first live cache-aware ingestion processed the publication identified by timestamp 20261216151500 and eligible historical backlog files.

| Metric | Result |
|---|---:|
| Run duration | Approximately 2.63 seconds |
| Manifest files | 3 |
| Unique work queue files | 5 |
| Stored files | 4 |
| Failed files | 1 |
| Deferred files | 0 |
| Run status | partial |

Four archives were stored, including two recovered historical archives.

The total successfully stored archive volume was 10,174,421 bytes.

### 7.2 Live HTTP 404 Observation

The Events archive for publication 20261216151500 returned HTTP 404.

Attempt identity: 30.

| Metric | Observed value |
|---|---:|
| Error code | SOURCE_NOT_FOUND |
| Error category | source_availability |
| Technical failure number | 1 |
| Cache freshness source | max-age |
| Cache freshness lifetime | 3600 seconds |
| Cache age | 1591.028575 seconds |
| Classical backoff | 54.555931 seconds |
| Cache-aware delay | 2038.969717 seconds |
| Final delay | 2038.969717 seconds |
| Estimated cache expiration | 15:45:39 UTC |
| Next retry eligibility | 15:46:09 UTC |

The cache component dominated classical backoff.

The complete observation and scheduling decision were persisted in PostgreSQL.

## 8. Premature Retry Prevention

Two additional local ingestion runs were executed before the target file became eligible.

The first occurred at approximately 15:17 UTC.

The second occurred at approximately 15:19 UTC.

Both occurred after the file would have become eligible under classical backoff alone, but before the cache-aware deadline.

The observed behavior was:

- The target archive remained retry_pending.
- The target archive was deferred.
- No new HTTP archive download request was issued.
- The attempt count remained unchanged.
- The existing retry timestamp remained unchanged.
- The original attempt metadata remained unchanged.
- Other available archives could still be processed or skipped.

Before-and-after snapshots of the target file and attempt history were identical for the relevant state fields.

This demonstrated that cache-aware scheduling was enforced by the persistent ingestion execution path, rather than merely calculated and logged.

## 9. Recovery After Natural Cache Expiration

### 9.1 Recovery Conditions

The original target file was:

```text
gdelt:events:20261216151500
```

The retry eligibility timestamp was:

```text
2026-12-16 15:46:09 UTC
```

The recovery run occurred at approximately 17:07 UTC.

No production retry timestamp was modified.

The delayed manual execution was acceptable because next_retry_at represents the earliest permitted processing time, not an automatic execution deadline.

### 9.2 Recovery Result

The historical archive was no longer part of the latest manifest.

It was recovered through the persistent PostgreSQL backlog.

The second download returned HTTP 200.

The archive passed size, MD5, and ZIP validation and was stored in local Bronze storage.

The new successful attempt was recorded as attempt 38.

### 9.3 Persistent State Transition

| Attribute | Before recovery | After recovery |
|---|---|---|
| File status | retry_pending | stored |
| Attempt count | 1 | 2 |
| Next retry timestamp | Present | NULL |
| Stored timestamp | NULL | Present |

The original failed attempt remained preserved.

### 9.4 Binary Integrity Verification

The stored archive was read back from local object storage.

| Metric | Expected | Actual |
|---|---|---|
| Size | 69,438 bytes | 69,438 bytes |
| MD5 | c2564980aec333581a5dc074e5b960b8 | c2564980aec333581a5dc074e5b960b8 |

The binary integrity check passed.

The exact time at which the source archive became available was not measured.

The experiment demonstrates successful recovery after the retry deadline, not guaranteed availability immediately after cache expiration.

## 10. Additional Live Cache Observations

The local recovery run discovered publication 20261216171500.

Its Events and GKG archives returned HTTP 404, while the Mentions archive was available.

Two new cache-aware decisions were persisted.

| Metric | Events | GKG |
|---|---:|---:|
| Attempt ID | 35 | 37 |
| Freshness lifetime | 3600 s | 3600 s |
| Cache age | 1229.19 s | 233.72 s |
| Classical backoff | 50.11 s | 69.70 s |
| Cache-aware delay | 2400.81 s | 3396.28 s |
| Cache applied | true | true |
| Cache expiration UTC | 17:47:01 | 18:03:37 |
| Retry eligibility UTC | 17:47:31 | 18:04:07 |

This confirmed that cache-aware scheduling is not restricted to the Events dataset.

## 11. AWS Authentication and Baseline

AWS validation used the existing developer permission set through IAM Identity Center.

The effective AWS region was eu-north-1.

Python connectivity to the Bronze bucket was verified successfully.

Before AWS ingestion:

| Metric | Local | AWS |
|---|---:|---:|
| Registered files | 18 | 6 |
| Stored files | 16 | 4 |
| Retry-pending files | 2 | 2 |
| Runs | 9 | 3 |
| Attempts | 30 | 8 |

Two historical AWS Events archives were eligible for recovery.

The AWS bucket contained seven physical objects, including four registered archives and three previously identified unregistered objects.

No registered stored object was missing.

Full snapshots of the target-specific files, attempts, and runs tables were recorded before ingestion.

The global baseline attempt identity was 38.

## 12. Live AWS Ingestion

### 12.1 Run Summary

The AWS ingestion run occurred at approximately 17:19 UTC.

| Metric | Result |
|---|---:|
| Duration | 4.023 seconds |
| Manifest files | 3 |
| Unique work queue files | 5 |
| Stored files | 3 |
| Failed files | 2 |
| Deferred files | 0 |
| Run status | partial |
| CLI exit code | 1 |

The partial status was caused by temporary GDELT archive unavailability, not an AWS infrastructure failure.

### 12.2 Archive Results

| Publication UTC | Dataset | HTTP | Result | Size |
|---|---|---:|---|---:|
| 20261216171500 | Events | 404 | Retry pending | — |
| 20261216171500 | Mentions | 200 | Stored | 137215 B |
| 20261216171500 | GKG | 404 | Retry pending | — |
| 20261215223000 | Events | 200 | Recovered | 52322 B |
| 20261215224500 | Events | 200 | Recovered | 103937 B |

Total newly stored archive volume: 293,474 bytes.

### 12.3 AWS Cache Decisions

| Metric | Events | GKG |
|---|---:|---:|
| Attempt ID | 39 | 41 |
| HTTP status | 404 | 404 |
| Cache age | 1918.413290 s | 923.359858 s |
| Freshness lifetime | 3600 s | 3600 s |
| Classical backoff | 48.642509 s | 50.705252 s |
| Cache-aware delay | 1711.585694 s | 2706.639247 s |
| Final delay | 1711.585694 s | 2706.639247 s |
| Cache applied | true | true |
| Delay consistency | true | true |

Both decisions were persisted successfully.

SQL verification confirmed that each final delay equaled the maximum applicable scheduling component.

## 13. Cross-Backend Cache Consistency

The same unavailable GDELT archives were requested using local and AWS storage configurations approximately eleven minutes apart.

| Archive | Local cache delay | AWS cache delay |
|---|---:|---:|
| Events 20261216171500 | 2400.81 s | 1711.59 s |
| GKG 20261216171500 | 3396.28 s | 2706.64 s |

The relative delays decreased as the cached responses aged.

The absolute deadlines remained identical.

| Archive | Local retry UTC | AWS retry UTC |
|---|---|---|
| Events | 17:47:31 | 17:47:31 |
| GKG | 18:04:07 | 18:04:07 |

This confirms that the implementation uses the remaining freshness lifetime rather than restarting a fixed waiting period after every observation.

It also demonstrates consistent scheduling behavior across storage configurations.

The requests were executed from the same local compute environment.

## 14. AWS Historical Recovery

Two historical Events archives were recovered during the AWS ingestion.

### Publication 20261215223000

```text
Attempt 14: HTTP 404
Attempt 20: HTTP 404
Attempt 42: Stored
```

### Publication 20261215224500

```text
Attempt 17: HTTP 404
Attempt 43: Stored
```

Both persistent file states transitioned to stored.

Their historical failures remained available.

File-level next_retry_at and last_error values were cleared after successful storage.

These archives had been registered before the cache-aware migration.

The recovery therefore demonstrates compatibility with historical registry entries.

It does not independently demonstrate a complete live AWS cache-aware retry lifecycle.

## 15. AWS Binary Integrity Verification

All seven archives registered as stored in AWS were downloaded and independently verified.

Each archive underwent nine checks:

1. S3 Content-Length.
2. Actual downloaded byte count.
3. Recalculated MD5.
4. Stored source MD5 metadata.
5. File identity metadata.
6. Dataset metadata.
7. ZIP member structure.
8. Uncompressed size limit.
9. ZIP CRC integrity.

### Verified Archives

| Publication | Dataset | Bytes | Result |
|---|---|---:|---|
| 20261215223000 | Events | 52322 | PASS |
| 20261215223000 | GKG | 5705837 | PASS |
| 20261215223000 | Mentions | 110305 | PASS |
| 20261215224500 | Events | 103937 | PASS |
| 20261215224500 | GKG | 7951103 | PASS |
| 20261215224500 | Mentions | 187048 | PASS |
| 20261216171500 | Mentions | 137215 | PASS |

### Integrity Summary

| Metric | Result |
|---|---:|
| Expected archives | 7 |
| Verified archives | 7 |
| Failed archives | 0 |
| Successful individual checks | 63 |
| Total verified bytes | 14247767 |

All registered AWS archives passed binary integrity verification.

The S3 ETag was not used as a substitute for recalculating the MD5 of the actual object content.

## 16. Storage Target Isolation

Complete target-specific registry snapshots were captured before and after the AWS ingestion.

| Metric | Local before | Local after | AWS before | AWS after |
|---|---:|---:|---:|---:|
| Files | 18 | 18 | 6 | 9 |
| Attempts | 30 | 30 | 8 | 13 |
| Runs | 9 | 9 | 3 | 4 |
| Snapshot rows | 57 | 57 | 17 | 26 |

The local snapshots produced no differences.

Their SHA-256 checksums were identical.

This demonstrates that the observed AWS ingestion did not modify local target records in ingestion.files, ingestion.attempts, or ingestion.runs.

The shared publications table was intentionally excluded.

Physical local object contents were not hashed before and after the AWS run. Binary isolation of the complete local bucket was therefore not independently demonstrated.

## 17. Final Storage Reconciliation

Both storage targets were reconciled against their PostgreSQL registry entries.

| Metric | Local | AWS | Total |
|---|---:|---:|---:|
| Registered files | 18 | 9 | 27 |
| Stored files | 16 | 7 | 23 |
| Retry-pending files | 2 | 2 | 4 |
| Physical objects | 18 | 10 | 28 |
| Consistent stored objects | 16 | 7 | 23 |
| Missing stored objects | 0 | 0 | 0 |
| Unregistered objects | 2 | 3 | 5 |
| Objects with non-stored registry status | 0 | 0 | 0 |

Counts represent target-specific registrations rather than globally unique GDELT archives.

No new storage inconsistency was detected.

### Known Unregistered Objects

Local storage contains two previously identified Mentions archives:

- 20261213211500.mentions.CSV.zip
- 20261213220000.mentions.CSV.zip

AWS storage contains:

- 20261213220000.mentions.CSV.zip
- Two four-byte objects under the _pytest/ prefix.

These objects were not modified or deleted during validation.

Their reconciliation is deferred to a dedicated milestone.

## 18. Observed Dataset Volume

The seven registered AWS archives contained:

| Dataset | Archives | Bytes |
|---|---:|---:|
| Events | 2 | 156259 |
| Mentions | 3 | 434568 |
| GKG | 2 | 13656940 |

GKG represented approximately 95.85% of the verified compressed archive volume.

This observation is relevant to future processing resource allocation, but the sample is too small to establish a representative long-term dataset distribution.

## 19. Experimental Evidence

Raw logs and registry snapshots are retained outside the Git repository.

Evidence includes:

- Initial local ingestion logs.
- Premature retry validation logs.
- Before-and-after target file snapshots.
- Historical recovery logs.
- AWS ingestion logs.
- Local target snapshots before and after AWS ingestion.
- AWS target snapshots before and after ingestion.
- Database migration backup and restoration evidence.

Raw evidence may contain infrastructure identifiers and environment-specific information.

The repository documentation retains summarized technical results instead of publishing raw operational logs.

## 20. Acceptance Criteria

| Criterion | Result |
|---|---|
| HTTP cache parser validated | PASS |
| Configuration validated | PASS |
| Collector metadata propagation | PASS |
| Error classification | PASS |
| Retry computation | PASS |
| Persistent cache observations | PASS |
| Database migration | PASS |
| Historical metadata compatibility | PASS |
| Premature retry prevention | PASS — local |
| Natural cache expiration recovery | PASS — local |
| Live AWS cache-aware scheduling | PASS |
| AWS historical backlog recovery | PASS |
| AWS binary integrity | PASS — 7/7 |
| Logical storage target isolation | PASS — observed run |
| Physical inventory reconciliation | PASS — known exceptions |
| Full live AWS cache-aware lifecycle | Not independently tested |
| Real AWS concurrent conditional writes | Deferred |

## 21. Limitations

The validation does not establish that:

- GDELT archives always become available immediately after cache expiration.
- Every GDELT HTTP 404 response contains usable cache metadata.
- The parser implements all HTTP caching requirements.
- All historical GDELT publications have been discovered.
- All discovered publications are complete.
- Every Bronze object has a registry entry.
- Local and AWS source requests are globally deduplicated.
- Ingestion is automatically scheduled.
- AWS ingestion compute is deployed in the cloud.
- All local object contents remained byte-for-byte unchanged during AWS ingestion.
- Concurrent conditional object creation has been validated against real AWS S3.

These limitations are documented rather than treated as demonstrated guarantees.

## 22. Final Technical Assessment

The cache-aware retry implementation satisfies its defined functional and architectural objectives.

It extends the existing persistent ingestion system without replacing its classical retry policy, storage abstraction, lease management, or historical backlog recovery.

Live validation demonstrated that source-provided freshness information can prevent premature archive downloads while preserving the ability to recover historical files.

The implementation remains compatible with both local and AWS storage targets.

The milestone is ready for final regression testing and documentation closure.

## 23. Related Documentation

- [ADR-006 — Cache-Aware Retry Policy](../decisions/006-cache-aware-retry-policy.md)
- [Cache-Aware Retry Technical Documentation](cache-aware-retry.md)
# Cache-Aware Retry — Technical Documentation

## 1. Overview

IndustriaScope implements a persistent, non-blocking retry mechanism for external archive ingestion.

The cache-aware extension improves the handling of temporarily unavailable GDELT archives by combining exponential backoff with HTTP cache freshness information.

This document describes the architecture, algorithms, configuration, data contracts, database persistence, concurrency guarantees, operational behavior, and known limitations of the implementation.

## 2. Ingestion Architecture

IndustriaScope separates its ingestion infrastructure into two logical planes.

### Control Plane

PostgreSQL stores:

- Discovered publications.
- Registered source files.
- Ingestion runs.
- Individual processing attempts.
- File states.
- Attempt and run leases.
- Technical failure history.
- Retry eligibility timestamps.
- HTTP cache observations.
- Retry scheduling decisions.

### Data Plane

The Bronze layer stores original compressed source archives.

Supported storage targets are:

- Local Silo object storage.
- AWS S3.

The original ZIP archive is preserved without transformation. Silver-layer processing and semantic validation are performed separately.

Each storage target is identified by:

```text
<backend>:<environment>:<bucket>
```

For example:

```text
local:dev:bronze
aws:dev:<project-bronze-bucket>
```

The same logical source file may therefore have independent ingestion states for different storage targets.

## 3. GDELT Publication Model

GDELT 2.0 provides three complementary datasets:

| Dataset | Archive suffix | Purpose |
|---|---|---|
| Events | .export.CSV.zip | Automatically coded events |
| Mentions | .mentions.CSV.zip | Media mentions associated with events |
| GKG | .gkg.csv.zip | Extracted themes, entities and document metadata |

The latest manifest is retrieved from:

```text
https://data.gdeltproject.org/gdeltv2/lastupdate.txt
```

Manifest entries provide the expected archive size, MD5 checksum, and download URL.

Each archive is independently registered and processed.

A complete manifest does not guarantee that all referenced archives are immediately downloadable.

Publication timestamps, event dates, and ingestion timestamps represent different concepts and must not be conflated.

## 4. Source Availability Problem

Live experiments identified archives returning HTTP 404 despite being advertised in the latest manifest.

Several responses included:

```text
Cache-Control: public, max-age=3600
Age: <observed-age>
Date: <response-date>
Expires: <expiration-date>
```

Repeated requests returned increasing cache ages and stable expiration timestamps.

This behavior is consistent with cached negative HTTP responses.

The exact origin-side cause of the initial unavailability remains unknown.

A retry strategy based solely on exponential backoff may issue repeated requests before the negative response becomes stale.

Such requests can unnecessarily consume technical failure budgets.

## 5. Implementation Structure

```text
services/ingestion/
├── collectors/
│   ├── base.py
│   └── gdelt.py
├── orchestration/
│   ├── context.py
│   ├── heartbeat.py
│   ├── orchestrator.py
│   ├── target.py
│   └── work_queue.py
├── reliability/
│   ├── error_classifier.py
│   ├── http_cache.py
│   └── retry_policy.py
├── repositories/
├── storage/
│   ├── base.py
│   └── s3.py
├── config.py
├── exceptions.py
└── main.py

shared/
├── contracts/
│   ├── ingestion.py
│   └── persistence.py
└── infrastructure/
    ├── postgres.py
    └── s3.py

infrastructure/postgres/migrations/versions/
├── 0001_create_ingestion_metadata_registry.py
└── ...
```

The cache-aware implementation is distributed across existing architectural layers rather than concentrated in the collector.

Each component has a separate responsibility.

## 6. HTTP Cache Parser

### 6.1 Responsibility

Module:

```text
services/ingestion/reliability/http_cache.py
```

The parser converts HTTP response headers into a structured freshness observation.

It performs no network requests, database operations, storage operations, or retry scheduling.

### 6.2 Public Interface

```python
parse_http_cache(
    headers,
    *,
    received_at,
) -> HttpCacheInfo | None
```

The received_at argument must be a timezone-aware datetime.

The parser normalizes timestamps to UTC.

### 6.3 Data Contract

HttpCacheInfo is an immutable dataclass containing:

| Field | Description |
|---|---|
| age_seconds | Estimated response age |
| freshness_lifetime_seconds | Maximum freshness duration |
| remaining_seconds | Remaining freshness at observation time |
| expires_at | Estimated absolute expiration timestamp |
| source | Directive used to determine freshness |

The is_fresh property indicates whether the remaining freshness duration is strictly positive.

Supported freshness sources are:

- s-maxage
- max-age
- expires

### 6.4 Freshness Precedence

Freshness lifetime is determined in the following order:

1. Shared cache maximum age: s-maxage.
2. General maximum age: max-age.
3. Expires minus Date.

Shared-cache freshness takes precedence because the observed source behavior involves intermediary HTTP caching.

Invalid or ambiguous freshness information is handled conservatively.

### 6.5 Age Estimation

The apparent response age is estimated from the response Date and local receipt timestamp.

```text
apparent_age = max(0, received_at - response_date)
```

The effective age is the maximum of the advertised Age and apparent age.

```text
effective_age = max(advertised_age, apparent_age)
```

Remaining freshness is bounded at zero.

```text
remaining = max(0, freshness_lifetime - effective_age)
```

The estimated expiration timestamp is:

```text
expires_at = received_at + remaining
```

Expired observations therefore have zero remaining freshness.

The parser does not reconstruct the original expiration timestamp for already stale observations when the computed remaining duration has been clamped to zero.

### 6.6 Defensive Parsing

The parser handles:

- Case-insensitive header names.
- Quoted Cache-Control directive values.
- Comma-separated directives.
- Duplicate directive detection.
- Invalid delta-second values.
- Leading zeros.
- Very large delta-second values.
- Invalid HTTP dates.
- Missing age information.
- Timezone normalization.
- Datetime overflow protection.

Delta-second values are bounded using a maximum of 2^31 - 1 seconds.

Responses containing no-cache, no-store, or private are conservatively excluded.

A response without sufficient usable age and freshness information does not produce a scheduling observation.

### 6.7 Scope and Limitations

The parser is intentionally narrower than a complete RFC 9111 implementation.

It does not implement a general-purpose HTTP cache, request revalidation, or the full corrected-age calculation including request transit time.

Its purpose is to estimate retry eligibility from the observed response metadata.

## 7. Collector Integration

Module:

```text
services/ingestion/collectors/gdelt.py
```

The GDELT collector remains responsible for:

- Manifest retrieval.
- Source URL validation.
- Archive discovery.
- Streaming downloads.
- Temporary file management.
- Expected size validation.
- MD5 verification.
- ZIP structure validation.
- Uncompressed size limits.
- ZIP CRC verification.
- Atomic local file replacement.

Archive URLs are restricted to the expected GDELT host and path. HTTP source URLs are normalized to HTTPS.

The collector captures a UTC receipt timestamp when receiving the archive response.

When an HTTP status error occurs, it extracts the available cache metadata and attaches the resulting observation to DownloadError.

The collector does not decide the final retry delay.

Cache metadata extraction remains available even when cache-aware scheduling is disabled.

This separation allows observations to be retained for diagnostics independently of policy decisions.

No cache-busting query parameters are added to source URLs.

No additional HTTP request is required to calculate cache freshness.

## 8. Error Classification

Module:

```text
services/ingestion/reliability/error_classifier.py
```

The classifier converts collector and storage exceptions into structured ClassifiedError instances.

The classification contract includes:

- Error category.
- Stable error code.
- Retryability.
- Safe diagnostic message.
- Optional HTTP status.
- Optional HTTP cache observation.

An advertised archive returning HTTP 404 is classified as:

```text
category = source_availability
code = SOURCE_NOT_FOUND
retryable = true
http_status = 404
```

Other error classes include:

- Source timeouts.
- Source rate limiting.
- Network failures.
- Source server failures.
- Authorization failures.
- Invalid requests.
- Archive integrity failures.
- Local I/O failures.
- Storage availability failures.
- Storage configuration failures.
- Storage conflicts.

Cache-aware scheduling is not applied indiscriminately to every retryable error.

HTTP 503 responses, network failures, storage failures, and other non-eligible errors continue using the classical retry policy.

Storage errors do not receive GDELT HTTP cache observations.

## 9. Technical Failure Accounting

The persistent attempt number and technical failure number are separate concepts.

An attempt may be:

- Stored.
- Skipped.
- Download failed.
- Storage failed.
- Abandoned.
- Running.

Only download_failed and storage_failed contribute to the technical failure count.

The current failure number is:

```text
failure_number = previous_technical_failures + 1
```

Previous technical failures are counted under the file claim transaction.

Abandoned attempts do not consume the technical failure budget.

This prevents worker crashes or expired leases from being treated as equivalent to source or storage failures.

The default maximum technical failure count is ten.

The tenth technical failure exhausts the retry budget and does not schedule another automatic retry.

## 10. Classical Retry Policy

Module:

```text
services/ingestion/reliability/retry_policy.py
```

The existing retry mechanism uses bounded exponential backoff.

Let:

- n be the current technical failure number.
- d0 be the initial delay.
- f be the exponential backoff factor.
- Bmax be the maximum backoff delay.
- j be the jitter ratio.

The base delay is:

```text
B(n) = min(Bmax, d0 * f^(n - 1))
```

Jitter is applied within the following interval:

```text
lower = B(n) * (1 - j)
upper = min(Bmax, B(n) * (1 + j))
```

The classical retry delay is sampled uniformly from this interval.

The implementation calculates the bounded exponential progression without requiring an unbounded exponentiation.

Random sampling can be injected for deterministic testing.

With the default configuration, the non-randomized progression is:

| Failure number | Base delay |
|---:|---:|
| 1 | 60 s |
| 2 | 120 s |
| 3 | 240 s |
| 4 | 480 s |
| 5 | 960 s |
| 6 | 1,920 s |
| 7 | 3,600 s |
| 8 | 3,600 s |
| 9 | 3,600 s |
| 10 | No retry |

## 11. Cache-Aware Retry Computation

### 11.1 Eligibility

The cache delay is considered only when:

```text
cache_aware_enabled = true
error.retryable = true
error.http_status = 404
error.code = SOURCE_NOT_FOUND
cache_info exists
cache_info.is_fresh = true
cache_info.expires_at > decision_time
```

The failure budget and permanent error checks are evaluated before scheduling.

### 11.2 Remaining Freshness at Decision Time

The policy recalculates the remaining freshness from the absolute expiration timestamp.

```text
remaining = cache_expires_at - decision_time
```

It does not reuse the original relative remaining duration without adjustment.

This prevents processing latency from extending the original freshness period unnecessarily.

### 11.3 Cache Delay

Let:

- R be the remaining freshness duration.
- M be the safety margin.
- Cmax be the maximum cache-aware delay.

When R is positive:

```text
C = min(R + M, Cmax)
```

When R is zero or negative, no cache delay is applied.

The default safety margin is 30 seconds.

The default cache delay limit is 86,400 seconds.

No jitter is applied to the cache delay.

### 11.4 Final Decision

The final delay is:

```text
D = max(B, C)
```

When no eligible cache delay exists:

```text
D = B
```

The next retry timestamp is:

```text
next_retry_at = decision_time + D
```

The cache_applied property is true only when the cache delay strictly exceeds the classical backoff delay.

A cache observation may therefore exist without changing the final scheduling decision.

### 11.5 Decision Precedence

The policy evaluates the following conditions in order:

1. Reject non-retryable errors.
2. Reject exhausted technical failure budgets.
3. Calculate the classical backoff delay.
4. Evaluate cache eligibility.
5. Calculate the bounded cache delay when applicable.
6. Select the maximum delay.
7. Return the next retry timestamp and diagnostic components.

### 11.6 Worked Example

Assume:

```text
Freshness lifetime = 3600 seconds
Observed age = 1200 seconds
Safety margin = 30 seconds
Classical backoff = 60 seconds
```

Ignoring negligible processing latency:

```text
Remaining freshness = 2400 seconds
Cache delay = 2430 seconds
Final delay = max(60, 2430)
Final delay = 2430 seconds
```

The file becomes eligible after approximately 40 minutes and 30 seconds.

If another observation is received ten minutes later with the same absolute expiration timestamp, its relative cache delay decreases by approximately ten minutes.

The retry deadline remains unchanged when the cache component continues to dominate.

## 12. Retry Decision Contract

RetryDecision is an immutable data contract containing:

- should_retry
- reason
- failure_count
- delay_seconds
- next_retry_at
- backoff_delay_seconds
- cache_delay_seconds
- cache_expires_at

Supported decision reasons are:

```text
retry_scheduled
non_retryable_error
retry_budget_exhausted
```

Scheduled decisions require:

- A positive technical failure count.
- A finite positive final delay.
- A timezone-aware next retry timestamp.

Rejected decisions must not contain scheduling delays or retry timestamps.

When delay breakdown information is provided:

- Backoff and cache delays must be finite and positive.
- A cache delay requires a backoff component.
- A cache delay requires an expiration timestamp.
- The final delay must equal the maximum applicable component.

Legacy scheduled decisions without a delay breakdown remain supported.

## 13. Persistent Data Model

The ingestion registry is implemented in PostgreSQL.

### 13.1 Publications

The ingestion.publications table represents discovered source publications.

Publication identity is shared across storage targets.

### 13.2 Files

The ingestion.files table represents the state of a source file for a specific storage target.

Its logical primary key is:

```text
(file_id, target_id)
```

Important attributes include:

- Source.
- Dataset.
- Publication timestamp.
- Source URL.
- Filename.
- Expected archive size.
- Expected MD5 checksum.
- Storage backend.
- Storage bucket.
- Object key.
- Persistent file status.
- Attempt count.
- Last attempt timestamp.
- Next retry timestamp.
- Stored timestamp.
- Last error.
- Attempt lease expiration.

### 13.3 Runs

The ingestion.runs table records ingestion executions and their aggregate results.

Run leases allow abandoned executions to be recovered.

### 13.4 Attempts

The ingestion.attempts table records individual processing attempts.

Historical attempts are preserved when files are retried or successfully recovered.

Attempt identity and technical failure numbering remain distinct.

## 14. Database Migrations

The persistent ingestion registry evolved through five migrations.

| Revision | Responsibility |
|---|---|
| 0001 | Ingestion metadata registry |
| 0002 | Attempt leases |
| 0003 | Run leases |
| 0004 | Persistent retry decisions |
| 0005 | Cache-aware retry metadata |

Migration 0005 extends ingestion.attempts with six nullable columns.

| Column | PostgreSQL type |
|---|---|
| retry_backoff_seconds | DOUBLE PRECISION |
| retry_cache_delay_seconds | DOUBLE PRECISION |
| cache_expires_at | TIMESTAMPTZ |
| cache_age_seconds | DOUBLE PRECISION |
| cache_freshness_lifetime_seconds | DOUBLE PRECISION |
| cache_freshness_source | TEXT |

The existing retry_delay_seconds column remains the final selected delay.

The existing next_retry_at column remains the attempt-level scheduling timestamp.

Historical attempts are not rewritten to reconstruct unavailable HTTP observations.

## 15. Observation Versus Decision

HTTP cache observations and retry scheduling decisions are persisted separately.

The observation describes the source response:

- Estimated cache age.
- Freshness lifetime.
- Freshness source.
- Estimated expiration timestamp.

The decision describes the scheduling policy:

- Classical backoff.
- Cache-aware delay.
- Final delay.
- Retry reason.
- Next retry timestamp.

A valid HTTP 404 cache observation may be persisted even when:

- Cache-aware scheduling is disabled.
- The cache observation has expired.
- The retry budget is exhausted.
- Classical backoff dominates.

This distinction is important for diagnostics and future source availability monitoring.

The persisted cache_expires_at field represents the raw observation's estimated expiration timestamp.

It is not restricted to attempts where the cache delay influenced scheduling.

## 16. Persistence Constraints

Migration 0005 introduces three database constraints.

### Cache Observation Constraint

```text
ck_ingestion_attempts_cache_observation
```

The observation fields must either all be absent or form a valid observation associated with an HTTP 404 download failure.

The constraint validates:

- Attempt outcome.
- HTTP status.
- Finite expiration timestamp.
- Non-negative finite age.
- Non-negative finite freshness lifetime.
- Supported freshness source.

### Retry Backoff Constraint

```text
ck_ingestion_attempts_retry_backoff
```

A persisted backoff component requires a valid scheduled technical failure.

The final delay must match the maximum of the backoff and applicable cache components.

### Cache Retry Delay Constraint

```text
ck_ingestion_attempts_cache_retry_delay
```

A persisted cache delay requires:

- An HTTP 404 download failure.
- SOURCE_NOT_FOUND classification.
- A scheduled retry.
- A positive finite backoff component.
- A positive finite cache component.
- Complete cache observation metadata.
- An observation age below its freshness lifetime.
- A consistent final delay.

Application-level AttemptCompletion validation mirrors these invariants.

Database constraints provide a second line of defense against inconsistent persisted state.

## 17. Orchestrator Integration

The ingestion orchestrator coordinates discovery, registration, recovery, work queue construction, file claims, download, storage, and persistence.

For a technical failure, the orchestrator:

1. Receives DownloadError or StorageError.
2. Classifies the exception.
3. Obtains the current technical failure number.
4. Evaluates the retry policy using UTC decision time.
5. Builds an AttemptCompletion.
6. Persists the attempt outcome.
7. Updates the persistent file state.
8. Logs the committed scheduling decision.
9. Continues processing the remaining work queue.

HTTP 404 observations are propagated into the persistent completion contract independently of whether a cache delay was selected.

Successful attempts do not contain failure or retry scheduling metadata.

## 18. Persistent State Transitions

The main file states are:

```text
discovered
in_progress
stored
retry_pending
failed
```

Typical transitions are:

```text
discovered -> in_progress -> stored

discovered -> in_progress -> retry_pending

retry_pending -> in_progress -> stored

retry_pending -> in_progress -> retry_pending

retry_pending -> in_progress -> failed
```

A successful storage operation clears the file-level retry timestamp and last error.

Historical failed attempts remain unchanged.

Skipped processing is an attempt or processing outcome, not a separate persistent file state.

Deferred processing does not create an additional technical failure.

## 19. Work Queue and Historical Recovery

Each ingestion run combines:

- Files discovered in the latest manifest.
- Previously registered eligible backlog files.

The work queue is deduplicated using file identity.

Conflicting metadata for the same file identity is rejected.

Eligible backlog files include:

- Discovered files.
- Retry-pending files whose next_retry_at has been reached.

A file may be encountered in the latest manifest before its retry timestamp.

The repository claim operation prevents premature processing.

Such files are deferred without downloading the archive or consuming the technical failure budget.

A previously unavailable archive can be recovered even after it disappears from the latest manifest.

However, archives that were never discovered are not recovered by this mechanism alone.

Historical manifest discovery and backfill will address that separate problem.

## 20. Concurrency and Lease Management

Persistent leases prevent multiple workers from independently finalizing the same active processing attempt.

The existing implementation uses:

- Run leases.
- File attempt leases.
- Periodic heartbeat renewal.
- Transactional claims.
- Consistent lock ordering.
- Expired lease recovery.
- Bounded recovery batches.

Default lease durations are 900 seconds, with heartbeat renewal every 60 seconds.

The lock ordering is run, file, then attempt.

Lease validity is checked before finalization.

Expired attempts are marked abandoned and may become eligible for recovery after a configured recovery delay.

The cache-aware extension does not change lease ownership semantics.

Retry delays are persisted rather than implemented through blocking sleeps.

Storage-level fencing is not implemented. Conditional object creation and integrity checks mitigate duplicate storage operations.

## 21. Bronze Storage Guarantees

The Bronze storage backend uses deterministic object keys.

Example:

```text
gdelt/events/year=2026/month=12/day=16/hour=17/
20261216171500.export.CSV.zip
```

Before uploading, the storage implementation verifies local archive size and MD5.

Conditional object creation uses If-None-Match to avoid silently replacing an existing object.

Content-MD5 is supplied during upload.

Object metadata includes source identity, dataset, publication timestamp, source URL, source checksum, file identity, and ingestion timestamp.

Existing objects are checked for consistency before being treated as already stored.

A successful HEAD request alone does not establish full binary integrity.

Full integrity validation requires reading the object content and recalculating its checksum.

The cache-aware extension does not alter Bronze object keys or archive contents.

## 22. Configuration Reference

Configuration is managed through IngestionSettings and environment variables using the INGESTION_ prefix.

| Environment variable | Default |
|---|---|
| INGESTION_RETRY_MAX_FAILURES | 10 |
| INGESTION_RETRY_INITIAL_DELAY_SECONDS | 60 |
| INGESTION_RETRY_MAX_DELAY_SECONDS | 3600 |
| INGESTION_RETRY_BACKOFF_FACTOR | 2.0 |
| INGESTION_RETRY_JITTER_RATIO | 0.2 |
| INGESTION_RETRY_CACHE_AWARE_ENABLED | true |
| INGESTION_RETRY_CACHE_SAFETY_MARGIN_SECONDS | 30 |
| INGESTION_RETRY_CACHE_MAX_DELAY_SECONDS | 86400 |

Configuration validation ensures:

- Positive bounded failure budgets.
- Positive retry delays.
- Initial delay not exceeding maximum backoff.
- Valid exponential factors.
- Valid jitter ratios.
- Non-negative cache safety margin.
- Positive cache delay limit.
- Cache safety margin not exceeding the cache delay limit.

Disabling cache-aware scheduling restores classical backoff behavior while retaining eligible HTTP 404 observations for diagnostics.

## 23. Operational Usage

### Local Ingestion

```bash
INGESTION_STORAGE_BACKEND=local \
INGESTION_S3_BUCKET_BRONZE=bronze \
INGESTION_RETRY_CACHE_AWARE_ENABLED=true \
.venv/bin/python -m services.ingestion.main
```

### AWS Ingestion

```bash
INGESTION_STORAGE_BACKEND=aws \
INGESTION_AWS_PROFILE=industriascope \
INGESTION_S3_REGION=eu-north-1 \
INGESTION_S3_BUCKET_BRONZE="$AWS_BRONZE_BUCKET" \
INGESTION_RETRY_CACHE_AWARE_ENABLED=true \
.venv/bin/python -m services.ingestion.main
```

AWS authentication uses temporary IAM Identity Center credentials.

Permanent access keys must not be introduced for this workflow.

### Database Migration

```bash
make db-current
make db-upgrade
```

The database must be backed up before applying production registry migrations.

### CLI Exit Codes

| Code | Meaning |
|---:|---|
| 0 | Completed ingestion |
| 1 | Ingestion not fully successful |
| 2 | Execution error |
| 130 | Interrupted execution |

A partial run containing unavailable archives may return code 1 even when all infrastructure components operate correctly.

## 24. Observability

Persisted failure logs include:

- Run identity.
- Storage target.
- File identity.
- Attempt identity.
- Attempt number.
- Technical failure number.
- Error category.
- Error code.
- HTTP status.
- Retryability.
- Retry reason.
- Classical backoff delay.
- Cache-aware delay.
- Final retry delay.
- Whether the cache component dominated.
- Cache age.
- Freshness lifetime.
- Freshness source.
- Estimated expiration timestamp.
- Next retry timestamp.
- Resulting file status.

Logs are emitted after successful persistence of the attempt decision.

Sensitive credentials must not be logged.

## 25. Diagnostic SQL

### Pending Files

```sql
SELECT
    target_id,
    file_id,
    status,
    attempt_count,
    next_retry_at,
    next_retry_at <= NOW() AS retry_eligible
FROM ingestion.files
WHERE status = 'retry_pending'
ORDER BY next_retry_at;
```

### Cache-Aware Decisions

```sql
SELECT
    attempt_id,
    target_id,
    file_id,
    retry_backoff_seconds,
    retry_cache_delay_seconds,
    retry_delay_seconds,
    cache_expires_at,
    next_retry_at
FROM ingestion.attempts
WHERE retry_cache_delay_seconds IS NOT NULL
ORDER BY attempt_id;
```

### Decision Consistency

```sql
SELECT
    attempt_id,
    retry_delay_seconds = GREATEST(
        retry_backoff_seconds,
        COALESCE(retry_cache_delay_seconds, 0)
    ) AS delay_consistent
FROM ingestion.attempts
WHERE retry_backoff_seconds IS NOT NULL;
```

### Historical Attempt Inspection

```sql
SELECT
    target_id,
    file_id,
    attempt_number,
    outcome,
    http_status,
    failure_number,
    retry_reason,
    next_retry_at
FROM ingestion.attempts
ORDER BY target_id, file_id, attempt_number;
```

These diagnostic queries are read-only.

Live retry timestamps must not be manually modified merely to accelerate operational validation.

## 26. Automated Testing

The implementation is validated through multiple test layers:

- HTTP cache parser unit tests.
- Configuration validation tests.
- Error contract tests.
- Collector tests.
- Retry policy tests.
- Persistence contract tests.
- PostgreSQL repository integration tests.
- Orchestrator tests.
- Crash recovery integration tests.
- End-to-end retry integration tests.

Integration tests use a dedicated test database, disposable Silo buckets, and simulated GDELT HTTP responses.

They do not require live GDELT availability.

Test scenarios include:

- Fresh HTTP 404 responses.
- Expired cache observations.
- Missing or invalid cache metadata.
- Alternative freshness sources.
- Premature retry prevention.
- Recovery after retry eligibility.
- Renewed cache observations.
- Classical backoff dominance.
- Disabled cache-aware scheduling.
- Custom safety margins.
- Cache delay caps.
- Exhausted retry budgets.
- Non-eligible HTTP status codes.
- Concurrent claims.
- Preservation of historical attempts.
- Database constraint enforcement.

## 27. Security and Cost Considerations

The implementation:

- Uses validated source URLs.
- Avoids cache-busting URL modifications.
- Avoids unnecessary HTTP requests.
- Preserves archive size limits.
- Validates archive checksums.
- Uses temporary AWS credentials.
- Keeps storage targets isolated.
- Avoids blocking compute resources during retry delays.

Local execution and cloud object storage remain compatible with the project's cost-conscious infrastructure strategy.

AWS storage and request charges still apply.

## 28. Known Limitations

- HTTP cache expiration is not a guarantee of archive availability.
- The initial cause of GDELT archive unavailability remains unconfirmed.
- The parser is not a complete RFC 9111 implementation.
- Cache age estimation does not include full request transit correction.
- System clock accuracy influences timestamp calculations.
- A cache delay cap may permit retry before a long cache freshness period expires.
- Retry states are independent for each storage target.
- Duplicate source requests remain possible across storage targets.
- No automatic scheduler is introduced by this implementation.
- Deferred and missing file counters are not yet fully persisted at run level.
- Historical manifest discovery is not yet implemented.
- Publication completeness reconciliation remains incomplete.
- Historical unregistered Bronze objects remain to be reconciled.
- Concurrent conditional writes against real AWS S3 require separate validation.
- Live AWS execution currently uses local compute and PostgreSQL, not a deployed cloud ingestion worker.

## 29. Future Work

The next reliability milestones are:

1. Historical manifest discovery.
2. Historical backfill.
3. Publication reconciliation.
4. Source availability monitoring.
5. Extended reliability testing.
6. Final reliability documentation.

Potential future improvements include shared source availability observations across storage targets and more comprehensive HTTP cache interpretation.

These improvements must preserve the separation between source availability and storage-specific ingestion state.

## 30. Related Documentation

- [ADR-004 — Independent File Ingestion](../decisions/004-independent-file-ingestion.md)
- [ADR-005 — Immutable Bronze Storage](../decisions/005-immutable-bronze-storage.md)
- [ADR-006 — Cache-Aware Retry Policy](../decisions/006-cache-aware-retry-policy.md)
- [Live Validation Report](cache-aware-retry-validation.md)
# ADR-006 — Cache-Aware Retry Policy for GDELT Ingestion

## Status

Accepted

## Date

2026-12-16

## Context

IndustriaScope collects industrial and geopolitical information from external data providers. GDELT 2.0 is the first integrated source and provides three complementary datasets:

- Events
- Mentions
- Global Knowledge Graph (GKG)

GDELT publishes incremental archives at approximately fifteen-minute intervals. Each archive is independently discovered, downloaded, validated, stored in the Bronze layer, and registered in the PostgreSQL ingestion metadata registry.

As established in ADR-004, archives belonging to the same publication must be processed independently. The temporary unavailability of one dataset must not prevent the ingestion of other available datasets.

ADR-005 establishes the immutable Bronze storage strategy, including deterministic object keys, integrity verification, conditional object creation, and idempotent ingestion.

The persistent ingestion architecture already provides:

- Independent ingestion runs.
- Persistent file registration.
- Target-specific ingestion states.
- Historical attempt tracking.
- Run and attempt leases.
- Concurrent worker coordination.
- Expired lease recovery.
- Persistent retry scheduling.
- Exponential backoff with jitter.
- Historical backlog processing.
- Local and AWS S3-compatible storage.

However, live GDELT experiments revealed a source availability issue that could not be efficiently addressed by exponential backoff alone.

## Problem Statement

Some archives advertised in the latest GDELT manifest returned HTTP 404 responses when downloaded.

These responses were observed for Events and GKG archives, while other archives belonging to the same publication remained available.

Previously unavailable archives were successfully downloaded during subsequent ingestion runs.

Consequently, an HTTP 404 response from an advertised GDELT archive cannot always be interpreted as a permanent resource absence.

Further investigation revealed that some negative HTTP responses contained cache-related metadata, including:

- Cache-Control
- Age
- Date
- Expires

Observed responses included a freshness lifetime of 3,600 seconds.

Repeated requests returned consistent expiration timestamps and increasing cache ages. This behavior was consistent with negative HTTP response caching.

The precise origin-side cause of the initial HTTP 404 responses was not established.

## Investigation

Several approaches were evaluated:

1. Repeating requests against the original archive URL.
2. Sending Cache-Control and Pragma request directives.
3. Requesting identity content encoding.
4. Using different HTTP clients.
5. Adding cache-busting query parameters.
6. Retrying historical archives after their observed cache expiration.

Request header modifications and cache-busting parameters did not reliably resolve the observed unavailability.

Historical archives were subsequently retrieved successfully using their original URLs.

These observations suggested that respecting the remaining freshness lifetime of negative responses was preferable to repeatedly attempting to bypass intermediary caching.

## Decision Drivers

The selected solution must:

- Reduce unnecessary HTTP requests.
- Preserve the technical failure budget.
- Respect source-provided HTTP cache information.
- Maintain bounded retry delays.
- Avoid blocking ingestion workers.
- Preserve independent archive processing.
- Support historical recovery.
- Remain independent of the storage backend.
- Preserve existing PostgreSQL state transitions.
- Maintain compatibility with previously registered files.
- Provide auditable retry decisions.
- Support deterministic automated testing.
- Avoid introducing additional infrastructure dependencies.

## Considered Alternatives

### Alternative A — Exponential Backoff Only

Continue using the existing retry policy without interpreting HTTP cache metadata.

Advantages:

- Simple implementation.
- No additional persistence requirements.
- Compatible with all external sources.

Disadvantages:

- Retries may occur while a negative response remains fresh.
- Repeated requests may consume the failure budget unnecessarily.
- Retry timing does not reflect source-provided availability information.

Decision: retained as the fallback mechanism, but insufficient as the only scheduling strategy.

### Alternative B — Fixed Delay for HTTP 404 Responses

Apply a fixed delay, such as one hour, to every HTTP 404 response.

Advantages:

- Straightforward implementation.
- Reduces immediate repeated requests.

Disadvantages:

- Ignores the current age of the response.
- May delay recovery unnecessarily.
- Cannot distinguish fresh and expired cache observations.
- Does not adapt to different freshness lifetimes.

Decision: rejected.

### Alternative C — Cache Busting

Modify archive URLs or request directives to attempt to bypass cached responses.

Advantages:

- Could theoretically retrieve an archive before a cached negative response expires.

Disadvantages:

- Did not reliably resolve the observed GDELT responses.
- Introduces unnecessary requests.
- Complicates URL handling and source identity.
- Depends on intermediary behavior outside IndustriaScope's control.

Decision: rejected.

### Alternative D — Blocking Until Cache Expiration

Keep an ingestion worker active until the cache freshness period expires.

Advantages:

- Allows retry execution within the same process.

Disadvantages:

- Occupies workers unnecessarily.
- Increases execution duration.
- Interferes with lease management.
- Is unsuitable for future scheduled or serverless ingestion.
- Prevents efficient processing of other archives.

Decision: rejected.

### Alternative E — Persistent Cache-Aware Retry Scheduling

Interpret HTTP cache metadata, combine it with the existing exponential backoff policy, and persist the resulting retry eligibility timestamp.

Advantages:

- Adapts to the remaining freshness lifetime.
- Avoids blocking workers.
- Preserves retry budgets.
- Integrates with the existing persistent backlog.
- Supports local and AWS storage.
- Provides auditable scheduling decisions.

Disadvantages:

- Introduces HTTP cache parsing complexity.
- Requires additional data contracts and database fields.
- Depends on the quality of source-provided HTTP metadata.
- Cannot guarantee resource availability after cache expiration.

Decision: accepted.

## Architectural Decision

IndustriaScope shall extend its persistent retry policy with cache-aware scheduling for eligible HTTP 404 download failures.

The existing exponential backoff policy remains the primary fallback.

Cache-aware scheduling is applied only when:

- The error is retryable.
- The HTTP status is 404.
- The classified error code is SOURCE_NOT_FOUND.
- Cache-aware scheduling is enabled.
- Valid HTTP cache metadata is available.
- The cache observation was fresh.
- Its estimated expiration timestamp remains in the future.
- The technical failure budget has not been exhausted.

The policy is dataset-independent and may apply to Events, Mentions, or GKG archives.

### HTTP Cache Interpretation

The cache parser supports:

- Shared cache freshness through s-maxage.
- General freshness through max-age.
- Expires-based freshness when sufficient Date information is available.
- Advertised Age.
- Apparent age derived from the response Date.

The parser returns a structured HTTP cache observation containing:

- Estimated current age.
- Freshness lifetime.
- Remaining freshness duration.
- Estimated expiration timestamp.
- Freshness source.

Invalid or unsupported cache observations are ignored for scheduling purposes.

Responses containing no-cache, no-store, or private directives are conservatively excluded from cache-aware scheduling.

This parser is a targeted freshness estimator, not a complete implementation of RFC 9111.

### Retry Scheduling

The existing exponential backoff delay is calculated using the current technical failure number, configured initial delay, exponential factor, maximum delay, and jitter.

The cache-aware delay is calculated from the remaining freshness duration at decision time, plus a configurable safety margin.

The cache delay is independently bounded by a configurable maximum.

The final retry delay is the maximum of the exponential backoff delay and the eligible cache-aware delay.

The cache delay itself is not randomized.

The next retry timestamp is calculated using an aware UTC datetime.

Expired observations do not introduce an additional cache delay or safety margin.

### Default Configuration

| Parameter | Default |
|---|---:|
| Maximum technical failures | 10 |
| Initial backoff delay | 60 seconds |
| Maximum backoff delay | 3,600 seconds |
| Backoff factor | 2 |
| Jitter ratio | 0.2 |
| Cache-aware scheduling enabled | true |
| Cache safety margin | 30 seconds |
| Maximum cache delay | 86,400 seconds |

The cache delay limit is intentionally independent of the exponential backoff limit.

### Failure Budget

Cache-aware scheduling does not increase the maximum number of technical failures.

Only technical download and storage failures contribute to the failure budget.

Abandoned attempts caused by lease expiration are excluded from the technical failure count.

Non-retryable errors and exhausted failure budgets take precedence over cache information.

### Persistence

Retry decisions and HTTP cache observations are persisted in PostgreSQL.

Migration 0005 introduces six nullable fields in ingestion.attempts:

- retry_backoff_seconds
- retry_cache_delay_seconds
- cache_expires_at
- cache_age_seconds
- cache_freshness_lifetime_seconds
- cache_freshness_source

Existing retry decision fields introduced by migration 0004 remain unchanged.

Raw HTTP 404 cache observations may be persisted even when cache-aware scheduling is disabled, the observation has expired, or the failure budget has been exhausted.

The observation and the scheduling decision are distinct concepts.

Database constraints and application-level validation enforce the consistency of the persisted metadata.

Previously recorded attempts remain valid without requiring historical metadata reconstruction.

### Execution Model

The orchestrator does not sleep until a retry becomes eligible.

Instead, it:

1. Classifies the download failure.
2. Evaluates the retry policy.
3. Persists the attempt outcome and scheduling metadata.
4. Updates the persistent file state.
5. Releases the attempt.
6. Continues processing other archives.

Future ingestion runs select eligible files from the persistent backlog.

A file that is not yet eligible is deferred without performing another archive download.

### Storage Independence

Cache interpretation and retry scheduling occur before successful Bronze storage.

The same collector, error classifier, retry policy, and orchestrator are used with:

- Local Silo object storage.
- AWS S3 object storage.

File states and attempt histories remain isolated by target_id.

Publication metadata is shared between storage targets.

## Consequences

### Positive Consequences

- Reduced premature archive download requests.
- Improved preservation of retry budgets.
- Source-aware scheduling.
- Non-blocking ingestion execution.
- Persistent and auditable retry decisions.
- Independent processing of partially available publications.
- Compatibility with existing historical backlog recovery.
- Compatibility with local and AWS storage.
- Improved operational observability.

### Negative Consequences and Trade-offs

- Additional HTTP parsing and validation logic.
- Increased database schema complexity.
- Potentially longer retry delays.
- Dependence on source-provided cache metadata.
- Duplicate source requests remain possible across independent storage targets.
- Cache expiration does not guarantee archive availability.
- A configured cache delay cap may allow retries before a very long freshness period expires.

## Validation

The decision was validated through:

- HTTP cache parser unit tests.
- Configuration and contract validation tests.
- Collector error metadata tests.
- Cache-aware retry policy unit tests.
- PostgreSQL persistence and constraint tests.
- Orchestrator unit tests.
- End-to-end integration tests using PostgreSQL, Silo, and simulated GDELT responses.
- Live GDELT ingestion with local storage.
- Live premature retry prevention.
- Successful historical recovery after natural cache expiration.
- Live GDELT ingestion with AWS S3.
- Binary integrity verification of seven registered AWS archives.
- Storage target isolation checks.

The automated regression suite previously reported 959 successful tests and 97% aggregate coverage.

The complete live cache-aware retry lifecycle was demonstrated using local Silo storage. AWS validation demonstrated live cache-aware scheduling, persistent decisions, historical recovery, archive integrity, and logical target isolation.

## Deferred Improvements

The following improvements remain outside the scope of this decision:

- Historical manifest discovery.
- Historical backfill.
- Publication completeness reconciliation.
- Source availability monitoring.
- Cross-target source availability coordination.
- Automated ingestion scheduling.
- Full HTTP caching semantics.
- Live concurrent conditional-write validation on AWS.
- Reconciliation of historical unregistered Bronze objects.

## Related Decisions

- ADR-001 — Local-First Infrastructure
- ADR-002 — S3-Compatible Object Storage
- ADR-003 — Hybrid AWS Storage
- ADR-004 — Independent File Ingestion
- ADR-005 — Immutable Bronze Storage

## Related Documentation

- [Cache-Aware Retry Technical Documentation](../ingestion/cache-aware-retry.md)
- [Cache-Aware Retry Validation Report](../ingestion/cache-aware-retry-validation.md)
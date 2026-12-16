# IndustriaScope — System Architecture

## 1. Purpose

IndustriaScope is a modular data engineering and AI platform for industrial and geopolitical intelligence.

Its architecture is designed to support the complete data lifecycle, from external source discovery to evidence-based analytical outputs.

The system is developed incrementally. This document distinguishes implemented capabilities from target architecture components.

## 2. Architectural Principles

### Separation of Concerns

Each component has a clearly defined responsibility.

Source collectors retrieve and validate external data. Storage backends manage physical objects. Repositories manage persistent state. Orchestrators coordinate execution. Reliability policies classify failures and determine retry eligibility.

Future processing, machine learning, and intelligence services will remain separate from ingestion.

### Local-First, Cloud-Ready

Development and experimentation use local compute and containerized infrastructure.

AWS provides remote object storage and a foundation for future cloud-native execution.

Cloud resources are introduced progressively according to technical requirements and operational cost.

### Control Plane and Data Plane Separation

PostgreSQL manages operational metadata and execution state.

Object storage preserves original source archives.

Large binary archives are not stored directly in PostgreSQL.

### Immutable Raw Data

The Bronze layer preserves original source archives.

Transformations occur in subsequent data lake layers.

Application-level conditional object creation prevents ordinary ingestion operations from silently overwriting existing archives.

### Explicit Data Contracts

Pydantic models, immutable dataclasses, enumerations, and database constraints define component boundaries and validate state transitions.

### Reliability by Design

External data sources are treated as potentially unreliable.

Temporary source failures, partial publications, worker crashes, concurrent execution, and storage conflicts are handled explicitly.

### Traceability

Source identity, archive checksums, publication timestamps, ingestion timestamps, storage keys, processing attempts, and retry decisions are retained.

### Cost Awareness

Infrastructure choices must remain compatible with the project's development budget.

Local execution avoids unnecessary always-on cloud compute resources.

## 3. System Context

```mermaid
flowchart LR
    SRC[Public Data Sources] --> ING[Ingestion Service]
    ING --> BR[(Bronze)]
    ING --> PG[(PostgreSQL Control Plane)]

    BR -.-> SP[Future Spark Processing]
    SP -.-> SI[(Silver)]
    SI -.-> ML[Future Analytics and ML]
    ML -.-> GO[(Gold)]
    GO -.-> SERV[Future Analytical Serving]
    SERV -.-> API[FastAPI]
    SERV -.-> RAG[Future LLM and RAG]
```

Solid connections represent the implemented ingestion architecture.

Dashed connections represent planned processing and intelligence capabilities.

The FastAPI software foundation is implemented, but analytical data serving is not yet available.

## 4. Infrastructure Architecture

### 4.1 Local Environment

The development environment consists of:

- Python application execution under WSL2.
- Docker and Docker Compose.
- FastAPI container.
- PostgreSQL 16 container.
- Silo object storage container.
- Automated storage initialization service.
- Persistent PostgreSQL and object storage volumes.

The ingestion service currently runs as a host-side Python process.

Its future containerization is a separate milestone.

### 4.2 Service Connectivity

| Component | Host endpoint | Container endpoint |
|---|---|---|
| FastAPI | localhost:8000 | api:8000 |
| PostgreSQL | localhost:5432 | postgres:5432 |
| Silo S3 API | localhost:9000 | minio:9000 |
| Silo console | localhost:9001 | minio:9001 |

The Compose service name `minio` is retained for the S3-compatible Silo implementation.

Published development ports are restricted to the local interface.

### 4.3 Service Readiness

The API exposes:

- `/health`: application liveness.
- `/ready`: dependency readiness.

Readiness verifies PostgreSQL connectivity and access to the configured data lake buckets.

A successful readiness check does not establish full storage integrity or write permissions.

### 4.4 Persistent Volumes

Database and object storage volumes survive ordinary container recreation.

Deleting Docker volumes is a destructive operation and is not part of the standard shutdown workflow.

## 5. AWS Architecture

The implemented cloud foundation consists of:

- IAM Identity Center authentication.
- Separate developer and provisioning permission sets.
- Temporary AWS credentials.
- Amazon S3 Bronze, Silver, and Gold buckets.
- Terraform-managed storage infrastructure.
- AWS budget alerts.

The workload region is `eu-north-1`.

The IAM Identity Center region may differ from the workload region.

### 5.1 Storage Security

Cloud storage uses:

- Blocked public access.
- Bucket-owner-enforced object ownership.
- Server-side encryption using SSE-S3.
- Restricted project-level access.
- Terraform resource protection against accidental destruction.

The current developer permissions support required project object operations without granting unrestricted infrastructure administration.

Application-level conditional writes provide Bronze overwrite protection.

S3 Object Lock and infrastructure-enforced retention are not currently implemented.

### 5.2 Authentication Model

Human development workflows use IAM Identity Center profiles.

Permanent AWS access keys are not required.

Future deployed workloads should use dedicated workload identities and temporary role credentials.

### 5.3 Hybrid Execution

```mermaid
flowchart LR
    subgraph Local[Local Development Environment]
        I[Ingestion CLI]
        P[(PostgreSQL)]
        L[(Silo)]
        I --> P
        I --> L
    end

    subgraph AWS[Amazon Web Services]
        S[(S3 Data Lake)]
        IAM[IAM Identity Center]
        T[Terraform]
        IAM --> S
        T --> S
    end

    I --> S
```

The ingestion process selects a storage target through configuration.

AWS ingestion currently uses local compute and a local PostgreSQL control plane.

No cloud-native ingestion worker is deployed.

## 6. Application Structure

The repository is organized as a modular monorepository.

### Services

| Service | Responsibility | Status |
|---|---|---|
| api | REST API and infrastructure health | Implemented foundation |
| ingestion | External data collection and reliability | Implemented core |
| processing | Distributed data transformation | Planned |
| machine_learning | Statistical and ML workloads | Planned |
| intelligence | Analytical and LLM-generated insights | Planned |

### Shared Modules

Shared modules contain:

- Source and persistence contracts.
- PostgreSQL connection utilities.
- S3 client creation utilities.

These modules reduce duplicated infrastructure configuration.

### Infrastructure

Infrastructure code contains:

- Database migrations.
- Storage initialization.
- Terraform resources.

## 7. Data Lake Architecture

### 7.1 Bronze Layer

Bronze stores original source data.

Current GDELT archives are retained as ZIP files without transformation.

Bronze object keys encode:

- Source.
- Dataset.
- Publication year.
- Publication month.
- Publication day.
- Publication hour.
- Original archive filename.

Example:

```text
gdelt/events/year=2026/month=12/day=16/hour=17/20261216171500.export.CSV.zip
```

Partitioning is based on publication time rather than the date of the underlying geopolitical event.

### 7.2 Silver Layer — Planned

Silver will contain normalized and validated datasets.

Planned operations include:

- ZIP extraction.
- Schema enforcement.
- Type conversion.
- Missing value normalization.
- Invalid record quarantine.
- Duplicate handling.
- Dataset joins.
- Source provenance preservation.
- Parquet conversion.

### 7.3 Gold Layer — Planned

Gold will contain analytical outputs and features.

Potential datasets include:

- Sector-level indicators.
- Geopolitical signals.
- Trade dependencies.
- Event clusters.
- Media coverage trends.
- Machine learning features.

Gold outputs must retain sufficient provenance to support reproducibility and downstream evidence retrieval.

## 8. Ingestion Service Architecture

The ingestion service consists of six principal layers.

| Layer | Responsibility |
|---|---|
| Collectors | Source discovery and archive downloads |
| Contracts | Source identities and validated data structures |
| Storage | Physical Bronze object operations |
| Repositories | Persistent metadata and transactional state |
| Reliability | Error classification and retry decisions |
| Orchestration | Execution lifecycle and component coordination |

### 8.1 Collector Abstraction

The base collector defines source discovery and download operations.

The GDELT implementation provides:

- Latest manifest retrieval.
- Manifest parsing.
- Publication grouping.
- Source URL validation.
- Streaming downloads.
- Archive integrity verification.

The collector does not own persistent retry scheduling.

### 8.2 Source File Identity

A source file is identified by its source, dataset, and publication timestamp.

```text
<source>:<dataset>:<publication_timestamp>
```

Example:

```text
gdelt:events:20261216171500
```

The source file contract contains:

- Source identity.
- Dataset identity.
- Publication timestamp.
- Filename.
- Source URL.
- Expected archive size.
- Expected MD5 checksum.

The deterministic file identity is independent of the selected storage backend.

### 8.3 Publication Model

A publication groups archives sharing the same source and publication timestamp.

GDELT publications normally contain Events, Mentions, and GKG archives.

Publication contracts validate source consistency, timestamp consistency, expected datasets, and duplicate dataset entries.

The absence or temporary unavailability of one archive does not block processing of other archives.

Complete publication reconciliation is a future capability.

### 8.4 Archive Download Pipeline

```mermaid
flowchart TD
    A[SourceFile] --> B[Validate URL and size limit]
    B --> C[Create temporary file]
    C --> D[Stream HTTP response]
    D --> E[Validate downloaded size]
    E --> F[Validate MD5]
    F --> G[Validate ZIP structure]
    G --> H[Validate uncompressed size]
    H --> I[Validate ZIP CRC]
    I --> J[Atomic local replacement]
```

The collector avoids loading complete archives into memory.

Temporary partial files are removed after unsuccessful downloads.

ZIP validation does not imply semantic correctness of the contained records.

### 8.5 Storage Abstraction

The storage backend exposes operations for:

- Existing object verification.
- Archive storage.
- Resource cleanup.

The S3 implementation supports local Silo and Amazon S3.

Backend-specific client configuration is separated from ingestion orchestration.

### 8.6 Storage Integrity

Before upload, local archive size and checksum are verified.

Uploads include:

- Expected content length.
- Content MD5.
- Source metadata.
- Conditional object creation.

Existing objects are checked against registered metadata.

A conflicting object is not silently replaced.

Full binary verification requires reading the stored content and recalculating its checksum.

### 8.7 Idempotency

Repeated ingestion of the same source file and target should not create multiple Bronze objects.

Idempotency is supported by:

- Deterministic file identities.
- Deterministic object keys.
- Unique database constraints.
- Transactional claims.
- Existing object checks.
- Conditional object creation.

The database and object storage do not share a distributed transaction.

Crash recovery therefore relies on persistent state, object verification, and idempotent storage operations.

## 9. PostgreSQL Control Plane

The ingestion metadata registry uses the `ingestion` schema.

### 9.1 Entity Relationships

```mermaid
erDiagram
    PUBLICATIONS ||--o{ FILES : contains
    FILES ||--o{ ATTEMPTS : has
    RUNS ||--o{ ATTEMPTS : executes

    PUBLICATIONS {
        text source PK
        timestamptz publication_timestamp PK
        timestamptz discovered_at
        timestamptz last_discovered_at
    }

    FILES {
        text file_id PK
        text target_id PK
        text status
        text object_key
        integer attempt_count
        timestamptz next_retry_at
    }

    RUNS {
        uuid run_id PK
        text source
        text target_id
        text status
        timestamptz started_at
        timestamptz finished_at
    }

    ATTEMPTS {
        bigint attempt_id PK
        text file_id FK
        text target_id FK
        uuid run_id FK
        integer attempt_number
        text outcome
        integer failure_number
    }
```

The diagram is a logical overview rather than a complete database schema.

### 9.2 Publications

Publications represent source-level discovery.

Their identity is shared across storage targets.

Repeated discovery updates the last discovery timestamp.

### 9.3 Files

Files represent a source archive for a particular storage target.

The composite identity is:

```text
(file_id, target_id)
```

The file registry stores:

- Source metadata.
- Expected size and checksum.
- Storage destination.
- Persistent processing status.
- Attempt counters.
- Retry eligibility.
- Lease information.
- Storage completion timestamp.
- Latest error information.

Conflicting source metadata is rejected during repeated registration.

### 9.4 Runs

Runs represent ingestion executions.

Each run records:

- Unique run identity.
- Source.
- Storage target.
- Start and completion timestamps.
- Run status.
- Aggregate processing counters.
- Run lease information.

Deferred and missing archive counters are currently maintained in the orchestration context but are not fully represented in the persistent run schema.

### 9.5 Attempts

Attempts provide the historical record of individual file processing operations.

They store:

- Attempt identity.
- File and target identity.
- Associated run.
- Attempt number.
- Start and completion timestamps.
- Outcome.
- Error details.
- Technical failure number.
- Retry decisions.
- HTTP cache observations.

Successful recovery does not erase historical failures.

## 10. Database Migration Strategy

Alembic manages schema evolution.

| Revision | Responsibility |
|---|---|
| 0001 | Initial ingestion registry |
| 0002 | File attempt leases |
| 0003 | Run leases |
| 0004 | Persistent retry decisions |
| 0005 | HTTP cache observations and retry delay components |

Migrations are versioned with the application.

Database changes are validated against a dedicated test database.

Existing registries should be backed up before applying migrations.

## 11. Persistent File Lifecycle

```mermaid
stateDiagram-v2
    [*] --> discovered
    discovered --> in_progress
    retry_pending --> in_progress

    in_progress --> stored: Successful storage
    in_progress --> stored: Existing valid object
    in_progress --> retry_pending: Retryable failure
    in_progress --> retry_pending: Expired lease recovery
    in_progress --> failed: Permanent failure or exhausted budget
```

Stored files are checked against physical storage when encountered again.

Skipped and deferred are processing outcomes, not additional persistent file states.

An already stored file whose object is missing or inconsistent is reported as an error. Automatic repair is not yet implemented.

## 12. Concurrency Architecture

### 12.1 Transactional Claims

Workers must claim a file before processing it.

The repository coordinates claims using PostgreSQL transactions and row-level locking.

A claim is granted only when the file is eligible and the associated run remains valid.

### 12.2 Run and Attempt Leases

Run leases identify active ingestion executions.

Attempt leases identify active file processing operations.

Default lease durations are 900 seconds.

Heartbeat workers renew leases every 60 seconds.

### 12.3 Lock Ordering

Operations requiring multiple registry entities follow the order:

```text
Run -> File -> Attempt
```

Consistent lock ordering reduces deadlock risk.

Lease validity is rechecked after relevant locks are acquired.

### 12.4 Heartbeat Workers

Heartbeat workers renew ownership independently of archive processing.

Lease loss or renewal failure prevents normal finalization.

Heartbeat shutdown has a bounded wait.

The heartbeat implementation does not forcibly cancel an already executing database operation.

### 12.5 Recovery

Expired runs and attempts are recovered through bounded repository operations.

Abandoned attempts are retained in the historical registry.

Eligible files can be rescheduled after the recovery delay.

Recovery does not count abandoned attempts as technical download or storage failures.

### 12.6 Concurrency Limitations

PostgreSQL lease ownership does not provide storage-level fencing.

A stale worker may still reach an external storage operation before detecting ownership loss.

Conditional object creation and integrity verification mitigate duplicate writes.

Real concurrent conditional writes against AWS S3 require additional live validation.

## 13. Ingestion Orchestration

An ingestion run follows this sequence:

1. Recover expired runs.
2. Recover expired file attempts.
3. Register a new run.
4. Start run heartbeat renewal.
5. Discover the latest source manifest.
6. Register publications and files.
7. Load eligible historical backlog files.
8. Build a deduplicated work queue.
9. Claim and process eligible files.
10. Persist successful or failed attempt outcomes.
11. Continue processing independent archives.
12. Stop heartbeat renewal.
13. Finalize the run.

Discovery failure does not necessarily prevent processing of previously registered backlog files.

Unexpected execution failures are distinguished from ordinary source and storage failures.

## 14. Historical Backlog

The persistent backlog contains discovered files and retry-pending files that have reached their retry eligibility timestamps.

The work queue combines current discovery results with eligible historical files.

Files are deduplicated by source file identity.

Conflicting metadata is rejected.

This allows recovery of archives that are no longer advertised in the latest manifest.

The backlog cannot recover publications that were never discovered.

Historical manifest discovery and backfill remain separate milestones.

## 15. Reliability Architecture

### 15.1 Error Classification

Source and storage exceptions are classified using stable error categories and codes.

Classification distinguishes:

- Source availability.
- Network failures.
- Timeouts.
- Rate limiting.
- Authorization.
- Invalid requests.
- Integrity failures.
- Configuration errors.
- Local I/O.
- Storage availability.
- Storage conflicts.

### 15.2 Retry Budget

The technical failure budget counts download and storage failures.

Abandoned attempts are excluded.

The default maximum is ten technical failures.

### 15.3 Classical Retry Policy

The policy uses bounded exponential backoff with randomized jitter.

Default parameters:

- Initial delay: 60 seconds.
- Maximum backoff: 3,600 seconds.
- Backoff factor: 2.
- Jitter ratio: 0.2.

### 15.4 Cache-Aware Retry Policy

Eligible GDELT HTTP 404 responses may contain usable HTTP cache metadata.

The cache-aware policy calculates the remaining freshness duration and adds a safety margin.

The final delay is the maximum of classical backoff and the bounded cache-aware delay.

Default cache settings:

- Enabled: true.
- Safety margin: 30 seconds.
- Maximum cache delay: 86,400 seconds.

The policy does not block workers.

Retry eligibility is persisted in PostgreSQL.

### 15.5 Observability

Retry observations and scheduling decisions are stored separately.

This allows investigation of:

- Source availability.
- Failure history.
- Technical failure budgets.
- Cache freshness.
- Retry timing.
- Recovery behavior.

See [Cache-Aware Retry Technical Documentation](ingestion/cache-aware-retry.md).

## 16. Storage Target Isolation

A storage target is identified by:

```text
<backend>:<environment>:<bucket>
```

File states, runs, and attempt histories are isolated by target.

Publication discovery metadata is shared.

The same archive may be stored independently in local and AWS Bronze storage.

Cross-target source request deduplication is not implemented.

## 17. API Architecture

The FastAPI application currently provides:

- Application identity.
- Version information.
- Liveness.
- Dependency readiness.
- Automatically generated OpenAPI documentation.

The API does not yet expose analytical GDELT datasets.

Future API endpoints will query prepared relational or analytical data rather than launch distributed Spark jobs for individual requests.

## 18. Future Distributed Processing

Apache Spark will process Bronze archives into normalized Silver datasets.

The processing architecture should support:

- Explicit schemas.
- Reproducible transformations.
- Incremental batch processing.
- Historical backfill.
- Partition pruning.
- Data quality checks.
- Join coverage measurement.
- Processing checkpoints.
- Provenance tracking.

Initial processing will use local Spark execution.

Cloud processing resources will be evaluated according to workload size and cost.

## 19. Future Machine Learning Architecture

Planned ML capabilities include:

- Sector classification.
- Event clustering.
- Media coverage anomaly detection.
- Semantic similarity.
- Analytical feature generation.

Initial models should establish interpretable baselines before introducing more complex approaches.

Model evaluation, versioning, reproducibility, and data leakage prevention must be incorporated.

Media coverage anomalies must not automatically be interpreted as real-world crises.

## 20. Future Industrial Intelligence

Future analytical services will combine:

- Geopolitical media observations.
- Industrial statistics.
- Trade dependencies.
- Economic indicators.
- Sector-level exposure measures.

Country-level and sector-level observations must not be presented as verified company-specific exposure without supporting evidence.

Deterministic calculations should remain distinguishable from statistical estimates and generated interpretations.

## 21. Future LLM and RAG Architecture

The planned intelligence service will retrieve relevant structured and textual evidence before generating reports.

Target components include:

- Structured SQL retrieval.
- Vector retrieval.
- Document provenance.
- LLM provider abstraction.
- Evidence-linked generation.
- Output validation.

Retrieved external content must be treated as untrusted data.

Generated reports should distinguish:

- Observed facts.
- Source claims.
- Analytical estimates.
- Hypotheses.
- Limitations.

The system should mitigate prompt injection and unsupported conclusions.

## 22. Security Architecture

Current security measures include:

- Local-only development service exposure.
- Validated source URLs.
- HTTPS normalization.
- Archive size limits.
- ZIP integrity validation.
- Temporary AWS credentials.
- Restricted cloud permissions.
- Private S3 buckets.
- Server-side encryption.
- Exclusion of secrets and Terraform state from Git.

Future security work includes workload identities, cloud network controls, production secret management, and additional operational monitoring.

## 23. Testing Architecture

The test strategy includes:

- Unit tests for deterministic component behavior.
- PostgreSQL integration tests for persistence and concurrency.
- Silo integration tests for storage behavior.
- Simulated HTTP responses for source failure scenarios.
- Crash recovery integration tests.
- End-to-end retry integration tests.
- Opt-in AWS integration tests.
- Manual live source validation.

Integration tests use a dedicated test database and disposable storage resources.

Live validation is separate from deterministic automated testing.

## 24. Known Architectural Limitations

- Ingestion is manually triggered.
- The ingestion service is not yet containerized.
- The control plane remains local.
- Cloud-native ingestion workers are not deployed.
- Historical manifest discovery is incomplete.
- Publication completeness reconciliation is incomplete.
- Some historical Bronze objects remain unregistered.
- Run-level completeness counters require additional persistence.
- Storage-level fencing is not implemented.
- Database connection timeouts do not constitute complete statement timeout protection.
- Cross-target source request coordination is not implemented.
- HTTP cache parsing is intentionally narrower than a complete HTTP caching implementation.
- Spark, analytical serving, ML, and RAG remain planned.

## 25. Architecture Decision Records

- [ADR-001 — Local-First Infrastructure](decisions/001-local-first-infrastructure.md)
- [ADR-002 — S3-Compatible Object Storage](decisions/002-s3-compatible-object-storage.md)
- [ADR-003 — Hybrid AWS Storage](decisions/003-hybrid-aws-storage.md)
- [ADR-004 — Independent File Ingestion](decisions/004-independent-file-ingestion.md)
- [ADR-005 — Immutable Bronze Storage](decisions/005-immutable-bronze-storage.md)
- [ADR-006 — Cache-Aware Retry Policy](decisions/006-cache-aware-retry-policy.md)

## 26. Related Documentation

- [Data Sources](data_sources.md)
- [AWS Setup](aws/setup.md)
- [AWS Security](aws/security.md)
- [AWS Cost Management](aws/cost-management.md)
- [Terraform Infrastructure](aws/terraform.md)
- [Cache-Aware Retry](ingestion/cache-aware-retry.md)
- [Live Validation Report](ingestion/cache-aware-retry-validation.md)
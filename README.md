# IndustriaScope

**Industrial & Geopolitical Intelligence Platform**

IndustriaScope is an end-to-end data engineering and artificial intelligence platform designed to collect, process, and analyze public industrial, economic, and geopolitical information.

The project aims to transform heterogeneous data sources into evidence-based intelligence, supporting the identification of emerging geopolitical risks, industrial disruptions, supply chain vulnerabilities, and strategic trends.

IndustriaScope combines software engineering, distributed data processing, cloud infrastructure, machine learning, and generative AI within a modular architecture.

> **Current status — M1: Data Ingestion**
>
> The software foundation, containerized infrastructure, AWS storage foundation, GDELT collector, immutable Bronze storage, persistent ingestion registry, concurrency management, historical backlog recovery, and cache-aware retry policy are implemented.
>
> Spark processing, analytical data serving, machine learning, RAG, and automated cloud ingestion remain under development or planned.

## Objectives

- Automate the collection of public geopolitical and industrial data.
- Build a scalable Bronze / Silver / Gold data lake.
- Preserve original source data and ensure traceability.
- Develop reliable, fault-tolerant ingestion pipelines.
- Process and enrich large datasets with Apache Spark.
- Detect trends, anomalies, and potential industrial risks using machine learning.
- Generate evidence-based insights through LLMs and Retrieval-Augmented Generation.
- Expose structured intelligence through REST APIs.
- Progressively deploy and industrialize workloads on AWS.

## Current Capabilities

### Software Engineering

- Modular Python monorepository.
- FastAPI backend.
- Pydantic configuration and data contracts.
- Dependency management.
- Automated unit and integration testing.
- Ruff linting and formatting.
- GitHub Actions continuous integration.
- Makefile-based development workflows.

### Infrastructure

- Dockerized FastAPI application.
- PostgreSQL 16.
- Local Silo S3-compatible object storage.
- Automated Bronze, Silver, and Gold bucket initialization.
- Service health and readiness checks.
- Persistent Docker volumes.
- AWS S3 integration.
- Temporary AWS credentials through IAM Identity Center.
- Terraform-managed cloud storage infrastructure.

### Data Ingestion

- GDELT 2.0 manifest discovery.
- Independent Events, Mentions, and GKG archive processing.
- Structured source file and publication contracts.
- Source URL validation.
- Streaming archive downloads.
- Temporary file management.
- Archive size and MD5 verification.
- ZIP structure and CRC validation.
- Bounded archive and uncompressed sizes.
- Atomic local archive finalization.

### Bronze Storage

- Original compressed archive preservation.
- Deterministic object keys.
- Publication-time partitioning.
- S3-compatible storage abstraction.
- Local and AWS storage targets.
- Conditional object creation.
- Object metadata and integrity verification.
- Idempotent storage operations.
- Detection of conflicting existing objects.

### Persistent Ingestion Control Plane

- PostgreSQL ingestion metadata registry.
- Alembic database migrations.
- Publication registration.
- Target-specific file registration.
- Run and attempt history.
- Transactional file claims.
- Run and attempt leases.
- Periodic heartbeat renewal.
- Concurrent worker coordination.
- Expired lease recovery.
- Persistent file state transitions.
- Historical backlog processing.
- Work queue deduplication.

### Ingestion Reliability

- Structured error classification.
- Retryable and non-retryable error handling.
- Technical failure accounting.
- Bounded exponential backoff.
- Randomized retry jitter.
- Persistent retry eligibility timestamps.
- HTTP cache freshness interpretation.
- Cache-aware retry scheduling for eligible HTTP 404 responses.
- Premature retry prevention.
- Historical archive recovery.
- Persistent retry decisions and HTTP cache observations.
- Structured operational logging.

## Technology Stack

| Domain | Implemented | Planned |
|---|---|---|
| Backend | Python, FastAPI, Pydantic | Analytical REST endpoints |
| Data ingestion | HTTPX, Python | Additional source collectors |
| Data engineering | Bronze ingestion | Apache Spark, PySpark, Parquet |
| Relational storage | PostgreSQL, Psycopg | Analytical serving models, pgvector |
| Object storage | Silo, Amazon S3, Boto3 | Additional lifecycle policies |
| Database migrations | Alembic, SQLAlchemy | Analytical schemas |
| Machine learning | — | Scikit-learn, PySpark ML |
| Generative AI | — | LLMs, RAG, Amazon Bedrock |
| Cloud | S3, IAM Identity Center | Lambda, EventBridge, ECS, ECR, EMR, Glue |
| Containerization | Docker, Docker Compose | Containerized ingestion workers |
| Infrastructure as code | Terraform | Additional cloud resources |
| Testing | Pytest, Pytest-cov | Extended cloud validation |
| Code quality | Ruff | Additional quality gates |
| CI/CD | GitHub Actions | Automated deployment |
| Observability | Structured logs, persistent ingestion metadata | CloudWatch, operational dashboards |

## Architecture

IndustriaScope follows a **local-first, cloud-ready** infrastructure strategy.

The current ingestion workload runs locally while supporting either local or cloud object storage.

The architecture separates the control plane from the data plane.

```mermaid
flowchart TD
    G[GDELT 2.0] --> C[GDELT Collector]
    C --> O[Ingestion Orchestrator]

    O --> R[Error Classification and Retry Policy]
    R --> O

    O --> P[(PostgreSQL Control Plane)]
    P --> O

    O --> B[Bronze Storage Interface]
    B --> L[(Local Silo)]
    B --> S[(Amazon S3)]

    IAM[IAM Identity Center] --> S
    TF[Terraform] --> S

    API[FastAPI] --> P
    API --> L
    API --> S
```

### Control Plane

PostgreSQL manages ingestion state, execution history, concurrency, retry eligibility, and operational metadata.

The ingestion schema contains four primary tables:

- `ingestion.publications`
- `ingestion.files`
- `ingestion.runs`
- `ingestion.attempts`

### Data Plane

Object storage preserves original source archives in the Bronze layer.

The same ingestion application supports:

- Local Silo storage.
- Amazon S3 storage.

Storage targets have independent file states and attempt histories.

### Data Lake Layers

| Layer | Content | Format | Status |
|---|---|---|---|
| Bronze | Original source archives | Source format | Implemented |
| Silver | Cleaned and normalized datasets | Parquet | Planned |
| Gold | Analytical outputs and features | Parquet | Planned |

For additional details, see [Architecture Documentation](docs/architecture.md).

## Ingestion Lifecycle

```mermaid
flowchart TD
    A[Recover expired runs and attempts] --> B[Discover latest manifest]
    B --> C[Register publications and files]
    C --> D[Load eligible historical backlog]
    D --> E[Build deduplicated work queue]
    E --> F{Claim file}

    F -->|Not eligible| G[Defer or inspect existing state]
    F -->|Claimed| H{Object already stored?}

    H -->|Yes| I[Validate existing object]
    H -->|No| J[Download archive]

    J --> K[Validate size, MD5 and ZIP]
    K --> L[Conditional Bronze storage]

    J -->|Technical failure| M[Classify error]
    K -->|Technical failure| M
    L -->|Technical failure| M

    M --> N[Evaluate retry policy]
    N --> O[Persist failure and retry decision]

    I --> P[Persist successful outcome]
    L --> P

    O --> Q[Continue processing]
    P --> Q
    G --> Q
```

Files belonging to the same GDELT publication are processed independently.

A temporarily unavailable archive does not prevent other available archives from being ingested.

## Cache-Aware Retry Policy

Live GDELT experiments identified archives returning HTTP 404 despite being advertised in the latest manifest.

Some responses contained HTTP cache freshness metadata indicating that negative responses could remain fresh for extended periods.

IndustriaScope combines classical exponential backoff with the remaining freshness lifetime of eligible HTTP 404 responses.

The final retry delay is the maximum of:

- Bounded exponential backoff with jitter.
- Remaining cache freshness plus a configurable safety margin, subject to a separate cache delay limit.

Retry decisions are persisted in PostgreSQL.

Workers do not sleep until retry eligibility. Future ingestion runs recover eligible files through the persistent backlog.

This mechanism has been validated through automated tests and live GDELT experiments using both local and AWS storage configurations.

Documentation:

- [ADR-006: Cache-Aware Retry Policy](docs/decisions/006-cache-aware-retry-policy.md)
- [Technical Documentation](docs/ingestion/cache-aware-retry.md)
- [Implementation and Live Validation Report](docs/ingestion/cache-aware-retry-validation.md)

## Data Sources

### Integrated Source

| Source | Datasets | Status |
|---|---|---|
| GDELT 2.0 | Events, Mentions, Global Knowledge Graph | Implemented |

### Planned Sources

| Source | Domain |
|---|---|
| Eurostat | European economic and industrial statistics |
| UN Comtrade | International trade |
| World Bank Open Data | Economic and development indicators |

Additional sources will be evaluated according to relevance, availability, reliability, licensing, and operational cost.

GDELT records represent automatically extracted and coded media observations. They must not be interpreted as independently verified facts.

See [Data Sources Documentation](docs/data_sources.md).

## AWS Cloud Foundation

The cloud foundation is implemented using Amazon S3 and Terraform.

- **Region:** Europe (Stockholm), `eu-north-1`.
- **Authentication:** temporary IAM Identity Center credentials.
- **Authorization:** separate developer and provisioning roles.
- **Storage:** dedicated Bronze, Silver, and Gold buckets.
- **Security:** blocked public access, bucket-owner-enforced ownership, and server-side encryption.
- **Infrastructure as code:** Terraform-managed storage resources.
- **Budget:** USD 15 per month, with budget alerts.

Budget alerts do not impose a hard spending limit.

The current cloud integration uses local compute and PostgreSQL with AWS S3 as a remote storage target.

Cloud-native ingestion execution and scheduling are not yet deployed.

Documentation:

- [AWS Setup](docs/aws/setup.md)
- [Security and IAM](docs/aws/security.md)
- [Cost Management](docs/aws/cost-management.md)
- [Terraform Infrastructure](docs/aws/terraform.md)

Never commit credentials, temporary AWS tokens, private keys, or Terraform state.

## Roadmap

### M0 — Software and Infrastructure Foundation

- [x] M0.1: Software initialization
- [x] M0.2: Containerized local infrastructure
- [x] M0.3: AWS cloud foundation

### M1 — Data Ingestion

- [x] M1.1: Data source discovery
- [x] M1.2: Exploratory data analysis
- [x] M1.3: Data contracts and schema analysis
- [x] M1.4: Collector architecture
- [x] M1.5: GDELT collector
- [x] M1.6: Bronze storage
- [ ] M1.7: Persistent ingestion metadata — core registry implemented; additional completeness metadata pending
- [ ] M1.8: Pipeline reliability
  - [x] M1.8.1: GDELT source availability investigation
  - [x] M1.8.2: Cache-busting evaluation
  - [x] M1.8.3: Cache-aware retry policy
  - [ ] M1.8.4: Historical manifest discovery
  - [ ] M1.8.5: Historical backfill
  - [ ] M1.8.6: Publication reconciliation
  - [ ] M1.8.7: Source availability monitoring
  - [ ] M1.8.8: Extended reliability testing
  - [ ] M1.8.9: Reliability documentation
- [ ] M1.9: Ingestion containerization
- [ ] M1.10: Automated cloud ingestion
- [ ] M1.11: Final ingestion testing and documentation

### Future Milestones

- [ ] M2: Spark data engineering
- [ ] M3: REST API and analytical data access
- [ ] M4: Machine learning and anomaly detection
- [ ] M5: Industrial and geopolitical intelligence
- [ ] M6: LLM integration and RAG
- [ ] M7: Cloud deployment and industrialization

## Repository Structure

```text
.
├── services/
│   ├── api/
│   ├── ingestion/
│   │   ├── collectors/
│   │   ├── orchestration/
│   │   ├── reliability/
│   │   ├── repositories/
│   │   ├── storage/
│   │   ├── config.py
│   │   ├── exceptions.py
│   │   └── main.py
│   ├── processing/
│   ├── machine_learning/
│   └── intelligence/
├── shared/
│   ├── contracts/
│   └── infrastructure/
├── infrastructure/
│   ├── postgres/
│   │   └── migrations/
│   ├── storage/
│   └── terraform/
├── pipelines/
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
│   ├── aws/
│   ├── decisions/
│   ├── ingestion/
│   ├── architecture.md
│   └── data_sources.md
├── scripts/
├── notebooks/
├── .github/workflows/
├── .env.example
├── alembic.ini
├── compose.yaml
├── Makefile
├── pyproject.toml
└── README.md
```

## Quick Start

### Requirements

- Python 3.11+
- Git
- Docker and Docker Compose
- AWS CLI v2 for optional AWS integration
- Terraform for cloud infrastructure management

### Python Environment

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip

make install
```

### Environment Configuration

```bash
cp -n .env.example .env
```

Configure local PostgreSQL and Silo credentials in `.env`.

The API and ingestion application use separate configuration namespaces.

Ingestion settings use the `INGESTION_` prefix.

### Start Local Infrastructure

```bash
make up
make ps
```

| Service | Endpoint |
|---|---|
| FastAPI | http://localhost:8000 |
| Swagger UI | http://localhost:8000/docs |
| ReDoc | http://localhost:8000/redoc |
| Liveness | http://localhost:8000/health |
| Readiness | http://localhost:8000/ready |
| PostgreSQL | localhost:5432 |
| Silo S3 API | http://localhost:9000 |
| Silo console | http://localhost:9001 |

The liveness endpoint checks whether the API is operational independently of external services.

The readiness endpoint checks PostgreSQL connectivity and access to the three data lake buckets.

Readiness does not prove object write permissions or full data integrity.

### Initialize the Ingestion Registry

```bash
make db-upgrade
make db-current
```

The current migration revision is `0005`.

Back up existing databases before applying schema changes.

### Run Local GDELT Ingestion

```bash
INGESTION_STORAGE_BACKEND=local \
INGESTION_S3_BUCKET_BRONZE=bronze \
make ingest
```

Alternatively:

```bash
.venv/bin/python -m services.ingestion.main
```

The ingestion application discovers the latest GDELT publication, processes eligible backlog files, and stores valid archives in Bronze storage.

Partial ingestion is possible when external archives are temporarily unavailable.

| CLI exit code | Meaning |
|---:|---|
| 0 | Completed ingestion |
| 1 | Ingestion not fully successful |
| 2 | Execution error |
| 130 | Interrupted execution |

### Run GDELT Ingestion with AWS S3

Configure AWS authentication according to the AWS setup documentation.

```bash
aws sso login \
    --profile industriascope \
    --use-device-code \
    --no-browser
```

Set the AWS Bronze bucket name:

```bash
export AWS_BRONZE_BUCKET="industriascope-dev-bronze-<SUFFIX>"
```

Run the ingestion application:

```bash
INGESTION_STORAGE_BACKEND=aws \
INGESTION_AWS_PROFILE=industriascope \
INGESTION_S3_REGION=eu-north-1 \
INGESTION_S3_BUCKET_BRONZE="$AWS_BRONZE_BUCKET" \
.venv/bin/python -m services.ingestion.main
```

PostgreSQL remains local in this configuration.

### Run the API on the Host

Stop the containerized API before starting another instance on the same port.

```bash
docker compose stop api

POSTGRES_HOST=localhost make run
```

### Stop Infrastructure

```bash
make down
```

Persistent Docker volumes retain database and object storage contents.

Do not use `docker compose down -v` unless permanent local data deletion is intended.

## Database Migrations

| Revision | Description |
|---|---|
| 0001 | Ingestion metadata registry |
| 0002 | Ingestion attempt leases |
| 0003 | Ingestion run leases |
| 0004 | Persistent ingestion retry decisions |
| 0005 | Cache-aware retry metadata |

Useful commands:

```bash
make db-current
make db-history
make db-upgrade
```

## Testing and Quality

### Standard Checks

```bash
make check
make coverage
```

### Integration Testing

Integration tests require a dedicated PostgreSQL test database and local Silo infrastructure.

```bash
make db-test-upgrade
make coverage-integration
```

The previously completed cache-aware regression suite reported:

| Metric | Result |
|---|---:|
| Unit tests | 764 |
| PostgreSQL integration tests | 160 |
| Crash recovery integration tests | 4 |
| Retry integration tests | 31 |
| Total successful tests | 959 |
| Aggregate coverage | 97% |

AWS-specific automated tests are excluded from the standard regression suite.

These figures describe the recorded validation baseline, not a dynamically updated CI status.

### Live Validation

The implementation has additionally been tested against live GDELT responses and AWS S3.

Recorded results include:

- Persistent prevention of premature retries.
- Successful historical recovery after natural cache expiration.
- Cache-aware scheduling with both storage configurations.
- Seven AWS archives independently verified.
- 63 successful archive integrity checks.
- Logical isolation between local and AWS registry entries.

See the [Live Validation Report](docs/ingestion/cache-aware-retry-validation.md).

## Documentation

| Document | Description |
|---|---|
| [Architecture](docs/architecture.md) | System architecture and component responsibilities |
| [Data Sources](docs/data_sources.md) | Source integration and data characteristics |
| [AWS Setup](docs/aws/setup.md) | Cloud authentication and operations |
| [AWS Security](docs/aws/security.md) | IAM and security controls |
| [AWS Costs](docs/aws/cost-management.md) | Cost management |
| [Terraform](docs/aws/terraform.md) | Infrastructure as code |
| [Cache-Aware Retry](docs/ingestion/cache-aware-retry.md) | Reliability implementation |
| [Validation Report](docs/ingestion/cache-aware-retry-validation.md) | Experimental evidence |

### Architecture Decision Records

- [ADR-001 — Local-First Infrastructure](docs/decisions/001-local-first-infrastructure.md)
- [ADR-002 — S3-Compatible Object Storage](docs/decisions/002-s3-compatible-object-storage.md)
- [ADR-003 — Hybrid AWS Storage](docs/decisions/003-hybrid-aws-storage.md)
- [ADR-004 — Independent File Ingestion](docs/decisions/004-independent-file-ingestion.md)
- [ADR-005 — Immutable Bronze Storage](docs/decisions/005-immutable-bronze-storage.md)
- [ADR-006 — Cache-Aware Retry Policy](docs/decisions/006-cache-aware-retry-policy.md)

## Current Limitations

- Ingestion execution is currently manual.
- Historical publications that were never discovered are not automatically recovered.
- Publication completeness reconciliation remains incomplete.
- Some historical Bronze objects are not registered.
- Retry states are independent across storage targets.
- HTTP cache expiration does not guarantee source availability.
- Concurrent conditional writes against real AWS S3 require additional validation.
- Bronze immutability is enforced by application behavior rather than a complete infrastructure-level retention policy.
- Spark processing, analytical serving, ML, and RAG are not yet implemented.

## Contributing Workflow

- Use a dedicated branch for each milestone or feature.
- Maintain explicit data contracts and architectural boundaries.
- Add tests for new behavior.
- Run static checks and relevant regression suites.
- Document significant architectural decisions.
- Review staged files for secrets.
- Push changes and open a pull request.
- Wait for CI validation before merging.

## Author

Eliot Katzenmayer

GitHub: https://github.com/eliot-katz
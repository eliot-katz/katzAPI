# IndustriaScope

**Industrial & Geopolitical Intelligence Platform**

IndustriaScope is an end-to-end data engineering and AI platform that collects, processes and analyzes public industrial, economic and geopolitical data. It turns heterogeneous sources into actionable intelligence: emerging geopolitical risks, industrial disruptions, supply chain vulnerabilities and strategic trends.

The project combines distributed data processing, machine learning, large language models, REST APIs and cloud computing in a modular, containerized architecture.

> **Status:** early development (milestone M0). The REST API, the containerized local infrastructure and the AWS storage foundation are in place. Ingestion, processing and ML components are not implemented yet.

## Objectives

- Automate the collection of public geopolitical and industrial data.
- Build a scalable data lake using a Bronze / Silver / Gold architecture.
- Process and enrich large datasets with Apache Spark.
- Detect trends, anomalies and potential industrial risks with machine learning.
- Generate evidence-based insights with LLMs and Retrieval-Augmented Generation (RAG).
- Expose structured intelligence through a REST API.
- Deploy and operate cloud components on Amazon Web Services.

## Technology Stack

| Domain | Technologies |
|---|---|
| Backend | Python, FastAPI, Pydantic |
| Data engineering | Apache Spark, PySpark, Parquet |
| Data storage | PostgreSQL, Silo (local), Amazon S3 |
| Machine learning | Scikit-learn, PySpark ML |
| Generative AI | LLMs, RAG, Amazon Bedrock |
| Cloud | AWS (S3, IAM Identity Center today; Lambda, ECS, ECR, EMR, Glue planned) |
| Containerization | Docker, Docker Compose |
| Infrastructure as code | Terraform |
| Testing | Pytest, Pytest-cov |
| Code quality | Ruff |
| CI/CD | GitHub Actions |
| Monitoring | AWS CloudWatch |

This table describes the target architecture. Components are introduced progressively, milestone by milestone.

## Architecture

IndustriaScope is **local-first and cloud-ready**. Everything runs locally in Docker for development and testing, and Amazon S3 can replace the local object storage without changing application code.

```mermaid
flowchart LR
    API[FastAPI / Python] --> PG[(Local PostgreSQL)]
    API --> B[Boto3 storage interface]
    B --> L[(Local Silo)]
    B --> S[(Amazon S3)]
    IAM[IAM Identity Center] --> B
    TF[Terraform] --> S
```

### Data lake layers

| Layer | Content | Format |
|---|---|---|
| Bronze | Original source files, unchanged | Source format |
| Silver | Cleaned and normalized data | Parquet |
| Gold | Analytical outputs and features | Parquet |

### Local infrastructure

- Containerized FastAPI backend
- PostgreSQL 16
- Silo, S3-compatible object storage for development and testing
- Automated bucket initialization service
- Apache Spark processing and ML experimentation (planned)

### AWS cloud foundation (M0.3)

- **Storage backend switch:** `STORAGE_BACKEND=local` (default) uses Silo; `STORAGE_BACKEND=aws` uses Amazon S3 through the standard AWS credential chain.
- **Authentication:** temporary credentials from IAM Identity Center (SSO). No access keys are stored in the project.
- **Least privilege:** a developer role can read and write objects in the three data lake buckets only. Provisioning uses a separate admin profile.
- **Infrastructure as code:** the S3 buckets are managed with Terraform.
- **Region:** Europe (Stockholm), `eu-north-1`. The organization restricts the allowed regions.
- **Budget:** USD 15 per month. Budget alerts warn but do not cap spending.

Documentation:

- [AWS setup and operations](docs/aws/setup.md)
- [Security and IAM](docs/aws/security.md)
- [Cost management](docs/aws/cost-management.md)
- [Terraform infrastructure](docs/aws/terraform.md)
- [ADR-003: Hybrid AWS storage](docs/decisions/003-hybrid-aws-storage.md)

Never commit credentials or Terraform state.

## Data Sources

Planned public sources:

- [GDELT Project](https://www.gdeltproject.org/): global events and news
- [Eurostat](https://ec.europa.eu/eurostat): European economic and industrial statistics
- [World Bank Open Data](https://data.worldbank.org/): economic and development indicators
- [UN Comtrade](https://comtradeplus.un.org/): international trade statistics

Further sources will be evaluated for relevance, availability, reliability and licensing.

## Roadmap

- [x] M0.1: Software initialization
- [x] M0.2: Containerized local infrastructure
- [ ] M0.3: AWS cloud foundation (implemented; pending final review and CI)
- [ ] M1: Automated data ingestion
- [ ] M2: Spark data engineering
- [ ] M3: REST API and data access
- [ ] M4: Machine learning and anomaly detection
- [ ] M5: Industrial and geopolitical risk analysis
- [ ] M6: LLM integration and RAG
- [ ] M7: Cloud deployment and industrialization

## Repository Structure

```text
industriascope/
├── services/
│   ├── api/
│   ├── ingestion/
│   ├── processing/
│   ├── machine_learning/
│   └── intelligence/
├── infrastructure/
│   └── terraform/
├── pipelines/
├── shared/
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
├── scripts/
├── notebooks/
├── compose.yaml
├── pyproject.toml
└── README.md
```

## Quick Start (local)

### Requirements

- Python 3.11+
- Git
- Docker and Docker Compose

### Start the infrastructure

```bash
cp .env.example .env     # then set local credentials in .env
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
| S3 API (Silo) | http://localhost:9000 |
| Storage console | http://localhost:9001 |

`/health` checks that the application is alive, independently of external services. `/ready` checks PostgreSQL connectivity and access to the Bronze, Silver and Gold buckets, and returns HTTP 503 when a required dependency is unavailable. A successful readiness check does not prove write permissions or data integrity.

### Stop the infrastructure

```bash
make down
```

Docker volumes keep the database and object storage data. Avoid `docker compose down -v` unless you intend to delete local data permanently.

## Local Development

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
pip install -r services/api/requirements.txt
pip install -r requirements-dev.txt

cp .env.example .env
```

Run the API on the host (with PostgreSQL and Silo running in Docker):

```bash
POSTGRES_HOST=localhost make run
```

### Quality checks

```bash
make check       # ruff lint, format check, unit tests
make coverage    # unit tests with coverage report
```

Unit tests mock Boto3 and never contact AWS. Tests that run against the real AWS account carry the `aws` marker and are excluded by default:

```bash
aws sso login --profile industriascope
S3_REGION=eu-north-1 pytest -m aws tests/integration -v
```

### Using Amazon S3 instead of Silo

After configuring the AWS profiles as described in [docs/aws/setup.md](docs/aws/setup.md):

```bash
export AWS_PROFILE=industriascope
export S3_REGION=eu-north-1
export STORAGE_BACKEND=aws
export S3_ENDPOINT_URL=
export S3_BUCKET_BRONZE=industriascope-dev-bronze-<SUFFIX>
export S3_BUCKET_SILVER=industriascope-dev-silver-<SUFFIX>
export S3_BUCKET_GOLD=industriascope-dev-gold-<SUFFIX>

POSTGRES_HOST=localhost make run
```

Unset these variables before returning to local Compose, since shell variables override Compose interpolation.

## API Documentation

Once the API is running:

- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc
- Liveness: http://localhost:8000/health
- Readiness: http://localhost:8000/ready

## Contributing workflow

- One branch per milestone or feature (for example `feat/aws-cloud-foundation`).
- Run `make check` and `make coverage` before committing.
- Review staged files for secrets, push, open a pull request and wait for CI before merging.
# IndustriaScope

**Industrial & Geopolitical Intelligence Platform**

## Overview

IndustriaScope is an end-to-end data engineering and artificial intelligence platform designed to collect, process and analyze industrial, economic and geopolitical data from public sources.

The project aims to transform heterogeneous information into actionable intelligence, helping identify emerging geopolitical risks, industrial disruptions, supply chain vulnerabilities and strategic trends.

It combines distributed data processing, machine learning, large language models, REST APIs and cloud computing within a modular and containerized architecture.

## Objectives

- Automate the collection of public geopolitical and industrial data.
- Build a scalable data lake using a Bronze, Silver and Gold architecture.
- Process and enrich large datasets using Apache Spark.
- Detect emerging trends, anomalies and potential industrial risks using machine learning.
- Generate evidence-based insights using LLMs and Retrieval-Augmented Generation (RAG).
- Expose structured intelligence through a REST API.
- Deploy and operate cloud components using Amazon Web Services.

## Technology Stack

| Domain | Technologies |
|---|---|
| Backend | Python, FastAPI, Pydantic |
| Data Engineering | Apache Spark, PySpark, Parquet |
| Data Storage | PostgreSQL, Silo , Amazon S3 |
| Machine Learning | Scikit-learn, PySpark ML |
| Generative AI | LLMs, RAG, Amazon Bedrock |
| Cloud Computing | AWS Lambda, EC2, ECS, ECR, EMR, Glue |
| Containerization | Docker, Docker Compose |
| Infrastructure as Code | Terraform |
| Testing | Pytest, Pytest-cov |
| Code Quality | Ruff |
| CI/CD | GitHub Actions |
| Monitoring | AWS CloudWatch |

The technology stack represents the target architecture. Components are introduced progressively throughout the development lifecycle.

## Architecture

IndustriaScope follows a hybrid, Local First and Cloud Ready architecture.

### Local Infrastructure

- Containerized FastAPI backend
- PostgreSQL database
- Silo (S3-compatible object storage) object storage for development and testing
- Apache Spark processing
- Machine learning experimentation

### AWS Infrastructure

- Amazon S3 data lake
- Automated data ingestion using AWS Lambda and EventBridge
- On-demand distributed computing using EC2 and EMR
- Container registry and deployment using ECR and ECS
- Generative AI experimentation using Amazon Bedrock
- Monitoring and cost management

The cloud infrastructure is designed around a target operating budget of approximately $15 per month.

## Data Sources

Planned public data sources include:

- GDELT Project — Global events and news intelligence
- Eurostat — European economic and industrial statistics
- World Bank Open Data — Economic and development indicators
- UN Comtrade — International trade statistics

Additional sources will be evaluated according to their relevance, availability, reliability and licensing conditions.

## Project Roadmap

- [x] M0 — Software initialization
- [ ] M0 — Containerized infrastructure and AWS configuration
- [ ] M1 — Automated data ingestion
- [ ] M2 — Spark data engineering
- [ ] M3 — REST API and data access
- [ ] M4 — Machine learning and anomaly detection
- [ ] M5 — Industrial and geopolitical risk analysis
- [ ] M6 — LLM integration and RAG
- [ ] M7 — Cloud deployment and industrialization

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
├── pipelines/
├── shared/
├── tests/
├── docs/
├── scripts/
├── notebooks/
├── compose.yaml
├── pyproject.toml
└── README.md
```

## Containerized Infrastructure

The local infrastructure consists of:

- FastAPI REST API
- PostgreSQL 16
- Silo S3-compatible object storage
- Automated storage initialization service

### Start the Infrastructure

```bash
cp .env.example .env
```

Configure local credentials in `.env` before starting the services.

```bash
make up
make ps
```

### Service Endpoints

| Service | Endpoint |
|---|---|
| FastAPI | http://localhost:8000 |
| Swagger UI | http://localhost:8000/docs |
| Liveness | http://localhost:8000/health |
| Readiness | http://localhost:8000/ready |
| PostgreSQL | localhost:5432 |
| S3 API | http://localhost:9000 |
| Storage Console | http://localhost:9001 |

### Health and Readiness

The `/health` endpoint verifies application liveness independently of external services.

The `/ready` endpoint verifies PostgreSQL connectivity and access to the Bronze, Silver and Gold object storage buckets.

It returns HTTP 503 when a required dependency is unavailable.

### Stop the Infrastructure

```bash
make down
```

Persistent Docker volumes preserve database and object storage data.

Avoid using `docker compose down -v` unless permanent deletion of local data is intended.

## Local Development

### Requirements

- Python 3.11+
- Git
- Docker
- Docker Compose

### Environment Setup

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
pip install -r services/api/requirements.txt
pip install -r requirements-dev.txt

cp .env.example .env
```

### Start the API

```bash
python -m uvicorn services.api.app.main:app \
    --host 127.0.0.1 \
    --port 8000 \
    --reload
```

### Run Tests

```bash
python -m pytest
```

### Code Coverage

```bash
python -m pytest --cov=services.api --cov-report=term-missing
```

### Code Quality

```bash
ruff check .
ruff format --check .
```

## API Documentation

Once the API is running:

- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc
- Health endpoint: http://localhost:8000/health


## Development Status

Early development — M0.

The initial REST API and automated testing infrastructure are operational. The containerized data infrastructure and AWS integration are under development.
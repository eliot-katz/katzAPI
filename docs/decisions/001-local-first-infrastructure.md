# ADR-001 — Hybrid Local and AWS Infrastructure

## Status

Accepted — 2026-11-29

## Context

IndustriaScope requires a scalable infrastructure supporting REST APIs, automated data ingestion, distributed data processing, machine learning and large language models.

The initially considered remote server, ARISE perso3, does not provide Docker access or the administrative permissions required to deploy the proposed infrastructure.

The available local development environment provides:

- Windows with WSL2
- Debian 12
- 16 logical CPUs available to WSL2
- 7.6 GiB RAM available to WSL2
- 874 GiB available filesystem storage
- Python 3.11
- OpenJDK 17
- Docker Desktop
- Docker Engine
- Docker Compose

Docker connectivity and container execution have been successfully validated.

An additional project objective is to develop practical expertise in Amazon Web Services while maintaining a controlled operating budget.

## Decision

Adopt a hybrid, Local First and Cloud Ready architecture based on Docker and AWS.

### Local Infrastructure

The local development environment will initially host:

- FastAPI backend
- PostgreSQL
- MinIO
- Apache Spark in local mode
- Machine learning experiments
- Automated tests

Resource-intensive services will be executed on demand to accommodate local memory constraints.

### Cloud Infrastructure

AWS services will be introduced progressively:

- Amazon S3 for persistent data lake storage.
- AWS Lambda and EventBridge for automated data ingestion.
- Amazon EC2 and EMR for on-demand computing.
- Amazon ECR and ECS for container management and deployment.
- Amazon Bedrock for generative AI experimentation.
- AWS IAM for access management.
- Amazon CloudWatch for monitoring and logging.
- AWS Budgets for cost monitoring.

AWS Paris (eu-west-3) is the preferred initial region, subject to service availability and pricing.

**Implementation update (2026-12-15):** The effective AWS
workload region is Europe (Stockholm), `eu-north-1`, due to
organization-level region restrictions. See ADR 003 for
the final regional configuration.

### Cost Management

The target cloud operating budget is $15 per month before applicable taxes.

The following principles will apply:

- Configure billing alerts at $5, $10 and $15.
- Prefer on-demand and serverless services.
- Avoid unnecessary continuously running infrastructure.
- Stop or terminate temporary computing resources after use.
- Limit data retention and logging costs.
- Use resource tagging for cost attribution.
- Review estimated costs before provisioning new services.

Billing alerts do not constitute a guaranteed spending limit.

### Security

- Enable multi-factor authentication.
- Follow the principle of least privilege.
- Never commit AWS credentials or application secrets to version control.
- Prefer temporary credentials and IAM roles.
- Keep cloud resources private unless public access is explicitly required.

### Portability

The application will remain deployable locally without requiring AWS connectivity for unit tests.

Object storage interfaces will support both MinIO and Amazon S3.

Infrastructure as Code will progressively be introduced using Terraform.

## Alternatives Considered

### Remote Shared Server

Rejected due to administrative restrictions and unavailable Docker support.

### Fully Local Infrastructure

Suitable for initial development but limited by memory constraints and continuous availability requirements.

### Fully Cloud-Native Infrastructure

Deferred due to operating costs and unnecessary complexity during early development.

## Consequences

### Advantages

- Controlled cloud operating costs.
- Practical AWS experience.
- Reproducible development environments.
- Progressive scalability.
- Reduced dependence on local computing resources.
- Separation between development and cloud environments.

### Limitations

- Local memory constraints remain relevant.
- Cloud services introduce billing and security responsibilities.
- Some AWS services may exceed the target budget if operated continuously.
- Distributed processing capabilities will initially be limited.
- Cloud service availability may vary by region.

## Future Considerations

- Distributed Spark processing.
- Automated cloud infrastructure provisioning.
- Continuous data ingestion.
- Secure public API deployment.
- CI/CD pipelines.
- Infrastructure monitoring and automated resource cleanup.
# ADR-002 — S3-Compatible Local Object Storage

## Status

Accepted — 2026-11-30

## Context

IndustriaScope requires an object storage service supporting the Bronze, Silver and Gold data lake architecture.

MinIO was initially selected because of its compatibility with Amazon S3 and its suitability for local containerized environments.

However, the original MinIO Docker image could not be retrieved from Docker Hub during infrastructure deployment.

An alternative storage provider was therefore required.

## Decision

Use Silo as the local S3-compatible object storage provider.

Amazon S3 remains the target cloud storage service.

All application-level storage operations will rely on the Boto3 SDK rather than provider-specific libraries.

The local infrastructure will expose three private buckets:

- bronze
- silver
- gold

Bucket initialization will be automated through an idempotent initialization service.

## Consequences

### Advantages

- Compatibility with the existing S3 client implementation.
- Minimal application-level changes.
- Local development without AWS connectivity.
- Reduced dependency on a specific storage provider.
- Reproducible bucket initialization.

### Limitations

- S3 compatibility must be validated for required operations.
- Local storage behavior may differ from Amazon S3.
- Provider maintenance and image availability must be monitored.
- Integration with Apache Spark and Hadoop S3A remains to be validated.

## Future Considerations

- Pin container images using immutable digests.
- Introduce dedicated application credentials.
- Configure bucket lifecycle policies.
- Validate Spark integration.
- Provision Amazon S3 infrastructure using Terraform.

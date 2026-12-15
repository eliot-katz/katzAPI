# ADR-003 — Hybrid AWS Object Storage

## Status

Architecture decision adopted; operational milestone closure pending final verification and CI.

## Context

M0.2 established FastAPI, PostgreSQL and Silo with persistent Docker volumes and S3-compatible Boto3 access. IndustriaScope requires durable raw data storage and reproducible local development without continuous cloud compute charges.

## Decision

Adopt AWS-first storage and local-first compute. Use three private Amazon S3 buckets in eu-north-1 for Bronze, Silver and Gold. Retain Silo for local tests, with local storage as the default. Use IAM Identity Center temporary credentials, separate admin and developer profiles, and future dedicated workload roles. Manage S3 resources with Terraform and monitor a USD 15 monthly account budget.

## Alternatives

- Fully local: inexpensive but lacks cloud integration.
- Fully cloud: introduces recurring compute and operational costs prematurely.
- Hybrid (selected): supports incremental migration and local testing at the expense of configuration complexity.

## Consequences

Boto3 provides a common interface, not a guarantee of identical provider behavior. Spark S3A compatibility remains to be validated. PostgreSQL stays local. Bronze overwrite protection, retention, remote state and workload IAM require further design. Budget alerts do not cap spending.

## Follow-up

M1 implements local GDELT ingestion and later Lambda/EventBridge deployment, subject to permissions, measured volumes and cost review.

## Regional Configuration Clarification

The effective AWS workload region is Europe (Stockholm),
`eu-north-1`.

The initially considered Paris region (`eu-west-3`) is not
permitted by the organization's Service Control Policy (SCP).

All three data lake buckets, Terraform configurations, and
application-level AWS storage settings must use `eu-north-1`.

The IAM Identity Center region (`us-east-1`) is independent
of the workload region.

This clarification aligns the architecture decision with the
existing deployed infrastructure. No resource migration is
required.
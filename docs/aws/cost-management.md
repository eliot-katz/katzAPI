# AWS Cost Management

## Budget policy

Target: USD 15 per month for the entire account. This is a planning target, not a hard spending cap. Configure AWS Budgets in Billing and Cost Management with a recurring monthly fixed cost budget named `industriascope-monthly-budget`, scope all services, and email notifications.

| Trigger | Threshold |
|---|---:|
| Actual spend | $5 |
| Actual spend | $10 |
| Actual spend | $15 |
| Forecast spend | $15 |

Use absolute amounts if offered, otherwise approximately 33.33%, 66.67%, and 100%. Exclude promotional credits from the usage-cost budget to observe underlying consumption; separately monitor net bills, remaining credits and expiry. Alerts and billing data may be delayed. Verify account plan and current service eligibility before provisioning.

## Operating model

Keep FastAPI, PostgreSQL, Silo, Spark and ML compute local initially. Use S3 Standard for the cloud data lake. Introduce Lambda/EventBridge, EMR, SageMaker and Bedrock only when justified and after pricing checks. Avoid always-on compute, NAT gateways, managed database clusters and persistent ML endpoints during early development.

Indicative planning example (not a verified Paris tariff): 20 GB-month × $0.024 + 10,000 PUT × $0.005/1,000 + 50,000 GET × $0.0004/1,000 = $0.55/month. Excludes taxes, credits, transfers, other request types, monitoring and compute. Verify actual regional prices at https://aws.amazon.com/s3/pricing/ and https://calculator.aws/.

Suggested envelopes: storage $3, compute $5, AI $3, monitoring/other $1, contingency $3. These are allocations, not forecasts or commitments.

## Data retention and cost controls

Tag resources with Project, Environment and ManagedBy. Review Bills, Credits, Free Tier and Cost Explorer regularly. Measure GDELT daily bytes and object counts before scaling collection. Keep Bronze replayable; do not enable automatic expiration until retention requirements are agreed. Evaluate archive classes only after considering retrieval fees, minimum storage durations and access latency. Versioning is initially disabled to simplify costs; revisit it when overwrite recovery becomes necessary.

Stop or terminate temporary compute as appropriate; check for residual volumes, snapshots, public IPv4 addresses, endpoints and logs. Review multipart upload cleanup and log retention before production ingestion. Do not delete persistent data merely to reduce costs without checking recovery requirements.

References: https://console.aws.amazon.com/billing/ and https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html

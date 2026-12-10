# AWS Security and Identity Management

## Identity model

Root is reserved for account-level administration and protected by MFA, with no access keys. IAM Identity Center provides human authentication and temporary role credentials through AWS CLI SSO. IAM policies describe actions, resources and optional conditions. Requests are implicitly denied unless authorized; applicable explicit denies override allows. SCPs, resource policies and permissions boundaries may further constrain access.

| Profile | Permission set | Purpose |
|---|---|---|
| `industriascope-admin` | `IndustriaScopeAdmin` | Exceptional provisioning and Terraform |
| `industriascope` | `IndustriaScopeDeveloper` | Routine data access |

Create the admin permission set with AWS-managed `AdministratorAccess` and a one-hour session, then assign it to the authorized operator. This is intentionally broad for a personal development account, not an application runtime policy. Create the developer permission set with the inline policy below and assign it to `IndustriaScopeDevelopers`. If the same operator has both roles, this is operational separation, not a hard security boundary between people.

Replace `SUFFIX` before applying:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListProjectBuckets",
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": [
        "arn:aws:s3:::industriascope-dev-bronze-SUFFIX",
        "arn:aws:s3:::industriascope-dev-silver-SUFFIX",
        "arn:aws:s3:::industriascope-dev-gold-SUFFIX"
      ]
    },
    {
      "Sid": "ReadWriteProjectObjects",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
      "Resource": [
        "arn:aws:s3:::industriascope-dev-bronze-SUFFIX/*",
        "arn:aws:s3:::industriascope-dev-silver-SUFFIX/*",
        "arn:aws:s3:::industriascope-dev-gold-SUFFIX/*"
      ]
    }
  ]
}
```

`ListBucket` also supports the application's HeadBucket checks. No delete, bucket creation or policy administration is granted. PutObject can overwrite existing keys: Bronze immutability is not enforced by this policy. Future collectors should receive narrower Bronze-only workload roles; Spark may need additional multipart/list permissions based on observed operations.

## Validation

```bash
aws sts get-caller-identity --profile industriascope
aws s3 ls "s3://${BRONZE_BUCKET}/" --profile industriascope
aws s3api get-bucket-policy --bucket "$BRONZE_BUCKET" --profile industriascope
```

The first two should succeed; the last should return AccessDenied under the intended permissions. A different result requires investigation. Use the admin profile only for provisioning and cleanup.

## Secrets and data protection

- Never commit `.env`, AWS credentials, SSO caches, private keys, Terraform state or saved plans. Use placeholders in `.env.example`.
- Use temporary credentials for human access and dedicated IAM execution roles for Lambda/ECS later. Do not embed human SSO tokens in containers.
- Keep all S3 public access blocks enabled, ACLs disabled and SSE-S3 encryption enabled. Use HTTPS for AWS access. Local Silo credentials are separate and local HTTP is for development only.
- Rotate exposed local passwords; changing PostgreSQL environment variables alone does not rotate an existing database user's password.
- Inspect staged diffs before pushing. If a secret is committed, revoke/rotate it immediately and assess repository history exposure.
- Review permissions when adding ingestion, Spark and deployment services. Do not grant broad administrator permissions to workloads.

References: https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html and https://docs.aws.amazon.com/singlesignon/latest/userguide/what-is.html

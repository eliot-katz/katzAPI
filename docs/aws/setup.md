# AWS Cloud Foundation: Setup and Operations

## Scope and status

M0.3 establishes a hybrid development environment: FastAPI, PostgreSQL and Silo run locally under Docker Desktop/WSL2; Amazon S3 provides cloud object storage. Compute services are deferred to later milestones.

**Workload region: Stockholm (`eu-north-1`).** An organization-level Service Control Policy (SCP) restricts which regions can be used, and `eu-west-3` (Paris) is not allowed in this account. Data stays in the EU. Do not change the region without first checking the SCP (see [Region restrictions](#region-restrictions-scp)).

The project uses AWS CLI v2 (observed version: 2.42.7 on Debian 12 x86_64 under WSL2), Boto3 and Terraform.

### Verified state (as of 2026-12-10)

| Check | Result |
|---|---|
| Root MFA, budget alerts | Done |
| IAM Identity Center (organization instance, Identity Center directory) | Done |
| Two SSO profiles and STS identity | Done |
| Three S3 buckets (bronze, silver, gold) | Done, `eu-north-1` |
| `make check`, `make coverage` | 19 unit tests pass, 100 % coverage |
| AWS integration tests (`pytest -m aws`) | 12 passed |
| `terraform validate` / `terraform plan` | Valid, "No changes" |
| Hybrid readiness (`/ready` with `STORAGE_BACKEND=aws`) | `postgres: true`, `object_storage: true` |

Still to confirm before closing the milestone: documentation review, Git publication and CI.

## 1. Account bootstrap

1. Sign in to https://console.aws.amazon.com/ as root for initial setup only.
2. Enable root MFA under Security credentials. Do not create root access keys.
3. Review account plan, credit expiration, billing and Basic support. Configure the budget described in [cost-management.md](cost-management.md). With several accounts in an organization, create the budget from the management account so it covers all of them, and enable e-mail alerts (for example at 50 %, 80 % and 100 %). A budget only warns, it never stops spending.
4. Enable an **organization instance** of IAM Identity Center. Creating or joining an AWS organization can affect Free Plan eligibility and credits; review the console warnings first.
5. **Identity source: use the Identity Center directory.** Do not use AWS Builder ID: with Builder ID the "Multi-account permissions" section (AWS accounts, Permission sets) is not available in the console, so account access cannot be configured. If the source was Builder ID, change it under Settings → Identity source → Actions → Change identity source. This deletes the users and groups of the previous source, so recreate them afterwards.
6. Create the `industriascope-dev` user (an invitation e-mail is sent; check spam, or use "Reset password → Generate a one-time password" if it never arrives) and the `IndustriaScopeDevelopers` group, then add the user to the group. Enroll user MFA at first sign-in.
7. Create permission sets and assign them as described in [security.md](security.md) and [section 3](#3-permission-sets).
8. Record the AWS access portal URL and the Identity Center region privately. The SSO region (`us-east-1`) need not match the workload region (`eu-north-1`).

### Access portal URL

Identity Center → Settings shows two URLs:

| Type | Format | Use |
|---|---|---|
| Dual-stack | `https://ssoins-<INSTANCE_ID>.portal.<sso-region>.app.aws` | **Use this one** |
| IPv4 only | `https://<IDENTITY_STORE_ID>.awsapps.com/start` | May be refused |

On this instance the legacy `awsapps.com/start` endpoint is disabled. `aws configure sso` fails with `Legacy access portal endpoint is disabled` when it is used. Use the dual-stack URL, **without** a trailing `/start`.

## 2. AWS CLI

Official installation instructions (including signature verification): https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html

For a new Debian x86_64 environment, install curl and unzip, download the official AWS CLI v2 archive, verify its signature using the official instructions, extract and install. Use v2: v1 does not handle SSO properly.

```bash
sudo apt update
sudo apt install -y curl unzip
cd /tmp
curl -fsSL https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip -o awscliv2.zip
unzip awscliv2.zip
sudo ./aws/install        # add --update to upgrade an existing install
aws --version
```

Configure both profiles. The first one creates the shared SSO session, the second reuses it:

```bash
aws configure sso --profile industriascope-admin
aws configure sso --profile industriascope
```

| Prompt | Value |
|---|---|
| SSO session name | `industriascope` (same for both profiles) |
| SSO start URL | Dual-stack portal URL (see above) |
| SSO region | Identity Center region (`us-east-1`) |
| Registration scopes | `sso:account:access` |
| Account | Project AWS account |
| Role | Admin permission set for `industriascope-admin`, `IndustriaScopeDeveloper` for `industriascope` |
| Default client region | `eu-north-1` |
| Output | `json` |

When two roles are assigned, the CLI lists both. Pick the right one for each profile.

| Profile | Permission set | Use |
|---|---|---|
| `industriascope-admin` | `IndustriaScopeDev` (managed policy `PowerUserAccess`) | Provisioning, Terraform, administration |
| `industriascope` | `IndustriaScopeDeveloper` (inline policy, see below) | Python development and data handling |

> The permission set behind the admin profile is named `IndustriaScopeDev` in this account (earlier drafts of this document called it `IndustriaScopeAdmin`). `PowerUserAccess` cannot manage IAM or accounts, which is intentional.

Resulting `~/.aws/config` (identifiers are placeholders):

```ini
[sso-session industriascope]
sso_start_url = https://ssoins-<INSTANCE_ID>.portal.us-east-1.app.aws
sso_region = us-east-1
sso_registration_scopes = sso:account:access

[profile industriascope-admin]
sso_session = industriascope
sso_account_id = <ACCOUNT_ID>
sso_role_name = IndustriaScopeDev
region = eu-north-1
output = json

[profile industriascope]
sso_session = industriascope
sso_account_id = <ACCOUNT_ID>
sso_role_name = IndustriaScopeDeveloper
region = eu-north-1
output = json
```

If browser launch fails under WSL2, add `--use-device-code --no-browser` to the configure or login command and follow the instructions. Never share device codes or tokens.

```bash
aws sso login --profile industriascope-admin
aws sts get-caller-identity --profile industriascope-admin
aws sso login --profile industriascope
aws sts get-caller-identity --profile industriascope
```

Verify the expected account and assumed role: the ARN must contain `AWSReservedSSO_IndustriaScopeDev_...` for the admin profile and `AWSReservedSSO_IndustriaScopeDeveloper_...` for the developer profile. Sessions last 8 hours; when a command fails with an expired token, run `aws sso login --profile <profile>` again.

Configuration and cached tokens live under `~/.aws/`, outside Git. Do not copy them into container images. Never put AWS access keys in the repository.

## 3. Permission sets

Two permission sets are assigned to the `IndustriaScopeDevelopers` group on the project account. Assigning both is intentional: they back two separate CLI profiles, and each command uses exactly one of them.

**`IndustriaScopeDev`**: AWS managed policy `PowerUserAccess`, session 8 h.

**`IndustriaScopeDeveloper`**: custom permission set with the following inline policy, session 8 h. Replace `SUFFIX` with the bucket suffix (here the AWS account ID).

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

This policy allows reading and writing objects in the three buckets only. It does not allow deleting objects, creating buckets, changing bucket configuration, or listing all buckets (`s3:ListAllMyBuckets` is absent, so `aws s3 ls` without a bucket is denied by design).

`PutObject` can overwrite an existing object with the same key, so this policy alone does **not** make the Bronze layer immutable. Immutability would require versioning, Object Lock or a bucket policy.

Both permission sets are subject to the organization SCP, which takes precedence over any allow.

## 4. S3 data lake

Use three general-purpose buckets with a common unique lowercase suffix: `industriascope-dev-{bronze,silver,gold}-SUFFIX`. Here the suffix is the AWS account ID, which is unique and easy to recover. Bronze stores original source files, Silver normalized data (Parquet), Gold analytical outputs. S3 keys are not filesystem paths; prefixes provide logical organization.

For initial manual provisioning in the S3 console, select Europe (Stockholm) `eu-north-1`, Bucket owner enforced (ACLs disabled), all four Block Public Access settings enabled, SSE-S3 encryption, versioning disabled initially, and Object Lock disabled. In the console, ticking **"Block all public access"** ticks all four settings; "enabled" means the boxes are checked. Tag resources with `Project=IndustriaScope`, `Environment=dev`, `ManagedBy=Manual`, and the appropriate `Layer`. Terraform subsequently manages these resources; do not create duplicates if they already exist.

A bucket cannot change region. Moving to another region means creating new buckets and copying the data.

```bash
export BUCKET_SUFFIX=<ACCOUNT_ID>
export BRONZE_BUCKET="industriascope-dev-bronze-${BUCKET_SUFFIX}"
aws s3 ls --profile industriascope-admin
for layer in bronze silver gold; do
  bucket="industriascope-dev-${layer}-${BUCKET_SUFFIX}"
  aws s3api get-bucket-location --bucket "$bucket" --profile industriascope-admin
  aws s3api get-public-access-block --bucket "$bucket" --profile industriascope-admin
  aws s3api get-bucket-encryption --bucket "$bucket" --profile industriascope-admin
done
```

Verify all four public access flags are true and encryption is AES256 (SSE-S3). Test a unique disposable object, not an existing data key:

```bash
key="tests/smoke-$(date +%s)-$$.json"
printf '%s\n' '{"project":"IndustriaScope","status":"operational"}' > /tmp/industriascope-test.json
aws s3 cp /tmp/industriascope-test.json "s3://${BRONZE_BUCKET}/${key}" --profile industriascope
aws s3api head-object --bucket "$BRONZE_BUCKET" --key "$key" --profile industriascope
aws s3 cp "s3://${BRONZE_BUCKET}/${key}" /tmp/industriascope-downloaded.json --profile industriascope
sha256sum /tmp/industriascope-{test,downloaded}.json
aws s3 rm "s3://${BRONZE_BUCKET}/${key}" --profile industriascope-admin
```

Compare both hashes before deleting the test object. Developer permissions deliberately omit deletion, so cleanup uses the admin profile.

### Verify the permission boundary

With the developer profile, an allowed operation must succeed and an administrative one must fail:

```bash
aws s3 ls "s3://${BRONZE_BUCKET}/" --profile industriascope
aws s3api get-bucket-policy --bucket "$BRONZE_BUCKET" --profile industriascope
```

The second command must return `AccessDenied` ("no identity-based policy allows the s3:GetBucketPolicy action"). This is a positive result: the separation of permissions works. With the admin profile the same command returns `NoSuchBucketPolicy`, since no bucket policy is defined.

## 5. Python integration

The API uses `storage_backend: Literal["local", "aws"] = "local"` in `services/api/app/config.py`. The local Boto3 client uses the configured Silo endpoint, local credentials and path-style addressing. The AWS branch uses the configured region and the standard AWS credential provider chain, without explicitly passing local credentials or endpoint. Keep local as the default in `.env.example`.

Why the credentials must not be passed in the AWS branch: Boto3 uses any explicitly provided key pair, even an empty one, and then skips the default chain. SSO credentials would be ignored.

Region handling: the application reads the region from `S3_REGION` (`Settings.s3_region`), **not** from `AWS_DEFAULT_REGION`, which only Boto3 itself reads. Set `s3_region` default to `eu-north-1` and export `S3_REGION` when overriding.

From the repository root in WSL2, with the virtual environment activated and the developer SSO session active:

```bash
export AWS_PROFILE=industriascope
export S3_REGION=eu-north-1
export STORAGE_BACKEND=aws
export S3_ENDPOINT_URL=          # must be empty for AWS
export S3_BUCKET_BRONZE="industriascope-dev-bronze-${BUCKET_SUFFIX}"
export S3_BUCKET_SILVER="industriascope-dev-silver-${BUCKET_SUFFIX}"
export S3_BUCKET_GOLD="industriascope-dev-gold-${BUCKET_SUFFIX}"
python - <<'PY'
from services.api.app.config import get_settings
from services.api.app.services.object_storage import check_s3_connection
settings = get_settings()
print(settings.storage_backend, settings.s3_region)
assert check_s3_connection(settings)
PY
```

Check that the printed region is `eu-north-1`. Ensure stale `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` or endpoint overrides are not set in the shell. Run the first hybrid API test on the host, not in Docker:

```bash
docker compose stop api
docker compose up -d postgres minio
POSTGRES_HOST=localhost make run
```

In another terminal, `curl -fsS http://localhost:8000/ready` should report both dependencies true. `/health` is liveness; `/ready` checks PostgreSQL and bucket accessibility, returning 503 on dependency failure. A successful readiness check does not prove write permissions or data integrity.

Stop Uvicorn with Ctrl+C. Clear the exported AWS and storage variables before restarting local Compose, since shell variables can override Compose interpolation:

```bash
unset AWS_PROFILE AWS_DEFAULT_REGION S3_REGION S3_ENDPOINT_URL STORAGE_BACKEND
unset S3_BUCKET_BRONZE S3_BUCKET_SILVER S3_BUCKET_GOLD
make up
curl -fsS http://localhost:8000/ready
```

The `/ready` result above (obtained with Compose) only validates the **local** Silo mode. The AWS mode is validated from the host, as described above.

### Running the API container against AWS (not done yet)

The SSO profile in `~/.aws` is not visible inside the container. To test AWS mode in Docker, mount `~/.aws` read-only, pass `AWS_PROFILE`, `STORAGE_BACKEND=aws`, `S3_REGION` and the bucket names, and leave `S3_ENDPOINT_URL` empty. Never bake credentials into the image.

## 6. Tests

### Unit tests

Unit tests mock Boto3 and must never contact AWS:

```bash
make check
make coverage
```

The AWS-mode test must select the backend explicitly, because `storage_backend` defaults to `local`:

```python
settings = Settings(
    storage_backend="aws",
    s3_endpoint_url=None,
    s3_access_key="",
    s3_secret_key="",
    s3_region="eu-north-1",
)
```

Do the same with `storage_backend="local"` in the local test so it does not depend on defaults or on a `.env` file.

### AWS integration tests

`tests/integration/test_aws_permissions.py` checks the IAM boundary against the real account. These tests are excluded by default through the `aws` marker in `pyproject.toml`:

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]
addopts = "-v --strict-markers -m 'not aws'"
markers = [
    "aws: tests against real AWS (requires aws sso login)",
]
```

Declare `[tool.pytest.ini_options]` only once; TOML rejects duplicate tables. To run the integration tests:

```bash
aws sso login --profile industriascope
S3_REGION=eu-north-1 pytest -m aws tests/integration -v
```

Expected: allowed operations (head bucket, list objects, put/get object) succeed, and `GetBucketPolicy`, `DeleteObject`, `CreateBucket` and `ListBuckets` are denied. Note that `CreateBucket` may be denied by the SCP rather than by the permission set; the test passes either way.

`test_put_and_get_object_allowed` leaves a small object under `_pytest/` in the Bronze bucket on every run, because the developer role cannot delete. Clean up occasionally with the admin profile:

```bash
aws s3 rm "s3://${BRONZE_BUCKET}/_pytest/" --recursive --profile industriascope-admin
```

## 7. Terraform

Terraform manages the buckets and their settings (public access block, ownership controls, server-side encryption). From `infrastructure/terraform/environments/dev`, with an active admin session:

```bash
export AWS_PROFILE=industriascope-admin
terraform fmt -check -recursive
terraform validate
terraform plan
```

The current result is "No changes. Your infrastructure matches the configuration." Review every plan before applying and never apply changes that destroy buckets containing data. See [terraform.md](terraform.md).

## 8. Region restrictions (SCP)

An SCP set at the organization level can deny actions outside an allowed list of regions. It is managed from the **management account** and overrides any permission set, including `PowerUserAccess`. Symptoms:

- `aws s3 ls` fails with `explicit deny in a service control policy` while the same bucket list works with `--region eu-north-1`.
- Resources cannot be created in `eu-west-3`.

To inspect it, sign in to the management account → AWS Organizations → Policies → Service control policies, and look at the `Deny` statements, in particular an `aws:RequestedRegion` condition. To use another region, add it to the allowed list there, then recreate the buckets.

## 9. Milestone closure

- Confirm all three buckets and both SSO profiles.
- Review Terraform state and plan using [terraform.md](terraform.md).
- Run `python -m pip check`, `make check`, `make coverage`, `docker compose config --quiet` and local readiness.
- Run the AWS integration tests (section 6).
- Review staged files for secrets; commit on `feat/aws-cloud-foundation`, push, open a PR and wait for CI before merging.
- Start ingestion from updated `main` on `feat/gdelt-data-ingestion`. Keep AWS and local ingestion independently configurable.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| No "Multi-account permissions" menu in Identity Center | Identity source is AWS Builder ID | Switch to the Identity Center directory (section 1, step 5) |
| No invitation e-mail | Spam folder, delay, or one-time password chosen at creation | Reset password → send e-mail, or generate a one-time password |
| `Legacy access portal endpoint is disabled` | `awsapps.com/start` URL used | Use the dual-stack `...portal.<region>.app.aws` URL, no `/start` |
| `config profile (...) could not be found` | Profile name differs from the one configured | `aws configure list-profiles` |
| `AccessDenied ... explicit deny in a service control policy` | Region not allowed by the SCP | Use `eu-north-1` (section 8) |
| `AccessDenied` on `ListBuckets` with developer profile | `s3:ListAllMyBuckets` not granted | Expected; address the bucket directly |
| `AccessDenied` on `GetBucketPolicy` with developer profile | Not in the developer policy | Expected and desired |
| Token expired | SSO session older than 8 h | `aws sso login --profile <profile>` |
| Settings print `eu-west-3` | Default region in `Settings`, or `S3_REGION` not set | Set default to `eu-north-1`; `AWS_DEFAULT_REGION` is not read by `Settings` |
| `test_get_s3_client_aws` fails on `endpoint_url` | Test did not select `storage_backend="aws"` | Pass it explicitly in the test |
| `Cannot declare ('tool','pytest','ini_options') twice` | Duplicate TOML table | Merge into one section |
| Missing bucket | Wrong suffix or region | Check suffix and region |
| Local DNS failure | Wrong hostname | Use `localhost` from WSL2 and service names inside Compose |

Do not print resolved Compose configuration or credential caches.
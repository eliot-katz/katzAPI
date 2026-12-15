# Terraform — S3 Infrastructure as Code

Terraform manages three S3 buckets and their public access, ownership and encryption configurations (12 resource addresses). IAM and budgets remain manually managed. State is local initially.

Install Terraform using https://developer.hashicorp.com/terraform/install. The development configuration lives in `infrastructure/terraform/environments/dev/`: `versions.tf`, `providers.tf`, `variables.tf`, `s3.tf`, `outputs.tf`, `terraform.tfvars.example` and `.terraform.lock.hcl`.

Reference constraints: Terraform >= 1.5, < 2.0; AWS provider ~> 6.0. Provider region is `var.aws_region` (default eu-north-1); default tags Project=IndustriaScope, Environment=dev, ManagedBy=Terraform. Variables include `bucket_suffix` and `data_layers` (set of bronze, silver, gold). Output `data_lake_buckets` maps layers to names.

Reference resource configuration:

```hcl
resource "aws_s3_bucket" "data_lake" {
  for_each      = var.data_layers
  bucket        = "industriascope-${var.environment}-${each.key}-${var.bucket_suffix}"
  force_destroy = false
  tags = { Layer = each.key }
  lifecycle {
    prevent_destroy = true
  }
}
resource "aws_s3_bucket_public_access_block" "data_lake" {
  for_each                = aws_s3_bucket.data_lake
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_ownership_controls" "data_lake" {
  for_each = aws_s3_bucket.data_lake
  bucket   = each.value.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "data_lake" {
  for_each = aws_s3_bucket.data_lake
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
```

## Initialize and adopt existing resources

```bash
cd infrastructure/terraform/environments/dev
cp -n terraform.tfvars.example terraform.tfvars
# Edit tfvars to match actual bucket suffix.
terraform init
terraform fmt -recursive
terraform validate
aws sso login --profile industriascope-admin
export AWS_PROFILE=industriascope-admin
aws sts get-caller-identity
terraform state list
```

Verify account and state. Only for an empty state with three manually created buckets, import as follows (replace suffix). Do not repeat imports already completed. Stop on failure and inspect state.

```bash
export BUCKET_SUFFIX=replace-me
for layer in bronze silver gold; do
  bucket="industriascope-dev-${layer}-${BUCKET_SUFFIX}"
  for resource in aws_s3_bucket aws_s3_bucket_public_access_block aws_s3_bucket_ownership_controls aws_s3_bucket_server_side_encryption_configuration; do
    terraform import "${resource}.data_lake[\"${layer}\"]" "$bucket" || break 2
  done
done
terraform state list
```

## Plan and apply

```bash
terraform plan -out=dev.tfplan
terraform show dev.tfplan
```

Expect no unexpected creation, replacement or deletion. Tag changes may be appropriate. Apply only after review:

```bash
terraform apply dev.tfplan
terraform output
terraform plan
unset AWS_PROFILE
```

Do not use destroy for routine shutdown. `prevent_destroy` and `force_destroy=false` are not absolute protection. Versioning and lifecycle rules are deferred.

Commit HCL, example tfvars and `.terraform.lock.hcl`. Ignore `.terraform/`, `*.tfstate`, `*.tfstate.*`, `*.tfplan`, `*.tfvars`, `*.tfvars.json`, crash logs and credentials. Protect and back up state outside Git; remote state with locking is deferred. Saved plans may contain sensitive data.

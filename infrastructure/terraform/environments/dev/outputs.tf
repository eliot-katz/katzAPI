output "data_lake_buckets" {
  description = "S3 bucket names by data layer"

  value = {
    for layer, bucket in aws_s3_bucket.data_lake :
    layer => bucket.bucket
  }
}

output "aws_region" {
  value = var.aws_region
}
variable "aws_region" {
  description = "AWS deployment region"
  type        = string
  default     = "eu-north-1"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}

variable "bucket_suffix" {
  description = "Globally unique bucket name suffix"
  type        = string
}

variable "data_layers" {
  description = "Medallion architecture layers"
  type        = set(string)

  default = [
    "bronze",
    "silver",
    "gold"
  ]
}
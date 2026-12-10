provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "IndustriaScope"
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}
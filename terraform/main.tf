terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.44"
    }
  }
}

provider "aws" {
  profile = "default"
  region  = var.aws_region
}

data "aws_caller_identity" "current" {}

locals {
  account_id  = data.aws_caller_identity.current.account_id
  bucket_name = "glue-etl-lake-${var.environment}-${local.account_id}"

  tag_vars = {
    project     = var.project
    lab         = var.lab
    environment = var.environment
    owner       = var.owner
    purpose     = var.purpose
    cost_center = var.cost_center
  }
}

module "lake_bucket" {
  source = "./modules/lake_bucket"

  bucket_name   = local.bucket_name
  raw_prefix    = var.raw_prefix
  temp_prefix   = var.temp_prefix
  seed_data_dir = "${path.module}/../seed-data"
  project       = local.tag_vars.project
  lab           = local.tag_vars.lab
  environment   = local.tag_vars.environment
  owner         = local.tag_vars.owner
  purpose       = local.tag_vars.purpose
  cost_center   = local.tag_vars.cost_center
}

module "etl_job" {
  source = "./modules/glue_etl_job"

  job_name    = var.job_name
  script_path = "${path.module}/../jobs/customer_etl.py"

  bucket_id  = module.lake_bucket.bucket_id
  bucket_arn = module.lake_bucket.bucket_arn

  raw_prefix       = var.raw_prefix
  processed_prefix = var.processed_prefix
  rejected_prefix  = var.rejected_prefix
  scripts_prefix   = var.scripts_prefix
  temp_prefix      = var.temp_prefix

  glue_version       = var.glue_version
  worker_type        = var.worker_type
  number_of_workers  = var.number_of_workers
  timeout_minutes    = var.timeout_minutes
  log_retention_days = var.log_retention_days

  project     = local.tag_vars.project
  lab         = local.tag_vars.lab
  environment = local.tag_vars.environment
  owner       = local.tag_vars.owner
  purpose     = local.tag_vars.purpose
  cost_center = local.tag_vars.cost_center
}

variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "eu-west-1"
}

variable "job_name" {
  description = "Name of the Glue ETL job"
  type        = string
  default     = "CustomerDataETL"
}

variable "raw_prefix" {
  description = "Zone holding source data as it arrived"
  type        = string
  default     = "raw"
}

variable "processed_prefix" {
  description = "Zone holding cleaned, deduplicated Parquet"
  type        = string
  default     = "processed"
}

variable "rejected_prefix" {
  description = "Zone holding quarantined records for review"
  type        = string
  default     = "rejected"
}

variable "scripts_prefix" {
  description = "Prefix the job script is uploaded to"
  type        = string
  default     = "scripts"
}

variable "temp_prefix" {
  description = "Prefix Glue uses as scratch space"
  type        = string
  default     = "glue-temp"
}

variable "glue_version" {
  description = "Glue runtime version. 5.0 = Spark 3.5, 4.0 = Spark 3.3."
  type        = string
  default     = "5.0"
}

variable "worker_type" {
  description = "Worker size. G.1X = 4 vCPU / 16 GB."
  type        = string
  default     = "G.1X"
}

variable "number_of_workers" {
  description = "Workers per run. 2 is the minimum Glue accepts for a Spark job."
  type        = number
  default     = 2

  validation {
    condition     = var.number_of_workers >= 2
    error_message = "Glue requires at least 2 workers for a glueetl job."
  }
}

variable "timeout_minutes" {
  description = "Kill a run after this long. Glue defaults to 2880 (two days)."
  type        = number
  default     = 20
}

variable "log_retention_days" {
  description = "CloudWatch retention for job logs"
  type        = number
  default     = 7
}

variable "project" {
  description = "Project name applied to all resource tags"
  type        = string
  default     = "data-platform"
}

variable "lab" {
  description = "Lab identifier applied to all resource tags"
  type        = string
  default     = "lab-4-1-glue-etl"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "owner" {
  description = "Team or individual responsible for these resources"
  type        = string
  default     = "data-engineering-team"
}

variable "purpose" {
  description = "Business purpose of the resources"
  type        = string
  default     = "customer-data-etl"
}

variable "cost_center" {
  description = "Cost centre for billing allocation"
  type        = string
  default     = "de-platform"
}

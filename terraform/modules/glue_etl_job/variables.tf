variable "job_name" {
  description = "Name of the Glue job"
  type        = string
}

variable "script_path" {
  description = "Local path to the PySpark script"
  type        = string
}

variable "bucket_id" {
  description = "Bucket holding input, script and outputs"
  type        = string
}

variable "bucket_arn" {
  description = "ARN of that bucket"
  type        = string
}

variable "raw_prefix" {
  description = "Prefix holding the raw input"
  type        = string
}

variable "processed_prefix" {
  description = "Prefix for cleaned Parquet output"
  type        = string
}

variable "rejected_prefix" {
  description = "Prefix for quarantined records"
  type        = string
}

variable "scripts_prefix" {
  description = "Prefix the job script is uploaded to"
  type        = string
}

variable "temp_prefix" {
  description = "Prefix Glue uses as scratch space"
  type        = string
}

variable "glue_version" {
  description = "Glue runtime version. 5.0 = Spark 3.5, 4.0 = Spark 3.3."
  type        = string
}

variable "worker_type" {
  description = "Worker size. G.1X = 4 vCPU / 16 GB, the smallest Spark worker."
  type        = string
}

variable "number_of_workers" {
  description = "Workers allocated to each run. Minimum 2 for glueetl."
  type        = number
}

variable "timeout_minutes" {
  description = "Kill the run after this long rather than billing indefinitely"
  type        = number
}

variable "log_retention_days" {
  description = "CloudWatch retention for job output logs"
  type        = number
}

variable "project" {
  description = "Project name for tagging"
  type        = string
}

variable "lab" {
  description = "Lab identifier for tagging"
  type        = string
}

variable "environment" {
  description = "Environment for governance tagging"
  type        = string
}

variable "owner" {
  description = "Owner for governance tagging"
  type        = string
}

variable "purpose" {
  description = "Purpose for governance tagging"
  type        = string
}

variable "cost_center" {
  description = "Cost centre for governance tagging"
  type        = string
}

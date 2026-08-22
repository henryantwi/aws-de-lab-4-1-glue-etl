output "account_id" {
  description = "AWS account the resources were deployed into"
  value       = data.aws_caller_identity.current.account_id
}

output "aws_region" {
  description = "Region the stack is deployed in"
  value       = var.aws_region
}

output "bucket_id" {
  description = "Lake bucket"
  value       = module.lake_bucket.bucket_id
}

output "job_name" {
  description = "Glue job name - pass to `aws glue start-job-run`"
  value       = module.etl_job.job_name
}

output "script_uri" {
  description = "Uploaded job script"
  value       = module.etl_job.script_uri
}

output "raw_uri" {
  description = "Input the job reads"
  value       = "s3://${module.lake_bucket.bucket_id}/${var.raw_prefix}/customers/"
}

output "processed_uri" {
  description = "Cleaned Parquet output"
  value       = "s3://${module.lake_bucket.bucket_id}/${var.processed_prefix}/customers/"
}

output "rejected_uri" {
  description = "Quarantined records"
  value       = "s3://${module.lake_bucket.bucket_id}/${var.rejected_prefix}/customers/"
}

output "log_group_name" {
  description = "CloudWatch log group carrying job stdout"
  value       = module.etl_job.log_group_name
}

output "start_job_command" {
  description = "Copy-paste command to run the job now"
  value       = "aws glue start-job-run --job-name ${module.etl_job.job_name} --region ${var.aws_region}"
}

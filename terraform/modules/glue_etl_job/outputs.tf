output "job_name" {
  description = "Glue job name"
  value       = aws_glue_job.main.name
}

output "job_arn" {
  description = "Glue job ARN"
  value       = aws_glue_job.main.arn
}

output "role_arn" {
  description = "IAM role the job assumes"
  value       = aws_iam_role.job.arn
}

output "script_uri" {
  description = "Where the uploaded script lives"
  value       = "s3://${var.bucket_id}/${aws_s3_object.script.key}"
}

output "log_group_name" {
  description = "CloudWatch log group carrying job stdout"
  value       = aws_cloudwatch_log_group.job.name
}

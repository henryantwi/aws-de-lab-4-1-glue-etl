terraform {
  required_providers {
    time = {
      source  = "hashicorp/time"
      version = "~> 0.11"
    }
  }
}

locals {
  common_tags = {
    Project     = var.project
    Lab         = var.lab
    ManagedBy   = "terraform"
    Environment = var.environment
    Owner       = var.owner
    Purpose     = var.purpose
    CostCenter  = var.cost_center
  }
}

# ── Job script ────────────────────────────────────────────────────────────────
# The script lives in git and is uploaded by terraform. Editing it in the Glue
# console would make the console the source of truth and the repo a lie.
resource "aws_s3_object" "script" {
  bucket = var.bucket_id
  key    = "${var.scripts_prefix}/${basename(var.script_path)}"
  source = var.script_path
  etag   = filemd5(var.script_path)

  tags = merge(local.common_tags, { Name = basename(var.script_path) })
}

# ── Job role ──────────────────────────────────────────────────────────────────
data "aws_iam_policy_document" "assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "job" {
  name               = "AWSGlueServiceRole-${var.job_name}"
  assume_role_policy = data.aws_iam_policy_document.assume.json

  tags = merge(local.common_tags, { Name = "AWSGlueServiceRole-${var.job_name}" })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.job.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# The managed policy grants no data access. Read the source and the script,
# write only the two output prefixes - not the whole bucket.
data "aws_iam_policy_document" "data_access" {
  statement {
    sid     = "ReadSourceAndScript"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${var.bucket_arn}/${var.raw_prefix}/*",
      "${var.bucket_arn}/${var.scripts_prefix}/*",
    ]
  }

  statement {
    sid    = "WriteOutputs"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:DeleteObject", # overwrite mode clears the prefix before writing
      "s3:AbortMultipartUpload",
    ]
    # Note the trailing "*" with no slash. Overwriting an existing directory
    # makes Hadoop's S3 committer write a legacy marker object one level up -
    # "processed_$folder$", a sibling of the prefix, not a child. Scoping to
    # "processed/*" lets the first run succeed and every later run fail with
    # AccessDenied on that marker.
    resources = [
      "${var.bucket_arn}/${var.processed_prefix}*",
      "${var.bucket_arn}/${var.rejected_prefix}*",
      "${var.bucket_arn}/${var.temp_prefix}*",
    ]
  }

  statement {
    sid       = "ListBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.bucket_arn]
  }
}

resource "aws_iam_role_policy" "data_access" {
  name   = "${var.job_name}-data-access"
  role   = aws_iam_role.job.id
  policy = data.aws_iam_policy_document.data_access.json
}

resource "time_sleep" "role_propagation" {
  depends_on      = [aws_iam_role_policy.data_access, aws_iam_role_policy_attachment.glue_service]
  create_duration = "20s"
}

# ── Logs ──────────────────────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "job" {
  name              = "/aws-glue/jobs/output"
  retention_in_days = var.log_retention_days

  tags = merge(local.common_tags, { Name = var.job_name })
}

# ── The job ───────────────────────────────────────────────────────────────────
resource "aws_glue_job" "main" {
  name              = var.job_name
  description       = "Cleans, deduplicates and enriches the raw customer feed into Parquet."
  role_arn          = aws_iam_role.job.arn
  glue_version      = var.glue_version
  worker_type       = var.worker_type
  number_of_workers = var.number_of_workers

  # Without this a hung job bills workers until someone notices. Glue's own
  # default is 2880 minutes - two days.
  timeout = var.timeout_minutes

  # Retry nothing automatically: this job is idempotent, but a failure here
  # means bad data, and re-running bad data twice is not a fix.
  max_retries = 0

  command {
    name            = "glueetl"
    script_location = "s3://${var.bucket_id}/${aws_s3_object.script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language" = "python"

    # Paths as parameters, not hard-coded in the script. The brief's version has
    # the account ID pasted into the code with a "CHANGE THIS!" comment.
    "--raw_path"       = "s3://${var.bucket_id}/${var.raw_prefix}/customers/"
    "--processed_path" = "s3://${var.bucket_id}/${var.processed_prefix}/customers/"
    "--rejected_path"  = "s3://${var.bucket_id}/${var.rejected_prefix}/customers/"

    "--TempDir" = "s3://${var.bucket_id}/${var.temp_prefix}/"

    # Driver/executor stdout into CloudWatch, plus per-stage Spark metrics.
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--enable-observability-metrics"     = "true"

    # Bookmarks track what has already been processed. Disabled deliberately:
    # this job overwrites its output, so re-reading everything is what makes a
    # re-run produce an identical result instead of a partial one.
    "--job-bookmark-option" = "job-bookmark-disable"
  }

  tags = merge(local.common_tags, { Name = var.job_name })

  depends_on = [time_sleep.role_propagation]
}

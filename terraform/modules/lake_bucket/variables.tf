variable "bucket_name" {
  description = "Name of the lake bucket"
  type        = string
}

variable "raw_prefix" {
  description = "Prefix the seed data is uploaded under"
  type        = string
}

variable "temp_prefix" {
  description = "Prefix Glue uses as scratch space"
  type        = string
}

variable "seed_data_dir" {
  description = "Local directory of dataset folders to upload"
  type        = string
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

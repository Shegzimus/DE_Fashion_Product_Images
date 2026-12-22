locals {
  data_lake_bucket = "de_data_lake"
}

variable "project" {
  description = "GCP project ID. Set it in terraform.tfvars (see terraform.tfvars.example)."
  type        = string
}

variable "region" {
  description = "Region for the bucket and BigQuery datasets: https://cloud.google.com/about/locations"
  type        = string
  default     = "europe-west3"
}

variable "credentials" {
  description = "Optional path to a service-account key file. Leave null to use Application Default Credentials."
  type        = string
  default     = null
}

variable "storage_class" {
  description = "Storage class of the bucket."
  type        = string
  default     = "STANDARD"
}

variable "force_destroy" {
  description = "Allow `terraform destroy` to delete a bucket that still holds objects."
  type        = bool
  default     = false
}

variable "noncurrent_version_days" {
  description = "Days after which superseded object versions are deleted."
  type        = number
  default     = 30
}

variable "bq_dataset_staging" {
  description = "BigQuery dataset for parsed source tables."
  type        = string
  default     = "de_dataset_staging"
}

variable "bq_dataset_warehouse" {
  description = "BigQuery dataset for curated tables."
  type        = string
  default     = "de_dataset_warehouse"
}

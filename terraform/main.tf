terraform {
  required_version = ">= 1.5"

  # Local state by default. For a shared state switch to a gcs backend:
  #   backend "gcs" { bucket = "<state-bucket>", prefix = "fashion-ml-dataset" }
  backend "local" {}

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

# Uses Application Default Credentials (`gcloud auth application-default login`) unless a key
# file path is given in var.credentials.
provider "google" {
  project     = var.project
  region      = var.region
  credentials = var.credentials == null ? null : file(var.credentials)
}

# The dataset bucket. The resource names below are unchanged, so existing state still matches.
resource "google_storage_bucket" "data-lake-bucket" {
  name                        = "${local.data_lake_bucket}_${var.project}"
  location                    = var.region
  storage_class               = var.storage_class
  uniform_bucket_level_access = true
  force_destroy               = var.force_destroy

  versioning {
    enabled = true
  }

  # Only superseded object versions expire; the live dataset is never deleted automatically.
  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      days_since_noncurrent_time = var.noncurrent_version_days
      with_state                 = "ARCHIVED"
    }
  }
}

resource "google_bigquery_dataset" "staging_layer" {
  dataset_id = var.bq_dataset_staging
  project    = var.project
  location   = var.region
}

resource "google_bigquery_dataset" "warehouse_layer" {
  dataset_id = var.bq_dataset_warehouse
  project    = var.project
  location   = var.region
}

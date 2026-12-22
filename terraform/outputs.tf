output "data_lake_bucket" {
  description = "Set FASHION_GCS_BUCKET to this value."
  value       = google_storage_bucket.data-lake-bucket.name
}

output "BQ_DATASET_STAGING" {
  description = "Set FASHION_BQ_STAGING_DATASET to this value."
  value       = google_bigquery_dataset.staging_layer.dataset_id
}

output "BQ_DATASET_WAREHOUSE" {
  description = "Set FASHION_BQ_WAREHOUSE_DATASET to this value."
  value       = google_bigquery_dataset.warehouse_layer.dataset_id
}

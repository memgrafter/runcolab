output "bucket_name" {
  value       = google_storage_bucket.checkpoints.name
  description = "Provisioned GCS bucket name."
}

output "bucket_url" {
  value       = google_storage_bucket.checkpoints.url
  description = "gs:// URL of the provisioned bucket."
}

output "bucket_region" {
  value       = google_storage_bucket.checkpoints.location
  description = "Always-Free-eligible US single region."
}

output "worker_service_account_email" {
  value       = google_service_account.worker.email
  description = "Bucket-scoped worker service account email."
}

output "worker_key_json_base64" {
  value       = var.create_worker_key ? google_service_account_key.worker[0].private_key : null
  sensitive   = true
  description = "Base64-encoded JSON key for the worker SA. Decode to ~/.config/colab-rs/gcs-sa.json (chmod 600) and set COLAB_RS_GCS_CREDENTIALS."
}

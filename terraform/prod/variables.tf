variable "project_id" {
  type        = string
  description = "Dedicated GCP project ID for the colab-rs GCS bucket (NOT the local machine's default gcloud project)."
  validation {
    condition     = try(local.dedicated_key && local.provisioner_key.project_id == var.project_id, false)
    error_message = "Supply the dedicated service-account key matching project_id and expected_client_email."
  }
}

variable "credentials_file" {
  type        = string
  description = "Path to the dedicated GCP service-account JSON key used to provision prod infra. Required explicitly so default gcloud ADC is never used."

  validation {
    condition     = length(trimspace(var.credentials_file)) > 0 && lower(basename(var.credentials_file)) != "application_default_credentials.json"
    error_message = "Supply an explicit dedicated service account key path."
  }
}

variable "expected_client_email" {
  type        = string
  default     = null
  description = "Optional exact email of the provisioning service account."
}

variable "region" {
  type        = string
  default     = "us-central1"
  description = "Single US region eligible for Google Cloud Storage Always Free tier."

  validation {
    condition     = contains(["us-central1", "us-east1", "us-west1"], var.region)
    error_message = "region must be an Always-Free-eligible US single region: us-central1, us-east1, or us-west1 (multi-region US does NOT qualify)."
  }
}

variable "bucket_name" {
  type        = string
  description = "Globally unique GCS bucket name for colab-rs hot checkpoints and staging."
}

variable "hot_ttl_days" {
  type        = number
  default     = 2
  description = "Hard safety-net TTL (days) for objects under hot/ so crashed workers cannot leak past the 5 GB-month free cap."

  validation {
    condition     = floor(var.hot_ttl_days) == var.hot_ttl_days && var.hot_ttl_days >= 1 && var.hot_ttl_days <= 7
    error_message = "hot_ttl_days must be between 1 and 7 days to protect the Always Free 5 GB-month budget."
  }
}

variable "staging_ttl_days" {
  type        = number
  default     = 3
  description = "Hard safety-net TTL (days) for objects under staging/ (ephemeral job inputs)."

  validation {
    condition     = floor(var.staging_ttl_days) == var.staging_ttl_days && var.staging_ttl_days >= 1 && var.staging_ttl_days <= 14
    error_message = "staging_ttl_days must be between 1 and 14 days."
  }
}

variable "drain_ttl_days" {
  type        = number
  default     = 5
  description = "Days after a locally committed milestone receives a cleanup timestamp. Undrained milestones have no expiry timestamp."
  validation {
    condition     = floor(var.drain_ttl_days) == var.drain_ttl_days && var.drain_ttl_days >= 1 && var.drain_ttl_days <= 14
    error_message = "drain_ttl_days must be an integer from 1 to 14."
  }
}

variable "service_account_id" {
  type        = string
  default     = "colab-rs-worker"
  description = "Service account ID scoped strictly to this single GCS bucket."
}

variable "create_worker_key" {
  type        = bool
  default     = true
  description = "Whether to create a dedicated JSON key for the bucket-scoped worker service account (stored in sensitive output; write to ~/.config/colab-rs/gcs-sa.json with chmod 600)."
}

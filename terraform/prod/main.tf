locals {
  labels = {
    app        = "colab-rs"
    env        = "prod"
    managed_by = "terraform"
  }
}

# Single-region Standard bucket configured to stay within GCS Always Free:
# - 5 GB-months storage (3,650 GB-hours/month)
# - 100 GB/month North America egress
# - 5,000 Class A ops/month, 50,000 Class B ops/month
# - Eligible single regions ONLY: us-central1, us-east1, us-west1
resource "google_storage_bucket" "checkpoints" {
  name                        = var.bucket_name
  project                     = var.project_id
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  labels                      = local.labels

  # Versioning MUST stay disabled: noncurrent versions silently consume the 5 GB-month free cap.
  versioning {
    enabled = false
  }

  # Soft delete MUST be disabled (0s): default 7-day soft delete holds deleted checkpoints
  # against the 5 GB-month Always Free storage quota!
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  # Safety net 1: abort orphaned multipart uploads after 1 day.
  lifecycle_rule {
    condition {
      age = 1
    }
    action {
      type = "AbortIncompleteMultipartUpload"
    }
  }

  # Safety net 2: expire rotating hot resume checkpoints if a worker crashes without cleanup.
  lifecycle_rule {
    condition {
      age            = var.hot_ttl_days
      matches_prefix = ["hot/"]
    }
    action {
      type = "Delete"
    }
  }

  # Safety net 3: expire ephemeral staged inputs.
  lifecycle_rule {
    condition {
      age            = var.staging_ttl_days
      matches_prefix = ["staging/"]
    }
    action {
      type = "Delete"
    }
  }

  # Retry cleanup of durable milestones after a generation-pinned DELETE failure.
  lifecycle_rule {
    condition {
      # Only objects explicitly marked after a durable local commit may expire.
      days_since_custom_time = var.drain_ttl_days
      matches_prefix         = ["drain/"]
    }
    action {
      type = "Delete"
    }
  }
}

# Dedicated least-privilege worker SA: zero project-level permissions, bound ONLY to this bucket.
resource "google_service_account" "worker" {
  account_id   = var.service_account_id
  display_name = "colab-rs bucket-scoped checkpoint worker"
  project      = var.project_id
}

resource "google_storage_bucket_iam_member" "worker_object_user" {
  bucket = google_storage_bucket.checkpoints.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.worker.email}"
}

# Optional bucket metadata read so the client quota ledger can inspect bucket properties without project IAM.
resource "google_storage_bucket_iam_member" "worker_bucket_reader" {
  bucket = google_storage_bucket.checkpoints.name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${google_service_account.worker.email}"
}

resource "google_service_account_key" "worker" {
  count              = var.create_worker_key ? 1 : 0
  service_account_id = google_service_account.worker.name
}

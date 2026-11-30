terraform {
  required_version = ">= 1.9.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

# Explicit credentials file is REQUIRED so Terraform never accidentally uses
# the local machine's default gcloud login / ADC (which belongs to a different account).
locals {
  provisioner_key = sensitive(jsondecode(file(pathexpand(var.credentials_file))))
  dedicated_key = try(
    local.provisioner_key.type == "service_account" &&
    endswith(local.provisioner_key.client_email, ".gserviceaccount.com") &&
    (var.expected_client_email == null || local.provisioner_key.client_email == var.expected_client_email) &&
    length(trimspace(local.provisioner_key.private_key)) > 0,
    false
  )
  # A nonempty invalid document also fails closed if the provider evaluates before variable diagnostics.
  provider_credentials = try(local.dedicated_key && local.provisioner_key.project_id == var.project_id, false) ? jsonencode(local.provisioner_key) : "{}"
}

provider "google" {
  project     = var.project_id
  region      = var.region
  credentials = local.provider_credentials
}

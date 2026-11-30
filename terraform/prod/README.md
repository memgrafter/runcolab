# `colab-rs` Production GCS Infrastructure (`terraform/prod`)

Provisions a single-region, Always-Free-eligible GCS bucket and a bucket-scoped worker service account (`colab-rs-worker`) for hot checkpoint transfers.

## Account Isolation

Terraform 1.9 or later validates the provisioning identity before use.

- Supply `credentials_file` for a service account in `project_id`. Set `expected_client_email` to pin its email. The provider receives the validated JSON content.
- At runtime, `colab-rs` reads **only** `COLAB_RS_GCS_CREDENTIALS` (or `gcs.credentials_file` in config) and ignores `gcloud` ADC; when unset/unavailable, `colab-rs` falls through gracefully to local direct transfer over Colab SSH.

## Always Free Guardrails Baked Into Infra

1. **Single US region only** (`us-central1`, `us-east1`, or `us-west1`).
2. **Versioning disabled** and **`soft_delete_policy.retention_duration_seconds = 0`** — GCS's default 7-day soft-delete window would otherwise bill deleted checkpoints against the 5 GB-month free cap!
3. **Lifecycle safety nets:** abort incomplete multipart uploads (1d), expire `hot/` after 2 days and `staging/` after 3 days. The 5-day `drain/` rule counts from a GCS custom timestamp that the controller sets only after verifying a durable local commit and encountering a deletion failure. An older bucket with age-only drain deletion triggers local direct milestone publication.

## Usage (Not Applied Yet)

```bash
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your dedicated GCP project & admin SA key path
terraform init
terraform plan
terraform apply

# Extract the bucket-scoped worker SA key (chmod 600):
mkdir -p ~/.config/colab-rs
terraform output -raw worker_key_json_base64 | base64 -d > ~/.config/colab-rs/gcs-sa.json
chmod 600 ~/.config/colab-rs/gcs-sa.json
```

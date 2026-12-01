# runcolab

`runcolab` runs one ephemeral Colab job at a time and resumes checkpoint-aware workloads on a fresh VM. Build it with `cargo build --release` or install it with `cargo install --path .`. It uses the installed Google Colab CLI with OAuth2 and an SSH key.

Use an idle Colab account dedicated to these jobs. Colab reports compute usage for the whole account, so the controller requires zero active assignments and a zero usage rate before provisioning and after teardown. The controller journals the OAuth email and owned endpoint. Account changes or ambiguous live endpoints leave the run unresolved and produce an alert. A provisioning timeout requires repeated idle observations. Start and watchdog processes must use the same account and job state directory. To protect against laptop sleep or disconnection, run both on the always-on host.

## Run a job

```sh
tar -cf /tmp/workspace.tar -C /path/to/workspace .
runcolab submit experiment --gpu G4 --wall-seconds 3600 \
  --workspace /tmp/workspace.tar -- python3 train.py
runcolab start experiment
```

Use `--gpu CPU` for a CPU runtime. `start` supervises the job in the foreground. In a second terminal, use `runcolab status experiment`, `runcolab logs experiment`, or `runcolab stop experiment`. A training pause returns 75 from `start` after its final checkpoint has been verified locally. Cancellation before training returns 130. Start the same job again to resume it. `runcolab verify-stopped` queries Colab to confirm zero burn. `runcolab watchdog` checks job heartbeats and deadlines, stops orphaned managed jobs, and alerts on assignments it cannot attribute to a job.

Each workload reports one line to stderr before provisioning, about once per minute while running, and after Colab confirms zero active assignments and zero burn. The same observations are appended to `~/data/runcolab-usage.jsonl` with a UTC timestamp, job name, run ID, phase, remaining balance in compute units, hourly burn, and assignment count. These values cover the entire Colab account. Set `usage_log` in `config.toml` to override the path. Relative paths resolve from the config directory.

## Checkpoint protocol

The VM extracts the optional workspace archive, restores a verified checkpoint, runs the optional `--setup` command, and launches the workload. Train in the workspace and publish completed steps under `--checkpoint-dir` (default `checkpoints`), using an atomic rename from a staging directory to `step-N`. A completed step includes either an RSI-compatible `COMPLETE.json` or a `STEP.json` containing `{"step": N}`. Keep published steps immutable. The shim bundles checkpoint data and writes a second `COMPLETE.json` containing the bundle's size and SHA-256.

On pause, the shim sets the workload's pause sentinel and forwards SIGTERM. The workload must finish its current step, save its model and optimizer state, and exit 75. Workers can read `RUNCOLAB_PAUSE_FILE` or `RSI_PAUSE_FILE`. On resume, `RUNCOLAB_CHECKPOINT` points to the restored directory and `RUNCOLAB_RESUME_STEP` is the completed step plus one. For RSI, point `--checkpoint-dir` at its native checkpoint directory within the workspace.

Use `--milestone-dir` for weights-only checkpoints, accumulated metrics, and eval JSONLs published as completed steps. Metrics can be batched into milestone bundles. Each bundle needs two Class A operations in GCS.

## Configuration and quota

All settings in `~/.config/colab-rs/config.toml` are optional. With no GCS configuration, checkpoint traffic goes over Colab SSH. The durable local directory defaults to `~/.config/colab-rs/checkpoints`.

```toml
local_dir = "~/colab-checkpoints"
poll_seconds = 5
heartbeat_seconds = 60
pause_seconds = 90
transfer_seconds = 300
bundle_seconds = 60
verify_seconds = 15
local_every_steps = 10
local_keep_last = 2

[colab]
auth = "oauth2"
# binary = "/path/to/colab"
# ssh_identity = "~/.ssh/id_ed25519"
# client_oauth_config = "~/.colab-cli-oauth-config.json"

[gcs]
bucket = "colab-rs-ckpts-prod-example"
credentials_file = "~/.config/colab-rs/gcs-sa.json"
keep_last = 2
hot_ttl_days = 2
drain_ttl_days = 5
# expected_project_id = "dedicated-project"
# expected_service_account = "colab-rs-worker@dedicated-project.iam.gserviceaccount.com"
```

`RUNCOLAB_COLAB_BIN` and `COLAB_BIN` override the configured binary. Otherwise `runcolab` looks on `PATH` and then in `~/virtualenvs/colab-cli/bin/`. `COLAB_RS_GCS_CREDENTIALS` overrides `gcs.credentials_file`. Relative credential paths resolve from the configuration directory. Supply the dedicated bucket-scoped worker service-account key. The controller exchanges it for OAuth2 tokens and hands the VM short-lived signed URLs for individual objects.

Each attempted cloud publication has a unique object prefix. GCS validates a signed Content-MD5, and the controller checks the stored checksum and generation before pruning an older hot step. Deletion is conditional on that exact generation. Milestones are drained during normal operation and committed locally after SHA-256 verification. `runcolab drain JOB` retries pending work and exits with an error for unresolved milestones.

The controller mirrors the first hot step, periodic steps at the configured cadence, steps under quota pressure, and the final checkpoint. Local hot retention defaults to two copies. The shutdown budget reserves time for step completion, bundling, transfer, and verification within the wall cap. A forced timeout reports the last durable step.

`runcolab quota` shows settled usage and outstanding reservations for the UTC month. Upload admission projects object residency. Interrupted requests hold capacity until settlement or conservative expiry. A populated bucket with a missing ledger requires inventory recovery before new cloud writes. Existing run records without an account pin and legacy objects without generation evidence require operator reconciliation before destructive cleanup.

## Offline verification

```sh
cargo fmt --check
cargo test
python3 -m unittest discover -s shim
terraform -chdir=terraform/prod validate
```

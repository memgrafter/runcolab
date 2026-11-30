---
id: cr-bdhc
status: open
open: true
deps: []
links: [cr-z3hp]
created: 2026-11-30T17:58:20Z
type: feature
priority: 1
assignee: memgrafter
tags: [design, colab, gcs, infra]
---
# Design colab-rs ephemeral Colab GPU job service with Always-Free GCS hot-checkpoint tiering and local fallthrough

## Goal

Build `colab-rs`, a lightweight ephemeral GPU job service (Rust CLI/daemon + thin in-VM Python shim) that wraps `google-colab-cli` (`--auth=oauth2`, `--gpu G4` / RTX PRO 6000) to get continuous-proration compute without burning idle compute units, with instant stop/resume, hot checkpoint transfer through a GCS Always Free bucket, automatic offloading/draining back to local storage, and graceful fallthrough to local-only transfer when GCS is unconfigured or near quota.

---

## Core Requirements

1. **Per-second billing discipline + client-side stop verification:**
   - Every job runs inside a strict client-side lifecycle (`provision -> bootstrap -> run -> teardown -> verify`).
   - Teardown NEVER trusts the VM to terminate itself. On normal exit, error, timeout, or `colab-rs stop <job>`, the controller executes `colab --auth=oauth2 stop -s <job>`, then polls `colab --auth=oauth2 sessions` and `colab --auth=oauth2 usage` client-side until `<job>` is absent AND `Usage rate` reflects zero burn for that session (retrying `stop` with backoff and emitting a loud alert if an orphan survives).
   - Hard wall-clock timeout enforced both client-side and inside the VM, plus a dead-man's-switch watchdog (ideal host: `vert`, always-on) checking active Colab assignments against job heartbeats.

2. **Instant stop / start preserving data:**
   - Cooperative pause protocol matching `rsi.runtime`: `colab-rs stop <job>` sends `SIGTERM` (via `colab ssh` or pause sentinel) -> worker finishes current step -> writes atomic checkpoint + `COMPLETE.json` (SHA-256 manifest) -> flushes pending upload -> exits `75` (paused).
   - `colab-rs start <job>` provisions a fresh VM, pulls the latest verified `COMPLETE.json` checkpoint (from GCS in ~3-5s if hot, or local fallthrough), and resumes at `step + 1`.

3. **Strict GCP account isolation:**
   - The local machine's default `gcloud` login / ADC belongs to a **different** account and MUST NEVER be used for the GCS bucket (neither by `terraform/prod/` nor by `colab-rs` at runtime).
   - `colab-rs` reads GCS credentials ONLY from an explicit config field (`gcs.credentials_file`) or `COLAB_RS_GCS_CREDENTIALS`, and explicitly refuses `application_default_credentials.json`.
   - When GCS credentials are missing, unreachable, or quota-gated, `colab-rs` logs a clear warning and **falls through gracefully to local direct transfer** (`colab upload` / `colab download` / `colab ssh` + `rsync`).

4. **GCS Always Free cap enforcement & checkpoint offload/drain heuristic:**
   - **GCS Always Free caps** (US single-region ONLY: `us-central1`, `us-east1`, or `us-west1`; verified in `terraform/prod/`):
     - **Storage:** `5 GB-months/month` = **`3,650 GB-hours/month`** (time-integrated, NOT peak GB; versioning and soft-delete MUST be disabled so deleted objects stop accruing GB-hours immediately).
     - **Network Egress (North America -> internet/local):** **`100 GB/month`** (the tightest bottleneck for draining back to local; ingress/upload is free).
     - **Operations:** **`5,000 Class A ops/month`** (writes/lists) and **`50,000 Class B ops/month`** (reads).
   - **Three-tier checkpoint & quota heuristic:**
     - **Tier 1 — Hot resume checkpoints (`gs://<bucket>/hot/<job>/step-N/`):** Full model + optimizer state (`keep_last = 1` or `2`). Uploaded asynchronously by a background thread on the VM (zero GPU stall). When superseded by `step-(N+1)` (after `COMPLETE.json` verifies), `step-N` is **deleted directly in GCS without draining to local** (`0 GB` egress!). Holding a 9 GB full checkpoint for 40h/month consumes only `360 / 3,650 = 9.9%` of the monthly storage cap.
     - **Tier 2 — Permanent / milestone checkpoints (`gs://<bucket>/drain/<job>/step-N/`):** Weights-only (no optimizer shards; bf16 ~1.5 GB or fp32 ~2.9 GB for 0.8B) + `metrics.jsonl` + eval JSONLs. A local drain worker pulls from `drain/` -> verifies every SHA-256 in `COMPLETE.json` -> commits to local durable storage -> **immediately deletes from GCS** so GB-hours stop accruing. At 1.5-2.9 GB each, 100 GB egress supports **34-66 drained checkpoints/month**.
     - **Tier 3 — Local direct fallthrough (no GCS):** Automatically activated when (a) GCS is unconfigured (current Phase 1 test mode), (b) GCS is unreachable, OR (c) local monthly quota ledger hits soft/hard thresholds.
   - **Client-side monthly quota ledger (`~/.config/colab-rs/gcs-quota-YYYY-MM.json`):**
     - Tracks integrated `gb_hours`, `egress_gb`, `class_a_ops`, `class_b_ops` per UTC calendar month.
     - **Soft caps (80%):** `2,920 GB-hr` (4.0 GB-mo), `80 GB` egress, `4,000` Class A ops -> aggressively trigger drain + prune `hot/` to `keep_last = 1`, warn user.
     - **Hard caps (92-95%):** `3,450 GB-hr` (4.75 GB-mo), `92 GB` egress, `4,600` Class A ops -> refuse new GCS uploads/drains for the rest of the month and **gracefully fall through to local direct transfer**.
   - **Class A op minimization:** Bundle each checkpoint into 1-3 tar/safetensors blobs + 1 `COMPLETE.json` (<= 4 Class A ops/ckpt) and batch `metrics.jsonl` flushes every 5-10 min instead of per-step uploads.
   - **Infra safety net (`terraform/prod/`):** Single US region validated, `versioning = false`, `soft_delete_policy = 0s`, lifecycle rules auto-deleting `AbortIncompleteMultipartUpload` (1d), `hot/` (2d), `staging/` (3d), `drain/` (5d).

---

## Architecture & Module Plan

- `src/cli.rs` — Commands: `submit`, `start`, `stop`, `status`, `logs`, `drain`, `quota`, `verify-stopped`.
- `src/colab.rs` — Wrapper around `google-colab-cli` (`--auth=oauth2`, isolated `--config` per session): `new`, `exec`, `ssh`, `upload`, `download`, `stop`, `sessions`, `usage` parser + client-side zero-burn verifier.
- `src/storage/mod.rs` — `CheckpointStore` trait with two backends:
  - `src/storage/gcs.rs` — Dedicated-SA GCS client (explicit credentials path only; rejects default ADC; updates quota ledger; falls back cleanly on missing creds or hard-cap breach).
  - `src/storage/local.rs` — Local direct transport via `colab upload`/`download` or `colab ssh` + `rsync`.
- `src/quota.rs` — Monthly GB-hours + egress + Class A/B ops ledger, soft/hard gates, and `hot/` -> `drain/` -> local retention heuristic.
- `src/watchdog.rs` — Dead-man's-switch loop checking active Colab sessions vs heartbeats + wall-clock caps.
- `shim/worker_shim.py` — Thin in-VM wrapper: bootstrap deps/code, pull latest `COMPLETE.json`, run job with `SIGTERM`/pause handling, async background checkpoint uploader.
- `terraform/prod/` — Production GCS bucket + bucket-scoped worker SA (already scaffolded; NOT applied/tested yet).

---

## Phased Delivery

- **Phase 1 (Test now, local fallthrough only — no GCS apply):**
  - Implement `colab-rs` core CLI (`start`, `stop`, `status`, `verify-stopped`), `local.rs` transport, `quota.rs` ledger stub, `worker_shim.py`, and client-side `usage` stop-verification.
  - Verify end-to-end on Colab `--gpu G4` (or CPU smoke first) with graceful fallthrough when `COLAB_RS_GCS_CREDENTIALS` is unset.
- **Phase 2 (Enable GCS hot transfer & drain):**
  - Provision `terraform/prod/` using dedicated GCP project + admin SA key (never default `gcloud` login).
  - Enable `gcs.rs` backend, async hot-checkpoint upload, SHA-verified local drain + GCS delete, and quota soft/hard fallthrough tests.
- **Phase 3 (Always-on watchdog on `vert`):**
  - Run `colab-rs watchdog` on `vert` to protect against laptop sleep/disconnects.

---

## Acceptance Criteria

1. `colab-rs` runs cleanly with no GCS config/credentials and never reads `~/.config/gcloud/application_default_credentials.json`.
2. Every job exit (normal, crash, timeout, `stop`) runs client-side `colab stop` and verifies via `colab sessions` + `colab usage` that the assignment is gone and burn rate dropped.
3. Stopping a running job writes an atomic checkpoint with `COMPLETE.json` + SHA-256 and resuming continues from `step + 1` on a fresh VM.
4. Simulated quota ledger breach (storage >= 4.75 GB-mo, egress >= 92 GB, or Class A >= 4,600) cleanly switches to local fallthrough without failing the job.
5. `terraform/prod/` validates cleanly with `terraform validate` and enforces Always Free region, disabled versioning, 0s soft-delete, lifecycle TTLs, and explicit non-ADC `credentials_file`.

---
id: run-el4z
status: open
open: true
deps: []
links: []
created: 2026-12-01T04:45:11Z
type: feature
priority: 1
assignee: memgrafter
tags: [checkpoint, resume, colab]
---
# Support portable checkpoint bundles with trainer-declared state files

## Goal

Let a trainer publish a complete resume bundle when its state spans several directories in the VM workspace. Reuse the existing Colab CLI lifecycle and SSH or GCS checkpoint transport.

RSI is the first integration case. A native ByteLisp checkpoint contains weights, optimizer, scheduler, RNG, and learner position. Its disk-backed lookback index refers to files in a sibling snapshots directory. Its marker also records the exact metrics.jsonl byte offset to restore. Moving only the native checkpoint leaves a fresh VM without the referenced lookbacks or its metrics history.

## Design

- Add an opt-in, versioned bundle manifest. For each completed step, the trainer declares staged files and workspace-relative restore paths, including any intentionally bounded file prefix. Keep trainer-specific decisions about which snapshots belong to a step and where metrics end in the trainer adapter.
- Publish only after the trainer atomically commits the manifest and the referenced contents are stable. Verify size and SHA-256 before acknowledging a durable bundle. Reject escaping paths, links, duplicate destinations, and incomplete inputs.
- Restore and verify the entire bundle in a clean workspace before starting the workload. Stage restore writes and fail explicitly on missing or conflicting files. Retrying the same verified bundle must be safe.
- Preserve the current single-directory checkpoint protocol and support the bundle format over both existing storage paths. Document how to export a durable bundle and restore it on another host. Consider incremental reuse of unchanged lookbacks after measuring transfer overhead in the pilots.

## Acceptance checks

- An RSI ByteLisp run pauses with exit 75, yields a verified bundle, and resumes in a fresh workspace at the expected next round. Model and optimizer state, required lookbacks, and the metrics prefix agree with the uninterrupted reference within the existing numerical tolerance.
- A corrupt attachment or interrupted transfer leaves the previous verified checkpoint usable. The workload cannot start from a partial restore.
- Exercise an independent fixture with multiple attachments and a legacy single-directory checkpoint through the normal runcolab entry points.

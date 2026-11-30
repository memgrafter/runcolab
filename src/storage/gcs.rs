use super::{
    COMPLETE, CheckpointStore, CompleteManifest, SignedFile, Tier, TransferPlan, VmTransport,
    local::LocalStore,
};
use crate::{
    config::{GcsConfig, open_lock, validate_name},
    quota::{Gate, Ledger, Month},
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{Duration as UtcDuration, Utc};
use reqwest::{
    Method, StatusCode,
    blocking::{Client, Response},
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

const OAUTH_TOKEN: &str = "https://oauth2.googleapis.com/token";
const STORAGE: &str = "https://storage.googleapis.com";
const SIGNED_SECONDS: u64 = 900;

pub struct GcsStore {
    bucket: String,
    api: Box<dyn ObjectApi>,
    ledger: Ledger,
    root: PathBuf,
    keep_last: usize,
    hot_days: i64,
    drain_days: i64,
    announced_soft: Mutex<Option<String>>,
    verified_bucket: Mutex<bool>,
}

#[derive(Deserialize)]
struct ObjectMetadata {
    #[serde(rename = "md5Hash", default)]
    md5: Option<String>,
    generation: String,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
}
trait ObjectApi {
    fn deadline(&self, _deadline: Instant) {}
    fn check_bucket(&self) -> Result<()>;
    fn check_retention(&self, _tier: Tier, _days: i64) -> Result<()> {
        Ok(())
    }
    fn populated(&self) -> Result<bool>;
    fn metadata(&self, object: &str) -> Result<Option<ObjectMetadata>>;
    fn signed(
        &self,
        method: &str,
        object: &str,
        size: u64,
        digest: Option<(&str, &str)>,
        generation: Option<&str>,
    ) -> Result<String>;
    fn get(&self, object: &str, generation: &str, limit: u64, path: &Path) -> Result<()>;
    fn delete(&self, object: &str, generation: &str) -> Result<()>;
    fn arm_lifecycle(&self, object: &str, generation: &str) -> Result<()>;
}

impl GcsStore {
    pub fn open(config: &GcsConfig, root: &Path) -> Result<Self> {
        // Validate even if the bucket field is absent, so an explicit ADC path is reported.
        let path = explicit_key_path(
            config
                .credentials_file
                .as_deref()
                .context("no explicit GCS credentials configured")?,
        )?;
        let bucket = config
            .bucket
            .as_deref()
            .context("no GCS bucket configured")?;
        ensure!(
            (3..=222).contains(&bucket.len())
                && bucket.as_bytes()[0].is_ascii_alphanumeric()
                && bucket.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(b, b'-' | b'_' | b'.')),
            "invalid GCS bucket name"
        );
        let account = Account::load(&path, config)?;
        let api = HttpGcs::new(bucket, account)?;
        let mut store = Self::with_api(bucket, root, config.keep_last, Box::new(api));
        store.hot_days = config.hot_ttl_days;
        store.drain_days = config.drain_ttl_days;
        Ok(store)
    }

    fn with_api(bucket: &str, root: &Path, keep_last: usize, api: Box<dyn ObjectApi>) -> Self {
        Self {
            bucket: bucket.into(),
            api,
            ledger: Ledger::new(root),
            root: root.into(),
            keep_last,
            hot_days: 2,
            drain_days: 5,
            announced_soft: Mutex::new(None),
            verified_bucket: Mutex::new(false),
        }
    }

    fn deadline(&self, deadline: Instant) {
        self.api.deadline(deadline);
        self.ledger.deadline(deadline);
    }

    fn key(&self, object: &str) -> String {
        format!("{}/{object}", self.bucket)
    }

    fn lock(&self, job: &str) -> Result<File> {
        validate_name(job)?;
        let file = open_lock(&self.root.join("gcs-locks").join(format!("{job}.lock")))?;
        fs2::FileExt::try_lock_exclusive(&file)
            .context("another GCS transfer is in progress for this job")?;
        Ok(file)
    }

    fn gate(&self) -> Result<Gate> {
        let state = self.ledger.snapshot()?;
        let gate = state.committed_and_pending().gate();
        if gate == Gate::Soft {
            let mut announced = self.announced_soft.lock().unwrap();
            if announced.as_deref() != Some(&state.month) {
                eprintln!(
                    "warning: GCS soft quota reached for {} ({:.1} GB-hours, {:.2} GB egress, {} Class A ops). Draining milestones and retaining one hot checkpoint.",
                    state.month,
                    state.usage.gb_hours,
                    state.usage.egress_gb,
                    state.usage.class_a_ops
                );
                *announced = Some(state.month);
            }
        }
        Ok(gate)
    }

    pub fn check_available(&self) -> Result<()> {
        ensure!(self.gate()? != Gate::Hard, "GCS hard quota reached");
        let mut verified = self.verified_bucket.lock().unwrap();
        if !*verified {
            self.ledger.metered(0, 0, 1, || self.api.check_bucket())?;
            let inventory = self.ledger.snapshot()?;
            if !inventory.initialized_buckets.contains(&self.bucket) {
                if !inventory
                    .objects
                    .keys()
                    .any(|k| k.starts_with(&format!("{}/", self.bucket)))
                {
                    ensure!(
                        !self.ledger.metered(0, 1, 0, || self.api.populated())?,
                        "populated bucket with missing quota inventory; restore the ledger before cloud transfers"
                    );
                }
                self.ledger.update(|m| {
                    m.initialized_buckets.insert(self.bucket.clone());
                    Ok(())
                })?;
            }
            *verified = true;
        }
        Ok(())
    }

    fn steps(&self, month: &Month, job: &str, tier: Tier) -> BTreeSet<u64> {
        let prefix = self.key(&format!("{}/{job}/step-", tier.prefix()));
        month
            .objects
            .iter()
            .filter_map(|(key, entry)| {
                if !entry.uploaded {
                    return None;
                }
                let (step, name) = key.strip_prefix(&prefix)?.split_once('/')?;
                if name == COMPLETE {
                    step.parse().ok()
                } else {
                    None
                }
            })
            .collect()
    }

    fn objects(&self, month: &Month, job: &str, tier: Tier, step: u64) -> Vec<(String, u64)> {
        let prefix = format!("{}/", tier.step_path(job, step));
        let key_prefix = self.key(&prefix);
        // The completion marker goes last for transfers.
        let mut items = month
            .objects
            .iter()
            .filter_map(|(key, object)| {
                let name = key.strip_prefix(&key_prefix)?;
                Some((name.to_owned(), object.bytes))
            })
            .collect::<Vec<_>>();
        items.sort_by_key(|(name, _)| name == COMPLETE);
        items
    }

    fn metadata(&self, object: &str) -> Result<Option<ObjectMetadata>> {
        self.ledger.metered(0, 0, 1, || self.api.metadata(object))
    }

    fn identity(&self, month: &Month, logical: &str) -> Result<(String, String)> {
        let object = month
            .objects
            .get(&self.key(logical))
            .context("missing object inventory")?;
        let path = object.physical.as_deref().unwrap_or(logical);
        let meta = self
            .metadata(path)?
            .context("checkpoint generation no longer exists")?;
        self.validate_identity(object, &meta)?;
        Ok((path.to_owned(), meta.generation))
    }

    fn validate_identity(
        &self,
        object: &crate::quota::TrackedObject,
        meta: &ObjectMetadata,
    ) -> Result<()> {
        ensure!(
            object
                .generation
                .as_ref()
                .is_none_or(|g| g == &meta.generation),
            "checkpoint generation changed"
        );
        if object.physical.is_some() {
            ensure!(
                object.md5 == meta.md5
                    && object
                        .sha256
                        .as_ref()
                        .is_some_and(|sha| meta.metadata.get("runcolab-sha256") == Some(sha)),
                "checkpoint checksum identity changed"
            );
        }
        Ok(())
    }

    fn delete(&self, logical: &str) -> Result<()> {
        let month = self.ledger.snapshot()?;
        let key = self.key(logical);
        let obj = month
            .objects
            .get(&key)
            .context("missing deletion inventory")?;
        ensure!(
            !logical.starts_with("drain/") || obj.local_committed,
            "drain deletion requires durable commit"
        );
        let path = obj
            .physical
            .as_deref()
            .context("legacy checkpoint lacks proof of creation; retaining object")?;
        let generation = obj
            .generation
            .as_deref()
            .context("unconfirmed generation; retaining object")?;
        if let Err(error) = self.api.delete(path, generation) {
            // Only committed milestones may receive the custom timestamp consumed by Terraform.
            if obj.local_committed && !obj.lifecycle_armed {
                match self
                    .ledger
                    .metered(0, 1, 0, || self.api.arm_lifecycle(path, generation))
                {
                    Ok(()) => self.ledger.update(|m| {
                        if let Some(o) = m.objects.get_mut(&key) {
                            o.lifecycle_armed = true;
                        }
                        Ok(())
                    })?,
                    Err(e) => eprintln!("warning: deferred cleanup of committed {logical}: {e:#}"),
                }
            }
            return Err(error);
        }
        self.ledger.remove(&key)
    }

    fn reconcile(&self, job: &str, tier: Tier, step: u64) -> Result<()> {
        let month = self.ledger.snapshot()?;
        let prefix = tier.step_path(job, step);
        let items = self.objects(&month, job, tier, step);
        ensure!(
            items.iter().any(|(name, _)| name == COMPLETE),
            "incomplete manifest inventory"
        );
        let mut generations = BTreeMap::new();
        let mut missing = Vec::new();
        for (name, _) in &items {
            let logical = format!("{prefix}/{name}");
            let key = self.key(&logical);
            let obj = &month.objects[&key];
            let path = obj
                .physical
                .as_deref()
                .context("legacy reservation has no ownership identity")?;
            match self.metadata(path)? {
                Some(meta) => {
                    ensure!(
                        obj.md5.is_some()
                            && obj.md5 == meta.md5
                            && obj
                                .generation
                                .as_ref()
                                .is_none_or(|g| g == &meta.generation)
                            && obj
                                .sha256
                                .as_ref()
                                .is_some_and(|v| Some(v) == meta.metadata.get("runcolab-sha256")),
                        super::ConflictingCheckpoint
                    );
                    generations.insert(key, meta.generation);
                }
                None => missing.push(key),
            }
        }
        let expired = items.iter().all(|(n, _)| {
            month.objects[&self.key(&format!("{prefix}/{n}"))].cleanup_after <= Utc::now()
        });
        let complete = missing.is_empty();
        self.ledger.update(|m| {
            for (key, generation) in &generations {
                let o = m
                    .objects
                    .get_mut(key)
                    .context("missing upload reservation")?;
                o.generation = Some(generation.clone());
                if complete && !o.uploaded {
                    m.usage.gb_hours += std::mem::take(&mut o.pending_gb_hours);
                    o.uploaded = true;
                    o.cleanup_after = Utc::now()
                        + UtcDuration::days(if tier == Tier::Hot {
                            self.hot_days
                        } else {
                            self.drain_days
                        });
                }
            }
            if expired && !complete && tier == Tier::Hot {
                for key in missing {
                    m.objects.remove(&key);
                }
            }
            Ok(())
        })?;
        if !complete && expired && tier == Tier::Hot {
            for key in generations.keys() {
                self.delete(key.strip_prefix(&format!("{}/", self.bucket)).unwrap())?;
            }
        }
        ensure!(complete, "checkpoint publication remains incomplete");
        Ok(())
    }

    fn mark_for_deletion(&self, prefix: &str, objects: &[(String, u64)]) -> Result<()> {
        self.ledger.update(|month| {
            let now = Utc::now();
            for (name, _) in objects {
                if let Some(object) = month
                    .objects
                    .get_mut(&self.key(&format!("{prefix}/{name}")))
                {
                    object.cleanup_after = now;
                    object.local_committed = prefix.starts_with("drain/");
                }
            }
            Ok(())
        })
    }

    fn prune(&self, job: &str, keep: usize) -> Result<()> {
        let month = self.ledger.snapshot()?;
        for step in self
            .steps(&month, job, Tier::Hot)
            .into_iter()
            .rev()
            .skip(keep)
        {
            let prefix = Tier::Hot.step_path(job, step);
            let objects = self.objects(&month, job, Tier::Hot, step);
            self.mark_for_deletion(&prefix, &objects)?;
            for (name, _) in objects.into_iter().rev() {
                // Deletion is free. Never GET a superseded hot checkpoint.
                self.delete(&format!("{prefix}/{name}"))?;
            }
        }
        Ok(())
    }

    pub fn maintain(&self, job: &str, local: &LocalStore) -> Result<()> {
        let _lock = self.lock(job)?;
        self.deadline(Instant::now() + Duration::from_secs(300));
        let gate = self.gate()?;
        let month = self.ledger.snapshot()?;
        let mut pending = BTreeSet::new();
        for tier in [Tier::Hot, Tier::Drain] {
            let prefix = self.key(&format!("{}/{job}/step-", tier.prefix()));
            for (key, obj) in &month.objects {
                let Some((step, _)) = key.strip_prefix(&prefix).and_then(|s| s.split_once('/'))
                else {
                    continue;
                };
                if tier == Tier::Drain
                    && !obj.local_committed
                    && obj.cleanup_after <= Utc::now() + UtcDuration::hours(24)
                {
                    eprintln!(
                        "ALERT: undrained milestone {key} is approaching or past its retention deadline"
                    );
                }
                if !obj.uploaded {
                    if let Ok(step) = step.parse::<u64>() {
                        pending.insert((tier, step));
                    }
                } else if obj.cleanup_after <= Utc::now() && tier == Tier::Hot {
                    self.delete(key.strip_prefix(&format!("{}/", self.bucket)).unwrap())?;
                }
            }
        }
        for (tier, step) in pending {
            if let Err(e) = self.reconcile(job, tier, step) {
                eprintln!("warning: pending {job} {tier:?} step {step}: {e:#}");
            }
        }
        if gate != Gate::Open {
            self.prune(job, 1)?;
        }
        self.drain_locked(job, local)?;
        Ok(())
    }

    pub fn drain(&self, job: &str, local: &LocalStore) -> Result<usize> {
        let _lock = self.lock(job)?;
        self.deadline(Instant::now() + Duration::from_secs(300));
        self.drain_locked(job, local)
    }

    fn drain_locked(&self, job: &str, local: &LocalStore) -> Result<usize> {
        let inventory = self.ledger.snapshot()?;
        let base = self.key(&format!("drain/{job}/step-"));
        let steps: BTreeSet<u64> = inventory
            .objects
            .keys()
            .filter_map(|key| key.strip_prefix(&base)?.split_once('/')?.0.parse().ok())
            .collect();
        let mut count = 0;
        let mut failed = Vec::new();
        for step in steps {
            match self.drain_step(job, step, local) {
                Ok(()) => count += 1,
                Err(e) => failed.push(format!("step {step}: {e:#}")),
            }
        }
        ensure!(
            failed.is_empty(),
            "{count} drained, {} failed: {}",
            failed.len(),
            failed.join("; ")
        );
        Ok(count)
    }
    fn drain_step(&self, job: &str, step: u64, local: &LocalStore) -> Result<()> {
        let prefix = Tier::Drain.step_path(job, step);
        let marker = format!("{prefix}/{COMPLETE}");
        let mut month = self.ledger.snapshot()?;
        let objects = self.objects(&month, job, Tier::Drain, step);
        let entry = month.objects.get(&self.key(&marker));
        let target = local.at(job, Tier::Drain, step)?;
        let existing = CompleteManifest::load(&target)
            .ok()
            .filter(|m| m.step == step && m.verify(&target).is_ok());
        let local_matches = existing.as_ref().is_some_and(|m| match entry {
            Some(o) => o.sha256.as_ref() == Some(&manifest_sha(m)),
            None => objects.iter().all(|(name, _)| {
                let o = &month.objects[&self.key(&format!("{prefix}/{name}"))];
                o.local_committed
                    && m.files
                        .get(name)
                        .is_some_and(|digest| Some(&digest.sha256) == o.sha256.as_ref())
            }),
        });
        let pending = objects
            .iter()
            .any(|(name, _)| !month.objects[&self.key(&format!("{prefix}/{name}"))].uploaded);
        if pending {
            let reservation = entry.context("missing reserved completion marker")?;
            if local_matches && reservation.cleanup_after <= Utc::now() {
                return self.cleanup_partial_drain(&month, &prefix, &objects);
            }
            self.reconcile(job, Tier::Drain, step)?;
            month = self.ledger.snapshot()?;
        }
        if !local_matches {
            self.check_available()?;
            let stage = local.stage(job, Tier::Drain)?;
            let object = month
                .objects
                .get(&self.key(&marker))
                .context("missing drain marker")?;
            self.download(&month, &marker, object.bytes, &stage.path().join(COMPLETE))?;
            let manifest = CompleteManifest::load(stage.path())?;
            ensure!(
                manifest.step == step
                    && object
                        .sha256
                        .as_ref()
                        .is_none_or(|sha| sha == &manifest_sha(&manifest)),
                "downloaded manifest differs from committed identity"
            );
            verify_inventory(&manifest, &objects)?;
            if existing.as_ref() != Some(&manifest) {
                for (name, digest) in &manifest.files {
                    self.download(
                        &month,
                        &format!("{prefix}/{name}"),
                        digest.size,
                        &stage.path().join(name),
                    )?;
                }
                local.commit(job, Tier::Drain, stage, &manifest)?;
            }
        }
        self.mark_for_deletion(&prefix, &objects)?;
        for (name, _) in objects {
            self.delete(&format!("{prefix}/{name}"))?;
        }
        Ok(())
    }

    fn download(&self, month: &Month, logical: &str, size: u64, target: &Path) -> Result<()> {
        let (path, generation) = self.identity(month, logical)?;
        self.ledger.metered(size, 0, 1, || {
            self.api.get(&path, &generation, size, target)
        })
    }

    // The matching full local checkpoint has been verified and all create-only URLs expired.
    fn cleanup_partial_drain(
        &self,
        month: &Month,
        prefix: &str,
        objects: &[(String, u64)],
    ) -> Result<()> {
        for (name, _) in objects {
            let logical = format!("{prefix}/{name}");
            let key = self.key(&logical);
            let object = &month.objects[&key];
            let path = object
                .physical
                .as_deref()
                .context("unknown legacy upload identity")?;
            let Some(meta) = self.metadata(path)? else {
                self.ledger.remove(&key)?;
                continue;
            };
            self.validate_identity(object, &meta)?;
            self.ledger.update(|m| {
                let o = m
                    .objects
                    .get_mut(&key)
                    .context("missing upload reservation")?;
                o.generation = Some(meta.generation);
                o.local_committed = true;
                Ok(())
            })?;
            self.delete(&logical)?;
        }
        Ok(())
    }
}

fn manifest_bytes(m: &CompleteManifest) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(&serde_json::to_value(m).expect("manifest serializable"))
        .expect("manifest serializable");
    bytes.push(b'\n');
    bytes
}
fn manifest_sha(m: &CompleteManifest) -> String {
    hex::encode(Sha256::digest(manifest_bytes(m)))
}

fn verify_inventory(manifest: &CompleteManifest, objects: &[(String, u64)]) -> Result<()> {
    ensure!(
        objects.len() == manifest.files.len() + 1
            && manifest.files.iter().all(|(name, digest)| objects
                .iter()
                .any(|(object, size)| object == name && *size == digest.size)),
        "GCS inventory differs from COMPLETE.json"
    );
    Ok(())
}

impl CheckpointStore for GcsStore {
    fn matches_hot(&self, job: &str, manifest: &CompleteManifest) -> Result<bool> {
        let key = self.key(&format!(
            "{}/{COMPLETE}",
            Tier::Hot.step_path(job, manifest.step)
        ));
        Ok(self
            .ledger
            .snapshot()?
            .objects
            .get(&key)
            .is_some_and(|o| o.uploaded && o.sha256.as_ref() == Some(&manifest_sha(manifest))))
    }

    fn needs_local_copy(&self) -> bool {
        self.deadline(Instant::now() + Duration::from_secs(1));
        !matches!(self.gate(), Ok(Gate::Open))
    }
    fn drain_after_publish(&self, job: &str, local: &LocalStore, deadline: Instant) -> Result<()> {
        let _lock = self.lock(job)?;
        self.deadline(deadline);
        self.drain_locked(job, local).map(|_| ())
    }
    fn latest_hot(&self, job: &str) -> Result<Option<u64>> {
        Ok(self.hot_steps(job)?.first().copied())
    }

    fn hot_steps(&self, job: &str) -> Result<Vec<u64>> {
        self.deadline(Instant::now() + Duration::from_millis(100));
        validate_name(job)?;
        Ok(self
            .steps(&self.ledger.snapshot()?, job, Tier::Hot)
            .into_iter()
            .rev()
            .collect())
    }

    fn restore(&self, job: &str, step: u64, vm: &dyn VmTransport, timeout: Duration) -> Result<()> {
        let _lock = self.lock(job)?;
        let deadline = Instant::now() + timeout;
        self.deadline(deadline);
        self.check_available()?;
        let month = self.ledger.snapshot()?;
        ensure!(
            self.steps(&month, job, Tier::Hot).contains(&step),
            "GCS hot checkpoint no longer tracked"
        );
        let objects = self.objects(&month, job, Tier::Hot, step);
        let total = objects
            .iter()
            .try_fold(0_u64, |sum, (_, size)| sum.checked_add(*size))
            .context("oversized GCS checkpoint")?;
        let prefix = Tier::Hot.step_path(job, step);
        let files = objects
            .into_iter()
            .map(|(name, size)| {
                let (path, generation) = self.identity(&month, &format!("{prefix}/{name}"))?;
                let url = self
                    .api
                    .signed("GET", &path, size, None, Some(&generation))?;
                Ok(SignedFile { name, url, size })
            })
            .collect::<Result<Vec<_>>>()?;
        self.ledger.metered(total, 0, files.len() as u64, || {
            vm.cloud_transfer(
                &TransferPlan {
                    method: "GET",
                    tier: Tier::Hot,
                    step,
                    files,
                },
                deadline
                    .checked_duration_since(Instant::now())
                    .context("restore deadline expired")?
                    .min(Duration::from_secs(SIGNED_SECONDS)),
            )
        })
    }

    fn publish(
        &self,
        job: &str,
        tier: Tier,
        manifest: &CompleteManifest,
        vm: &dyn VmTransport,
        timeout: Duration,
    ) -> Result<()> {
        let _lock = self.lock(job)?;
        let deadline = Instant::now() + timeout;
        manifest.validate()?;
        let prefix = tier.step_path(job, manifest.step);
        self.deadline(deadline);
        let marker = self.key(&format!("{prefix}/{COMPLETE}"));
        let inventory = self.ledger.snapshot()?;
        if let Some(record) = inventory.objects.get(&marker) {
            ensure!(
                record.sha256.as_deref() == Some(manifest_sha(manifest).as_str()),
                super::ConflictingCheckpoint
            );
            self.reconcile(job, tier, manifest.step)?;
            return Ok(());
        }
        self.check_available()?;
        self.api.check_retention(
            tier,
            if tier == Tier::Hot {
                self.hot_days
            } else {
                self.drain_days
            },
        )?;
        let nonce = crate::quota::unique_id()?;
        let marker_bytes = manifest_bytes(manifest);
        let blobs = manifest
            .files
            .iter()
            .map(|(n, d)| (n.clone(), d.size, d.sha256.clone(), d.md5.clone()))
            .chain([(
                COMPLETE.into(),
                marker_bytes.len() as u64,
                manifest_sha(manifest),
                Some(
                    base64::engine::general_purpose::STANDARD
                        .encode(md5::Md5::digest(&marker_bytes)),
                ),
            )]);
        let mut tracked = BTreeMap::new();
        let mut identities = Vec::new();
        let mut files = Vec::new();
        for (name, size, hash, checksum) in blobs {
            let md5 = checksum.context("missing MD5 transport checksum; using local transfer")?;
            let path = format!("{prefix}/{nonce}/{name}");
            let url = self
                .api
                .signed("PUT", &path, size, Some((&hash, &md5)), None)?;
            let key = self.key(&format!("{prefix}/{name}"));
            tracked.insert(key.clone(), size);
            identities.push((key, path, hash, md5));
            files.push(SignedFile { name, url, size });
        }
        let total = tracked
            .values()
            .try_fold(0_u64, |sum, n| sum.checked_add(*n))
            .context("oversized checkpoint")?;
        let expires = Utc::now() + UtcDuration::seconds(SIGNED_SECONDS as i64 + 60);
        self.ledger.update(|m| {
            let days = if tier == Tier::Hot {
                self.hot_days
            } else {
                self.drain_days
            };
            m.admit_residency(total, Utc::now() + UtcDuration::days(days))?;
            m.can_reserve(
                if tier == Tier::Drain { total } else { 0 },
                files.len() as u64,
                (files.len() * 4) as u64,
            )?;
            m.register_upload(&tracked, expires)?;
            for (key, path, hash, md5) in identities {
                let o = m.objects.get_mut(&key).unwrap();
                o.physical = Some(path);
                o.sha256 = Some(hash);
                o.md5 = Some(md5);
            }
            Ok(())
        })?;
        let wait = deadline
            .checked_duration_since(Instant::now())
            .context("upload deadline expired")?;
        self.ledger.metered(0, files.len() as u64, 0, || {
            vm.cloud_transfer(
                &TransferPlan {
                    method: "PUT",
                    tier,
                    step: manifest.step,
                    files,
                },
                wait.min(Duration::from_secs(SIGNED_SECONDS)),
            )
        })?;
        self.reconcile(job, tier, manifest.step)?;
        if tier == Tier::Hot {
            let keep = if self.gate()? == Gate::Open {
                self.keep_last
            } else {
                1
            };
            if let Err(error) = self.prune(job, keep) {
                eprintln!("warning: GCS hot checkpoint prune failed: {error:#}");
            }
        }
        Ok(())
    }
}

fn explicit_key_path(path: &Path) -> Result<PathBuf> {
    let reject_adc = |path: &Path| {
        ensure!(
            path.file_name().is_some_and(|name| !name
                .to_string_lossy()
                .eq_ignore_ascii_case("application_default_credentials.json")),
            "refusing application_default_credentials.json; configure a dedicated service-account key"
        );
        Ok(())
    };
    reject_adc(path)?;
    let resolved = fs::canonicalize(path).context("explicit GCS key file is unavailable")?;
    reject_adc(&resolved)?;
    ensure!(
        resolved.metadata()?.is_file(),
        "GCS credentials must be a regular key file"
    );
    Ok(resolved)
}

#[derive(Deserialize)]
struct KeyJson {
    #[serde(rename = "type")]
    kind: String,
    client_email: String,
    private_key: String,
    project_id: Option<String>,
}

struct Account {
    email: String,
    key: RsaKeyPair,
}

impl Account {
    fn load(path: &Path, config: &GcsConfig) -> Result<Self> {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let file = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let stat = file.metadata()?;
        ensure!(
            stat.is_file() && stat.nlink() == 1 && stat.len() < 1024 * 1024,
            "expected a single regular credentials file"
        );
        let sdk_dir = std::env::var_os("CLOUDSDK_CONFIG").map(PathBuf::from);
        let default_dir = std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config/gcloud"));
        for dir in [sdk_dir, default_dir].into_iter().flatten() {
            if let Ok(adc) = fs::metadata(dir.join("application_default_credentials.json")) {
                ensure!(
                    (adc.dev(), adc.ino()) != (stat.dev(), stat.ino()),
                    "refusing default ADC file identity"
                );
            }
        }
        let key: KeyJson =
            serde_json::from_reader(file).context("invalid explicit GCS service-account JSON")?;
        ensure!(
            key.kind == "service_account",
            "explicit GCS credentials must be a service-account key"
        );
        ensure!(
            key.client_email.ends_with(".gserviceaccount.com") && key.client_email.contains('@'),
            "invalid service-account email"
        );
        ensure!(
            config
                .expected_project_id
                .as_ref()
                .is_none_or(|p| Some(p) == key.project_id.as_ref()),
            "unexpected GCS project"
        );
        ensure!(
            config
                .expected_service_account
                .as_ref()
                .is_none_or(|p| p == &key.client_email),
            "unexpected GCS service account"
        );
        let pem = pem::parse(key.private_key).context("invalid service-account PEM key")?;
        ensure!(
            pem.tag() == "PRIVATE KEY",
            "expected PKCS#8 service-account RSA key"
        );
        let rsa = RsaKeyPair::from_pkcs8(pem.contents())
            .map_err(|_| anyhow::anyhow!("invalid service-account RSA key"))?;
        Ok(Self {
            email: key.client_email,
            key: rsa,
        })
    }

    fn sign(&self, data: &[u8]) -> Result<Vec<u8>> {
        let mut signature = vec![0; self.key.public().modulus_len()];
        self.key
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                data,
                &mut signature,
            )
            .map_err(|_| anyhow::anyhow!("RSA signing failed"))?;
        Ok(signature)
    }

    fn assertion(&self) -> Result<String> {
        #[derive(Serialize)]
        struct Claims<'a> {
            iss: &'a str,
            scope: &'a str,
            aud: &'a str,
            iat: i64,
            exp: i64,
        }
        let now = Utc::now().timestamp();
        let claims = Claims {
            iss: &self.email,
            scope: "https://www.googleapis.com/auth/devstorage.read_write",
            aud: OAUTH_TOKEN,
            iat: now,
            exp: now + 3600,
        };
        let message = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims)?)
        );
        Ok(format!(
            "{message}.{}",
            URL_SAFE_NO_PAD.encode(self.sign(message.as_bytes())?)
        ))
    }
}

struct HttpGcs {
    bucket: String,
    account: Account,
    client: Client,
    lifecycle: std::cell::RefCell<serde_json::Value>,
    deadline: std::cell::Cell<Option<Instant>>,
    token: Mutex<Option<(String, Instant)>>,
}

impl HttpGcs {
    fn new(bucket: &str, account: Account) -> Result<Self> {
        Ok(Self {
            bucket: bucket.into(),
            account,
            lifecycle: std::cell::RefCell::default(),
            client: Client::builder()
                .https_only(true)
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .build()?,
            token: Mutex::new(None),
            deadline: std::cell::Cell::new(None),
        })
    }

    fn budget(&self, limit: Duration) -> Result<Duration> {
        self.deadline
            .get()
            .map_or(Ok(limit), |d| super::remaining(d).map(|t| t.min(limit)))
    }

    fn token(&self) -> Result<String> {
        #[derive(Deserialize)]
        struct Token {
            access_token: String,
            expires_in: u64,
        }
        let mut cache = self.token.lock().unwrap();
        if let Some((token, expires)) = cache.as_ref()
            && *expires > Instant::now() + Duration::from_secs(60)
        {
            return Ok(token.clone());
        }
        let assertion = self.account.assertion()?;
        let result = self
            .client
            .post(OAUTH_TOKEN)
            .timeout(self.budget(Duration::from_secs(15))?)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .context("OAuth service-account token exchange")?;
        let token: Token = successful(result, "OAuth token exchange")?
            .json()
            .context("invalid OAuth token response")?;
        ensure!(
            !token.access_token.is_empty(),
            "OAuth response has no access token"
        );
        *cache = Some((
            token.access_token.clone(),
            Instant::now() + Duration::from_secs(token.expires_in.min(3600)),
        ));
        Ok(token.access_token)
    }

    fn request(&self, method: Method, suffix: &str, timeout: Duration) -> Result<Response> {
        let token = self.token()?;
        self.client
            .request(
                method,
                format!("{STORAGE}/storage/v1/b/{}{suffix}", self.bucket),
            )
            .timeout(self.budget(timeout)?)
            .bearer_auth(token)
            .send()
            .context("GCS JSON API")
    }
}

impl ObjectApi for HttpGcs {
    fn deadline(&self, deadline: Instant) {
        self.deadline.set(Some(deadline));
    }
    fn populated(&self) -> Result<bool> {
        let r = self.request(
            Method::GET,
            "/o?maxResults=1&fields=items(name)",
            Duration::from_secs(10),
        )?;
        let v: serde_json::Value = successful(r, "GCS inventory probe")?.json()?;
        Ok(v["items"].as_array().is_some_and(|a| !a.is_empty()))
    }
    fn metadata(&self, object: &str) -> Result<Option<ObjectMetadata>> {
        let response = self.request(
            Method::GET,
            &format!("/o/{}?fields=generation,md5Hash,metadata", encode(object)),
            Duration::from_secs(10),
        )?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let meta: ObjectMetadata = successful(response, "object generation lookup")?.json()?;
        ensure!(
            meta.generation.parse::<u64>().is_ok_and(|v| v > 0),
            "invalid GCS object generation"
        );
        Ok(Some(meta))
    }
    fn check_bucket(&self) -> Result<()> {
        let response = self.request(Method::GET, "", Duration::from_secs(10))?;
        let value: serde_json::Value = successful(response, "GCS bucket metadata")?.json()?;
        check_bucket_metadata(&value)?;
        self.lifecycle.replace(value["lifecycle"]["rule"].clone());
        Ok(())
    }
    fn check_retention(&self, tier: Tier, days: i64) -> Result<()> {
        publication_policy(&self.lifecycle.borrow(), tier, days)
    }

    fn signed(
        &self,
        method: &str,
        object: &str,
        size: u64,
        digest: Option<(&str, &str)>,
        generation: Option<&str>,
    ) -> Result<String> {
        let (url, message) = signing_material(
            (&self.bucket, &self.account.email),
            Utc::now(),
            method,
            object,
            size,
            digest,
            generation,
        )?;
        let signature = hex::encode(self.account.sign(message.as_bytes())?);
        Ok(format!("{url}&X-Goog-Signature={signature}"))
    }

    fn get(&self, object: &str, generation: &str, limit: u64, path: &Path) -> Result<()> {
        let response = self.request(
            Method::GET,
            &format!(
                "/o/{}?alt=media&generation={}",
                encode(object),
                encode(generation)
            ),
            Duration::from_secs(300),
        )?;
        let response = successful(response, "GCS object download")?;
        if let Some(length) = response.content_length() {
            ensure!(length == limit, "unexpected GCS object size");
        }
        let mut file = File::create(path)?;
        let n = io::copy(&mut response.take(limit.saturating_add(1)), &mut file)?;
        ensure!(n == limit, "unexpected GCS object size");
        Ok(())
    }

    fn arm_lifecycle(&self, object: &str, generation: &str) -> Result<()> {
        let token = self.token()?;
        let response = self
            .client
            .patch(format!(
                "{STORAGE}/storage/v1/b/{}/o/{}?ifGenerationMatch={}",
                self.bucket,
                encode(object),
                encode(generation)
            ))
            .bearer_auth(token)
            .timeout(self.budget(Duration::from_secs(10))?)
            .json(&serde_json::json!({"customTime":Utc::now().to_rfc3339()}))
            .send()?;
        successful(response, "arm committed milestone lifecycle")?;
        Ok(())
    }

    fn delete(&self, object: &str, generation: &str) -> Result<()> {
        let response = self.request(
            Method::DELETE,
            &format!(
                "/o/{}?ifGenerationMatch={}",
                encode(object),
                encode(generation)
            ),
            Duration::from_secs(10),
        )?;
        if response.status() != StatusCode::NOT_FOUND {
            successful(response, "GCS object deletion")?;
        }
        Ok(())
    }
}

fn signing_material(
    (bucket, email): (&str, &str),
    now: chrono::DateTime<Utc>,
    method: &str,
    object: &str,
    size: u64,
    digest: Option<(&str, &str)>,
    generation: Option<&str>,
) -> Result<(String, String)> {
    let date = now.format("%Y%m%d");
    let stamp = now.format("%Y%m%dT%H%M%SZ").to_string();
    let scope = format!("{date}/auto/storage/goog4_request");
    let path = format!(
        "/{}/{}",
        bucket,
        object.split('/').map(encode).collect::<Vec<_>>().join("/")
    );
    let (headers, signed_headers) = if method == "PUT" {
        let (digest, md5) = digest.context("missing PUT digest")?;
        (
            format!(
                "content-length:{size}\ncontent-md5:{md5}\ncontent-type:application/octet-stream\nhost:storage.googleapis.com\nx-goog-if-generation-match:0\nx-goog-meta-runcolab-sha256:{digest}\n"
            ),
            "content-length;content-md5;content-type;host;x-goog-if-generation-match;x-goog-meta-runcolab-sha256",
        )
    } else {
        ("host:storage.googleapis.com\n".into(), "host")
    };
    let mut query = format!(
        "X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential={}&X-Goog-Date={stamp}&X-Goog-Expires={SIGNED_SECONDS}&X-Goog-SignedHeaders={}",
        encode(&format!("{}/{scope}", email)),
        encode(signed_headers)
    );
    if let Some(generation) = generation {
        query.push_str(&format!("&generation={}", encode(generation)));
    }
    let canonical =
        format!("{method}\n{path}\n{query}\n{headers}\n{signed_headers}\nUNSIGNED-PAYLOAD");
    let message = format!(
        "GOOG4-RSA-SHA256\n{stamp}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical))
    );
    Ok((format!("{STORAGE}{path}?{query}"), message))
}

fn publication_policy(rules: &serde_json::Value, tier: Tier, days: i64) -> Result<()> {
    let prefix = format!("{}/", tier.prefix());
    for rule in rules.as_array().into_iter().flatten() {
        if rule["action"]["type"] != "Delete" {
            continue;
        }
        let cond = &rule["condition"];
        if let Some(prefixes) = cond["matchesPrefix"].as_array()
            && !prefixes.is_empty()
            && !prefixes
                .iter()
                .filter_map(|v| v.as_str())
                .any(|s| s.starts_with(&prefix) || prefix.starts_with(s))
        {
            continue;
        }
        if tier == Tier::Drain {
            ensure!(
                cond["daysSinceCustomTime"]
                    .as_i64()
                    .is_some_and(|d| d >= days),
                "bucket lifecycle could delete an undrained milestone; using local transfer"
            );
        } else {
            ensure!(
                cond["age"].as_i64().is_some_and(|d| d >= days),
                "bucket hot retention is shorter than configured or unrecognized"
            );
        }
    }
    Ok(())
}

fn check_bucket_metadata(value: &serde_json::Value) -> Result<()> {
    let region = value["location"]
        .as_str()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let soft_delete = &value["softDeletePolicy"]["retentionDurationSeconds"];
    ensure!(
        matches!(region.as_str(), "us-central1" | "us-east1" | "us-west1")
            && value["locationType"]
                .as_str()
                .is_some_and(|v| v.eq_ignore_ascii_case("region"))
            && value["storageClass"] == "STANDARD"
            && value["versioning"]["enabled"].as_bool() != Some(true)
            && (soft_delete.is_null() || soft_delete == "0" || soft_delete == 0)
            && value["softDeletePolicy"]["hardDeletePause"].is_null(),
        "GCS bucket must use Standard storage in an Always Free US single region, with versioning and soft delete disabled"
    );
    Ok(())
}

fn successful(response: Response, operation: &str) -> Result<Response> {
    let status = response.status();
    if !status.is_success() {
        // Avoid printing bearer credentials or signed query parameters.
        bail!("{operation} returned HTTP {status}");
    }
    Ok(response)
}

fn encode(s: &str) -> String {
    let mut out = String::new();
    for char in s.bytes() {
        if char.is_ascii_alphanumeric() || matches!(char, b'-' | b'.' | b'_' | b'~') {
            out.push(char as char);
        } else {
            use std::fmt::Write;
            write!(&mut out, "%{char:02X}").unwrap();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        quota::Usage,
        storage::{Fallthrough, FileDigest, Location, vm_step},
    };
    use std::sync::Arc;

    const JOB: &str = "train";
    const BLOB: &str = "bundle.tar";
    const WAIT: Duration = Duration::from_secs(10);

    #[derive(Default)]
    struct Cloud {
        objects: Mutex<BTreeMap<String, Vec<u8>>>,
        events: Mutex<Vec<String>>,
        generations: Mutex<BTreeMap<String, String>>,
        expire_bucket_request: bool,
        request_deadline: Mutex<Option<Instant>>,
        unreachable: bool,
        durable: Option<PathBuf>,
    }

    impl ObjectApi for Arc<Cloud> {
        fn deadline(&self, when: Instant) {
            *self.request_deadline.lock().unwrap() = Some(when);
        }
        fn arm_lifecycle(&self, _object: &str, _generation: &str) -> Result<()> {
            Ok(())
        }
        fn populated(&self) -> Result<bool> {
            Ok(!self.objects.lock().unwrap().is_empty())
        }
        fn check_bucket(&self) -> Result<()> {
            self.events.lock().unwrap().push("bucket".into());
            if self.expire_bucket_request {
                let end = self.request_deadline.lock().unwrap().unwrap();
                std::thread::sleep(end.saturating_duration_since(Instant::now()));
                bail!("synthetic cloud timeout");
            }
            ensure!(!self.unreachable, "simulated unreachable GCS");
            Ok(())
        }

        fn metadata(&self, object: &str) -> Result<Option<ObjectMetadata>> {
            Ok(self
                .objects
                .lock()
                .unwrap()
                .get(object)
                .map(|data| ObjectMetadata {
                    generation: self
                        .generations
                        .lock()
                        .unwrap()
                        .get(object)
                        .cloned()
                        .unwrap_or_else(|| "1".into()),
                    md5: Some(
                        base64::engine::general_purpose::STANDARD.encode(md5::Md5::digest(data)),
                    ),
                    metadata: BTreeMap::from([(
                        "runcolab-sha256".into(),
                        hex::encode(Sha256::digest(data)),
                    )]),
                }))
        }
        fn signed(
            &self,
            method: &str,
            object: &str,
            _: u64,
            _digest: Option<(&str, &str)>,
            _generation: Option<&str>,
        ) -> Result<String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("signed {method} {object}"));
            Ok(object.into())
        }

        fn get(&self, object: &str, generation: &str, limit: u64, path: &Path) -> Result<()> {
            assert_eq!(generation, "1");
            self.events.lock().unwrap().push(format!("get {object}"));
            let objects = self.objects.lock().unwrap();
            let data = objects.get(object).context("no such test object")?;
            assert_eq!(data.len() as u64, limit);
            fs::write(path, data)?;
            Ok(())
        }

        fn delete(&self, object: &str, generation: &str) -> Result<()> {
            ensure!(
                self.generations
                    .lock()
                    .unwrap()
                    .get(object)
                    .map(String::as_str)
                    .unwrap_or("1")
                    == generation,
                "generation precondition failed"
            );
            if object.starts_with("drain/")
                && let Some(root) = &self.durable
            {
                let directory = root.join(object).ancestors().nth(2).unwrap().to_path_buf();
                CompleteManifest::load(&directory)?.verify(&directory)?;
            }
            self.events.lock().unwrap().push(format!("delete {object}"));
            self.objects.lock().unwrap().remove(object);
            Ok(())
        }
    }

    struct Vm {
        cloud: Arc<Cloud>,
        root: PathBuf,
        restored: Mutex<Option<u64>>,
    }

    impl Vm {
        fn new(root: &Path, cloud: Arc<Cloud>) -> Self {
            Self {
                cloud,
                root: root.join("vm"),
                restored: Mutex::new(None),
            }
        }

        fn checkpoint(&self, tier: Tier, step: u64) -> Result<CompleteManifest> {
            let dir = self.root.join(vm_step(tier, step));
            fs::create_dir_all(&dir)?;
            let data = format!("test checkpoint {step}");
            fs::write(dir.join(BLOB), &data)?;
            let manifest = CompleteManifest {
                step,
                files: BTreeMap::from([(
                    BLOB.into(),
                    FileDigest {
                        size: data.len() as u64,
                        md5: Some(
                            base64::engine::general_purpose::STANDARD
                                .encode(md5::Md5::digest(&data)),
                        ),
                        sha256: hex::encode(Sha256::digest(&data)),
                    },
                )]),
            };
            manifest.write_atomic(&dir)?;
            Ok(manifest)
        }
    }

    impl VmTransport for Vm {
        fn get(&self, src: &str, dst: &Path, _: Duration) -> Result<()> {
            fs::copy(self.root.join(src), dst)?;
            Ok(())
        }

        fn put(&self, src: &Path, dst: &str, _: Duration) -> Result<()> {
            let path = self.root.join(dst);
            fs::create_dir_all(path.parent().unwrap())?;
            fs::copy(src, path)?;
            Ok(())
        }

        fn cloud_transfer(&self, plan: &TransferPlan, wait: Duration) -> Result<()> {
            let mut objects = self.cloud.objects.lock().unwrap();
            assert_eq!(plan.files.last().unwrap().name, COMPLETE);
            if plan.method == "PUT" {
                let dir = self.root.join(vm_step(plan.tier, plan.step));
                CompleteManifest::load(&dir)?.verify(&dir)?;
                for entry in &plan.files {
                    let data = fs::read(dir.join(&entry.name))?;
                    assert_eq!(entry.size, data.len() as u64);
                    assert!(objects.insert(entry.url.clone(), data).is_none());
                }
            } else {
                for entry in &plan.files {
                    let path = self
                        .root
                        .join(format!("incoming/step-{}/{}", plan.step, entry.name));
                    fs::create_dir_all(path.parent().unwrap())?;
                    fs::write(
                        path,
                        objects.get(&entry.url).context("missing mock object")?,
                    )?;
                }
                self.restore(plan.step, wait)?;
            }
            Ok(())
        }

        fn restore(&self, step: u64, _: Duration) -> Result<()> {
            let path = self.root.join(format!("incoming/step-{step}"));
            let manifest = CompleteManifest::load(&path)?;
            manifest.verify(&path)?;
            assert_eq!(manifest.step, step);
            *self.restored.lock().unwrap() = Some(step);
            Ok(())
        }
    }

    #[test]
    fn missing_credentials_and_adc_paths_never_open_adc() -> Result<()> {
        let root = tempfile::tempdir()?;
        let key = root.path().join("application_default_credentials.json");
        let config = GcsConfig {
            bucket: Some("test-bucket".into()),
            ..GcsConfig::default()
        };
        assert!(
            GcsStore::open(&config, root.path())
                .err()
                .unwrap()
                .to_string()
                .contains("no explicit")
        );
        assert!(
            explicit_key_path(&key)
                .unwrap_err()
                .to_string()
                .contains("refusing application_default_credentials.json")
        );
        fs::write(&key, b"invalid content that must not be parsed")?;
        let alias = root.path().join("alias.json");
        std::os::unix::fs::symlink(&key, &alias)?;
        assert!(
            explicit_key_path(&alias)
                .unwrap_err()
                .to_string()
                .contains("refusing application_default_credentials.json")
        );
        let unauthorized = root.path().join("different.json");
        fs::write(
            &unauthorized,
            br#"{"type":"authorized_user","client_email":"x","private_key":"y"}"#,
        )?;
        assert!(
            Account::load(&unauthorized, &config)
                .err()
                .unwrap()
                .to_string()
                .contains("must be a service-account")
        );
        Ok(())
    }

    #[test]
    fn production_bucket_metadata_guardrails() {
        let mut metadata = serde_json::json!({
            "location":"US-CENTRAL1", "locationType":"region", "storageClass":"STANDARD",
            "versioning":{"enabled":false}, "softDeletePolicy":{"retentionDurationSeconds":"0"}
        });
        assert!(check_bucket_metadata(&metadata).is_ok());
        metadata["softDeletePolicy"]["retentionDurationSeconds"] = "604800".into();
        assert!(check_bucket_metadata(&metadata).is_err());
        metadata["softDeletePolicy"] = serde_json::Value::Null;
        metadata["versioning"]["enabled"] = true.into();
        assert!(check_bucket_metadata(&metadata).is_err());
        metadata["versioning"]["enabled"] = false.into();
        metadata["location"] = "US".into();
        assert!(check_bucket_metadata(&metadata).is_err());
    }

    #[test]
    fn short_circuits_each_hard_gate_and_falls_through_to_verified_local_storage() -> Result<()> {
        for (usage, unreachable) in [
            (
                Usage {
                    gb_hours: 3450.0,
                    ..Usage::default()
                },
                false,
            ),
            (
                Usage {
                    egress_gb: 92.0,
                    ..Usage::default()
                },
                false,
            ),
            (
                Usage {
                    class_a_ops: 4600,
                    ..Usage::default()
                },
                false,
            ),
            (Usage::default(), true),
        ] {
            let dir = tempfile::tempdir()?;
            let cloud = Arc::new(Cloud {
                unreachable,
                ..Cloud::default()
            });
            let vm = Vm::new(dir.path(), cloud.clone());
            let gcs = GcsStore::with_api("bucket", dir.path(), 2, Box::new(cloud.clone()));
            gcs.ledger.update(|month| {
                month.usage = usage;
                Ok(())
            })?;
            let store = Fallthrough {
                local: LocalStore::new(&dir.path().join("durable")),
                remote: Some(Box::new(gcs)),
            };
            let manifest = vm.checkpoint(Tier::Hot, 8)?;
            assert_eq!(
                store.publish(JOB, Tier::Hot, &manifest, &vm, WAIT)?,
                Location::Local
            );
            assert!(store.local.contains(JOB, Tier::Hot, &manifest)?);
            assert_eq!(store.restore(JOB, Some(8), &vm, WAIT)?, Some(8));
            assert_eq!(*vm.restored.lock().unwrap(), Some(8));
            assert!(cloud.objects.lock().unwrap().is_empty());
            assert_eq!(cloud.events.lock().unwrap().len(), usize::from(unreachable));
        }
        Ok(())
    }

    #[test]
    fn hot_supersedes_without_egress_or_a_local_commit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud::default());
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 1, Box::new(cloud.clone()));
        for step in [1, 2] {
            gcs.publish(JOB, Tier::Hot, &vm.checkpoint(Tier::Hot, step)?, &vm, WAIT)?;
        }
        let month = gcs.ledger.snapshot()?;
        assert_eq!(month.usage.egress_gb, 0.0);
        assert_eq!(month.usage.class_a_ops, 5);
        assert_eq!(month.usage.class_b_ops, 5);
        assert_eq!(month.objects.len(), 2);
        assert_eq!(gcs.latest_hot(JOB)?, Some(2));
        let events = cloud.events.lock().unwrap();
        let deletes: Vec<_> = events
            .iter()
            .filter(|event| event.starts_with("delete hot/train/step-1/"))
            .collect();
        assert_eq!(deletes.len(), 2);
        assert!(deletes[0].ends_with("/COMPLETE.json"));
        assert!(deletes[1].ends_with("/bundle.tar"));
        assert!(events.iter().all(|event| !event.starts_with("get ")));
        Ok(())
    }

    #[test]
    fn soft_gate_reduces_hot_retention_and_drains_verified_milestone() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let durable = dir.path().join("durable");
        let cloud = Arc::new(Cloud {
            durable: Some(durable.clone()),
            ..Cloud::default()
        });
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 2, Box::new(cloud.clone()));
        let local = LocalStore::new(&durable);
        for step in [1, 2] {
            gcs.publish(JOB, Tier::Hot, &vm.checkpoint(Tier::Hot, step)?, &vm, WAIT)?;
        }
        let milestone = vm.checkpoint(Tier::Drain, 2)?;
        gcs.publish(JOB, Tier::Drain, &milestone, &vm, WAIT)?;
        let before = gcs.ledger.snapshot()?;
        assert_eq!(before.objects.len(), 6);
        let drain_bytes = before
            .objects
            .iter()
            .filter(|(key, _)| key.starts_with("bucket/drain/"))
            .map(|(_, tracked)| tracked.bytes)
            .sum::<u64>();
        gcs.ledger.update(|m| {
            m.usage.class_a_ops = 4000;
            Ok(())
        })?;
        gcs.maintain(JOB, &local)?;
        let after = gcs.ledger.snapshot()?;
        assert_eq!(
            gcs.announced_soft.lock().unwrap().as_deref(),
            Some(after.month.as_str())
        );
        assert_eq!(after.usage.gate(), Gate::Soft);
        assert_eq!(after.objects.len(), 2);
        assert!(
            (after.usage.egress_gb
                - (before.usage.egress_gb + drain_bytes as f64 / crate::quota::BYTES_PER_GB))
                .abs()
                < 1e-12
        );
        assert!(local.contains(JOB, Tier::Drain, &milestone)?);
        assert_eq!(gcs.hot_steps(JOB)?, [2]);
        assert_eq!(cloud.objects.lock().unwrap().len(), 2);
        Ok(())
    }

    #[test]
    fn corrupt_drain_keeps_the_cloud_objects_and_never_commits() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud::default());
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 1, Box::new(cloud.clone()));
        let local = LocalStore::new(&dir.path().join("durable"));
        let manifest = vm.checkpoint(Tier::Drain, 3)?;
        gcs.publish(JOB, Tier::Drain, &manifest, &vm, WAIT)?;
        cloud
            .objects
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(k, _)| k.ends_with("/bundle.tar"))
            .map(|(_, data)| data)
            .unwrap()[0] = b'!';
        assert!(
            gcs.drain(JOB, &local)
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );
        assert!(!local.at(JOB, Tier::Drain, 3)?.exists());
        assert_eq!(gcs.ledger.snapshot()?.objects.len(), 2);
        Ok(())
    }
    #[test]
    fn open_gate_drains_and_retries_local_commit_without_repeated_egress() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud::default());
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 2, Box::new(cloud.clone()));
        let local = LocalStore::new(&dir.path().join("durable"));
        let first = vm.checkpoint(Tier::Drain, 11)?;
        gcs.publish(JOB, Tier::Drain, &first, &vm, WAIT)?;
        gcs.maintain(JOB, &local)?;
        assert!(local.contains(JOB, Tier::Drain, &first)?);
        let second = vm.checkpoint(Tier::Drain, 12)?;
        gcs.publish(JOB, Tier::Drain, &second, &vm, WAIT)?;
        // Simulate a crash after atomic local commit and before recording local_committed.
        local.publish(JOB, Tier::Drain, &second, &vm, WAIT)?;
        let before = gcs.ledger.snapshot()?.usage.egress_gb;
        gcs.drain(JOB, &local)?;
        assert_eq!(before, gcs.ledger.snapshot()?.usage.egress_gb);
        assert!(cloud.objects.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn overdue_undrained_milestone_survives_hard_quota() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud::default());
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 1, Box::new(cloud.clone()));
        gcs.publish(JOB, Tier::Drain, &vm.checkpoint(Tier::Drain, 1)?, &vm, WAIT)?;
        gcs.ledger.update(|m| {
            m.usage.egress_gb = 92.0;
            for o in m.objects.values_mut() {
                o.cleanup_after = Utc::now() - UtcDuration::days(1);
            }
            Ok(())
        })?;
        let local = LocalStore::new(&dir.path().join("durable"));
        let error = gcs.maintain(JOB, &local).unwrap_err().to_string();
        assert!(error.contains("0 drained, 1 failed"), "{error}");
        assert_eq!(cloud.objects.lock().unwrap().len(), 2);
        assert!(!local.at(JOB, Tier::Drain, 1)?.exists());
        Ok(())
    }

    #[test]
    fn interrupted_upload_reconciles_and_rejects_conflicting_content_or_generation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud::default());
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 1, Box::new(cloud.clone()));
        let m = vm.checkpoint(Tier::Hot, 1)?;
        gcs.publish(JOB, Tier::Hot, &m, &vm, WAIT)?;
        gcs.ledger.update(|state| {
            for o in state.objects.values_mut() {
                o.uploaded = false;
                o.generation = None;
            }
            Ok(())
        })?;
        gcs.maintain(JOB, &LocalStore::new(dir.path()))?;
        assert_eq!(gcs.latest_hot(JOB)?, Some(1));
        let mut divergent = m.clone();
        divergent.files.get_mut(BLOB).unwrap().sha256 = "0".repeat(64);
        assert!(
            gcs.publish(JOB, Tier::Hot, &divergent, &vm, WAIT)
                .unwrap_err()
                .is::<super::super::ConflictingCheckpoint>()
        );
        let key = "hot/train/step-1/bundle.tar";
        let physical = gcs.ledger.snapshot()?.objects[&gcs.key(key)]
            .physical
            .clone()
            .unwrap();
        cloud
            .generations
            .lock()
            .unwrap()
            .insert(physical.clone(), "2".into());
        assert!(gcs.publish(JOB, Tier::Hot, &m, &vm, WAIT).is_err());
        assert!(gcs.delete(key).is_err());
        assert!(cloud.objects.lock().unwrap().contains_key(&physical));
        // A missing object cannot satisfy idempotent publication either.
        cloud.objects.lock().unwrap().remove(&physical);
        assert!(gcs.publish(JOB, Tier::Hot, &m, &vm, WAIT).is_err());
        Ok(())
    }

    #[test]
    fn partial_upload_never_cleans_unowned_names_and_new_inventory_fails_closed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud::default());
        let vm = Vm::new(dir.path(), cloud.clone());
        let gcs = GcsStore::with_api("bucket", dir.path(), 1, Box::new(cloud.clone()));
        let m = vm.checkpoint(Tier::Hot, 1)?;
        gcs.check_available()?;
        let foreign = "hot/train/step-1/bundle.tar";
        cloud
            .objects
            .lock()
            .unwrap()
            .insert(foreign.into(), b"original".to_vec());
        gcs.publish(JOB, Tier::Hot, &m, &vm, WAIT)?;
        let marker = gcs.ledger.snapshot()?.objects[&gcs.key("hot/train/step-1/COMPLETE.json")]
            .physical
            .clone()
            .unwrap();
        cloud.objects.lock().unwrap().remove(&marker);
        gcs.ledger.update(|m| {
            for o in m.objects.values_mut() {
                o.uploaded = false;
                o.generation = None;
                o.cleanup_after = Utc::now() - UtcDuration::minutes(1);
            }
            Ok(())
        })?;
        gcs.maintain(JOB, &LocalStore::new(dir.path()))?;
        assert_eq!(cloud.objects.lock().unwrap().len(), 1);
        assert_eq!(cloud.objects.lock().unwrap()[foreign], b"original");
        let fresh =
            GcsStore::with_api("bucket", &dir.path().join("new-ledger"), 1, Box::new(cloud));
        assert!(
            fresh
                .check_available()
                .unwrap_err()
                .to_string()
                .contains("missing quota inventory")
        );
        Ok(())
    }

    #[test]
    fn repair_corrupt_local_marker_and_bound_hot_retention() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let vm = Vm::new(dir.path(), Arc::new(Cloud::default()));
        let local = LocalStore::with_retention(&dir.path().join("local"), 1);
        let first = vm.checkpoint(Tier::Hot, 1)?;
        local.publish(JOB, Tier::Hot, &first, &vm, WAIT)?;
        fs::write(local.at(JOB, Tier::Hot, 1)?.join(COMPLETE), "{")?;
        local.publish(JOB, Tier::Hot, &first, &vm, WAIT)?;
        assert!(local.contains(JOB, Tier::Hot, &first)?);
        let milestone = vm.checkpoint(Tier::Drain, 1)?;
        local.publish(JOB, Tier::Drain, &milestone, &vm, WAIT)?;
        local.publish(JOB, Tier::Hot, &vm.checkpoint(Tier::Hot, 2)?, &vm, WAIT)?;
        assert!(!local.at(JOB, Tier::Hot, 1)?.exists());
        assert!(local.contains(JOB, Tier::Drain, &milestone)?);
        Ok(())
    }
    #[test]
    fn cloud_deadline_leaves_time_for_local_transfer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cloud = Arc::new(Cloud {
            expire_bucket_request: true,
            ..Default::default()
        });
        let vm = Vm::new(dir.path(), cloud.clone());
        let m = vm.checkpoint(Tier::Hot, 1)?;
        let remote = GcsStore::with_api("bucket", dir.path(), 1, Box::new(cloud));
        let store = Fallthrough {
            remote: Some(Box::new(remote)),
            local: LocalStore::new(&dir.path().join("durable")),
        };
        assert_eq!(
            store.publish(JOB, Tier::Hot, &m, &vm, Duration::from_secs(1))?,
            Location::Local
        );
        assert!(store.local.contains(JOB, Tier::Hot, &m)?);
        Ok(())
    }

    #[test]
    fn explicit_key_must_match_identity_pins_before_token_exchange() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("fixture.json");
        fs::write(&path,br#"{"type":"service_account","project_id":"test","client_email":"test@test.iam.gserviceaccount.com","private_key":"fixture"}"#)?;
        let mut config = GcsConfig {
            expected_project_id: Some("other".into()),
            ..Default::default()
        };
        assert!(
            Account::load(&path, &config)
                .err()
                .unwrap()
                .to_string()
                .contains("unexpected GCS project")
        );
        config.expected_project_id = Some("test".into());
        config.expected_service_account = Some("another@test.iam.gserviceaccount.com".into());
        assert!(
            Account::load(&path, &config)
                .err()
                .unwrap()
                .to_string()
                .contains("unexpected GCS service account")
        );
        let link = dir.path().join("hardlink");
        fs::hard_link(&path, &link)?;
        assert!(
            Account::load(&link, &config)
                .err()
                .unwrap()
                .to_string()
                .contains("single regular")
        );
        Ok(())
    }
    #[test]
    fn deployed_lifecycle_must_protect_undrained_milestones() {
        let unsafe_rules = serde_json::json!([{"action":{"type":"Delete"},"condition":{"matchesPrefix":["drain/"],"age":5}}]);
        assert!(publication_policy(&unsafe_rules, Tier::Drain, 5).is_err());
        let safe = serde_json::json!([{"action":{"type":"Delete"},"condition":{"matchesPrefix":["drain/"],"daysSinceCustomTime":5}},{"action":{"type":"Delete"},"condition":{"matchesPrefix":["hot/"],"age":2}}]);
        assert!(publication_policy(&safe, Tier::Drain, 5).is_ok());
        assert!(publication_policy(&safe, Tier::Hot, 3).is_err());
    }
    #[test]
    fn signed_put_matches_independent_v4_canonical_request_vector() -> Result<()> {
        let now = "2026-11-30T01:02:03Z".parse()?;
        let (url, message) = signing_material(
            ("bucket", "unit@example.org"),
            now,
            "PUT",
            "an object",
            3,
            Some((
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                "kAFQmDzST7DWlj99KOF/cg==",
            )),
            None,
        )?;
        assert_eq!(
            message.lines().last(),
            Some("ed8f587ac8712cfb61fe8a1d0a06051b3a08d6c5e0d9ce06e9006dd0d88dec17")
        );
        assert!(url.starts_with("https://storage.googleapis.com/bucket/an%20object?"));
        let (url, _) = signing_material(
            ("bucket", "unit@example.org"),
            now,
            "GET",
            "an object",
            3,
            None,
            Some("987"),
        )?;
        assert!(url.ends_with("&generation=987"));
        Ok(())
    }
}

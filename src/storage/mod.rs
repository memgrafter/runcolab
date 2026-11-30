pub mod gcs;
pub mod local;

use crate::{
    colab::Colab,
    config::{read_json, write_json},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub const COMPLETE: &str = "COMPLETE.json";
pub const SHIM: &str = "/content/runcolab/worker_shim.py";
pub const REMOTE: &str = "/content/runcolab";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct FileDigest {
    pub size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub md5: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CompleteManifest {
    pub step: u64,
    pub files: BTreeMap<String, FileDigest>,
}

#[derive(Debug)]
pub struct ConflictingCheckpoint;
impl std::fmt::Display for ConflictingCheckpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("checkpoint step already has different content or generation")
    }
}
impl std::error::Error for ConflictingCheckpoint {}

impl CompleteManifest {
    pub fn load(dir: &Path) -> Result<Self> {
        let manifest: Self = read_json(&dir.join(COMPLETE))?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.step < u64::MAX && (1..=3).contains(&self.files.len()),
            "invalid step or checkpoint blob count"
        );
        for (name, digest) in &self.files {
            ensure!(
                name != COMPLETE
                    && !name.starts_with('.')
                    && !name.is_empty()
                    && name.len() <= 255
                    && name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-')),
                "unsafe checkpoint filename {name:?}"
            );
            if let Some(md5) = &digest.md5 {
                use base64::Engine;
                ensure!(
                    base64::engine::general_purpose::STANDARD
                        .decode(md5)
                        .is_ok_and(|d| d.len() == 16),
                    "invalid MD5 transport checksum"
                );
            }
            ensure!(
                digest.sha256.len() == 64
                    && digest
                        .sha256
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                "invalid SHA-256 for {name}"
            );
        }
        Ok(())
    }

    pub fn write_atomic(&self, dir: &Path) -> Result<()> {
        self.verify(dir)?;
        write_json(&dir.join(COMPLETE), &serde_json::to_value(self)?)
    }

    pub fn verify(&self, dir: &Path) -> Result<()> {
        self.validate()?;
        ensure!(
            dir.symlink_metadata()?.is_dir(),
            "invalid checkpoint directory"
        );
        for (name, expected) in &self.files {
            let path = dir.join(name);
            let metadata = path
                .symlink_metadata()
                .with_context(|| format!("checking {}", path.display()))?;
            ensure!(
                metadata.is_file() && metadata.len() == expected.size,
                "checkpoint file size or type mismatch for {name}"
            );
            let mut hash = Sha256::new();
            let size = io::copy(&mut File::open(&path)?, &mut hash)?;
            ensure!(
                size == expected.size && hex::encode(hash.finalize()) == expected.sha256,
                "SHA-256 mismatch for {name}"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    Hot,
    Drain,
}

impl Tier {
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Hot => "hot",
            Self::Drain => "drain",
        }
    }

    pub fn step_path(self, job: &str, step: u64) -> String {
        format!("{}/{job}/step-{step}", self.prefix())
    }
}

#[derive(Serialize)]
pub struct SignedFile {
    pub name: String,
    pub url: String,
    pub size: u64,
}

#[derive(Serialize)]
pub struct TransferPlan {
    pub method: &'static str,
    pub tier: Tier,
    pub step: u64,
    pub files: Vec<SignedFile>,
}

pub trait VmTransport {
    fn get(&self, remote: &str, path: &Path, timeout: Duration) -> Result<()>;
    fn put(&self, path: &Path, remote: &str, timeout: Duration) -> Result<()>;
    fn cloud_transfer(&self, plan: &TransferPlan, timeout: Duration) -> Result<()>;
    fn restore(&self, step: u64, timeout: Duration) -> Result<()>;
}

pub struct ColabVm<'a> {
    pub colab: &'a Colab<'a>,
    pub job: &'a str,
}

impl ColabVm<'_> {
    pub fn command(&self, command: &[&str], timeout: Duration) -> Result<String> {
        self.colab.ssh(self.job, command, timeout, None, None)
    }

    pub fn shim(&self, command: &[&str], timeout: Duration) -> Result<String> {
        let mut argv = vec!["python3", SHIM, "--root", REMOTE];
        argv.extend(command);
        self.command(&argv, timeout)
    }
}

impl VmTransport for ColabVm<'_> {
    fn get(&self, remote: &str, path: &Path, timeout: Duration) -> Result<()> {
        self.colab.ssh(
            self.job,
            &["cat", "--", &format!("{REMOTE}/{remote}")],
            timeout,
            None,
            Some(path),
        )?;
        Ok(())
    }

    fn put(&self, path: &Path, remote: &str, timeout: Duration) -> Result<()> {
        let target = format!("{REMOTE}/{remote}");
        self.colab.ssh(self.job, &["sh", "-c", "umask 077; mkdir -p -- \"$(dirname -- \"$1\")\" && cat > \"$1.tmp\" && mv -f -- \"$1.tmp\" \"$1\"", "sh", &target], timeout, Some(path), None)?;
        Ok(())
    }

    fn cloud_transfer(&self, plan: &TransferPlan, timeout: Duration) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("plan.json");
        write_json(&path, plan)?;
        self.colab.ssh(
            self.job,
            &["python3", SHIM, "--root", REMOTE, "transfer"],
            timeout,
            Some(&path),
            None,
        )?;
        Ok(())
    }

    fn restore(&self, step: u64, timeout: Duration) -> Result<()> {
        self.shim(&["restore", &step.to_string()], timeout)?;
        Ok(())
    }
}

pub trait CheckpointStore {
    fn matches_hot(&self, _job: &str, _manifest: &CompleteManifest) -> Result<bool> {
        Ok(false)
    }
    fn needs_local_copy(&self) -> bool {
        false
    }
    fn drain_after_publish(
        &self,
        _job: &str,
        _local: &local::LocalStore,
        _deadline: Instant,
    ) -> Result<()> {
        Ok(())
    }
    fn latest_hot(&self, job: &str) -> Result<Option<u64>>;
    fn hot_steps(&self, job: &str) -> Result<Vec<u64>> {
        Ok(self.latest_hot(job)?.into_iter().collect())
    }
    fn restore(&self, job: &str, step: u64, vm: &dyn VmTransport, timeout: Duration) -> Result<()>;
    fn publish(
        &self,
        job: &str,
        tier: Tier,
        manifest: &CompleteManifest,
        vm: &dyn VmTransport,
        timeout: Duration,
    ) -> Result<()>;
}

pub struct Fallthrough {
    pub local: local::LocalStore,
    pub remote: Option<Box<dyn CheckpointStore>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Location {
    Gcs,
    Local,
}

impl Fallthrough {
    pub fn publish(
        &self,
        job: &str,
        tier: Tier,
        manifest: &CompleteManifest,
        vm: &dyn VmTransport,
        timeout: Duration,
    ) -> Result<Location> {
        let deadline = Instant::now() + timeout;
        if let Some(remote) = &self.remote {
            let cloud_deadline = Instant::now() + cloud_budget(timeout);
            let published = remote
                .publish(job, tier, manifest, vm, cloud_budget(timeout))
                .and_then(|()| {
                    if tier == Tier::Drain {
                        remote.drain_after_publish(job, &self.local, cloud_deadline)?;
                        ensure!(
                            self.local.contains(job, tier, manifest)?,
                            "milestone missing from local commit directory"
                        );
                    }
                    Ok(())
                });
            match published {
                Ok(()) => return Ok(Location::Gcs),
                Err(error) if error.is::<ConflictingCheckpoint>() => return Err(error),
                Err(error) => {
                    eprintln!("warning: GCS unavailable ({error:#}); using local direct transfer")
                }
            }
        }
        self.local
            .publish(job, tier, manifest, vm, remaining(deadline)?)?;
        Ok(Location::Local)
    }

    pub fn restore(
        &self,
        job: &str,
        previously_published: Option<u64>,
        vm: &dyn VmTransport,
        timeout: Duration,
    ) -> Result<Option<u64>> {
        let deadline = Instant::now() + timeout;
        let local_result = self.local.latest_hot(job);
        let local = local_result.as_ref().ok().copied().flatten();
        let mut remote_step = None;
        if let Some(remote) = &self.remote {
            match remote.hot_steps(job) {
                Ok(steps) => {
                    remote_step = steps.first().copied();
                    let cloud_deadline = Instant::now() + cloud_budget(remaining(deadline)?);
                    for step in steps.into_iter().filter(|s| local.is_none_or(|l| *s >= l)) {
                        if Some(step) == local {
                            let dir = self.local.at(job, Tier::Hot, step)?;
                            let manifest = CompleteManifest::load(&dir)?;
                            if !remote.matches_hot(job, &manifest).unwrap_or(false) {
                                eprintln!(
                                    "warning: cloud identity unavailable or different for step {step}; using verified local checkpoint"
                                );
                                break;
                            }
                        }
                        let Ok(time) = remaining(cloud_deadline) else {
                            break;
                        };
                        match remote.restore(job, step, vm, time) {
                            Ok(()) => return Ok(Some(step)),
                            Err(e) => eprintln!(
                                "warning: GCS restore failed ({e:#}); using local direct transfer"
                            ),
                        }
                    }
                }
                Err(e) => eprintln!(
                    "warning: GCS checkpoint discovery failed ({e:#}); using local direct transfer"
                ),
            }
        }
        let local = local_result?;
        if let Some(step) = local {
            if remote_step
                .into_iter()
                .chain(previously_published)
                .any(|s| s > step)
            {
                eprintln!(
                    "warning: resuming from the newest locally verified checkpoint at step {step}"
                );
            }
            self.local.restore(job, step, vm, remaining(deadline)?)?;
        } else {
            ensure!(
                remote_step.or(previously_published).is_none(),
                "a prior checkpoint exists but is unavailable; cannot safely start from scratch"
            );
        }
        Ok(local)
    }
}

fn cloud_budget(timeout: Duration) -> Duration {
    timeout.mul_f64(0.65)
}

fn remaining(deadline: Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|time| !time.is_zero())
        .context("checkpoint transfer deadline expired")
}

pub fn vm_step(tier: Tier, step: u64) -> PathBuf {
    PathBuf::from(format!("outbox/{}/step-{step}", tier.prefix()))
}

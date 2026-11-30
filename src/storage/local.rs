use super::{COMPLETE, CheckpointStore, CompleteManifest, Tier, VmTransport, vm_step};
use crate::config::{open_lock, sync_dir, validate_name};
use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub struct LocalStore {
    root: PathBuf,
    keep: usize,
}

impl LocalStore {
    pub fn new(root: &Path) -> Self {
        Self::with_retention(root, 2)
    }

    pub fn with_retention(root: &Path, keep: usize) -> Self {
        Self {
            root: root.into(),
            keep: keep.max(1),
        }
    }

    pub fn directory(&self, job: &str, tier: Tier) -> Result<PathBuf> {
        validate_name(job)?;
        Ok(self.root.join(tier.prefix()).join(job))
    }

    pub fn stage(&self, job: &str, tier: Tier) -> Result<tempfile::TempDir> {
        let dir = self.directory(job, tier)?;
        fs::create_dir_all(&dir)?;
        Ok(tempfile::Builder::new().prefix(".stage-").tempdir_in(dir)?)
    }

    pub fn commit(
        &self,
        job: &str,
        tier: Tier,
        stage: tempfile::TempDir,
        manifest: &CompleteManifest,
    ) -> Result<()> {
        let parent = self.directory(job, tier)?;
        let target = parent.join(format!("step-{}", manifest.step));
        manifest.write_atomic(stage.path())?;
        for name in manifest.files.keys() {
            fs::File::open(stage.path().join(name))?.sync_all()?;
        }
        sync_dir(stage.path())?;
        let lock = open_lock(&parent.join(".commit.lock"))?;
        fs2::FileExt::lock_exclusive(&lock)?;
        if target.exists() {
            if let Ok(existing) = CompleteManifest::load(&target)
                && existing.verify(&target).is_ok()
            {
                ensure!(
                    existing == *manifest,
                    "checkpoint step {} already committed with different content",
                    manifest.step
                );
                return Ok(());
            }
            let quarantine = tempfile::Builder::new()
                .prefix(".corrupt-")
                .tempdir_in(&parent)?
                .keep();
            fs::rename(&target, quarantine.join("checkpoint"))?;
            sync_dir(&parent)?;
            if let Err(error) = fs::rename(stage.path(), &target) {
                fs::rename(quarantine.join("checkpoint"), &target)?;
                return Err(error.into());
            }
        } else {
            fs::rename(stage.path(), &target)?;
        }
        sync_dir(&parent)?;
        if tier == Tier::Hot {
            let mut older = Vec::new();
            for entry in fs::read_dir(&parent)? {
                let entry = entry?;
                if let Some(step) = entry
                    .file_name()
                    .to_str()
                    .and_then(|s| s.strip_prefix("step-"))
                    .and_then(|s| s.parse::<u64>().ok())
                    && step < manifest.step
                    && entry.file_type()?.is_dir()
                {
                    older.push((step, entry.path()));
                }
            }
            older.sort_by_key(|p| std::cmp::Reverse(p.0));
            for (_, path) in older.into_iter().skip(self.keep - 1) {
                fs::remove_dir_all(path)?;
            }
            sync_dir(&parent)?;
        }
        Ok(())
    }

    pub fn at(&self, job: &str, tier: Tier, step: u64) -> Result<PathBuf> {
        Ok(self.directory(job, tier)?.join(format!("step-{step}")))
    }

    pub fn contains(&self, job: &str, tier: Tier, manifest: &CompleteManifest) -> Result<bool> {
        let path = self.at(job, tier, manifest.step)?;
        Ok(CompleteManifest::load(&path).is_ok_and(|m| m == *manifest && m.verify(&path).is_ok()))
    }
}

impl CheckpointStore for LocalStore {
    fn latest_hot(&self, job: &str) -> Result<Option<u64>> {
        let dir = self.directory(job, Tier::Hot)?;
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut steps = Vec::new();
        for entry in entries {
            let entry = entry?;
            if let Some(step) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.strip_prefix("step-"))
                .and_then(|n| n.parse::<u64>().ok())
            {
                steps.push(step);
            }
        }
        steps.sort_unstable();
        for step in steps.iter().rev().copied() {
            let path = self.at(job, Tier::Hot, step)?;
            if CompleteManifest::load(&path)
                .is_ok_and(|m| m.step == step && m.verify(&path).is_ok())
            {
                return Ok(Some(step));
            }
            eprintln!(
                "warning: checkpoint at {} failed verification",
                path.display()
            );
        }
        ensure!(
            steps.is_empty(),
            "no local checkpoint passes SHA-256 verification"
        );
        Ok(None)
    }

    fn restore(&self, job: &str, step: u64, vm: &dyn VmTransport, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let path = self.at(job, Tier::Hot, step)?;
        let manifest = CompleteManifest::load(&path)?;
        ensure!(manifest.step == step, "local checkpoint step mismatch");
        manifest.verify(&path)?;
        for name in manifest.files.keys().map(String::as_str).chain([COMPLETE]) {
            vm.put(
                &path.join(name),
                &format!("incoming/step-{step}/{name}"),
                remaining(deadline)?,
            )?;
        }
        vm.restore(step, remaining(deadline)?)
    }

    fn publish(
        &self,
        job: &str,
        tier: Tier,
        manifest: &CompleteManifest,
        vm: &dyn VmTransport,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        manifest.validate()?;
        if self.contains(job, tier, manifest)? {
            return Ok(());
        }
        let stage = self.stage(job, tier)?;
        for name in manifest.files.keys().map(String::as_str).chain([COMPLETE]) {
            let remote = vm_step(tier, manifest.step).join(name);
            vm.get(
                remote.to_str().context("invalid VM path")?,
                &stage.path().join(name),
                remaining(deadline)?,
            )?;
        }
        ensure!(
            CompleteManifest::load(stage.path())? == *manifest,
            "checkpoint changed during local transfer"
        );
        self.commit(job, tier, stage, manifest)
    }
}

fn remaining(deadline: Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .context("local checkpoint transfer timed out")
}

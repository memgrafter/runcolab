use crate::config::{open_lock, read_json, write_json};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

pub const BYTES_PER_GB: f64 = 1_000_000_000.0;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Usage {
    pub gb_hours: f64,
    pub egress_gb: f64,
    pub class_a_ops: u64,
    pub class_b_ops: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    Open,
    Soft,
    Hard,
}

impl Usage {
    pub fn gate(self) -> Gate {
        if self.gb_hours >= 3450.0
            || self.egress_gb >= 92.0
            || self.class_a_ops >= 4600
            || self.class_b_ops >= 50_000
        {
            Gate::Hard
        } else if self.gb_hours >= 2920.0 || self.egress_gb >= 80.0 || self.class_a_ops >= 4000 {
            Gate::Soft
        } else {
            Gate::Open
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrackedObject {
    pub bytes: u64,
    pub uploaded: bool,
    pub cleanup_after: DateTime<Utc>,
    #[serde(default)]
    pub physical: Option<String>,
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub md5: Option<String>,
    #[serde(default)]
    pub generation: Option<String>,
    #[serde(default)]
    pub local_committed: bool,
    #[serde(default)]
    pub lifecycle_armed: bool,
    #[serde(default)]
    pub pending_gb_hours: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Reservation {
    pub bytes: u64,
    pub writes: u64,
    pub reads: u64,
    pub expires: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Month {
    pub month: String,
    pub integrated_through: DateTime<Utc>,
    #[serde(flatten)]
    pub usage: Usage,
    pub objects: BTreeMap<String, TrackedObject>,
    #[serde(default)]
    pub pending: BTreeMap<String, Reservation>,
    #[serde(default)]
    pub initialized_buckets: std::collections::BTreeSet<String>,
}

impl Month {
    fn new(now: DateTime<Utc>, objects: BTreeMap<String, TrackedObject>) -> Self {
        Self {
            month: month_name(now),
            integrated_through: now,
            usage: Usage::default(),
            objects,
            pending: BTreeMap::new(),
            initialized_buckets: Default::default(),
        }
    }

    fn integrate(&mut self, now: DateTime<Utc>) {
        if now > self.integrated_through {
            let elapsed = (now - self.integrated_through).num_milliseconds() as f64 / 3_600_000.0;
            for obj in self.objects.values_mut() {
                let amount = elapsed * (obj.bytes as f64 / BYTES_PER_GB);
                if obj.uploaded {
                    self.usage.gb_hours += amount;
                } else {
                    obj.pending_gb_hours += amount;
                }
            }
            self.integrated_through = now;
        }
    }

    pub fn committed_and_pending(&self) -> Usage {
        let mut usage = self.usage;
        usage.gb_hours += self
            .objects
            .values()
            .map(|o| o.pending_gb_hours)
            .sum::<f64>();
        for reservation in self.pending.values() {
            usage.egress_gb += reservation.bytes as f64 / BYTES_PER_GB;
            usage.class_a_ops = usage.class_a_ops.saturating_add(reservation.writes);
            usage.class_b_ops = usage.class_b_ops.saturating_add(reservation.reads);
        }
        usage
    }

    pub fn can_reserve(&self, bytes: u64, writes: u64, reads: u64) -> Result<()> {
        let u = self.committed_and_pending();
        ensure!(
            u.gate() != Gate::Hard
                && u.egress_gb + bytes as f64 / BYTES_PER_GB <= 92.0
                && u.class_a_ops.saturating_add(writes) <= 4600
                && u.class_b_ops.saturating_add(reads) <= 50_000,
            "transfer would exceed the GCS hard quota for {}",
            self.month
        );
        Ok(())
    }

    pub fn reserve(&mut self, bytes: u64, writes: u64, reads: u64) -> Result<()> {
        self.can_reserve(bytes, writes, reads)?;
        self.charge(bytes, writes, reads);
        Ok(())
    }
    fn charge(&mut self, bytes: u64, writes: u64, reads: u64) {
        self.usage.egress_gb += bytes as f64 / BYTES_PER_GB;
        self.usage.class_a_ops = self.usage.class_a_ops.saturating_add(writes);
        self.usage.class_b_ops = self.usage.class_b_ops.saturating_add(reads);
    }
    fn settle(&mut self, id: &str) {
        if let Some(r) = self.pending.remove(id) {
            self.charge(r.bytes, r.writes, r.reads);
        }
    }
    pub fn admit_residency(&self, new_bytes: u64, horizon: DateTime<Utc>) -> Result<()> {
        let mut start = self.integrated_through;
        let mut incurred = self.committed_and_pending().gb_hours;
        let end = self
            .objects
            .values()
            .map(|o| o.cleanup_after)
            .max()
            .unwrap_or(horizon)
            .max(horizon);
        while start < end {
            let boundary = start
                .date_naive()
                .with_day(1)
                .and_then(|date| date.checked_add_months(chrono::Months::new(1)))
                .context("invalid residency horizon")?
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc();
            let hours = |until: DateTime<Utc>| {
                (until.min(boundary) - start).num_milliseconds().max(0) as f64 / 3_600_000.0
            };
            let resident: f64 = self
                .objects
                .values()
                .map(|o| o.bytes as f64 / BYTES_PER_GB * hours(o.cleanup_after.max(horizon)))
                .sum();
            ensure!(
                incurred + resident + new_bytes as f64 / BYTES_PER_GB * hours(horizon) < 3450.0,
                "projected storage residency exceeds hard quota"
            );
            incurred = 0.0;
            start = boundary;
        }
        Ok(())
    }
    pub fn register_upload(
        &mut self,
        objects: &BTreeMap<String, u64>,
        expires: DateTime<Utc>,
    ) -> Result<()> {
        ensure!(
            objects.keys().all(|key| !self.objects.contains_key(key)),
            "GCS checkpoint keys already tracked"
        );
        self.can_reserve(0, objects.len().try_into()?, 0)?;
        for (key, bytes) in objects {
            self.objects.insert(
                key.clone(),
                TrackedObject {
                    bytes: *bytes,
                    uploaded: false,
                    cleanup_after: expires,
                    physical: None,
                    sha256: None,
                    md5: None,
                    generation: None,
                    local_committed: false,
                    lifecycle_armed: false,
                    pending_gb_hours: 0.0,
                },
            );
        }
        Ok(())
    }

    fn expire_reservations(&mut self, now: DateTime<Utc>) {
        let expired: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, r)| r.expires <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            self.settle(&id);
        }
    }
}

pub struct Ledger {
    root: PathBuf,
    deadline: std::cell::Cell<Option<std::time::Instant>>,
}

impl Ledger {
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.into(),
            deadline: std::cell::Cell::new(None),
        }
    }

    pub fn deadline(&self, deadline: std::time::Instant) {
        self.deadline.set(Some(deadline));
    }

    fn month_path(&self, month: &str) -> PathBuf {
        self.root.join(format!("gcs-quota-{month}.json"))
    }

    pub fn update<T>(&self, apply: impl FnOnce(&mut Month) -> Result<T>) -> Result<T> {
        self.locked_update(Utc::now, apply)
    }

    fn locked_update<T>(
        &self,
        clock: impl FnOnce() -> DateTime<Utc>,
        apply: impl FnOnce(&mut Month) -> Result<T>,
    ) -> Result<T> {
        let lock = open_lock(&self.root.join("gcs-quota.lock"))?;
        if let Some(deadline) = self.deadline.get() {
            loop {
                ensure!(
                    std::time::Instant::now() < deadline,
                    "GCS quota deadline expired"
                );
                match fs2::FileExt::try_lock_exclusive(&lock) {
                    Ok(()) => break,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5))
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        } else {
            fs2::FileExt::lock_exclusive(&lock)?;
        }

        let now = clock();
        let mut previous = None;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let month = name
                .to_str()
                .and_then(|s| s.strip_prefix("gcs-quota-"))
                .and_then(|s| s.strip_suffix(".json"));
            if let Some(month) = month
                && chrono::NaiveDate::parse_from_str(&format!("{month}-01"), "%Y-%m-%d").is_ok()
                && previous
                    .as_ref()
                    .is_none_or(|p: &String| month > p.as_str())
            {
                previous = Some(month.to_owned());
            }
        }
        let mut state: Month = match previous {
            Some(month) => {
                let state: Month = read_json(&self.month_path(&month))?;
                ensure!(
                    state.month == month && state.integrated_through <= now,
                    "invalid quota ledger or system clock moved backwards"
                );
                state
            }
            None => Month::new(now, BTreeMap::new()),
        };
        while state.month != month_name(now) {
            let date =
                chrono::NaiveDate::parse_from_str(&format!("{}-01", state.month), "%Y-%m-%d")?;
            let (year, month) = if date.month() == 12 {
                (date.year() + 1, 1)
            } else {
                (date.year(), date.month() + 1)
            };
            let boundary = Utc
                .with_ymd_and_hms(year, month, 1, 0, 0, 0)
                .single()
                .context("invalid UTC month")?;
            state.integrate(boundary);
            state.expire_reservations(boundary);
            write_json(&self.month_path(&state.month), &state)?;
            let buckets = state.initialized_buckets;
            let pending = state.pending;
            for o in state.objects.values_mut() {
                o.pending_gb_hours = 0.0;
            }
            state = Month::new(boundary, state.objects);
            state.pending = pending;
            state.initialized_buckets = buckets;
        }
        state.integrate(now);
        state.expire_reservations(now);
        let result = apply(&mut state);
        write_json(&self.month_path(&state.month), &state)?;
        result
    }

    pub fn metered<T>(
        &self,
        bytes: u64,
        writes: u64,
        reads: u64,
        request: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let id = unique_id()?;
        self.update(|m| {
            m.can_reserve(bytes, writes, reads)?;
            m.pending.insert(
                id.clone(),
                Reservation {
                    bytes,
                    writes,
                    reads,
                    expires: Utc::now() + chrono::Duration::minutes(20),
                },
            );
            Ok(())
        })?;
        let result = request();
        // After dispatch a transport error has an unknown billable outcome. Settle conservatively once.
        self.update(|m| {
            m.settle(&id);
            Ok(())
        })?;
        result
    }

    pub fn snapshot(&self) -> Result<Month> {
        self.update(|month| Ok(month.clone()))
    }

    pub fn remove(&self, key: &str) -> Result<()> {
        // Called only after GCS confirms deletion or absence. Integration runs first.
        self.update(|month| {
            month.objects.remove(key);
            Ok(())
        })
    }
}

pub fn unique_id() -> Result<String> {
    use ring::rand::{SecureRandom, SystemRandom};
    let mut bytes = [0; 16];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| anyhow::anyhow!("random transfer identity unavailable"))?;
    Ok(hex::encode(bytes))
}

fn month_name(now: DateTime<Utc>) -> String {
    now.format("%Y-%m").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integrates_across_months_and_stops_at_deletion() -> Result<()> {
        let root = tempfile::tempdir()?;
        let ledger = Ledger::new(root.path());
        let start = Utc.with_ymd_and_hms(2026, 11, 30, 23, 0, 0).unwrap();
        ledger.locked_update(
            || start,
            |m| {
                m.reserve(0, 1, 0)?;
                m.register_upload(
                    &BTreeMap::from([("bucket/hot/job/step-1/bundle.tar".into(), 9_000_000_000)]),
                    start,
                )?;
                m.objects.values_mut().next().unwrap().uploaded = true;
                Ok(())
            },
        )?;
        let deletion = start + chrono::Duration::hours(3);
        ledger.locked_update(
            || deletion,
            |m| {
                assert_eq!(m.usage.gb_hours, 18.0);
                assert_eq!(m.usage.class_a_ops, 0);
                m.objects.clear();
                Ok(())
            },
        )?;
        let previous: Month = read_json(&ledger.month_path("2026-11"))?;
        assert_eq!(previous.usage.gb_hours, 9.0);
        assert_eq!(previous.usage.class_a_ops, 1);
        assert_eq!(
            ledger.locked_update(
                || deletion + chrono::Duration::hours(10),
                |m| Ok(m.usage.gb_hours)
            )?,
            18.0
        );
        Ok(())
    }

    #[test]
    fn caps_include_exact_thresholds_and_projected_transfers() -> Result<()> {
        for usage in [
            Usage {
                gb_hours: 2920.0,
                ..Usage::default()
            },
            Usage {
                egress_gb: 80.0,
                ..Usage::default()
            },
            Usage {
                class_a_ops: 4000,
                ..Usage::default()
            },
        ] {
            assert_eq!(usage.gate(), Gate::Soft);
        }
        for usage in [
            Usage {
                gb_hours: 3450.0,
                ..Usage::default()
            },
            Usage {
                egress_gb: 92.0,
                ..Usage::default()
            },
            Usage {
                class_a_ops: 4600,
                ..Usage::default()
            },
        ] {
            assert_eq!(usage.gate(), Gate::Hard);
        }
        let mut month = Month::new(Utc::now(), BTreeMap::new());
        month.usage.egress_gb = 91.5;
        assert!(month.reserve(600_000_000, 0, 1).is_err());
        assert_eq!(month.usage.egress_gb, 91.5);
        month.reserve(500_000_000, 0, 1)?;
        assert_eq!(month.usage.gate(), Gate::Hard);
        Ok(())
    }
    #[test]
    fn projection_includes_existing_and_new_residency_in_each_utc_month() -> Result<()> {
        let now = Utc.with_ymd_and_hms(2026, 11, 10, 12, 0, 0).unwrap();
        let mut m = Month::new(now, BTreeMap::new());
        m.usage.gb_hours = 3449.;
        assert!(
            m.admit_residency(9_000_000_000, now + chrono::Duration::days(2))
                .is_err()
        );
        m.register_upload(
            &BTreeMap::from([("existing".into(), 2_000_000_000)]),
            now + chrono::Duration::hours(2),
        )?;
        assert!(
            m.admit_residency(0, now + chrono::Duration::minutes(1))
                .is_err()
        );
        let midnight = Utc.with_ymd_and_hms(2026, 11, 30, 23, 59, 59).unwrap();
        let mut next = Month::new(midnight, BTreeMap::new());
        next.usage.gb_hours = 3449.;
        next.admit_residency(9_000_000_000, midnight + chrono::Duration::hours(24))?;
        Ok(())
    }

    #[test]
    fn pending_transfer_survives_midnight_and_settles_once() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ledger = Ledger::new(dir.path());
        let before = Utc.with_ymd_and_hms(2026, 12, 31, 23, 59, 59).unwrap();
        let after = before + chrono::Duration::seconds(2);
        ledger.locked_update(
            || before,
            |m| {
                m.pending.insert(
                    "attempt".into(),
                    Reservation {
                        bytes: 2_000_000_000,
                        writes: 0,
                        reads: 1,
                        expires: after + chrono::Duration::minutes(20),
                    },
                );
                assert_eq!(m.usage.egress_gb, 0.);
                assert_eq!(m.committed_and_pending().egress_gb, 2.);
                Ok(())
            },
        )?;
        ledger.locked_update(
            || after,
            |m| {
                assert_eq!(m.month, "2027-01");
                assert_eq!(m.committed_and_pending().egress_gb, 2.);
                m.settle("attempt");
                m.settle("attempt");
                assert_eq!(m.usage.egress_gb, 2.);
                assert_eq!(m.usage.class_b_ops, 1);
                Ok(())
            },
        )?;
        assert!(ledger.locked_update(|| before, |_| Ok(())).is_err());
        Ok(())
    }
}

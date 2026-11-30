use crate::{cli::Controller, config::read_json};
use anyhow::{Result, anyhow};
use chrono::Utc;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

pub(crate) fn run(controller: &Controller<'_>, once: bool, interrupted: &AtomicBool) -> Result<()> {
    if once {
        tick(controller)?;
        for name in controller.config.jobs()? {
            controller.maintain(&name);
        }
        return Ok(());
    }
    std::thread::scope(|scope| {
        let (finished, finished_rx) = mpsc::channel();
        if controller.config.service.gcs.credentials_file.is_some() {
            scope.spawn(move || {
                while !interrupted.load(Ordering::Relaxed) {
                    match controller.config.jobs() {
                        Ok(jobs) => {
                            for name in jobs {
                                controller.maintain(&name);
                            }
                        }
                        Err(error) => eprintln!("warning: watchdog maintenance: {error:#}"),
                    }
                    if !finished_rx
                        .recv_timeout(Duration::from_secs(30))
                        .is_err_and(|e| e == mpsc::RecvTimeoutError::Timeout)
                    {
                        break;
                    }
                }
            });
        }
        while !interrupted.load(Ordering::Relaxed) {
            if let Err(error) = tick(controller) {
                eprintln!("{error:#}");
            }
            controller
                .runner
                .sleep(Duration::from_secs(controller.config.service.poll_seconds));
        }
        let _ = finished.send(());
    });
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub(crate) enum Heartbeat {
    Legacy(i64),
    Progress { observed: i64, expires: i64 },
}
impl Heartbeat {
    fn fresh(self, now: i64, threshold: i64) -> bool {
        match self {
            Self::Legacy(t) => t <= now && now.saturating_sub(t) < threshold,
            Self::Progress { observed, expires } => observed <= now && now < expires,
        }
    }
}

pub(crate) fn tick(controller: &Controller<'_>) -> Result<()> {
    let account = controller.account_lock()?;
    let threshold = controller.config.service.heartbeat_seconds as i64;
    let mut stale = Vec::new();
    let mut failures = Vec::new();
    let mut active = false;
    for name in controller.config.jobs()? {
        let run = match controller.config.job(&name) {
            Ok(job) => job.run,
            Err(error) => {
                failures.push(format!("job {name} state unreadable: {error:#}"));
                None
            }
        };
        let Some(run) = run.or_else(|| read_json(&controller.journal(&name)).ok()) else {
            continue;
        };
        active = true;
        let now = Utc::now().timestamp();
        let heartbeat = read_json::<Heartbeat>(&controller.heartbeat(&name, &run));
        if run.expired(now) || !heartbeat.is_ok_and(|time| time.fresh(now, threshold)) {
            stale.push((name, run));
        } else {
            match controller.colab(&name, &run).sessions() {
                Ok(sessions) if sessions.is_empty() => {
                    let usage = controller.colab(&name, &run).usage();
                    failures.push(format!("ORPHAN ALERT: active job {name} has no visible assignment; aggregate usage {usage:?}"));
                }
                Ok(sessions)
                    if sessions
                        .iter()
                        .all(|session| session.name.as_deref() == Some(&name)) => {}
                Ok(sessions) => failures.push(format!(
                    "ORPHAN ALERT: unowned assignments alongside {name}: {sessions:?}"
                )),
                Err(error) => failures.push(format!(
                    "ORPHAN ALERT: cannot inspect Colab assignments for {name}: {error:#}"
                )),
            }
        }
    }
    if !active && let Err(error) = controller.account().verify_stopped() {
        failures.push(format!(
            "ORPHAN ALERT: unowned Colab assignment or usage unavailable: {error:#}"
        ));
    }
    drop(account);
    for (name, run) in stale {
        eprintln!("watchdog: stopping {name} after its wall-clock cap or a stale heartbeat");
        if let Err(error) = controller.reap(&name, &run) {
            failures.push(format!("{error:#}"));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(anyhow!(failures.join("\n")))
    }
}

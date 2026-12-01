use crate::{
    colab::{Colab, CommandRunner, ProcessRunner, Retry, Usage},
    config::{Config, Job, JobSpec, RunState, open_lock, validate_name, write_json},
    quota::Ledger,
    storage::{
        ColabVm, CompleteManifest, Fallthrough, REMOTE, Tier, VmTransport, gcs::GcsStore,
        local::LocalStore,
    },
    watchdog,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

const EXIT_TIMEOUT: u8 = 124;
const EXIT_PAUSED: u8 = 75;
const SHIM_BYTES: &[u8] = include_bytes!("../shim/worker_shim.py");
const USAGE_SAMPLE_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Parser)]
#[command(
    name = "runcolab",
    version,
    about = "Checkpointed, ephemeral Colab jobs"
)]
struct Args {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Save a job definition for subsequent starts.
    Submit {
        job: String,
        #[arg(long, default_value = "G4")]
        gpu: String,
        #[arg(long, default_value_t = 3600)]
        wall_seconds: u64,
        /// Tar archive with the source files at its root.
        #[arg(long)]
        workspace: Option<PathBuf>,
        /// Bash command to prepare dependencies before running the workload.
        #[arg(long)]
        setup: Option<String>,
        #[arg(long, default_value = "checkpoints")]
        checkpoint_dir: String,
        #[arg(long)]
        milestone_dir: Option<String>,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Provision, restore, and supervise a fresh VM in the foreground.
    Start { job: String },
    /// Request a cooperative checkpoint and verify that Colab stops billing.
    Stop { job: String },
    /// Show tracked job state and the account's live assignments and compute usage.
    Status { job: Option<String> },
    /// Show the current or most recently saved worker log.
    Logs { job: String },
    /// Pull, verify, and delete committed GCS milestones.
    Drain { job: String },
    /// Show the current UTC month's integrated GCS ledger.
    Quota,
    /// Require an empty assignment list and zero compute-unit burn.
    VerifyStopped { job: Option<String> },
    /// Check heartbeats and wall clocks, terminating orphaned assignments.
    Watchdog {
        #[arg(long)]
        once: bool,
    },
}

pub fn run() -> Result<u8> {
    let args = Args::parse();
    let config = Config::load()?;
    dispatch(args, &config, &ProcessRunner)
}

fn dispatch(args: Args, config: &Config, runner: &dyn CommandRunner) -> Result<u8> {
    let service = Controller {
        config,
        runner,
        retry: Retry::default(),
    };
    match args.command {
        Commands::Submit {
            job,
            command,
            gpu,
            wall_seconds,
            workspace,
            setup,
            checkpoint_dir,
            milestone_dir,
        } => {
            service.submit(
                &job,
                JobSpec {
                    command,
                    gpu,
                    wall_seconds,
                    workspace,
                    setup,
                    checkpoint_dir,
                    milestone_dir,
                },
            )?;
            println!("Submitted {job}");
        }
        Commands::Start { job } => {
            static SIGNAL: AtomicBool = AtomicBool::new(false);
            ctrlc::set_handler(|| SIGNAL.store(true, Ordering::Relaxed))?;
            return service.start(&job, &SIGNAL);
        }
        Commands::Stop { job } => {
            service.stop(&job)?;
            println!("Verified {job} stopped and account compute burn is zero");
        }
        Commands::Status { job } => {
            let jobs = match &job {
                Some(job) => vec![config.job(job)?],
                None => config
                    .jobs()?
                    .into_iter()
                    .map(|job| config.job(&job))
                    .collect::<Result<_>>()?,
            };
            let colab = jobs
                .iter()
                .find_map(|job| job.run.as_ref().map(|run| service.colab(&job.name, run)))
                .unwrap_or_else(|| service.account());
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "jobs": jobs, "sessions": colab.sessions()?, "usage": colab.usage()?
                }))?
            );
        }
        Commands::Logs { job } => service.logs(&job)?,
        Commands::Drain { job } => {
            config.job(&job)?;
            let store = GcsStore::open(&config.service.gcs, &config.root)?;
            let count = store.drain(&job, &LocalStore::new(&config.local_dir))?;
            println!("Drained {count} checkpoint(s)");
        }
        Commands::Quota => {
            let ledger = Ledger::new(&config.root).snapshot()?;
            eprintln!(
                "GCS quota gate: {:?}",
                ledger.committed_and_pending().gate()
            );
            println!("{}", serde_json::to_string_pretty(&ledger)?);
        }
        Commands::VerifyStopped { job } => {
            let _lock = service.account_lock()?;
            let state = job.as_deref().map(|job| config.job(job)).transpose()?;
            let colab = state
                .as_ref()
                .and_then(|job| job.run.as_ref().map(|run| service.colab(&job.name, run)))
                .unwrap_or_else(|| service.account());
            if let Some(run) = state.as_ref().and_then(|j| j.run.as_ref()) {
                colab.verify_target_stopped(run)?;
            } else {
                colab
                    .verify_stopped()
                    .context("ORPHAN ALERT: cannot verify zero compute burn")?;
            }
            println!("Verified zero active assignments and zero compute burn");
        }
        Commands::Watchdog { once } => {
            static SIGNAL: AtomicBool = AtomicBool::new(false);
            ctrlc::set_handler(|| SIGNAL.store(true, Ordering::Relaxed))?;
            watchdog::run(&service, once, &SIGNAL)?;
        }
    }
    Ok(0)
}

pub(crate) struct Controller<'a> {
    pub config: &'a Config,
    pub runner: &'a dyn CommandRunner,
    pub retry: Retry,
}

#[derive(Serialize)]
struct UsageRecord<'a> {
    timestamp: DateTime<Utc>,
    job: &'a str,
    run_id: &'a str,
    phase: &'a str,
    #[serde(flatten)]
    usage: Usage,
}

impl UsageRecord<'_> {
    fn append(&self, path: &Path) -> Result<()> {
        let mut line = serde_json::to_vec(self)?;
        line.push(b'\n');
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(path)?;
        fs2::FileExt::lock_exclusive(&file)?;
        file.write_all(&line)?;
        file.sync_data()?;
        Ok(())
    }
}

#[derive(Serialize)]
struct WorkerConfig<'a> {
    command: &'a [String],
    setup: &'a Option<String>,
    checkpoint_dir: &'a str,
    milestone_dir: &'a Option<String>,
    deadline: i64,
    training_deadline: i64,
    pause_seconds: u64,
}

#[derive(Deserialize)]
struct WorkerStatus {
    done: Option<WorkerExit>,
    checkpoints: Vec<Published>,
}

#[derive(Deserialize)]
struct WorkerExit {
    code: u8,
    #[serde(default)]
    pause_checkpoint: Option<CompleteManifest>,
}

#[derive(Deserialize)]
struct Published {
    tier: Tier,
    manifest: CompleteManifest,
}

impl Controller<'_> {
    pub(crate) fn colab(&self, job: &str, run: &RunState) -> Colab<'_> {
        Colab::new(
            self.runner,
            &self.config.service.colab,
            self.config.session_config(job, run),
        )
    }

    pub(crate) fn account(&self) -> Colab<'_> {
        Colab::new(
            self.runner,
            &self.config.service.colab,
            self.config.account_config(),
        )
    }

    pub(crate) fn account_lock(&self) -> Result<File> {
        let lock = open_lock(&self.config.root.join("account.lock"))?;
        fs2::FileExt::lock_exclusive(&lock)?;
        Ok(lock)
    }

    fn job_lock(&self, job: &str) -> Result<File> {
        validate_name(job)?;
        open_lock(&self.config.run_dir(job).join("job.lock"))
    }

    fn submit(&self, name: &str, mut spec: JobSpec) -> Result<()> {
        let lock = self.job_lock(name)?;
        fs2::FileExt::try_lock_exclusive(&lock).context("job is in use")?;
        ensure!(
            !self.config.job_path(name)?.exists(),
            "job {name} already exists"
        );
        ensure!(
            !spec.command.is_empty() && !spec.command[0].is_empty(),
            "workload command is empty"
        );
        ensure!(
            (1..=31_536_000).contains(&spec.wall_seconds),
            "wall_seconds must be between 1 and 31536000"
        );
        ensure!(
            !spec.gpu.is_empty() && spec.gpu.bytes().all(|b| b.is_ascii_alphanumeric()),
            "invalid GPU type"
        );
        for path in std::iter::once(&spec.checkpoint_dir).chain(spec.milestone_dir.iter()) {
            ensure!(
                !path.is_empty()
                    && Path::new(path)
                        .components()
                        .all(|c| matches!(c, Component::Normal(_))),
                "checkpoint paths must be relative to the VM workspace"
            );
        }
        ensure!(
            spec.milestone_dir.as_ref() != Some(&spec.checkpoint_dir),
            "milestone_dir must differ from checkpoint_dir"
        );
        if let Some(path) = &mut spec.workspace {
            *path = fs::canonicalize(&*path).context("workspace archive unavailable")?;
            ensure!(path.is_file(), "workspace must be a tar archive");
        }
        self.config.save(&Job {
            name: name.into(),
            spec,
            run: None,
            last_exit: None,
            latest_hot: None,
        })
    }

    pub(crate) fn heartbeat(&self, name: &str, run: &RunState) -> PathBuf {
        self.config
            .run_dir(name)
            .join(format!("heartbeat-{}", run.id))
    }

    fn pause_path(&self, name: &str, run: &RunState) -> PathBuf {
        self.config.run_dir(name).join(format!("pause-{}", run.id))
    }

    fn progress(&self, name: &str, run: &RunState, budget: Duration) -> Result<()> {
        let now = Utc::now().timestamp();
        let ttl = budget
            .as_secs()
            .max(self.config.service.heartbeat_seconds)
            .min(i64::MAX as u64) as i64;
        write_json(
            &self.heartbeat(name, run),
            &crate::watchdog::Heartbeat::Progress {
                observed: now,
                expires: now.saturating_add(ttl).min(run.deadline),
            },
        )
    }

    pub(crate) fn journal(&self, name: &str) -> PathBuf {
        self.config.run_dir(name).join("ownership.json")
    }

    fn preflight_lock(&self, name: &str) -> Result<File> {
        validate_name(name)?;
        let lock = open_lock(&self.config.run_dir(name).join("preflight.lock"))?;
        fs2::FileExt::lock_exclusive(&lock)?;
        Ok(lock)
    }

    fn report_usage(&self, name: &str, run: &RunState, phase: &str, usage: Usage) {
        let record = UsageRecord {
            timestamp: Utc::now(),
            job: name,
            run_id: &run.id,
            phase,
            usage,
        };
        eprintln!(
            "Colab usage {name} [{phase}] | {:.2} CU remaining | {:.2} CU/hr | {} active",
            usage.balance, usage.rate, usage.active_assignments
        );
        let path = &self.config.usage_log;
        if let Err(error) = record.append(path) {
            eprintln!(
                "warning: could not append Colab usage to {}: {error:#}",
                path.display()
            );
        }
    }

    fn sample_usage(&self, name: &str, run: &RunState) -> Result<Usage> {
        let mut colab = self.colab(name, run);
        colab.command_timeout = Duration::from_secs(5);
        colab.verify_owner(run)?;
        let usage = colab.usage()?;
        colab.verify_owner(run)?;
        Ok(usage)
    }

    fn start(&self, name: &str, interrupted: &AtomicBool) -> Result<u8> {
        let preflight = self.preflight_lock(name)?;
        let job_lock = self.job_lock(name)?;
        fs2::FileExt::try_lock_exclusive(&job_lock).context("job controller is already running")?;
        let mut job = self.config.job(name)?;
        ensure!(
            job.run.is_none() && !self.journal(name).exists(),
            "previous run is unverified; run `runcolab stop {name}` before starting again"
        );
        let now = Utc::now();
        let mut run = RunState {
            allocation_confirmed: false,
            principal: Some(self.account().principal()?),
            endpoint: None,
            id: format!(
                "{}-{}",
                now.timestamp_nanos_opt().context("invalid system clock")?,
                std::process::id()
            ),
            deadline: now.timestamp() + job.spec.wall_seconds as i64,
        };
        let colab = self.colab(name, &run);
        let account_lock = self.account_lock()?;
        for other in self.config.jobs()? {
            if other != name {
                ensure!(
                    self.config.job(&other)?.run.is_none() && !self.journal(&other).exists(),
                    "job {other} already owns the Colab account"
                );
            }
        }
        let usage = self
            .account()
            .verify_stopped()
            .context("provisioning requires an idle Colab account")?;
        colab.verify_owner(&run)?;
        if interrupted.load(Ordering::Relaxed) {
            return Ok(130);
        }
        remaining(run.deadline)?;
        let heartbeat = self.heartbeat(name, &run);
        write_json(&heartbeat, &Utc::now().timestamp())?;
        write_json(&self.journal(name), &run)?;
        job.run = Some(run.clone());
        job.last_exit = None;
        self.config.save(&job)?;
        self.report_usage(name, &run, "start", usage);

        drop(preflight);
        // Every failure from this point, including ambiguous provisioning, enters teardown.
        let (shutdown, shutdown_rx) = mpsc::channel();
        let (result, cleaned) = std::thread::scope(|scope| {
            let (usage_done, usage_rx) = mpsc::channel();
            let timer_run = run.clone();
            scope.spawn(move || {
                let time = remaining(timer_run.deadline).unwrap_or_default();
                if shutdown_rx.recv_timeout(time) == Err(mpsc::RecvTimeoutError::Timeout)
                    && let Err(error) = self.teardown(name, &timer_run)
                {
                    eprintln!("{error:#}");
                }
            });
            let (maintenance_done, maintenance_rx) = mpsc::channel();
            if self.config.service.gcs.credentials_file.is_some() {
                scope.spawn(move || {
                    while maintenance_rx
                        .recv_timeout(Duration::from_secs(30))
                        .is_err_and(|e| e == mpsc::RecvTimeoutError::Timeout)
                    {
                        self.maintain(name);
                    }
                });
            }
            let provision = remaining(run.deadline).and_then(|remaining| {
                colab.verify_owner(&run)?;
                colab.provision(name, &job.spec.gpu, remaining.min(Duration::from_secs(90)))
            });
            run.endpoint = colab.saved_endpoint(name);
            run.allocation_confirmed = provision.is_ok() && run.endpoint.is_some();
            let journal = write_json(&self.journal(name), &run);
            job.run = Some(run.clone());
            drop(account_lock);
            let result = journal.and(provision).and_then(|()| {
                ensure!(
                    run.endpoint.is_some(),
                    "provisioning returned without a saved endpoint"
                );
                write_json(&heartbeat, &Utc::now().timestamp())?;
                self.config.save(&job)?;
                let sampling_run = run.clone();
                scope.spawn(move || {
                    while usage_rx.recv_timeout(USAGE_SAMPLE_INTERVAL)
                        == Err(mpsc::RecvTimeoutError::Timeout)
                    {
                        let sample = self.sample_usage(name, &sampling_run);
                        if usage_rx.try_recv() != Err(mpsc::TryRecvError::Empty) {
                            break;
                        }
                        match sample {
                            Ok(usage) => self.report_usage(name, &sampling_run, "running", usage),
                            Err(error) => eprintln!(
                                "warning: could not sample Colab usage for {name}: {error:#}"
                            ),
                        }
                    }
                });
                self.run_job(&mut job, &run, &colab, interrupted)
            });
            let _ = usage_done.send(());
            let cleaned = self.teardown(name, &run);
            let _ = shutdown.send(());
            let _ = maintenance_done.send(());
            (result, cleaned)
        });
        let cleaned = cleaned.map(|usage| {
            if let Some(usage) = usage {
                self.report_usage(name, &run, "end", usage);
            }
        });
        match (result, cleaned) {
            (Ok(code), Ok(())) => {
                if code == EXIT_TIMEOUT {
                    eprintln!("timeout; last durable hot step {:?}", job.latest_hot);
                }
                job.run = None;
                job.last_exit = Some(i32::from(code));
                self.config.save(&job)?;
                fs::remove_file(self.journal(name))?;
                let _ = fs::remove_file(&heartbeat);
                let _ = fs::remove_file(self.pause_path(name, &run));
                self.maintain(name);
                Ok(code)
            }
            (Err(error), Ok(())) => {
                job.run = None;
                let expired = run.expired(Utc::now().timestamp());
                job.last_exit = Some(if expired { i32::from(EXIT_TIMEOUT) } else { 1 });
                self.config.save(&job)?;
                fs::remove_file(self.journal(name))?;
                let _ = fs::remove_file(&heartbeat);
                let _ = fs::remove_file(self.pause_path(name, &run));
                if expired {
                    eprintln!(
                        "{name}: job wall-clock deadline expired ({error:#}); last durable hot step {:?}",
                        job.latest_hot
                    );
                    Ok(EXIT_TIMEOUT)
                } else {
                    Err(error.context(format!(
                        "billing stop verified; last durable hot step {:?}",
                        job.latest_hot
                    )))
                }
            }
            (result, Err(error)) => Err(match result {
                Ok(_) => error,
                Err(workload) => anyhow!("{error:#}; workload error: {workload:#}"),
            }),
        }
    }

    fn run_job(
        &self,
        job: &mut Job,
        run: &RunState,
        colab: &Colab<'_>,
        interrupted: &AtomicBool,
    ) -> Result<u8> {
        let name = job.name.clone();
        let vm = ColabVm { colab, job: &name };
        let settings = &self.config.service;
        let scratch = tempfile::tempdir()?;
        let spec = scratch.path().join("job.json");
        let shim = scratch.path().join("worker_shim.py");
        let budget = || {
            remaining(run.deadline)
                .map(|time| time.min(Duration::from_secs(settings.transfer_seconds)))
        };
        let transfer = self.store();
        fs::write(&shim, SHIM_BYTES)?;
        let windows = ShutdownWindows::new(job.spec.wall_seconds, settings);
        write_json(
            &spec,
            &WorkerConfig {
                command: &job.spec.command,
                setup: &job.spec.setup,
                checkpoint_dir: &job.spec.checkpoint_dir,
                milestone_dir: &job.spec.milestone_dir,
                deadline: run.deadline - (windows.transfer + windows.verify) as i64,
                training_deadline: run.deadline
                    - (windows.transfer + windows.verify + windows.bundle) as i64,
                pause_seconds: windows.step,
            },
        )?;
        let stop_requested =
            || interrupted.load(Ordering::Relaxed) || self.pause_path(&name, run).exists();
        for (path, target) in [(&shim, "worker_shim.py"), (&spec, "job.json")] {
            if stop_requested() {
                return Ok(130);
            }
            vm.put(path, target, budget()?)?;
            write_json(&self.heartbeat(&name, run), &Utc::now().timestamp())?;
        }
        if let Some(path) = &job.spec.workspace {
            self.progress(&name, run, budget()?)?;
            vm.put(path, "workspace.tar", budget()?)?;
        }
        self.progress(&name, run, budget()?)?;
        vm.shim(&["bootstrap"], budget()?)?;
        self.progress(&name, run, budget()?)?;
        transfer.restore(&name, job.latest_hot, &vm, budget()?)?;
        if stop_requested() {
            return Ok(130);
        }
        vm.shim(&["launch"], budget()?.min(Duration::from_secs(20)))?;
        let result = self.monitor(job, run, &vm, &transfer, &stop_requested);
        if let Ok(time) = remaining(run.deadline) {
            let log = tempfile::NamedTempFile::new_in(self.config.run_dir(&name))?;
            if vm
                .get("worker.log", log.path(), time.min(Duration::from_secs(5)))
                .is_ok()
            {
                log.persist(self.config.run_dir(&name).join("worker.log"))?;
            }
        }
        result
    }

    fn monitor(
        &self,
        job: &mut Job,
        run: &RunState,
        vm: &ColabVm<'_>,
        store: &Fallthrough,
        stop_requested: &dyn Fn() -> bool,
    ) -> Result<u8> {
        let settings = &self.config.service;
        let mut pause_until = None;
        let mut last_hot = None;
        let mut last_local = None;
        let mut pending_acks = std::collections::BTreeSet::new();
        let mut failures = 0;
        let mut milestones = std::collections::BTreeSet::new();
        loop {
            let effective = pause_until.unwrap_or(run.deadline).min(run.deadline);
            let Some(time) = remaining(effective).ok() else {
                eprintln!(
                    "warning: {} reached its wall-clock or cooperative pause deadline",
                    job.name
                );
                return Ok(EXIT_TIMEOUT);
            };
            if pause_until.is_none() && stop_requested() {
                vm.shim(&["pause"], time.min(Duration::from_secs(15)))?;
                pause_until = Some(Utc::now().timestamp() + settings.pause_budget());
            }
            let outcome = (|| -> Result<Option<u8>> {
                let out = vm.shim(&["inspect"], time.min(Duration::from_secs(15)))?;
                let state: WorkerStatus =
                    serde_json::from_str(out.trim()).context("invalid worker status")?;
                self.progress(&job.name, run, Duration::ZERO)?;
                let deadline = pause_until.unwrap_or(run.deadline).min(run.deadline);
                let budget = || {
                    remaining(deadline)
                        .map(|time| time.min(Duration::from_secs(settings.transfer_seconds)))
                };
                let hot = state
                    .checkpoints
                    .iter()
                    .filter(|entry| entry.tier == Tier::Hot)
                    .max_by_key(|entry| entry.manifest.step);
                if let Some(entry) = hot {
                    let step = entry.manifest.step;
                    let mirror = state.done.is_some()
                        || last_local
                            .is_none_or(|n| step.saturating_sub(n) >= settings.local_every_steps)
                        || store.remote.as_ref().is_some_and(|r| r.needs_local_copy());
                    if mirror || last_hot != Some(step) {
                        self.progress(&job.name, run, budget()?)?;
                    }
                    if mirror && last_local != Some(step) {
                        use crate::storage::CheckpointStore;
                        store.local.publish(
                            &job.name,
                            Tier::Hot,
                            &entry.manifest,
                            vm,
                            budget()?,
                        )?;
                        last_local = Some(step);
                    }
                    if last_hot != Some(step) {
                        if store.remote.is_some() || !mirror {
                            store.publish(&job.name, Tier::Hot, &entry.manifest, vm, budget()?)?;
                        }
                        job.latest_hot = Some(step);
                        self.config.save(job)?;
                        last_hot = Some(step);
                        pending_acks.insert(("hot", step));
                    }
                }
                for entry in state
                    .checkpoints
                    .iter()
                    .filter(|entry| entry.tier == Tier::Drain)
                {
                    let step = entry.manifest.step;
                    if !milestones.contains(&step) {
                        self.progress(&job.name, run, budget()?)?;
                        store.publish(&job.name, Tier::Drain, &entry.manifest, vm, budget()?)?;
                        milestones.insert(step);
                        pending_acks.insert(("drain", step));
                    }
                }
                pending_acks.retain(|(tier, step)| {
                    budget()
                        .and_then(|time| {
                            vm.shim(
                                &["ack", tier, &step.to_string()],
                                time.min(Duration::from_secs(10)),
                            )
                        })
                        .is_err()
                });
                if state.done.is_some() && !pending_acks.is_empty() && failures < 2 {
                    bail!("VM outbox acknowledgement pending");
                }
                if let Some(done) = state.done {
                    if done.code == EXIT_PAUSED {
                        let expected = done
                            .pause_checkpoint
                            .as_ref()
                            .context("checkpoint loss: pause missing final manifest")?;
                        ensure!(
                            hot.is_some_and(|h| &h.manifest == expected)
                                && store.local.contains(&job.name, Tier::Hot, expected)?,
                            "checkpoint loss: final pause checkpoint is not durable"
                        );
                    }
                    if done.code != 0 && done.code != EXIT_PAUSED {
                        eprintln!(
                            "{} worker exited {}; use `runcolab logs {}` for details",
                            job.name, done.code, job.name
                        );
                    }
                    return Ok(Some(done.code));
                }
                Ok(None)
            })();
            match outcome {
                Ok(Some(code)) => return Ok(code),
                Ok(None) => failures = 0,
                Err(error) => {
                    failures += 1;
                    if failures >= 3 {
                        return Err(error.context("supervision failed after retries"));
                    }
                    eprintln!("retrying worker supervision: {error:#}");
                }
            }
            if let Ok(time) = remaining(effective) {
                self.runner
                    .sleep(time.min(Duration::from_secs(settings.poll_seconds)));
            }
        }
    }

    fn store(&self) -> Fallthrough {
        let remote = match GcsStore::open(&self.config.service.gcs, &self.config.root) {
            Ok(store) => Some(Box::new(store) as Box<dyn crate::storage::CheckpointStore>),
            Err(error) => {
                eprintln!("warning: GCS unavailable ({error:#}); using local direct transfer");
                None
            }
        };
        Fallthrough {
            local: LocalStore::with_retention(
                &self.config.local_dir,
                self.config.service.local_keep_last,
            ),
            remote,
        }
    }

    pub(crate) fn maintain(&self, name: &str) {
        if self.config.service.gcs.credentials_file.is_none() {
            return;
        }
        let result = GcsStore::open(&self.config.service.gcs, &self.config.root)
            .and_then(|store| store.maintain(name, &LocalStore::new(&self.config.local_dir)));
        if let Err(error) = result {
            eprintln!("warning: GCS maintenance for {name}: {error:#}");
        }
    }

    fn stop(&self, name: &str) -> Result<()> {
        let preflight = self.preflight_lock(name)?;
        let job_lock = self.job_lock(name)?;
        let mut locked = fs2::FileExt::try_lock_exclusive(&job_lock).is_ok();
        let job = match self.config.job(name) {
            Ok(job) => job,
            Err(error) => {
                let run: RunState =
                    crate::config::read_json(&self.journal(name)).with_context(|| {
                        format!("cannot recover ownership of unreadable job {name}: {error:#}")
                    })?;
                drop(preflight);
                self.finish_teardown(name, &run)?;
                if locked {
                    fs::remove_file(self.journal(name))?;
                }
                return Err(
                    error.context("billing stop verified; final checkpoint state unreadable")
                );
            }
        };
        drop(preflight);
        let Some(run) = job.run else {
            ensure!(
                locked,
                "job is currently provisioning or finalizing; retry stop"
            );
            if self.journal(name).exists() {
                let run = crate::config::read_json(&self.journal(name))?;
                self.finish_teardown(name, &run)?;
                fs::remove_file(self.journal(name))?;
                return Ok(());
            }
            let _account = self.account_lock()?;
            self.account().verify_stopped()?;
            return Ok(());
        };
        if let Err(e) = write_json(&self.pause_path(name, &run), &true) {
            eprintln!("warning: local pause request failed: {e:#}");
        }
        let colab = self.colab(name, &run);
        colab.verify_owner(&run)?;
        let vm = ColabVm {
            colab: &colab,
            job: name,
        };
        if let Ok(time) = remaining(run.deadline) {
            // Notify the VM independently of the controller, which may be in a large transfer.
            let _ = vm.shim(&["pause"], time.min(Duration::from_secs(10)));
        }
        let wait_until =
            (Utc::now().timestamp() + self.config.service.pause_budget()).min(run.deadline);
        while let Ok(time) = remaining(wait_until) {
            let observed = match self.config.job(name) {
                Ok(job) => job,
                Err(e) => {
                    self.teardown(name, &run)?;
                    return Err(e.context("billing stop verified; checkpoint state unreadable"));
                }
            };
            if observed.run.is_none() {
                ensure!(
                    matches!(observed.last_exit, Some(0 | 75 | 130)),
                    "billing stop verified; worker or checkpoint failed (exit {:?}, last durable step {:?})",
                    observed.last_exit,
                    observed.latest_hot
                );
                return Ok(());
            }
            if observed
                .run
                .as_ref()
                .is_some_and(|observed| observed.id != run.id)
            {
                bail!("job has already started a different run");
            }
            match fs2::FileExt::try_lock_exclusive(&job_lock) {
                Ok(()) => {
                    locked = true;
                    let mut observed = match self.config.job(name) {
                        Ok(job) => job,
                        Err(e) => {
                            self.finish_teardown(name, &run)?;
                            return Err(e.context("billing stopped; checkpoint state unreadable"));
                        }
                    };
                    if observed
                        .run
                        .as_ref()
                        .is_none_or(|active| active.id != run.id)
                    {
                        return Ok(());
                    }
                    let status = vm
                        .shim(&["inspect"], time.min(Duration::from_secs(10)))
                        .and_then(|out| {
                            serde_json::from_str::<WorkerStatus>(&out)
                                .context("invalid worker status")
                        });
                    match status {
                        Ok(state) if state.done.is_some() => {
                            let code = state.done.as_ref().unwrap().code;
                            let store = self.store();
                            let salvage =
                                self.salvage(&mut observed, &vm, &store.local, state, wait_until);
                            self.reap_locked(
                                observed,
                                &run,
                                if salvage.is_ok() { code } else { 1 },
                            )?;
                            salvage.context("billing stop verified; checkpoint recovery failed")?;
                            ensure!(
                                matches!(code, 0 | 75 | 130),
                                "billing stop verified; workload exited {code}"
                            );
                            return Ok(());
                        }
                        Ok(_) => self.runner.sleep(time.min(Duration::from_secs(2))),
                        Err(error) => {
                            eprintln!(
                                "warning: could not recover worker status for {name}: {error:#}"
                            );
                            self.reap_locked(observed, &run, 1)?;
                            return Err(error.context(
                                "billing stop verified; checkpoint recovery unavailable",
                            ));
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    self.runner.sleep(time.min(Duration::from_secs(2)))
                }
                Err(error) => return Err(error.into()),
            }
        }
        if locked {
            match self.config.job(name) {
                Ok(job) => self.reap_locked(job, &run, EXIT_TIMEOUT)?,
                Err(error) => {
                    self.finish_teardown(name, &run)?;
                    return Err(
                        error.context("billing stop verified; final checkpoint state unreadable")
                    );
                }
            }
        } else {
            self.reap(name, &run)?;
        }
        bail!(
            "billing stop verified at deadline; final pause checkpoint unconfirmed; last durable hot step {:?}",
            self.config.job(name)?.latest_hot
        )
    }

    fn salvage(
        &self,
        job: &mut Job,
        vm: &ColabVm<'_>,
        local: &LocalStore,
        state: WorkerStatus,
        deadline: i64,
    ) -> Result<()> {
        use crate::storage::CheckpointStore;
        let hot = state
            .checkpoints
            .iter()
            .filter(|p| p.tier == Tier::Hot)
            .max_by_key(|p| p.manifest.step);
        for entry in hot
            .into_iter()
            .chain(state.checkpoints.iter().filter(|p| p.tier == Tier::Drain))
        {
            local.publish(
                &job.name,
                entry.tier,
                &entry.manifest,
                vm,
                remaining(deadline)?,
            )?;
            if entry.tier == Tier::Hot {
                job.latest_hot = Some(entry.manifest.step);
            }
        }
        if let Some(done) = state.done
            && done.code == EXIT_PAUSED
        {
            let expected = done
                .pause_checkpoint
                .context("pause missing final checkpoint")?;
            ensure!(
                hot.is_some_and(|h| h.manifest == expected)
                    && local.contains(&job.name, Tier::Hot, &expected)?,
                "pause checkpoint unavailable"
            );
        }
        Ok(())
    }

    pub(crate) fn reap(&self, name: &str, run: &RunState) -> Result<()> {
        let job_lock = self.job_lock(name)?;
        if fs2::FileExt::try_lock_exclusive(&job_lock).is_ok() {
            let code = if run.expired(Utc::now().timestamp()) {
                EXIT_TIMEOUT
            } else {
                1
            };
            match self.config.job(name) {
                Ok(job) => self.reap_locked(job, run, code),
                Err(_) => {
                    self.finish_teardown(name, run)?;
                    if self.journal(name).exists() {
                        fs::remove_file(self.journal(name))?;
                    }
                    Ok(())
                }
            }
        } else {
            // Only the foreground owner writes job state while it holds the job lock.
            self.teardown(name, run).map(|_| ())
        }
    }

    fn reap_locked(&self, mut job: Job, run: &RunState, code: u8) -> Result<()> {
        if job.run.as_ref().is_some_and(|active| active.id != run.id)
            || job.run.is_none() && !self.journal(&job.name).exists()
        {
            return Ok(());
        }
        self.finish_teardown(&job.name, run)?;
        job.run = None;
        job.last_exit = Some(i32::from(code));
        self.config.save(&job)?;
        if self.journal(&job.name).exists() {
            fs::remove_file(self.journal(&job.name))?;
        }
        let _ = fs::remove_file(self.heartbeat(&job.name, run));
        let _ = fs::remove_file(self.pause_path(&job.name, run));
        Ok(())
    }

    fn finish_teardown(&self, name: &str, run: &RunState) -> Result<()> {
        if let Some(usage) = self.teardown(name, run)? {
            self.report_usage(name, run, "end", usage);
        }
        Ok(())
    }

    fn teardown(&self, name: &str, run: &RunState) -> Result<Option<Usage>> {
        let _lock = self.account_lock()?;
        if self.journal(name).exists() {
            let owner: RunState = match crate::config::read_json(&self.journal(name)) {
                Ok(owner) => owner,
                Err(error) => {
                    eprintln!("warning: ownership journal unreadable: {error:#}");
                    run.clone()
                }
            };
            if owner.id != run.id {
                return Ok(None);
            }
            return self
                .colab(name, &owner)
                .stop_and_verify(name, &owner, self.retry)
                .map(Some);
        }
        // A concurrent reaper may already have verified and retired this run.
        if self
            .config
            .job(name)
            .is_ok_and(|job| job.run.as_ref().is_none_or(|r| r.id != run.id))
        {
            return Ok(None);
        }
        self.colab(name, run)
            .stop_and_verify(name, run, self.retry)
            .map(Some)
    }

    fn logs(&self, name: &str) -> Result<()> {
        let job = self.config.job(name)?;
        if let Some(run) = job.run.as_ref() {
            let colab = self.colab(name, run);
            let vm = ColabVm {
                colab: &colab,
                job: name,
            };
            if let Ok(out) = vm.command(
                &["tail", "-c", "1048576", &format!("{REMOTE}/worker.log")],
                Duration::from_secs(15),
            ) {
                print!("{out}");
                return Ok(());
            }
        }
        let path = self.config.run_dir(name).join("worker.log");
        let mut file =
            File::open(&path).with_context(|| format!("no saved log at {}", path.display()))?;
        std::io::copy(&mut file, &mut std::io::stdout().lock())?;
        Ok(())
    }
}

struct ShutdownWindows {
    step: u64,
    bundle: u64,
    transfer: u64,
    verify: u64,
}
impl ShutdownWindows {
    fn new(wall: u64, cfg: &crate::config::ServiceConfig) -> Self {
        // Short jobs scale their grace periods; long jobs get the full configured windows.
        Self {
            step: cfg.pause_seconds.min((wall / 8).max(1)),
            bundle: cfg.bundle_seconds.min(wall / 8),
            transfer: cfg.transfer_seconds.min(wall / 4),
            verify: cfg.verify_seconds.min(wall / 8),
        }
    }
}

fn remaining(deadline: i64) -> Result<Duration> {
    let ms = deadline
        .saturating_mul(1000)
        .saturating_sub(Utc::now().timestamp_millis());
    ensure!(ms > 0, "job wall-clock deadline expired");
    Ok(Duration::from_millis(ms as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        colab::{Invocation, Output},
        config::ServiceConfig,
    };
    use std::{collections::BTreeMap, sync::Mutex};

    struct Runtime {
        state: Mutex<FakeState>,
        worker_code: u8,
        provisioning_error: bool,
        checkpoint: Option<CompleteManifest>,
    }

    #[derive(Default)]
    struct FakeState {
        active: bool,
        inspect_failures: usize,
        ack_failures: usize,
        burn_override: Option<(&'static str, u64)>,
        calls: Vec<String>,
        configs: Vec<PathBuf>,
        restored: bool,
        waiting_for_pause: bool,
    }

    impl CommandRunner for Runtime {
        fn run(&self, invocation: Invocation<'_>) -> Result<Output> {
            assert!(Path::new(&invocation.args[2]).parent().unwrap().is_dir());
            let mut state = self.state.lock().unwrap();
            let verb = invocation.args[3].to_str().unwrap();
            let mut output = Output {
                code: 0,
                stdout: String::new(),
                stderr: String::new(),
            };
            state.calls.push(verb.into());
            match verb {
                "whoami" => output.stdout = "Email: fixture@example.org".into(),
                "new" => {
                    write_json(
                        Path::new(&invocation.args[2]),
                        &serde_json::json!({"train":{"endpoint":"abc"}}),
                    )?;
                    state.configs.push(PathBuf::from(&invocation.args[2]));
                    assert_eq!(invocation.args[4..], ["-s", "train", "--gpu", "G4"]);
                    state.active = true;
                    if self.provisioning_error {
                        bail!("simulated provisioning timeout");
                    }
                }
                "stop" => state.active = false,
                "sessions" => {
                    output.stdout = if state.active {
                        "[train] abc | Hardware: G4 | Shape: Standard | Variant: GPU".into()
                    } else {
                        "[colab] No active sessions found on server.".into()
                    };
                }
                "usage" => {
                    let (rate, count) = if state.active {
                        ("3.00", 1)
                    } else {
                        ("0.00", 0)
                    };
                    let (rate, count) = state.burn_override.unwrap_or((rate, count));
                    output.stdout = format!(
                        "Current balance: 200.00 compute units\nUsage rate: {rate}/hr\nActive assignments: {count}"
                    );
                }
                "ssh" => {
                    ensure!(state.active, "ssh without an assignment");
                    let command = invocation.args.last().unwrap().to_str().unwrap();
                    if command.contains("'inspect'") {
                        state.calls.push("inspect".into());
                        if state.inspect_failures > 0 {
                            state.inspect_failures -= 1;
                            bail!("transient inspect failure");
                        }
                        let checkpoints = self
                            .checkpoint
                            .as_ref()
                            .map(|manifest| {
                                vec![serde_json::json!({"tier":"hot","manifest":manifest})]
                            })
                            .unwrap_or_default();
                        let done = (!state.waiting_for_pause)
                            .then(|| serde_json::json!({"code":self.worker_code,"pause_checkpoint":self.checkpoint}));
                        output.stdout = serde_json::to_string(&serde_json::json!({
                            "done":done,"checkpoints":checkpoints
                        }))?;
                    }
                    if command.contains("'ack'") {
                        state.calls.push("ack".into());
                        if state.ack_failures > 0 {
                            state.ack_failures -= 1;
                            bail!("lost ack");
                        }
                    }
                    if command.contains("'pause'") {
                        state.calls.push("pause".into());
                        state.waiting_for_pause = false;
                    }
                    if command.contains("'restore'") {
                        state.restored = true;
                    }
                    if let Some(path) = invocation.output {
                        if command.ends_with("bundle.tar'") {
                            fs::write(path, b"opaque checkpoint bundle")?;
                        } else if command.ends_with("COMPLETE.json'") {
                            write_json(path, self.checkpoint.as_ref().unwrap())?;
                        } else {
                            fs::write(path, b"worker log")?;
                        }
                    }
                }
                other => panic!("unexpected Colab command {other}"),
            }
            Ok(output)
        }

        fn sleep(&self, delay: Duration) {
            std::thread::sleep(delay.min(Duration::from_millis(10)));
        }
    }

    fn config(root: &Path) -> Config {
        Config {
            root: root.join("config"),
            local_dir: root.join("durable"),
            usage_log: root.join("usage.jsonl"),
            service: ServiceConfig::default(),
        }
    }

    fn controller<'a>(config: &'a Config, runner: &'a Runtime) -> Controller<'a> {
        Controller {
            config,
            runner,
            retry: Retry {
                attempts: 3,
                backoff: Duration::ZERO,
            },
        }
    }

    fn fixture_checkpoint() -> CompleteManifest {
        use sha2::Digest;
        let data = b"opaque checkpoint bundle";
        CompleteManifest {
            step: 7,
            files: BTreeMap::from([(
                "bundle.tar".into(),
                crate::storage::FileDigest {
                    size: data.len() as u64,
                    sha256: hex::encode(sha2::Sha256::digest(data)),
                    md5: None,
                },
            )]),
        }
    }

    fn submit(controller: &Controller<'_>) -> Result<()> {
        controller.submit(
            "train",
            JobSpec {
                command: vec!["python3".into(), "train.py".into()],
                gpu: "G4".into(),
                wall_seconds: 100,
                workspace: None,
                setup: None,
                checkpoint_dir: "checkpoints".into(),
                milestone_dir: None,
            },
        )
    }

    #[test]
    fn normal_crash_timeout_and_failed_provisioning_verify_teardown() -> Result<()> {
        for (code, provisioning_error) in [(0, false), (1, false), (124, false), (0, true)] {
            let dir = tempfile::tempdir()?;
            let config = config(dir.path());
            let fake = Runtime {
                state: Mutex::default(),
                worker_code: code,
                provisioning_error,
                checkpoint: None,
            };
            let controller = controller(&config, &fake);
            submit(&controller)?;
            let result = controller.start("train", &AtomicBool::new(false));
            if provisioning_error {
                assert!(
                    format!("{:#}", result.unwrap_err()).contains("simulated provisioning timeout")
                );
            } else {
                assert_eq!(result?, code);
            }
            let state = fake.state.lock().unwrap();
            assert!(!state.active);
            assert!(state.calls.ends_with(&[
                "stop".into(),
                "sessions".into(),
                "usage".into(),
                "whoami".into()
            ]));
            assert!(config.job("train")?.run.is_none());
            let log = fs::read_to_string(&config.usage_log)?;
            let records: Vec<serde_json::Value> = log
                .lines()
                .map(serde_json::from_str)
                .collect::<serde_json::Result<_>>()?;
            assert_eq!(records.len(), 2);
            assert_eq!(records[0]["phase"], "start");
            assert_eq!(records[1]["phase"], "end");
            assert_eq!(records[0]["run_id"], records[1]["run_id"]);
            for record in records {
                assert_eq!(record["job"], "train");
                assert_eq!(record["balance"], 200.0);
                assert_eq!(record["rate"], 0.0);
                assert_eq!(record["active_assignments"], 0);
                assert!(record["timestamp"].as_str().unwrap().ends_with('Z'));
            }
        }
        Ok(())
    }

    #[test]
    fn explicit_stop_commits_pause_checkpoint_and_start_restores_on_fresh_session() -> Result<()> {
        use crate::storage::CheckpointStore;
        let dir = tempfile::tempdir()?;
        let config = config(dir.path());
        let manifest = fixture_checkpoint();
        let fake = Runtime {
            state: Mutex::new(FakeState {
                active: true,
                ..Default::default()
            }),
            worker_code: EXIT_PAUSED,
            provisioning_error: false,
            checkpoint: Some(manifest),
        };
        let controller = controller(&config, &fake);
        submit(&controller)?;
        let mut job = config.job("train")?;
        let previous = RunState {
            allocation_confirmed: true,
            principal: Some("fixture@example.org".into()),
            endpoint: Some("abc".into()),
            id: "previous-run".into(),
            deadline: Utc::now().timestamp() + 50,
        };
        job.run = Some(previous.clone());
        config.save(&job)?;
        controller.stop("train")?;
        assert_eq!(config.job("train")?.last_exit, Some(75));
        assert_eq!(
            LocalStore::new(&config.local_dir).latest_hot("train")?,
            Some(7)
        );
        assert!(fake.state.lock().unwrap().calls.ends_with(&[
            "stop".into(),
            "sessions".into(),
            "usage".into(),
            "whoami".into()
        ]));
        assert_eq!(
            controller.start("train", &AtomicBool::new(false))?,
            EXIT_PAUSED
        );
        let state = fake.state.lock().unwrap();
        assert!(state.calls.contains(&"pause".into()));
        assert!(state.restored);
        assert_ne!(state.configs[0], config.session_config("train", &previous));
        Ok(())
    }

    #[test]
    fn watchdog_stops_missing_heartbeat_and_expired_run() -> Result<()> {
        for expired in [false, true] {
            let dir = tempfile::tempdir()?;
            let config = config(dir.path());
            let fake = Runtime {
                state: Mutex::new(FakeState {
                    active: true,
                    ..Default::default()
                }),
                worker_code: 0,
                provisioning_error: false,
                checkpoint: None,
            };
            let controller = controller(&config, &fake);
            submit(&controller)?;
            let mut job = config.job("train")?;
            let now = Utc::now().timestamp();
            let run = RunState {
                allocation_confirmed: true,
                principal: Some("fixture@example.org".into()),
                endpoint: Some("abc".into()),
                id: "orphan".into(),
                deadline: now + if expired { -1 } else { 60 },
            };
            if expired {
                write_json(&controller.heartbeat("train", &run), &now)?;
            }
            job.run = Some(run);
            config.save(&job)?;
            watchdog::tick(&controller)?;
            assert!(!fake.state.lock().unwrap().active);
            assert!(config.job("train")?.run.is_none());
            let record: serde_json::Value =
                serde_json::from_str(&fs::read_to_string(&config.usage_log)?)?;
            assert_eq!(record["run_id"], "orphan");
            assert_eq!(record["phase"], "end");
            assert_eq!(record["active_assignments"], 0);
        }
        Ok(())
    }

    #[test]
    fn explicit_stop_waits_for_the_foreground_controller_to_verify_zero_burn() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = config(dir.path());
        let fake = Runtime {
            state: Mutex::new(FakeState {
                waiting_for_pause: true,
                ..Default::default()
            }),
            worker_code: EXIT_PAUSED,
            provisioning_error: false,
            checkpoint: None,
        };
        let controller = controller(&config, &fake);
        submit(&controller)?;
        let interrupted = AtomicBool::new(false);
        std::thread::scope(|scope| -> Result<()> {
            let foreground = scope.spawn(|| controller.start("train", &interrupted));
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                if fake
                    .state
                    .lock()
                    .unwrap()
                    .calls
                    .iter()
                    .any(|call| call == "inspect")
                {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    interrupted.store(true, Ordering::Relaxed);
                    bail!("foreground controller did not start inspecting the VM");
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(
                controller
                    .stop("train")
                    .unwrap_err()
                    .to_string()
                    .contains("billing stop verified")
            );
            assert!(
                format!("{:#}", foreground.join().unwrap().unwrap_err())
                    .contains("pause missing final manifest")
            );
            Ok(())
        })?;
        let state = fake.state.lock().unwrap();
        assert!(!state.active);
        assert!(state.calls.ends_with(&[
            "stop".into(),
            "sessions".into(),
            "usage".into(),
            "whoami".into()
        ]));
        assert_eq!(state.calls.iter().filter(|call| *call == "stop").count(), 1);
        Ok(())
    }
    #[test]
    fn corrupt_job_and_unrelated_bad_file_do_not_block_reaping() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = config(dir.path());
        let fake = Runtime {
            state: Mutex::new(FakeState {
                active: true,
                ..Default::default()
            }),
            worker_code: 0,
            provisioning_error: false,
            checkpoint: None,
        };
        let controller = controller(&config, &fake);
        submit(&controller)?;
        let run = RunState {
            id: "saved".into(),
            deadline: 0,
            principal: Some("fixture@example.org".into()),
            endpoint: Some("abc".into()),
            allocation_confirmed: true,
        };
        write_json(&controller.journal("train"), &run)?;
        fs::write(config.job_path("broken")?, "{")?;
        fs::write(config.job_path("train")?, "{")?;
        assert!(watchdog::tick(&controller).is_err());
        assert!(!fake.state.lock().unwrap().active);
        assert!(!controller.journal("train").exists());
        write_json(&controller.journal("train"), &run)?;
        fake.state.lock().unwrap().active = true;
        let error = controller.stop("train").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("billing stop verified; final checkpoint state unreadable")
        );
        assert!(!fake.state.lock().unwrap().active);
        assert!(!controller.journal("train").exists());
        Ok(())
    }

    #[test]
    fn lost_inspection_and_ack_retry_without_losing_local_checkpoint() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = config(dir.path());
        let m = fixture_checkpoint();
        let fake = Runtime {
            state: Mutex::new(FakeState {
                inspect_failures: 1,
                ack_failures: 1,
                ..Default::default()
            }),
            worker_code: 75,
            provisioning_error: false,
            checkpoint: Some(m.clone()),
        };
        let controller = controller(&config, &fake);
        submit(&controller)?;
        assert_eq!(controller.start("train", &AtomicBool::new(false))?, 75);
        assert_eq!(config.job("train")?.latest_hot, Some(7));
        assert!(LocalStore::new(&config.local_dir).contains("train", Tier::Hot, &m)?);
        let state = fake.state.lock().unwrap();
        assert_eq!(
            state.calls.iter().filter(|s| s.as_str() == "ack").count(),
            2
        );
        Ok(())
    }

    #[test]
    fn watchdog_flags_empty_sessions_with_burn_and_progress_leases_expire() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = config(dir.path());
        let fake = Runtime {
            state: Mutex::new(FakeState {
                burn_override: Some(("2.00", 1)),
                ..Default::default()
            }),
            worker_code: 0,
            provisioning_error: false,
            checkpoint: None,
        };
        let controller = controller(&config, &fake);
        submit(&controller)?;
        let run = RunState {
            id: "x".into(),
            deadline: Utc::now().timestamp() + 60,
            principal: Some("fixture@example.org".into()),
            endpoint: Some("abc".into()),
            allocation_confirmed: true,
        };
        let mut job = config.job("train")?;
        job.run = Some(run.clone());
        config.save(&job)?;
        controller.progress("train", &run, Duration::ZERO)?;
        assert!(
            watchdog::tick(&controller)
                .unwrap_err()
                .to_string()
                .contains("aggregate usage")
        );
        fake.state.lock().unwrap().burn_override = None;
        write_json(
            &controller.heartbeat("train", &run),
            &crate::watchdog::Heartbeat::Progress {
                observed: 0,
                expires: 1,
            },
        )?;
        watchdog::tick(&controller)?;
        assert!(config.job("train")?.run.is_none());
        Ok(())
    }

    #[test]
    fn stop_serializes_with_preflight_and_reports_worker_result() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = config(dir.path());
        let fake = Runtime {
            state: Mutex::new(FakeState {
                active: true,
                ..Default::default()
            }),
            worker_code: 0,
            provisioning_error: false,
            checkpoint: None,
        };
        let controller = controller(&config, &fake);
        submit(&controller)?;
        let preflight = controller.preflight_lock("train")?;
        std::thread::scope(|scope| -> Result<()> {
            let (tx, rx) = mpsc::channel();
            let service = &controller;
            scope.spawn(move || {
                tx.send(service.stop("train")).unwrap();
            });
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(25)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            let mut job = config.job("train")?;
            job.run = Some(RunState {
                id: "intent".into(),
                deadline: Utc::now().timestamp() + 60,
                principal: Some("fixture@example.org".into()),
                endpoint: Some("abc".into()),
                allocation_confirmed: true,
            });
            config.save(&job)?;
            drop(preflight);
            rx.recv()??;
            Ok(())
        })?;
        assert!(!fake.state.lock().unwrap().active);
        Ok(())
    }

    #[test]
    fn reserves_shutdown_windows_inside_wall_cap() {
        let cfg = crate::config::ServiceConfig::default();
        let w = ShutdownWindows::new(3600, &cfg);
        assert_eq!((w.step, w.bundle, w.transfer, w.verify), (90, 60, 300, 15));
        for wall in 1..100 {
            let w = ShutdownWindows::new(wall, &cfg);
            assert!(w.step + w.bundle + w.transfer + w.verify <= wall);
        }
    }
    #[test]
    fn explicit_drain_propagates_failure_to_cli_exit() -> Result<()> {
        let d = tempfile::tempdir()?;
        let cfg = config(d.path());
        let fake = Runtime {
            state: Mutex::default(),
            worker_code: 0,
            provisioning_error: false,
            checkpoint: None,
        };
        submit(&controller(&cfg, &fake))?;
        let args = Args::try_parse_from(["runcolab", "drain", "train"])?;
        assert!(dispatch(args, &cfg, &fake).is_err());
        Ok(())
    }

    #[test]
    fn unsuccessful_transfer_never_advances_durable_step() -> Result<()> {
        let d = tempfile::tempdir()?;
        let cfg = config(d.path());
        let mut bad = fixture_checkpoint();
        bad.files.get_mut("bundle.tar").unwrap().sha256 = "0".repeat(64);
        let fake = Runtime {
            state: Mutex::default(),
            worker_code: 75,
            provisioning_error: false,
            checkpoint: Some(bad),
        };
        let controller = controller(&cfg, &fake);
        submit(&controller)?;
        assert!(controller.start("train", &AtomicBool::new(false)).is_err());
        let job = cfg.job("train")?;
        assert!(job.latest_hot.is_none());
        assert!(job.run.is_none());
        assert!(!fake.state.lock().unwrap().active);
        Ok(())
    }
    #[test]
    fn controller_wall_deadline_stops_a_worker_without_completion() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = config(dir.path());
        let fake = Runtime {
            state: Mutex::new(FakeState {
                waiting_for_pause: true,
                ..Default::default()
            }),
            worker_code: 0,
            provisioning_error: false,
            checkpoint: None,
        };
        let c = controller(&cfg, &fake);
        submit(&c)?;
        let mut job = cfg.job("train")?;
        job.spec.wall_seconds = 2;
        cfg.save(&job)?;
        assert_eq!(c.start("train", &AtomicBool::new(false))?, EXIT_TIMEOUT);
        let state = fake.state.lock().unwrap();
        assert!(!state.active);
        assert!(state.calls.iter().any(|s| s == "stop"));
        assert!(cfg.job("train")?.run.is_none());
        Ok(())
    }
}

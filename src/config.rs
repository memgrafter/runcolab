use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    env, fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServiceConfig {
    pub colab: ColabConfig,
    pub gcs: GcsConfig,
    pub local_dir: Option<PathBuf>,
    pub usage_log: Option<PathBuf>,
    pub poll_seconds: u64,
    pub heartbeat_seconds: u64,
    pub pause_seconds: u64,
    pub transfer_seconds: u64,
    pub bundle_seconds: u64,
    pub verify_seconds: u64,
    pub local_every_steps: u64,
    pub local_keep_last: usize,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            colab: ColabConfig::default(),
            gcs: GcsConfig::default(),
            local_dir: None,
            usage_log: None,
            poll_seconds: 5,
            heartbeat_seconds: 60,
            pause_seconds: 90,
            transfer_seconds: 300,
            bundle_seconds: 60,
            verify_seconds: 15,
            local_every_steps: 10,
            local_keep_last: 2,
        }
    }
}

impl ServiceConfig {
    pub fn pause_budget(&self) -> i64 {
        (self.pause_seconds + self.bundle_seconds + self.transfer_seconds + self.verify_seconds)
            as i64
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ColabConfig {
    pub binary: Option<PathBuf>,
    pub auth: String,
    pub client_oauth_config: Option<PathBuf>,
    pub ssh_identity: Option<PathBuf>,
}

impl Default for ColabConfig {
    fn default() -> Self {
        Self {
            binary: None,
            auth: "oauth2".into(),
            client_oauth_config: None,
            ssh_identity: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GcsConfig {
    pub bucket: Option<String>,
    pub credentials_file: Option<PathBuf>,
    pub keep_last: usize,
    pub expected_service_account: Option<String>,
    pub expected_project_id: Option<String>,
    pub hot_ttl_days: i64,
    pub drain_ttl_days: i64,
}

impl Default for GcsConfig {
    fn default() -> Self {
        Self {
            bucket: None,
            credentials_file: None,
            keep_last: 2,
            expected_service_account: None,
            expected_project_id: None,
            hot_ttl_days: 2,
            drain_ttl_days: 5,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub root: PathBuf,
    pub local_dir: PathBuf,
    pub usage_log: PathBuf,
    pub service: ServiceConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub name: String,
    pub spec: JobSpec,
    pub run: Option<RunState>,
    pub last_exit: Option<i32>,
    #[serde(default)]
    pub latest_hot: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobSpec {
    pub command: Vec<String>,
    pub gpu: String,
    pub wall_seconds: u64,
    pub workspace: Option<PathBuf>,
    pub setup: Option<String>,
    pub checkpoint_dir: String,
    pub milestone_dir: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunState {
    pub id: String,
    pub deadline: i64,
    #[serde(default)]
    pub principal: Option<String>,
    #[serde(default)]
    pub allocation_confirmed: bool,
    #[serde(default)]
    pub endpoint: Option<String>,
}

impl RunState {
    pub fn expired(&self, now: i64) -> bool {
        now >= self.deadline
    }
}

impl Config {
    pub fn load() -> Result<Self> {
        let home = PathBuf::from(env::var_os("HOME").context("HOME is unset")?);
        Self::load_at(home.join(".config/colab-rs"), &home)
    }

    pub fn load_at(root: PathBuf, home: &Path) -> Result<Self> {
        let path = root.join("config.toml");
        let mut service: ServiceConfig = match fs::read_to_string(&path) {
            Ok(input) => {
                toml::from_str(&input).with_context(|| format!("reading {}", path.display()))?
            }
            Err(e) if e.kind() == ErrorKind::NotFound => ServiceConfig::default(),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        service.colab.binary = Some(resolve_binary(
            env::var_os("RUNCOLAB_COLAB_BIN")
                .or_else(|| env::var_os("COLAB_BIN"))
                .map(PathBuf::from),
            service.colab.binary.take(),
            env::var_os("PATH").as_deref(),
            home,
        ));
        for path in [
            &mut service.colab.client_oauth_config,
            &mut service.colab.ssh_identity,
        ] {
            *path = path.take().map(|p| expand_home(p, home));
        }
        service.gcs.credentials_file = env::var_os("COLAB_RS_GCS_CREDENTIALS")
            .map(PathBuf::from)
            .or(service.gcs.credentials_file.take())
            .map(|p| credential_path(p, &root, home));
        let local_dir = service
            .local_dir
            .take()
            .map(|p| expand_home(p, home))
            .unwrap_or_else(|| root.join("checkpoints"));
        let usage_log = service
            .usage_log
            .take()
            .map(|path| root.join(expand_home(path, home)))
            .unwrap_or_else(|| home.join("data/runcolab-usage.jsonl"));
        ensure!(service.colab.auth == "oauth2", "colab.auth must be oauth2");
        ensure!(
            (1..=2).contains(&service.gcs.keep_last),
            "gcs.keep_last must be 1 or 2"
        );
        ensure!(
            service.poll_seconds > 0 && service.poll_seconds < service.heartbeat_seconds,
            "poll_seconds must be positive and shorter than heartbeat_seconds"
        );
        ensure!(
            (1..=86_400).contains(&service.pause_seconds)
                && (1..=86_400).contains(&service.transfer_seconds),
            "pause_seconds and transfer_seconds must be between 1 and 86400"
        );
        ensure!(
            (1..=86400).contains(&service.bundle_seconds)
                && (1..=86400).contains(&service.verify_seconds)
                && service.local_keep_last > 0
                && service.local_every_steps > 0,
            "invalid local checkpoint retention/cadence"
        );
        ensure!(
            (1..=7).contains(&service.gcs.hot_ttl_days)
                && (1..=14).contains(&service.gcs.drain_ttl_days),
            "invalid GCS checkpoint TTL"
        );
        Ok(Self {
            root,
            local_dir,
            usage_log,
            service,
        })
    }

    pub fn job_path(&self, name: &str) -> Result<PathBuf> {
        validate_name(name)?;
        Ok(self.root.join("jobs").join(format!("{name}.json")))
    }

    pub fn job(&self, name: &str) -> Result<Job> {
        let path = self.job_path(name)?;
        let job: Job = read_json(&path)?;
        ensure!(job.name == name, "job state name differs from its filename");
        Ok(job)
    }

    pub fn save(&self, job: &Job) -> Result<()> {
        write_json(&self.job_path(&job.name)?, job)
    }

    pub fn jobs(&self) -> Result<Vec<String>> {
        let mut jobs = std::collections::BTreeSet::new();
        for (directory, journal) in [("jobs", false), ("sessions", true)] {
            let entries = match fs::read_dir(self.root.join(directory)) {
                Ok(e) => e,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(e) => {
                        eprintln!("warning: unreadable job entry: {e}");
                        continue;
                    }
                };
                let path = entry.path();
                let name = if journal {
                    if !path.join("ownership.json").exists() {
                        continue;
                    }
                    path.file_name()
                } else {
                    if path.extension().is_none_or(|e| e != "json") {
                        continue;
                    }
                    path.file_stem()
                };
                if let Some(name) = name.and_then(|n| n.to_str())
                    && validate_name(name).is_ok()
                {
                    jobs.insert(name.to_owned());
                } else {
                    eprintln!("warning: invalid job entry {}", path.display());
                }
            }
        }
        let jobs = jobs.into_iter().collect();
        Ok(jobs)
    }

    pub fn run_dir(&self, name: &str) -> PathBuf {
        self.root.join("sessions").join(name)
    }

    pub fn session_config(&self, name: &str, run: &RunState) -> PathBuf {
        self.run_dir(name)
            .join(format!("run-{}", run.id))
            .join("colab.json")
    }

    pub fn account_config(&self) -> PathBuf {
        self.root.join("account.json")
    }
}

fn credential_path(path: PathBuf, config_dir: &Path, home: &Path) -> PathBuf {
    config_dir.join(expand_home(path, home))
}

fn executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata()
        .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

fn resolve_binary(
    from_env: Option<PathBuf>,
    configured: Option<PathBuf>,
    search: Option<&std::ffi::OsStr>,
    home: &Path,
) -> PathBuf {
    if let Some(path) = from_env.or(configured) {
        return expand_home(path, home);
    }
    if let Some(path) = search.and_then(|s| {
        env::split_paths(s)
            .map(|dir| dir.join("colab"))
            .find(|p| executable(p))
    }) {
        return path;
    }
    let virtualenv = home.join("virtualenvs/colab-cli/bin/colab");
    if executable(&virtualenv) {
        virtualenv
    } else {
        "colab".into()
    }
}

fn expand_home(path: PathBuf, home: &Path) -> PathBuf {
    match path.strip_prefix("~") {
        Ok(relative) => home.join(relative),
        Err(_) => path,
    }
}

pub fn validate_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .next()
                .is_some_and(|c| c.is_ascii_alphanumeric())
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')),
        "job name must start with an alphanumeric and contain at most 64 ASCII letters, digits, hyphens or underscores"
    );
    Ok(())
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parsing {}", path.display()))
}

pub fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(&mut temporary, value)?;
    temporary.write_all(b"\n")?;
    temporary.as_file().sync_all()?;
    temporary
        .persist(path)
        .with_context(|| format!("committing {}", path.display()))?;
    sync_dir(parent)
}

pub fn sync_dir(path: &Path) -> Result<()> {
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

pub fn open_lock(path: &Path) -> Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    fs::create_dir_all(path.parent().context("lock path has no parent")?)?;
    Ok(fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn binary_precedence_and_fallback() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir()?;
        let path = home.path().join("virtualenvs/colab-cli/bin/colab");
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(&path, "")?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        assert_eq!(resolve_binary(None, None, None, home.path()), path);
        assert_eq!(
            resolve_binary(
                None,
                None,
                Some(path.parent().unwrap().as_os_str()),
                Path::new("/other")
            ),
            path
        );
        assert_eq!(
            resolve_binary(
                Some("~/my-colab".into()),
                Some("configured".into()),
                None,
                home.path()
            ),
            home.path().join("my-colab")
        );
        Ok(())
    }
    #[test]
    fn credential_paths_use_config_directory() {
        let base = Path::new("/config/runcolab");
        let user = Path::new("/users/fixture");
        assert_eq!(
            credential_path("key.json".into(), base, user),
            base.join("key.json")
        );
        assert_eq!(
            credential_path("~/key.json".into(), base, user),
            user.join("key.json")
        );
        assert_eq!(
            credential_path("/explicit/key.json".into(), base, user),
            Path::new("/explicit/key.json")
        );
    }
}

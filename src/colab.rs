use crate::config::{ColabConfig, RunState, read_json, write_json};
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Serialize;
use std::{
    ffi::{OsStr, OsString},
    fs::{self, File},
    io::{Read, Seek},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

pub struct Invocation<'a> {
    pub program: &'a Path,
    pub args: &'a [OsString],
    pub timeout: Duration,
    pub input: Option<&'a Path>,
    pub output: Option<&'a Path>,
}

#[derive(Debug)]
pub struct Output {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

pub trait CommandRunner: Send + Sync {
    fn run(&self, invocation: Invocation<'_>) -> Result<Output>;

    fn sleep(&self, delay: Duration) {
        thread::sleep(delay);
    }
}

pub struct ProcessRunner;

impl CommandRunner for ProcessRunner {
    fn run(&self, inv: Invocation<'_>) -> Result<Output> {
        let mut stdout = tempfile::tempfile()?;
        let mut stderr = tempfile::tempfile()?;
        let output = match inv.output {
            Some(path) => File::create(path)?,
            None => stdout.try_clone()?,
        };
        let input = match inv.input {
            Some(path) => Stdio::from(File::open(path)?),
            None => Stdio::null(),
        };
        let mut process = Command::new(inv.program)
            .args(inv.args)
            .env("NO_COLOR", "1")
            .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
            .env_remove("COLAB_RS_GCS_CREDENTIALS")
            .process_group(0)
            .stdin(input)
            .stdout(output)
            .stderr(stderr.try_clone()?)
            .spawn()
            .with_context(|| format!("launching {}", inv.program.display()))?;
        let start = Instant::now();
        let status = loop {
            match process.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if start.elapsed() < inv.timeout => {
                    thread::sleep(Duration::from_millis(40))
                }
                result => {
                    // ssh and its ProxyCommand run in the same process group.
                    unsafe { libc::kill(-(process.id() as i32), libc::SIGKILL) };
                    let _ = process.wait();
                    result?;
                    bail!(
                        "Colab command timed out after {:.1}s",
                        inv.timeout.as_secs_f64()
                    );
                }
            }
        };
        fn read(file: &mut File) -> Result<String> {
            file.rewind()?;
            let mut bytes = Vec::new();
            file.take(4 * 1024 * 1024 + 1).read_to_end(&mut bytes)?;
            ensure!(
                bytes.len() <= 4 * 1024 * 1024,
                "Colab command output exceeded capture limit"
            );
            Ok(String::from_utf8_lossy(&bytes).into_owned())
        }
        Ok(Output {
            code: status.code().unwrap_or(128),
            stdout: read(&mut stdout)?,
            stderr: read(&mut stderr)?,
        })
    }
}

pub struct Colab<'a> {
    runner: &'a dyn CommandRunner,
    config: &'a ColabConfig,
    state: PathBuf,
    pub command_timeout: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Session {
    pub name: Option<String>,
    pub endpoint: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Usage {
    pub balance: f64,
    pub rate: f64,
    pub active_assignments: u64,
}

#[derive(Clone, Copy)]
pub struct Retry {
    pub attempts: usize,
    pub backoff: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            attempts: 6,
            backoff: Duration::from_secs(1),
        }
    }
}

impl<'a> Colab<'a> {
    pub fn new(runner: &'a dyn CommandRunner, config: &'a ColabConfig, state: PathBuf) -> Self {
        Self {
            runner,
            config,
            state,
            command_timeout: Duration::from_secs(20),
        }
    }

    fn call(
        &self,
        command: &str,
        args: impl IntoIterator<Item = OsString>,
        timeout: Duration,
        input: Option<&Path>,
        output: Option<&Path>,
    ) -> Result<Output> {
        if let Some(parent) = self.state.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)
                .with_context(|| format!("creating Colab state directory {}", parent.display()))?;
        }
        let mut argv = vec![
            format!("--auth={}", self.config.auth).into(),
            "--config".into(),
            self.state.as_os_str().into(),
        ];
        if let Some(path) = &self.config.client_oauth_config {
            argv.extend(["--client-oauth-config".into(), path.as_os_str().into()]);
        }
        argv.push(command.into());
        argv.extend(args);
        self.runner
            .run(Invocation {
                program: self
                    .config
                    .binary
                    .as_deref()
                    .unwrap_or_else(|| Path::new("colab")),
                args: &argv,
                timeout,
                input,
                output,
            })
            .with_context(|| format!("colab {command}"))
    }

    fn checked(command: &str, output: Output) -> Result<String> {
        ensure!(
            output.code == 0,
            "colab {command} exited {}: {} {}",
            output.code,
            output.stderr.trim(),
            output.stdout.trim()
        );
        Ok(output.stdout)
    }

    pub fn provision(&self, job: &str, gpu: &str, timeout: Duration) -> Result<()> {
        let mut args = session_args(job);
        if !gpu.eq_ignore_ascii_case("cpu") {
            args.extend(["--gpu".into(), gpu.into()]);
        }
        Self::checked("new", self.call("new", args, timeout, None, None)?)?;
        Ok(())
    }

    pub fn exec(&self, job: &str, code: &Path, timeout: Duration) -> Result<String> {
        let mut args = session_args(job);
        args.extend(["--timeout".into(), "0".into()]);
        Self::checked("exec", self.call("exec", args, timeout, Some(code), None)?)
    }

    pub fn ssh(
        &self,
        job: &str,
        command: &[&str],
        timeout: Duration,
        input: Option<&Path>,
        output: Option<&Path>,
    ) -> Result<String> {
        let mut args = session_args(job);
        if let Some(path) = &self.config.ssh_identity {
            args.extend(["--identity".into(), path.as_os_str().into()]);
        }
        // A single argument to the upstream CLI is interpreted as a shell command.
        let line = command
            .iter()
            .map(|arg| shell_quote(arg))
            .collect::<Vec<_>>()
            .join(" ");
        args.extend(["--".into(), line.into()]);
        Self::checked("ssh", self.call("ssh", args, timeout, input, output)?)
    }

    pub fn upload(&self, job: &str, local: &Path, remote: &str, timeout: Duration) -> Result<()> {
        self.file_op(
            "upload",
            job,
            local.as_os_str(),
            OsStr::new(remote),
            timeout,
        )
    }

    pub fn download(&self, job: &str, remote: &str, local: &Path, timeout: Duration) -> Result<()> {
        self.file_op(
            "download",
            job,
            OsStr::new(remote),
            local.as_os_str(),
            timeout,
        )
    }

    fn file_op(
        &self,
        op: &str,
        job: &str,
        src: &OsStr,
        dst: &OsStr,
        timeout: Duration,
    ) -> Result<()> {
        let mut args = session_args(job);
        args.extend(["--".into(), src.into(), dst.into()]);
        Self::checked(op, self.call(op, args, timeout, None, None)?)?;
        Ok(())
    }

    pub fn stop(&self, job: &str) -> Result<()> {
        Self::checked(
            "stop",
            self.call("stop", session_args(job), self.command_timeout, None, None)?,
        )?;
        Ok(())
    }

    pub fn sessions(&self) -> Result<Vec<Session>> {
        let out = Self::checked(
            "sessions",
            self.call("sessions", [], self.command_timeout, None, None)?,
        )?;
        parse_sessions(&out)
    }

    pub fn usage(&self) -> Result<Usage> {
        let out = Self::checked(
            "usage",
            self.call("usage", [], self.command_timeout, None, None)?,
        )?;
        parse_usage(&out)
    }

    pub fn verify_stopped(&self) -> Result<Usage> {
        // Always query both independent signals, even when one request fails.
        let (sessions, usage) = (self.sessions(), self.usage());
        match (sessions, usage) {
            (Ok(sessions), Ok(usage)) => {
                ensure!(
                    sessions.is_empty() && usage.active_assignments == 0 && usage.rate == 0.0,
                    "assignments {sessions:?}, usage {:.2}/hr, reported active assignments {}",
                    usage.rate,
                    usage.active_assignments
                );
                Ok(usage)
            }
            (sessions, usage) => {
                bail!("could not verify Colab sessions and usage: {sessions:?}, {usage:?}")
            }
        }
    }

    pub fn principal(&self) -> Result<String> {
        let out = self.call("whoami", [], self.command_timeout, None, None)?;
        ensure!(
            out.code == 0,
            "cannot establish authenticated Colab identity"
        );
        let mut values = out
            .stdout
            .lines()
            .filter_map(|line| line.trim().strip_prefix("Email:"))
            .map(str::trim);
        let email = values.next().context("missing authenticated email")?;
        ensure!(
            email.contains('@') && !email.contains(char::is_whitespace) && values.next().is_none(),
            "ambiguous Colab identity"
        );
        Ok(email.to_ascii_lowercase())
    }

    pub fn saved_endpoint(&self, job: &str) -> Option<String> {
        let state: serde_json::Value = read_json(&self.state).ok()?;
        state[job]["endpoint"]
            .as_str()
            .filter(|e| !e.is_empty())
            .map(String::from)
    }

    pub fn verify_owner(&self, run: &RunState) -> Result<()> {
        let expected = run.principal.as_deref().context(
            "ORPHAN ALERT: legacy run has no pinned account; reconcile its identity manually",
        )?;
        ensure!(
            self.principal()? == expected,
            "ORPHAN ALERT: authenticated Colab account changed; run remains unresolved"
        );
        Ok(())
    }

    pub fn verify_target_stopped(&self, run: &RunState) -> Result<()> {
        self.verify_owner(run)?;
        let (sessions, usage) = (self.sessions(), self.usage());
        self.verify_owner(run)?;
        let (sessions, usage) = (sessions?, usage?);
        let target = match &run.endpoint {
            Some(id) if sessions.iter().any(|s| &s.endpoint == id) => "present",
            Some(_) => "absent",
            None => "unknown",
        };
        ensure!(
            sessions.is_empty() && usage.rate == 0.0 && usage.active_assignments == 0,
            "target {target}; aggregate burn {:.2}/hr, {} assignments; per-session billing inconclusive",
            usage.rate,
            usage.active_assignments
        );
        Ok(())
    }

    pub fn stop_and_verify(&self, job: &str, run: &RunState, retry: Retry) -> Result<Usage> {
        let mut detail = String::new();
        let mut delay = retry.backoff;
        let mut zeros = 0;
        // The isolated upstream state is written by this run's new command only.
        let endpoint = run.endpoint.clone().or_else(|| self.saved_endpoint(job));
        for attempt in 0..retry.attempts {
            if attempt > 0 {
                self.runner.sleep(delay);
                delay = delay.saturating_mul(2).min(Duration::from_secs(10));
            }
            self.verify_owner(run)?;
            if let Some(owned) = &endpoint {
                match self.saved_endpoint(job) {
                    Some(ref saved) if saved != owned => {
                        bail!("ORPHAN ALERT: saved endpoint differs from pinned endpoint")
                    }
                    None => {
                        // Rebuild only the positively identified mapping after upstream pruned it.
                        write_json(
                            &self.state,
                            &serde_json::json!({job: {"name":job,"endpoint":owned,"token":"","url":""}}),
                        )?;
                    }
                    _ => {}
                }
                if let Err(error) = self.stop(job) {
                    detail = format!("stop: {error:#}");
                }
            }
            let (sessions, usage) = (self.sessions(), self.usage());
            self.verify_owner(run)?;
            match (sessions, usage) {
                (Ok(rows), Ok(u))
                    if rows.is_empty() && u.active_assignments == 0 && u.rate == 0.0 =>
                {
                    zeros += 1;
                    if run.allocation_confirmed && endpoint.is_some()
                        || zeros >= 3 && attempt + 1 == retry.attempts
                    {
                        return Ok(u);
                    }
                    detail =
                        "awaiting repeated idle observations after ambiguous provisioning".into();
                }
                (Ok(rows), Ok(u)) => {
                    zeros = 0;
                    let target = match &endpoint {
                        Some(id) if rows.iter().any(|s| &s.endpoint == id) => "present",
                        Some(_) => "absent",
                        None => "ownership ambiguous",
                    };
                    detail = format!(
                        "target {target}; aggregate burn {:.2}/hr, {} assignments; per-session burn inconclusive",
                        u.rate, u.active_assignments
                    );
                }
                (sessions, usage) => {
                    zeros = 0;
                    detail = format!("{detail}; observations {sessions:?}, {usage:?}");
                }
            }
        }
        bail!("ORPHAN ALERT: unresolved Colab job {job}: {detail}")
    }
}

fn session_args(job: &str) -> Vec<OsString> {
    vec!["-s".into(), job.into()]
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

pub fn parse_sessions(text: &str) -> Result<Vec<Session>> {
    let mut sessions = Vec::new();
    let mut empty = false;
    for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
        if matches!(
            line,
            "[colab] No active sessions found on server." | "[colab] No active sessions."
        ) {
            empty = true;
        } else if let Some((name, description)) =
            line.strip_prefix('[').and_then(|s| s.split_once(']'))
            && let Some((endpoint, _)) = description.trim().split_once(" | Hardware:")
        {
            ensure!(
                !name.is_empty() && !endpoint.is_empty() && !endpoint.contains(char::is_whitespace),
                "malformed Colab session row: {line}"
            );
            sessions.push(Session {
                name: (name != "?").then(|| name.to_owned()),
                endpoint: endpoint.into(),
            });
        } else if line.contains("Hardware:") {
            bail!("malformed Colab session row: {line}");
        }
    }
    ensure!(
        empty == sessions.is_empty(),
        "unrecognized or inconsistent Colab sessions output"
    );
    Ok(sessions)
}

pub fn parse_usage(text: &str) -> Result<Usage> {
    let field = |prefix: &str, suffix: &str| -> Result<&str> {
        let mut values = text
            .lines()
            .filter_map(|line| line.trim().strip_prefix(prefix));
        let value = values
            .next()
            .with_context(|| format!("missing Colab usage field {prefix}"))?;
        ensure!(
            values.next().is_none(),
            "duplicate Colab usage field {prefix}"
        );
        value
            .trim()
            .strip_suffix(suffix)
            .map(str::trim)
            .ok_or_else(|| anyhow!("invalid Colab usage field {prefix}"))
    };
    let balance: f64 = field("Current balance:", "compute units")?.parse()?;
    let rate: f64 = field("Usage rate:", "/hr")?.parse()?;
    let active_assignments = field("Active assignments:", "")?.parse()?;
    ensure!(
        balance.is_finite() && rate.is_finite() && rate >= 0.0,
        "invalid compute-unit values"
    );
    Ok(Usage {
        balance,
        rate,
        active_assignments,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::VecDeque, sync::Mutex};

    const EMPTY: &str = "[colab] No active sessions found on server.";
    const ACTIVE: &str = "[job] 123/runtimes/abc | Hardware: G4 | Shape: Standard | Variant: GPU";
    const ZERO: &str =
        "Current balance: 200.00 compute units\nUsage rate: 0.00/hr\nActive assignments: 0";
    const BURN: &str =
        "Current balance: 199.94 compute units\nUsage rate: 3.70/hr\nActive assignments: 1";

    struct Script {
        replies: Mutex<VecDeque<(&'static str, &'static str)>>,
        sleeps: Mutex<Vec<Duration>>,
        state: PathBuf,
    }

    impl CommandRunner for Script {
        fn run(&self, invocation: Invocation<'_>) -> Result<Output> {
            let mut queue = self.replies.lock().unwrap();
            let (command, stdout) = queue.pop_front().expect("unexpected Colab invocation");
            assert_eq!(invocation.program, Path::new("/test/colab"));
            assert_eq!(invocation.args[0], "--auth=oauth2");
            assert_eq!(invocation.args[1], "--config");
            assert_eq!(invocation.args[2], self.state.as_os_str());
            assert_eq!(invocation.args[3], command);
            if command == "stop" {
                assert_eq!(invocation.args[4..], ["-s", "job"]);
            }
            Ok(Output {
                code: 0,
                stdout: stdout.to_owned(),
                stderr: String::new(),
            })
        }

        fn sleep(&self, delay: Duration) {
            self.sleeps.lock().unwrap().push(delay);
        }
    }

    #[test]
    fn parses_installed_cli_formats_and_rejects_ambiguous_output() -> Result<()> {
        let sessions = parse_sessions(&format!(
            "update available\n{ACTIVE}\n{}",
            ACTIVE.replace("[job]", "[?]")
        ))?;
        assert_eq!(sessions[0].name.as_deref(), Some("job"));
        assert_eq!(sessions[1].endpoint, "123/runtimes/abc");
        assert_eq!(sessions[1].name, None);
        assert!(parse_sessions(EMPTY)?.is_empty());
        assert!(parse_sessions(&format!("{EMPTY}\n{ACTIVE}")).is_err());
        assert!(parse_sessions("").is_err());
        assert!(parse_sessions(&format!("{EMPTY}\n[?] | Hardware: GPU")).is_err());
        assert_eq!(
            parse_usage(ZERO)?,
            Usage {
                balance: 200.0,
                rate: 0.0,
                active_assignments: 0
            }
        );
        assert_eq!(parse_usage(BURN)?.rate, 3.7);
        assert!(parse_usage(&ZERO.replace("0.00/hr", "NaN/hr")).is_err());
        assert!(parse_usage("Usage rate: 0.00/hr").is_err());
        assert!(parse_usage(&format!("{ZERO}\nActive assignments: 1")).is_err());
        Ok(())
    }

    #[test]
    fn verifies_pinned_ownership_and_ambiguous_observations() -> Result<()> {
        const ME: &str = "Email: user@example.com";
        let dir = tempfile::tempdir()?;
        let config = ColabConfig {
            binary: Some("/test/colab".into()),
            ..Default::default()
        };
        let state = dir.path().join("session.json");
        let mut run = RunState {
            id: "id".into(),
            deadline: 100,
            allocation_confirmed: false,
            principal: Some("user@example.com".into()),
            endpoint: None,
        };
        let check = |run: &RunState, replies: Vec<(&'static str, &'static str)>, attempts| {
            let script = Script {
                state: state.clone(),
                replies: Mutex::new(replies.into()),
                sleeps: Mutex::default(),
            };
            let result = Colab::new(&script, &config, state.clone()).stop_and_verify(
                "job",
                run,
                Retry {
                    attempts,
                    backoff: Duration::ZERO,
                },
            );
            assert!(script.replies.lock().unwrap().is_empty());
            result
        };
        let idle = vec![
            ("whoami", ME),
            ("sessions", EMPTY),
            ("usage", ZERO),
            ("whoami", ME),
        ];
        let foreign = vec![
            ("whoami", ME),
            ("sessions", "[?] external | Hardware: G4"),
            ("usage", BURN),
            ("whoami", ME),
        ];
        assert!(check(&run, [idle.clone(), foreign.clone()].concat(), 2).is_err());
        check(&run, idle.repeat(3), 3)?;
        assert!(!state.exists());
        run.endpoint = Some("owned".into());
        run.allocation_confirmed = true;
        assert!(check(&run, vec![("whoami", "Email: other@example.com")], 1).is_err());
        assert!(
            check(
                &run,
                [vec![("whoami", ME), ("stop", "")], foreign[1..].to_vec()].concat(),
                1
            )
            .unwrap_err()
            .to_string()
            .contains("target absent")
        );
        check(
            &run,
            [vec![("whoami", ME), ("stop", "")], idle[1..].to_vec()].concat(),
            1,
        )?;
        Ok(())
    }

    #[test]
    fn wraps_execution_and_file_transport_with_the_session_options() -> Result<()> {
        struct Requests {
            seen: Mutex<Vec<(Vec<OsString>, Option<PathBuf>)>>,
        }
        impl CommandRunner for Requests {
            fn run(&self, invocation: Invocation<'_>) -> Result<Output> {
                self.seen.lock().unwrap().push((
                    invocation.args.to_vec(),
                    invocation.input.map(Path::to_owned),
                ));
                Ok(Output {
                    code: 0,
                    stdout: String::new(),
                    stderr: String::new(),
                })
            }
        }
        let runner = Requests {
            seen: Mutex::new(Vec::new()),
        };
        let config = ColabConfig {
            client_oauth_config: Some("/oauth/client.json".into()),
            ssh_identity: Some("/ssh/key file".into()),
            ..Default::default()
        };
        let dir = tempfile::tempdir()?;
        let state = dir.path().join("new-state/job.json");
        let client = Colab::new(&runner, &config, state.clone());
        let code = Path::new("/tmp/run.py");
        let timeout = Duration::from_secs(10);
        client.exec("job", code, timeout)?;
        client.ssh("job", &["echo", "a'b"], timeout, None, None)?;
        client.upload("job", Path::new("/tmp/a file"), "/content/dst", timeout)?;
        client.download("job", "/content/dst", Path::new("/tmp/a file"), timeout)?;
        let seen = runner.seen.lock().unwrap();
        for (args, _) in seen.iter() {
            assert_eq!(
                &args[..5],
                [
                    "--auth=oauth2",
                    "--config",
                    state.to_str().unwrap(),
                    "--client-oauth-config",
                    "/oauth/client.json"
                ]
            );
        }
        assert_eq!(seen[0].0[5..], ["exec", "-s", "job", "--timeout", "0"]);
        assert_eq!(seen[0].1.as_deref(), Some(code));
        assert_eq!(
            seen[1].0[5..],
            [
                "ssh",
                "-s",
                "job",
                "--identity",
                "/ssh/key file",
                "--",
                "'echo' 'a'\"'\"'b'"
            ]
        );
        assert_eq!(
            seen[2].0[5..],
            ["upload", "-s", "job", "--", "/tmp/a file", "/content/dst"]
        );
        assert_eq!(
            seen[3].0[5..],
            ["download", "-s", "job", "--", "/content/dst", "/tmp/a file"]
        );
        Ok(())
    }
    #[test]
    fn subprocess_ssh_round_trips_quoted_paths_and_binary_streams() -> Result<()> {
        use std::{fs, os::unix::fs::PermissionsExt};
        let d = tempfile::tempdir()?;
        let command = d.path().join("offline colab");
        // Upstream 0.8 command mode forwards one shell argument unchanged to non-PTY SSH.
        fs::write(
            &command,
            r#"#!/bin/sh
[ "$1" = "--auth=oauth2" ] && [ "$2" = "--config" ] && [ "$4" = "ssh" ] && [ "$7" = "--" ] || exit 2
exec sh -c "$8"
"#,
        )?;
        fs::set_permissions(&command, fs::Permissions::from_mode(0o700))?;
        let config = ColabConfig {
            binary: Some(command),
            ..Default::default()
        };
        let colab = Colab::new(
            &ProcessRunner,
            &config,
            d.path().join("isolated state.json"),
        );
        let file = d.path().join("a trainer's output");
        let input = d.path().join("input");
        let out = d.path().join("output");
        let payload = [0, 39, 255, 10, 0];
        fs::write(&input, payload)?;
        let timeout = Duration::from_secs(2);
        colab.ssh(
            "train",
            &["sh", "-c", "cat > \"$1\"", "sh", file.to_str().unwrap()],
            timeout,
            Some(&input),
            None,
        )?;
        colab.ssh(
            "train",
            &["cat", "--", file.to_str().unwrap()],
            timeout,
            None,
            Some(&out),
        )?;
        assert_eq!(fs::read(out)?, payload);
        Ok(())
    }
}

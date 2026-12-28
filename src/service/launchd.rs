//! Talking to launchd, and the property lists that it reads.

use std::io::{self, ErrorKind, Read};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use tokio::time::sleep;

use super::interrupt::{Interrupt, NOTICE};
use super::log::log_of;
use super::{LOOK_AGAIN, Machine, Manager, Service};
use crate::paths;

/// How long launchd waits after SIGTERM. The runner needs up to 15 s for its runs.
const EXIT_TIMEOUT_S: u32 = 20;
/// Longer than launchd waits, as it returns from `bootout` before.
const GONE_WITHIN: Duration = Duration::from_secs(30);
/// Just after `bootout`, `bootstrap` may fail for a moment.
const BOOTSTRAP_WITHIN: Duration = Duration::from_secs(5);
/// Longer than a service may take to end, should `bootout` wait for that.
const LAUNCHCTL_WITHIN: Duration = Duration::from_secs(40);

/// How `launchctl` ended, and all that it wrote.
pub struct Reply {
    pub code: i32,
    pub text: String,
}

/// The real one.
pub(super) fn launchctl(args: &[&str], interrupt: &Interrupt) -> io::Result<Reply> {
    let mut command = Command::new("launchctl");
    command.args(args);
    run_within(command, LAUNCHCTL_WITHIN, interrupt)
}

/// Runs a program in a group of its own, so that Ctrl+C does not end it by itself.
/// Ends it if it takes too long, as nobody else could, or if a signal has come in time.
pub(super) fn run_within(
    mut command: Command,
    limit: Duration,
    interrupt: &Interrupt,
) -> io::Result<Reply> {
    let begin = Instant::now();
    let (mut reader, writer) = io::pipe()?;
    command.stdout(writer.try_clone()?).stderr(writer);
    let mut child = command.stdin(Stdio::null()).process_group(0).spawn()?;
    // Closes our writing ends.
    drop(command);
    let (sender, text) = channel();
    std::thread::spawn(move || {
        let mut text = Vec::new();
        let read = reader.read_to_end(&mut text).map(|_| text);
        let _ = sender.send(read);
    });
    let goes_on = || begin.elapsed() < limit && interrupt.told().is_none();
    let mut ended = || {
        let text = loop {
            match text.recv_timeout(NOTICE.min(limit)) {
                Ok(text) => break text,
                Err(RecvTimeoutError::Timeout) if goes_on() => {}
                Err(_) => return None,
            }
        };
        loop {
            match child.try_wait() {
                Ok(None) if goes_on() => std::thread::sleep(LOOK_AGAIN / 10),
                Ok(None) => return None,
                status => return Some(status.and_then(|s| Ok((s, text?)))),
            }
        }
    };
    let Some(ended) = ended() else {
        // It was not reaped, so the number is right.
        unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
        let message = format!("it did not end within {} s", limit.as_secs());
        return Err(io::Error::new(ErrorKind::TimedOut, message));
    };
    let (status, text) = ended?;
    Ok(Reply {
        code: status.and_then(|s| s.code()).unwrap_or(-1),
        text: String::from_utf8_lossy(&text).trim().to_string(),
    })
}

impl Machine<'_> {
    /// Runs `launchctl` or `systemctl`.
    pub(super) fn control(&self, args: &[&str]) -> anyhow::Result<Reply> {
        let reply = (self.control)(args);
        // Whatever it says then.
        self.interrupt.check()?;
        reply.with_context(|| format!("cannot talk to {}", self.manager.name()))
    }

    pub(super) fn has_session(&self) -> anyhow::Result<()> {
        if self.manager == Manager::Systemd {
            return self.systemd_has_session();
        }
        let session = self.control(&["print", &self.domain])?;
        ensure!(
            session.code == 0,
            "there is no login session {}: log in on the screen of this Mac as the same user, \
             and do not use sudo",
            self.domain
        );
        Ok(())
    }

    /// launchd remembers `launchctl disable` for good, and `bootstrap` then fails
    /// without saying why.
    pub(super) fn not_disabled(&self, service: Service) -> anyhow::Result<()> {
        if self.manager == Manager::Systemd {
            return self.systemd_not_disabled(service);
        }
        let (domain, label) = (&self.domain, service.label());
        let list = self.control(&["print-disabled", domain])?.text;
        let entry = format!("\"{label}\" => ");
        let mut states = list.lines().filter_map(|l| l.trim().strip_prefix(&entry));
        // Older versions of macOS say `true`.
        ensure!(
            !states.any(|s| ["disabled", "true"].contains(&s)),
            "{label} is disabled in launchd. To allow it again: \
             launchctl enable {domain}/{label}"
        );
        Ok(())
    }

    /// What launchd says about a service that it knows.
    fn loaded(&self, service: Service) -> anyhow::Result<Option<String>> {
        let target = format!("{}/{}", self.domain, service.label());
        let reply = self.control(&["print", &target])?;
        match reply.code {
            0 => Ok(Some(reply.text)),
            // No such session, no such service.
            112 | 113 => Ok(None),
            // Not to be taken for a service that is gone.
            code => bail!(
                "launchctl print {target} failed with {code}: {}",
                reply.text
            ),
        }
    }

    pub(super) fn is_loaded(&self, service: Service) -> anyhow::Result<bool> {
        match self.manager {
            Manager::Launchd => Ok(self.loaded(service)?.is_some()),
            Manager::Systemd => self.systemd_has(service),
        }
    }

    /// Whether there is anything of it, also after somebody has removed a part.
    pub(super) fn is_installed(&self, service: Service) -> anyhow::Result<bool> {
        Ok(self.list_of(service).exists() || self.is_loaded(service)?)
    }

    /// The program that a service is to run, or that it runs if its list is gone.
    pub(super) fn program_of(&self, service: Service) -> anyhow::Result<Option<PathBuf>> {
        if let Ok(list) = std::fs::read_to_string(self.list_of(service))
            && let Some(program) = self.manager.program_in(&list)
        {
            return Ok(Some(program));
        }
        if self.manager == Manager::Systemd {
            return Ok(None);
        }
        let text = self.loaded(service)?.unwrap_or_default();
        let mut lines = text.lines();
        Ok(lines.find_map(|line| Some(line.trim().strip_prefix("program = ")?.into())))
    }

    pub(super) fn list_of(&self, service: Service) -> PathBuf {
        self.agents.join(self.manager.file_of(service))
    }

    /// Whether there is a process, whoever has started it.
    pub(super) fn is_running(&self, service: Service) -> anyhow::Result<bool> {
        let lock = self.state.join(format!("{}.lock", service.name()));
        Ok(lock.exists() && paths::lock(&lock)?.is_none())
    }

    pub(super) fn not_by_hand(&self, service: Service) -> anyhow::Result<()> {
        ensure!(
            self.is_loaded(service)? || !self.is_running(service)?,
            "a {} is running that was not started by {}, end it first",
            service.name(),
            self.manager.name()
        );
        Ok(())
    }

    pub(super) async fn stop(&self, service: Service) -> anyhow::Result<()> {
        if !self.is_loaded(service)? {
            return Ok(());
        }
        let label = service.label();
        let reply = match self.manager {
            Manager::Launchd => self.control(&["bootout", &format!("{}/{label}", self.domain)])?,
            Manager::Systemd => self.systemd_stop(service)?,
        };
        let begin = Instant::now();
        while self.is_loaded(service)? || self.is_running(service)? {
            let text = &reply.text;
            ensure!(
                begin.elapsed() < GONE_WITHIN,
                "{} did not end {label}: {text}",
                self.manager.name()
            );
            sleep(LOOK_AGAIN).await;
        }
        Ok(())
    }

    pub(super) async fn start(&self, service: Service) -> anyhow::Result<()> {
        if self.manager == Manager::Systemd {
            return self.systemd_start(service);
        }
        let list = self.list_of(service);
        let list = list.to_str().context("a path is not valid UTF-8")?;
        let begin = Instant::now();
        loop {
            let reply = self.control(&["bootstrap", &self.domain, list])?;
            if reply.code == 0 || self.is_loaded(service)? {
                return Ok(());
            }
            ensure!(
                begin.elapsed() < BOOTSTRAP_WITHIN,
                "launchd did not start {}: {}",
                service.label(),
                reply.text
            );
            sleep(LOOK_AGAIN).await;
        }
    }
}

/// The program in a list that `plist` has made.
pub(super) fn program_in(list: &str) -> Option<PathBuf> {
    let (_, args) = list.split_once("<key>ProgramArguments</key>")?;
    let (_, program) = args.split_once("<string>")?;
    let (program, _) = program.split_once("</string>")?;
    // The other way round than in `escaped`.
    let program = program
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&");
    Some(program.into())
}

/// The property list of a service that runs `exe` with `args`. It has no variables
/// of the user: every command gets those of whoever submits it.
pub fn plist(service: Service, exe: &Path, args: &[&str], state: &Path) -> String {
    let string = |text: &str| format!("<string>{}</string>", escaped(text));
    let path = |path: &Path| string(&path.to_string_lossy());
    let args: String = std::iter::once(path(exe))
        .chain(args.iter().map(|arg| string(arg)))
        .map(|arg| format!("\n\t\t{arg}"))
        .collect();
    let label_string = string(service.label());
    let log = path(&log_of(service, state));
    let files = "<dict>\n\t\t<key>NumberOfFiles</key>\n\t\t<integer>65536</integer>\n\t</dict>";
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	{label_string}
	<key>ProgramArguments</key>
	<array>{args}
	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>ProcessType</key>
	<string>Interactive</string>
	<key>SoftResourceLimits</key>
	{files}
	<key>ExitTimeOut</key>
	<integer>{EXIT_TIMEOUT_S}</integer>
	<key>StandardOutPath</key>
	{log}
	<key>StandardErrorPath</key>
	{log}
</dict>
</plist>
"#
    )
}

fn escaped(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use std::io::Write;

    use serde_json::{Value, json};

    use super::*;

    /// What macOS itself reads in a property list.
    fn read(plist: &str) -> Value {
        let mut plutil = Command::new("plutil")
            .args(["-convert", "json", "-o", "-", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = plutil.stdin.take().unwrap();
        stdin.write_all(plist.as_bytes()).unwrap();
        drop(stdin);
        let output = plutil.wait_with_output().unwrap();
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn runner_plist() -> String {
        let (exe, state) = (Path::new("/u/bin/diwork"), Path::new("/u/state"));
        plist(Service::Runner, exe, &["daemon", "runner"], state)
    }

    #[test]
    fn plist_is_valid() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), runner_plist()).unwrap();
        let mut lint = Command::new("plutil");
        let lint = lint.arg("-lint").arg(file.path()).output().unwrap();
        assert!(lint.status.success(), "{lint:?}");
    }

    #[test]
    fn plist_keeps_alive_is_interactive_and_raises_file_limit() {
        let files = json!({"NumberOfFiles": 65536});
        // Everything, so that no variable of the user can slip in.
        let expected = json!({
            "Label": "dev.diwork.runner",
            "ProgramArguments": ["/u/bin/diwork", "daemon", "runner"],
            "RunAtLoad": true,
            "KeepAlive": true,
            "ProcessType": "Interactive",
            "SoftResourceLimits": files,
            "ExitTimeOut": 20,
            "StandardOutPath": "/u/state/runner.log",
            "StandardErrorPath": "/u/state/runner.log",
        });
        assert_eq!(read(&runner_plist()), expected);
    }

    #[test]
    fn paths_with_spaces_and_ampersands_are_escaped() {
        let exe = Path::new("/u/a & b <c> &lt;/diwork");
        let text = plist(Service::Runner, exe, &["daemon"], Path::new("/u/R&D x"));
        let list = read(&text);
        assert_eq!(list["ProgramArguments"][0], exe.to_str().unwrap());
        assert_eq!(list["StandardErrorPath"], "/u/R&D x/runner.log");
        assert_eq!(program_in(&text).unwrap(), exe);
    }

    #[test]
    fn a_program_has_to_answer_in_time() {
        let shell = |script: &str| {
            let mut command = Command::new("sh");
            command.args(["-c", script]);
            command
        };
        let (never, limit) = (Interrupt::new(), Duration::from_secs(20));
        let reply = run_within(shell("echo out; echo err >&2; exit 3"), limit, &never).unwrap();
        assert_eq!((reply.code, reply.text.as_str()), (3, "out\nerr"));
        let told = Interrupt::new();
        told.tell(libc::SIGINT);
        // One that writes nothing more is not done yet, and its children count too.
        for script in [
            "sleep 5",
            "exec >/dev/null 2>&1; sleep 5",
            "sleep 5 & exit 0",
        ] {
            for (limit, interrupt) in [(Duration::from_millis(200), &never), (limit, &told)] {
                let begin = Instant::now();
                let error = run_within(shell(script), limit, interrupt);
                assert!(error.is_err(), "{script}");
                assert!(begin.elapsed() < Duration::from_secs(4), "{script}");
            }
        }
    }
}

//! The two services of diwork on this Mac, which launchd starts at login and
//! keeps running: installing, updating and removing them.
//!
//! `Mac` has every place that is written to and the way to talk to launchd, so
//! tests never touch the real ones.

mod default_config;
mod log;
mod staged;

use std::ffi::{CStr, OsStr, OsString};
use std::fs::File;
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{sleep, timeout};

use crate::client::{Conn, say};
use crate::config::load_runner;
use crate::proto::Snapshot;
use crate::{paths, runner};
pub use default_config::default_config;
pub use log::tidy_log;
use log::{Tail, log_of, private_file};
use staged::{Staged, sweep};

pub const COORDINATOR: &str = "dev.diwork.coordinator";
pub const RUNNER: &str = "dev.diwork.runner";

const BINARY: &str = "diwork";
/// How long launchd waits after SIGTERM. The runner needs up to 15 s for its runs.
const EXIT_TIMEOUT_S: u32 = 20;
/// Longer than launchd waits, as it returns from `bootout` before.
const GONE_WITHIN: Duration = Duration::from_secs(30);
/// Just after `bootout`, `bootstrap` may fail for a moment.
const BOOTSTRAP_WITHIN: Duration = Duration::from_secs(5);
const ONLINE_WITHIN: Duration = Duration::from_secs(10);
/// Longer than a service may take to end, should `bootout` wait for that.
const LAUNCHCTL_WITHIN: Duration = Duration::from_secs(40);
/// The first call after an update of Xcode is slow.
const XCODEBUILD_WITHIN: Duration = Duration::from_secs(20);
const ANSWER_WITHIN: Duration = Duration::from_secs(5);
const LOOK_AGAIN: Duration = Duration::from_millis(100);

/// How `launchctl` ended, and all that it wrote.
pub struct Reply {
    pub code: i32,
    pub text: String,
}

/// Where the services live and how to reach launchd.
pub struct Mac<'a> {
    /// The binary to install.
    pub exe: PathBuf,
    /// The directory it goes to.
    pub bin: PathBuf,
    /// The directory of the property lists.
    pub agents: PathBuf,
    pub config: PathBuf,
    pub state: PathBuf,
    /// The login session, `gui/<uid>`.
    pub domain: String,
    /// Makes the `runner.toml` for a machine that has none.
    pub default_config: &'a dyn Fn() -> String,
    pub online_within: Duration,
    /// Runs `launchctl` with these arguments.
    pub launchctl: &'a dyn Fn(&[&str]) -> io::Result<Reply>,
    /// Tells the user something.
    pub tell: &'a dyn Fn(&str),
}

/// Installs or updates the services on this machine.
pub async fn install(force: bool) -> anyhow::Result<i32> {
    here(async |mac| mac.install(force).await).await?;
    let bin = home()?.join(".local/bin");
    if let Some(hint) = path_hint(&bin, &std::env::var_os("PATH").unwrap_or_default()) {
        say(&hint);
    }
    Ok(0)
}

/// What to do when the shell would not find a program in `bin`.
fn path_hint(bin: &Path, path: &OsStr) -> Option<String> {
    let found = std::env::split_paths(path).any(|dir| dir == bin);
    (!found).then(|| {
        format!(
            "{} is not on your PATH. Add this line to the file that your shell reads at its \
             start, for zsh ~/.zshrc: export PATH=\"$HOME/.local/bin:$PATH\"",
            bin.display()
        )
    })
}

/// Removes them from this machine.
pub async fn uninstall(force: bool) -> anyhow::Result<i32> {
    here(async |mac| mac.uninstall(force).await).await?;
    Ok(0)
}

async fn here(act: impl AsyncFnOnce(&Mac<'_>) -> anyhow::Result<()>) -> anyhow::Result<()> {
    ensure!(
        cfg!(target_os = "macos"),
        "the services can be installed only on macOS for now"
    );
    let home = home()?;
    let mac = Mac {
        exe: std::env::current_exe().context("cannot find this program")?,
        bin: home.join(".local/bin"),
        agents: home.join("Library/LaunchAgents"),
        config: paths::config_dir()?,
        state: paths::state_dir()?,
        domain: format!("gui/{}", unsafe { libc::getuid() }),
        default_config: &|| {
            let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
            default_config(&host(), cores, has_xcode())
        },
        online_within: ONLINE_WITHIN,
        launchctl: &launchctl,
        tell: &say,
    };
    // Leaving in the middle would leave no service running, so Ctrl+C has no
    // effect. Everything here ends by itself.
    let kinds = [
        SignalKind::interrupt(),
        SignalKind::terminate(),
        SignalKind::hangup(),
    ];
    let _heard = kinds.map(signal);
    act(&mac).await
}

/// The home directory that launchd gives to the services, if this process means
/// the same directories as they will.
fn home() -> anyhow::Result<PathBuf> {
    let entry = unsafe { libc::getpwuid(libc::getuid()) };
    ensure!(!entry.is_null(), "there is no account for this user");
    let home = unsafe { CStr::from_ptr((*entry).pw_dir) };
    let home = PathBuf::from(OsStr::from_bytes(home.to_bytes()));
    same_places(&home, |name| std::env::var_os(name))?;
    Ok(home)
}

fn same_places(home: &Path, var: impl Fn(&str) -> Option<OsString>) -> anyhow::Result<()> {
    for name in ["DIWORK_STATE_DIR", "DIWORK_CONFIG_DIR"] {
        ensure!(
            var(name).is_none_or(|v| v.is_empty()),
            "{name} is set, but the services always use the default directories: unset it first"
        );
    }
    let ours = var("HOME").unwrap_or_default();
    ensure!(
        Path::new(&ours) == home,
        "HOME is {}, but the home directory of this user is {}",
        ours.display(),
        home.display()
    );
    let text = home.to_str().unwrap_or("\0");
    ensure!(
        !text.contains(char::is_control),
        "the path of the home directory cannot be written to a property list"
    );
    Ok(())
}

fn host() -> String {
    let mut name = [0u8; 256];
    let size = name.len() - 1;
    // Stays empty if it fails.
    unsafe { libc::gethostname(name.as_mut_ptr().cast(), size) };
    let name = CStr::from_bytes_until_nul(&name).unwrap_or_default();
    name.to_string_lossy().into_owned()
}

fn has_xcode() -> bool {
    // `xcode-select -p` is content with the command line tools.
    let mut command = Command::new("xcodebuild");
    command.arg("-version");
    run_within(command, XCODEBUILD_WITHIN).is_ok_and(|reply| reply.code == 0)
}

fn launchctl(args: &[&str]) -> io::Result<Reply> {
    let mut command = Command::new("launchctl");
    command.args(args);
    run_within(command, LAUNCHCTL_WITHIN)
}

/// Runs a program in a group of its own, so that Ctrl+C does not end it either.
/// Ends it if it takes too long, as nobody else could.
fn run_within(mut command: Command, limit: Duration) -> io::Result<Reply> {
    let begin = Instant::now();
    let (mut reader, writer) = io::pipe()?;
    command.stdout(writer.try_clone()?).stderr(writer);
    let mut child = command.stdin(Stdio::null()).process_group(0).spawn()?;
    // Closes our writing ends.
    drop(command);
    let (sender, text) = mpsc::channel();
    std::thread::spawn(move || {
        let mut text = Vec::new();
        let read = reader.read_to_end(&mut text).map(|_| text);
        let _ = sender.send(read);
    });
    let mut ended = || {
        let text = text.recv_timeout(limit).ok()?;
        loop {
            match child.try_wait() {
                Ok(None) if begin.elapsed() < limit => std::thread::sleep(LOOK_AGAIN / 10),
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

impl Mac<'_> {
    /// Everything that can be found out is checked before anything is changed.
    pub async fn install(&self, force: bool) -> anyhow::Result<()> {
        let session = self.launchctl(&["print", &self.domain])?;
        ensure!(
            session.code == 0,
            "there is no login session {}: log in on the screen of this Mac as the same user, \
             and do not use sudo",
            self.domain
        );
        self.nothing_disabled()?;
        let runner_toml = self.config.join("runner.toml");
        // A link that leads nowhere is somebody's configuration as well.
        let is_new = match runner_toml.symlink_metadata() {
            Ok(_) => false,
            Err(e) if e.kind() == ErrorKind::NotFound => true,
            Err(e) => return Err(e).with_context(|| runner_toml.display().to_string()),
        };
        if !is_new {
            load(&runner_toml)?;
        }
        for (label, name) in [(RUNNER, "runner"), (COORDINATOR, "coordinator")] {
            ensure!(
                self.is_loaded(label)? || !self.is_running(label)?,
                "a {name} is running that was not started by launchd, end it first"
            );
        }
        let binary = self.bin.join(BINARY);
        ensure!(
            !self.is_foreign(&binary)?,
            "{} is there already and was not installed by diwork: move it away first",
            binary.display()
        );
        self.interrupted(force).await?;

        // Written beside the old ones, so that only renaming is left to do.
        paths::private_dir(&self.state)
            .with_context(|| format!("cannot use {}", self.state.display()))?;
        for label in [COORDINATOR, RUNNER] {
            let log = log_of(label, &self.state);
            private_file(&log).with_context(|| format!("cannot write {}", log.display()))?;
        }
        for target in self.files().iter().chain([&runner_toml]) {
            sweep(target);
        }
        let exe = self.exe.display();
        let mut program = File::open(&self.exe).with_context(|| format!("cannot read {exe}"))?;
        let mut staged = Vec::new();
        for (label, service) in [(COORDINATOR, "coordinator"), (RUNNER, "runner")] {
            let text = plist(label, &binary, &["daemon", service], &self.state);
            staged.push(Staged::new(self.list_of(label), 0o644, |file| {
                file.write_all(text.as_bytes())
            })?);
        }
        // After the lists, which show that it is ours if this ends half way.
        staged.push(Staged::new(binary, 0o755, |file| {
            io::copy(&mut program, file).map(|_| ())
        })?);
        let mut config = None;
        if is_new {
            let text = (self.default_config)();
            // Its variables may be secret.
            let new = Staged::new(runner_toml.clone(), 0o600, |file| {
                file.write_all(text.as_bytes())
            })?;
            load(&new.temporary)?;
            config = Some(new);
        }

        // Something may have started meanwhile.
        if let Some(runs) = self.interrupted(force).await? {
            (self.tell)(&format!("ending {runs}"));
        }
        let replace = || {
            config.map_or(Ok(()), Staged::add)?;
            staged.into_iter().try_for_each(Staged::replace)
        };
        replace().context(
            "some files may already be replaced, solve this and run diwork runner install again",
        )?;
        let name = load(&runner_toml)?;
        let started = async {
            self.stop(RUNNER).await?;
            self.stop(COORDINATOR).await?;
            let logs = [COORDINATOR, RUNNER].map(|label| Tail::new(log_of(label, &self.state)));
            self.start(COORDINATOR).await?;
            self.start(RUNNER).await?;
            self.online(&name, logs).await
        };
        let slots = started.await.with_context(|| {
            format!(
                "the files are installed, but the services do not run as they should. \
                 The logs are {} and {}. Try again, or undo it with: diwork runner uninstall",
                log_of(COORDINATOR, &self.state).display(),
                log_of(RUNNER, &self.state).display()
            )
        })?;

        let version = env!("CARGO_PKG_VERSION");
        (self.tell)(&format!(
            "diwork {version} is installed, {name} is online with {slots} slots"
        ));
        let config = runner_toml.display();
        (self.tell)(&match is_new {
            true => format!("the settings of this machine are new, have a look at {config}"),
            false => format!("the settings of this machine are as they were in {config}"),
        });
        (self.tell)(&format!("the logs are in {}", self.state.display()));
        Ok(())
    }

    /// Leaves the configuration and the state where they are.
    pub async fn uninstall(&self, force: bool) -> anyhow::Result<()> {
        if let Some(runs) = self.interrupted(force).await? {
            (self.tell)(&format!("ending {runs}"));
        }
        let binary = self.bin.join(BINARY);
        let is_foreign = self.is_foreign(&binary)?;
        self.stop(RUNNER).await?;
        self.stop(COORDINATOR).await?;
        if is_foreign {
            let binary = binary.display();
            (self.tell)(&format!("{binary} stays, it was not installed by diwork"));
        }
        let mut removed = false;
        // The lists last, as they show that the binary is ours.
        for file in self.files() {
            sweep(&file);
            if is_foreign && file == binary {
                continue;
            }
            match std::fs::remove_file(&file) {
                Ok(()) => {
                    removed = true;
                    (self.tell)(&format!("removed {}", file.display()));
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(e).with_context(|| format!("cannot remove {}", file.display()));
                }
            }
        }
        if !removed {
            (self.tell)("diwork was not installed");
        }
        for (what, dir) in [
            ("the configuration", &self.config),
            (
                "the state, with runs that still wait, and the logs",
                &self.state,
            ),
        ] {
            if dir.exists() {
                (self.tell)(&format!("{what} stays in {}", dir.display()));
            }
        }
        Ok(())
    }

    /// The runs that end when the services do, if there are any and that is wanted.
    async fn interrupted(&self, force: bool) -> anyhow::Result<Option<String>> {
        let on_disk = runner::living_runs(&self.state);
        let (us, session) = unsafe { (libc::getpid(), libc::getsid(0)) };
        for run in &on_disk {
            // Force does not help: we would be ended half way.
            ensure!(
                run.pid != session && run.pid != us && !run.owned.iter().any(|(pid, _)| *pid == us),
                "this is running inside {}, which would be ended: start it outside of diwork",
                run.run
            );
        }
        let runs: Vec<String> = match self.snapshot().await {
            Ok(Some(snapshot)) => {
                let active = snapshot.runs.iter().filter(|r| r.state.is_active());
                active
                    .map(|r| format!("{} ({} {})", r.run, r.project, r.id))
                    .collect()
            }
            // The runner goes on without it.
            Ok(None) => on_disk.into_iter().map(|r| r.run).collect(),
            Err(e) if force => {
                (self.tell)(&format!("it is not known what runs now: {e:#}"));
                return Ok(Some("whatever runs".into()));
            }
            Err(e) => {
                return Err(e.context(
                    "it is not known whether something runs now, --force goes on and ends it",
                ));
            }
        };
        if runs.is_empty() {
            return Ok(None);
        }
        let runs = runs.join(", ");
        ensure!(
            force,
            "this would end what runs now: {runs}. Wait until it is done, or use --force"
        );
        Ok(Some(runs))
    }

    /// None when there is no coordinator.
    async fn snapshot(&self) -> anyhow::Result<Option<Snapshot>> {
        let ask = async {
            let socket = self.state.join("diwork.sock");
            let mut conn = match Conn::open(&socket).await {
                Ok(conn) => conn,
                Err(e)
                    if [ErrorKind::NotFound, ErrorKind::ConnectionRefused].contains(&e.kind()) =>
                {
                    return Ok(None);
                }
                Err(e) => {
                    return Err(e).with_context(|| format!("cannot use {}", socket.display()));
                }
            };
            conn.snapshot().await.map(Some)
        };
        let answer = timeout(ANSWER_WITHIN, ask).await;
        answer.context("the coordinator does not answer")?
    }

    /// Whether there is something at the place of our binary that we did not put
    /// there. Ours comes with services, and is never a link.
    fn is_foreign(&self, binary: &Path) -> anyhow::Result<bool> {
        let file = match binary.symlink_metadata() {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e).with_context(|| binary.display().to_string()),
        };
        if !file.is_file() {
            return Ok(true);
        }
        for label in [COORDINATOR, RUNNER] {
            if self.list_of(label).exists() || self.is_loaded(label)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn launchctl(&self, args: &[&str]) -> anyhow::Result<Reply> {
        (self.launchctl)(args).context("cannot run launchctl")
    }

    /// All that is installed besides the configuration, the binary first.
    fn files(&self) -> [PathBuf; 3] {
        let binary = self.bin.join(BINARY);
        [binary, self.list_of(RUNNER), self.list_of(COORDINATOR)]
    }

    fn list_of(&self, label: &str) -> PathBuf {
        self.agents.join(format!("{label}.plist"))
    }

    /// launchd remembers `launchctl disable` for good, and `bootstrap` then fails
    /// without saying why.
    fn nothing_disabled(&self) -> anyhow::Result<()> {
        let domain = &self.domain;
        let list = self.launchctl(&["print-disabled", domain])?.text;
        for label in [COORDINATOR, RUNNER] {
            let entry = format!("\"{label}\" => ");
            let states = list.lines().filter_map(|l| l.trim().strip_prefix(&entry));
            // Older versions of macOS say `true`.
            let is_disabled = states
                .into_iter()
                .any(|s| ["disabled", "true"].contains(&s));
            ensure!(
                !is_disabled,
                "{label} is disabled in launchd. To allow it again: \
                 launchctl enable {domain}/{label}"
            );
        }
        Ok(())
    }

    fn is_loaded(&self, label: &str) -> anyhow::Result<bool> {
        let service = format!("{}/{label}", self.domain);
        let reply = self.launchctl(&["print", &service])?;
        match reply.code {
            0 => Ok(true),
            // No such session, no such service.
            112 | 113 => Ok(false),
            // Not to be taken for a service that is gone.
            code => bail!(
                "launchctl print {service} failed with {code}: {}",
                reply.text
            ),
        }
    }

    /// Whether there is a process, whoever has started it.
    fn is_running(&self, label: &str) -> anyhow::Result<bool> {
        let lock = self.state.join(format!("{}.lock", short(label)));
        Ok(lock.exists() && paths::lock(&lock)?.is_none())
    }

    async fn stop(&self, label: &str) -> anyhow::Result<()> {
        if !self.is_loaded(label)? {
            return Ok(());
        }
        let service = format!("{}/{label}", self.domain);
        let reply = self.launchctl(&["bootout", &service])?;
        let begin = Instant::now();
        while self.is_loaded(label)? || self.is_running(label)? {
            let text = &reply.text;
            ensure!(
                begin.elapsed() < GONE_WITHIN,
                "launchd did not end {label}: {text}"
            );
            sleep(LOOK_AGAIN).await;
        }
        Ok(())
    }

    async fn start(&self, label: &str) -> anyhow::Result<()> {
        let list = self.list_of(label);
        let list = list.to_str().context("a path is not valid UTF-8")?;
        let begin = Instant::now();
        loop {
            let reply = self.launchctl(&["bootstrap", &self.domain, list])?;
            if reply.code == 0 || self.is_loaded(label)? {
                return Ok(());
            }
            ensure!(
                begin.elapsed() < BOOTSTRAP_WITHIN,
                "launchd did not start {label}: {}",
                reply.text
            );
            sleep(LOOK_AGAIN).await;
        }
    }

    /// Waits until the runner is connected and returns its slots.
    async fn online(&self, name: &str, logs: [Tail; 2]) -> anyhow::Result<u32> {
        let [coordinator, runner] = logs;
        let begin = Instant::now();
        loop {
            let (why, log) = match self.snapshot().await {
                Ok(Some(snapshot)) => {
                    let ours = snapshot.runners.into_iter().find(|r| r.name == name);
                    match ours {
                        Some(r) if r.online => return Ok(r.slots),
                        // As when it speaks another version.
                        Some(r) if r.blocked.is_some() => (
                            format!("{name}: {}", r.blocked.unwrap_or_default()),
                            &runner,
                        ),
                        _ => (format!("the runner {name} has not connected"), &runner),
                    }
                }
                Ok(None) => ("the coordinator is not running".into(), &coordinator),
                Err(e) => (format!("{e:#}"), &coordinator),
            };
            if begin.elapsed() >= self.online_within {
                match log.last_line() {
                    Some(line) => bail!("{why}. Its log says: {line}"),
                    None => bail!(why),
                }
            }
            sleep(LOOK_AGAIN).await;
        }
    }
}

/// Checks a `runner.toml` and returns the name in it.
fn load(runner_toml: &Path) -> anyhow::Result<String> {
    let config = load_runner(runner_toml)?;
    runner::check(&config).with_context(|| runner_toml.display().to_string())?;
    Ok(config.name)
}

/// `runner` for `dev.diwork.runner`.
fn short(label: &str) -> &str {
    label.rsplit('.').next().unwrap_or(label)
}

/// The property list of a service that runs `exe` with `args`. It has no variables
/// of the user: every command gets those of whoever submits it.
pub fn plist(label: &str, exe: &Path, args: &[&str], state: &Path) -> String {
    let string = |text: &str| format!("<string>{}</string>", escaped(text));
    let path = |path: &Path| string(&path.to_string_lossy());
    let args: String = std::iter::once(path(exe))
        .chain(args.iter().map(|arg| string(arg)))
        .map(|arg| format!("\n\t\t{arg}"))
        .collect();
    let label_string = string(label);
    let log = path(&log_of(label, state));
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

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use serde_json::{Value, json};

    use super::*;
    use crate::runner::procs::start_time;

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
        plist(RUNNER, exe, &["daemon", "runner"], state)
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn plist_is_valid() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), runner_plist()).unwrap();
        let mut lint = Command::new("plutil");
        let lint = lint.arg("-lint").arg(file.path()).output().unwrap();
        assert!(lint.status.success(), "{lint:?}");
    }

    #[cfg(target_os = "macos")]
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

    #[cfg(target_os = "macos")]
    #[test]
    fn paths_with_spaces_and_ampersands_are_escaped() {
        let exe = Path::new("/u/a & b <c>/diwork");
        let list = read(&plist(RUNNER, exe, &["daemon"], Path::new("/u/R&D x")));
        assert_eq!(list["ProgramArguments"][0], "/u/a & b <c>/diwork");
        assert_eq!(list["StandardErrorPath"], "/u/R&D x/runner.log");
    }

    #[test]
    fn the_directories_must_be_those_of_the_services() {
        let check = |vars: &[(&str, &str)]| {
            let var = |name: &str| vars.iter().find(|v| v.0 == name).map(|v| v.1.into());
            same_places(Path::new("/u"), var)
        };
        assert!(check(&[("HOME", "/u"), ("DIWORK_STATE_DIR", "")]).is_ok());
        assert!(check(&[]).is_err());
        assert!(check(&[("HOME", "/tmp/other")]).is_err());
        for name in ["DIWORK_STATE_DIR", "DIWORK_CONFIG_DIR"] {
            let error = check(&[("HOME", "/u"), (name, "/x")]).unwrap_err();
            assert!(error.to_string().starts_with(name));
        }
    }

    #[test]
    fn a_program_has_to_answer_in_time() {
        let shell = |script: &str| {
            let mut command = Command::new("sh");
            command.args(["-c", script]);
            command
        };
        let limit = Duration::from_secs(20);
        let reply = run_within(shell("echo out; echo err >&2; exit 3"), limit).unwrap();
        assert_eq!((reply.code, reply.text.as_str()), (3, "out\nerr"));
        // One that writes nothing more is not done yet, and its children count too.
        for script in [
            "sleep 5",
            "exec >/dev/null 2>&1; sleep 5",
            "sleep 5 & exit 0",
        ] {
            let begin = Instant::now();
            let error = run_within(shell(script), Duration::from_millis(200));
            let error = error.err().expect(script);
            assert_eq!(error.kind(), ErrorKind::TimedOut, "{script}");
            assert!(begin.elapsed() < Duration::from_secs(4), "{script}");
        }
    }

    #[test]
    fn the_line_for_path_is_shown_only_when_it_is_needed() {
        let bin = Path::new("/u/.local/bin");
        assert_eq!(path_hint(bin, "/bin:/u/.local/bin/".as_ref()), None);
        let hint = path_hint(bin, "/bin:/u/.local/bin2".as_ref()).unwrap();
        assert!(hint.ends_with("export PATH=\"$HOME/.local/bin:$PATH\""));
    }

    /// Runs the installer where a crashed or silent coordinator has left only the
    /// file of the runner, with this process as the only one of the run.
    #[tokio::test]
    async fn an_update_from_inside_a_run_is_refused_even_by_force() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        std::fs::create_dir(path("state")).unwrap();
        let pid = std::process::id() as i32;
        let start = start_time(pid).unwrap();
        let runs = json!([{"run": "r-1", "pid": pid, "start": start, "owned": []}]);
        std::fs::write(path("state/runs.json"), runs.to_string()).unwrap();
        let calls = RefCell::new(Vec::new());
        let launchctl = |args: &[&str]| {
            calls.borrow_mut().push(args.join(" "));
            let code = if args[1].contains("dev.") { 113 } else { 0 };
            Ok(Reply {
                code,
                text: String::new(),
            })
        };
        let mac = Mac {
            exe: std::env::current_exe().unwrap(),
            bin: path("bin"),
            agents: path("agents"),
            config: path("config"),
            state: path("state"),
            domain: "gui/1".into(),
            default_config: &|| default_config("box", 8, false),
            online_within: Duration::from_secs(1),
            launchctl: &launchctl,
            tell: &|_| {},
        };
        for force in [false, true] {
            for error in [mac.install(force).await, mac.uninstall(force).await] {
                let error = format!("{:#}", error.unwrap_err());
                assert!(error.contains("inside r-1"), "{error}");
            }
        }
        assert!(calls.borrow().iter().all(|c| c.starts_with("print")));
        assert!(!path("bin").exists());
    }
}

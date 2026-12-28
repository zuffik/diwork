//! Talks to the coordinator for a user in a terminal or a script.
//!
//! What diwork itself has to say goes to stderr and starts with `diwork: `.

mod agent;
pub mod cleanup;
mod copy;
pub mod events;
pub mod existing;
mod nested;
mod print;
pub mod run;
pub mod status;

use serde_json::Value;
use serde_json::error::Category;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use tokio::io::{BufReader, Interest};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::{sleep, timeout};

pub use print::Closed;

use crate::cli::RunArgs;
use crate::config::tasks::{git_root, holds_home};
use crate::config::{CopySpec, RunnerConfig, load_runner, resolve};
use crate::paths;
use crate::proto::{ClientRequest, Request, Response, Snapshot, Submit};
use crate::runner::RUN_VARIABLE;
use crate::service::{Service, list_if_installed};
use crate::version::{mismatch, version};
use crate::wire::{Lines, WireError, send};

/// How long a coordinator that was just started may take to listen.
const START_WITHIN: Duration = Duration::from_secs(5);
/// How long to wait for the versions, which are not what was asked for.
const ANSWER_WITHIN: Duration = Duration::from_secs(2);
/// Between two attempts to connect again.
const RETRY: Duration = Duration::from_millis(250);
/// A restart of the coordinator or the runner is over before this, so nobody has to know.
const QUIET: Duration = Duration::from_secs(5);

/// How long a nested command waits for a coordinator that is being restarted: a failure
/// would fail the build around it, and the outer run goes on meanwhile. An update ends
/// the old one, which takes a moment, and then tries `bootstrap` for up to 5 s. launchd
/// may put off the start by 10 s, and the new one has 5 s to listen. That makes a bit
/// more than 20 s, and some more are for a machine that is busy.
const RESTARTS_WITHIN: Duration = Duration::from_secs(30);

/// How long a nested command waits for one answer of a coordinator that is there. It
/// usually takes milliseconds, so this one hangs.
const ANSWERS_WITHIN: Duration = Duration::from_secs(30);

/// Prints a message of diwork. Whoever does not listen misses it.
pub fn say(message: &str) {
    let _ = io::stderr().write_all(format!("diwork: {message}\n").as_bytes());
}

pub struct Conn {
    lines: Lines<BufReader<OwnedReadHalf>>,
    writer: OwnedWriteHalf,
}

/// One of the messages that matter arrived, but it cannot be read.
pub struct Damaged;

type Incoming = Result<Response, Damaged>;

impl Conn {
    fn new(stream: UnixStream) -> Conn {
        let (reader, writer) = stream.into_split();
        Conn {
            lines: Lines::new(BufReader::new(reader)),
            writer,
        }
    }

    /// Connects to a coordinator that is running.
    pub async fn open(socket: &Path) -> io::Result<Conn> {
        Ok(Conn::new(UnixStream::connect(socket).await?))
    }

    /// The same, but starts the coordinator if it is not there.
    pub async fn open_or_start(socket: &Path) -> anyhow::Result<Conn> {
        let failed = match Conn::open(socket).await {
            Ok(conn) => return Ok(conn),
            Err(e) => e,
        };
        let absent = [ErrorKind::NotFound, ErrorKind::ConnectionRefused];
        ensure!(
            absent.contains(&failed.kind()),
            "cannot connect to {}: {failed}",
            socket.display()
        );
        let absent = format!("the coordinator is not running at {}", socket.display());
        let elsewhere = elsewhere_at().map(|address| {
            format!("the coordinator of this machine is at {address}: use diwork there")
        });
        if !is_service(std::env::var_os("DIWORK_STATE_DIR").as_deref()) {
            bail!(elsewhere.unwrap_or(absent));
        }
        let mut known = true;
        let started = async {
            let kickstart = tokio::task::spawn_blocking(|| kickstart().status()).await;
            if !kickstart.is_ok_and(|status| status.is_ok_and(|s| s.success())) {
                known = false;
                return None;
            }
            loop {
                if let Ok(conn) = Conn::open(socket).await {
                    return Some(conn);
                }
                sleep(Duration::from_millis(50)).await;
            }
        };
        let started = timeout(START_WITHIN, started).await.ok().flatten();
        started.with_context(|| {
            let log = socket.with_file_name("coordinator.log");
            if let Some(elsewhere) = elsewhere {
                return elsewhere;
            }
            let launchd = match list_if_installed(Service::Coordinator) {
                _ if known => Launchd::Knows,
                Some(list) => Launchd::HasOnly(list),
                None => Launchd::HasNothing,
            };
            not_started(&absent, &launchd, &log)
        })
    }

    /// The same for a nested command, which waits for a coordinator that is being restarted.
    async fn open_patiently(socket: &Path) -> anyhow::Result<Conn> {
        let begin = Instant::now();
        let mut told = false;
        // It may have to be started, but asking launchd once is enough.
        if let Ok(conn) = Conn::open_or_start(socket).await {
            return Ok(conn);
        }
        loop {
            match Conn::open(socket).await {
                Ok(conn) => return Ok(conn),
                Err(e) if may_be_restarting(&e) && begin.elapsed() < RESTARTS_WITHIN => {}
                // Says what is wrong by now.
                Err(_) => return Conn::open_or_start(socket).await,
            }
            if begin.elapsed() >= QUIET && !told {
                told = true;
                say("waiting for the coordinator, which may just be restarting");
            }
            sleep(RETRY).await;
        }
    }

    /// Asks again if the coordinator is restarted meanwhile, for a nested command. Only for
    /// what may be asked twice. Fails if there is no answer although the coordinator is
    /// there.
    async fn ask_patiently(&mut self, socket: &Path, request: Request) -> anyhow::Result<Response> {
        let mut gone_since = None;
        loop {
            let answer = timeout(ANSWERS_WITHIN, self.ask(request.clone())).await;
            let answer = answer.with_context(|| {
                let limit = ANSWERS_WITHIN.as_secs();
                format!("the coordinator has not answered within {limit} s, although it is running")
            })?;
            match answer {
                Err(e)
                    if may_be_restarting(&e)
                        && gone_since.get_or_insert_with(Instant::now).elapsed()
                            < RESTARTS_WITHIN => {}
                answer => return Ok(answer?),
            }
            // One that closes every connection must not be asked all the time.
            sleep(RETRY).await;
            *self = Conn::open_patiently(socket).await?;
        }
    }

    /// The same as `open_or_start`, and compares the versions first. For a command that
    /// asks for something that does not have them.
    pub async fn open_and_compare(socket: &Path) -> anyhow::Result<Conn> {
        let mut conn = Conn::open_or_start(socket).await?;
        if is_nested() {
            return Ok(conn);
        }
        let Ok(Ok(snapshot)) = timeout(ANSWER_WITHIN, conn.snapshot()).await else {
            // The answer may still come, or the connection may be closed. What is wrong
            // is said when the real request fails.
            return Conn::open_or_start(socket).await;
        };
        compare_versions(&snapshot);
        Ok(conn)
    }

    pub async fn send(&mut self, request: Request) -> io::Result<()> {
        send(&mut self.writer, &ClientRequest::from(request)).await
    }

    /// The next message, or None when the connection is gone. Loses nothing when
    /// dropped early.
    pub async fn next(&mut self) -> Option<Incoming> {
        loop {
            let value: Value = match self.lines.next().await {
                Ok(value) => value?,
                // Half a message before the end.
                Err(WireError::Invalid {
                    category: Category::Eof,
                    ..
                })
                | Err(WireError::Io(_)) => return None,
                Err(_) => return Some(Err(Damaged)),
            };
            let kind = value["type"].as_str().map(str::to_string);
            match serde_json::from_value(value) {
                Ok(message) => return Some(Ok(message)),
                Err(_) => match kind.as_deref() {
                    None
                    | Some(
                        "accepted" | "snapshot" | "log" | "log_end" | "run" | "why" | "ok"
                        | "error",
                    ) => return Some(Err(Damaged)),
                    // Something newer.
                    Some(_) => {}
                },
            }
        }
    }

    /// The next line as it came, or None when the connection is gone.
    async fn next_line(&mut self) -> Option<Vec<u8>> {
        self.lines.next_line().await.ok().flatten()
    }

    pub(crate) async fn snapshot(&mut self) -> anyhow::Result<Snapshot> {
        snapshot_in(self.ask(Request::Status).await?)
    }

    /// Returns once the coordinator is gone, even if what it sent before was not
    /// read yet.
    pub async fn closed(&self) {
        let socket = self.lines.get_ref().get_ref();
        while let Ok(ready) = socket.ready(Interest::READABLE).await {
            if ready.is_read_closed() {
                return;
            }
            // It is ready all the time, as there is something to read.
            sleep(Duration::from_millis(250)).await;
        }
    }

    /// Sends a request that has a single answer. One that cannot be read is an
    /// error, as no other will come.
    pub async fn ask(&mut self, request: Request) -> io::Result<Response> {
        self.send(request).await?;
        let closed = "the coordinator closed the connection";
        let closed = || io::Error::new(ErrorKind::UnexpectedEof, closed);
        let line = self.next_line().await.ok_or_else(closed)?;
        serde_json::from_slice(&line).map_err(|e| match e.is_eof() {
            // Half an answer.
            true => closed(),
            false => io::Error::other("the answer of the coordinator cannot be read"),
        })
    }
}

/// Whether the connection failed as it does while the coordinator is restarted.
fn may_be_restarting(e: &io::Error) -> bool {
    use ErrorKind::*;
    let kinds = [
        NotFound,
        ConnectionRefused,
        ConnectionReset,
        BrokenPipe,
        NotConnected,
        UnexpectedEof,
    ];
    kinds.contains(&e.kind())
}

fn snapshot_in(answer: Response) -> anyhow::Result<Snapshot> {
    match answer {
        Response::Snapshot(snapshot) => Ok(snapshot),
        other => bail!(refusal(other)),
    }
}

/// What to say about an answer that is not the one asked for.
fn refusal(answer: Response) -> String {
    match answer {
        Response::Error { message, .. } => message,
        _ => "the coordinator gave an unexpected answer".into(),
    }
}

/// What launchd has of the coordinator.
enum Launchd {
    Knows,
    /// It is installed, but launchd was told to forget it, as in the middle of an update.
    HasOnly(PathBuf),
    HasNothing,
}

/// Why there is no coordinator although launchd was asked for it.
fn not_started(absent: &str, launchd: &Launchd, log: &Path) -> String {
    match launchd {
        Launchd::Knows => {}
        Launchd::HasOnly(_) if !cfg!(target_os = "macos") => {
            return format!(
                "{absent}. It is installed, but systemd could not start it, see: \
                 systemctl --user status diwork-coordinator"
            );
        }
        Launchd::HasOnly(list) => {
            let uid = unsafe { libc::getuid() };
            return format!(
                "{absent}. It is installed, but launchd does not have it now, as during an \
                 update. If there is none: launchctl bootstrap gui/{uid} '{}'",
                list.display()
            );
        }
        Launchd::HasNothing => {
            return format!(
                "{absent} and could not be started. To install it: diwork coordinator install"
            );
        }
    }
    let absent = format!("{absent} and did not start");
    match last_line(log) {
        Some(line) => format!("{absent}. The last line of {}: {line}", log.display()),
        None => format!("{absent}, see {}", log.display()),
    }
}

/// The last line with anything in it.
fn last_line(log: &Path) -> Option<String> {
    let mut file = File::open(log).ok()?;
    let length = file.metadata().ok()?.len();
    file.seek(SeekFrom::Start(length.saturating_sub(4096)))
        .ok()?;
    let mut end = Vec::new();
    file.take(4096).read_to_end(&mut end).ok()?;
    let end = String::from_utf8_lossy(&end);
    let line = end.lines().rfind(|line| !line.trim().is_empty())?;
    // It must not do anything to the terminal.
    Some(line.replace(char::is_control, "\u{fffd}"))
}

/// Whether a run has called this. The call that started the run has already said what
/// there is to say about versions.
fn is_nested() -> bool {
    std::env::var_os(RUN_VARIABLE).is_some_and(|run| !run.is_empty())
}

/// Says so when a service has another version than this program. Once for each command.
fn compare_versions(snapshot: &Snapshot) {
    if is_nested() {
        return;
    }
    let installed = is_service(std::env::var_os("DIWORK_STATE_DIR").as_deref());
    if let Some(message) = mismatch(snapshot, version(), installed) {
        say(&message);
    }
}

/// Whether the coordinator is the one that launchd takes care of. A state
/// directory chosen by hand belongs to one that somebody started by hand.
fn is_service(state_dir: Option<&OsStr>) -> bool {
    state_dir.is_none_or(OsStr::is_empty)
}

/// Where the coordinator is, if not on this machine.
fn elsewhere_at() -> Option<String> {
    let machine = load_runner(&paths::config_dir().ok()?.join("runner.toml")).ok()?;
    machine.is_remote().then_some(machine.coordinator)
}

fn kickstart() -> Command {
    if !cfg!(target_os = "macos") {
        let mut command = Command::new("systemctl");
        command
            .args(["--user", "start", "diwork-coordinator.service"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        return command;
    }
    let mut command = Command::new("launchctl");
    let uid = unsafe { libc::getuid() };
    command
        .arg("kickstart")
        .arg(format!("gui/{uid}/{}", Service::Coordinator.label()))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

pub fn socket() -> anyhow::Result<PathBuf> {
    Ok(paths::state_dir()?.join("diwork.sock"))
}

/// How a command gets run.
pub enum Prepared {
    Here(Box<Asked>),
    /// Without a coordinator, as a part of the run that has called it.
    Elsewhere(Box<Command>),
}

/// What is needed to ask for it.
pub struct Asked {
    /// `Submit` or `Why`.
    request: Request,
    socket: PathBuf,
    /// The settings of this machine.
    machine: RunnerConfig,
}

/// Turns the arguments into a request and finds the socket to send it to.
pub fn prepare(args: RunArgs) -> anyhow::Result<Prepared> {
    let socket = socket()?;
    let config = paths::config_dir()?;
    let dir = args.dir.display();
    // The same directory by another path must not count as another one.
    let dir = args.dir.canonicalize().with_context(|| dir.to_string())?;
    ensure!(dir.is_dir(), "{} is not a directory", dir.display());
    ensure!(
        dir.to_str().is_some(),
        "the path of the directory is not valid UTF-8: {}",
        dir.display()
    );
    let (task, copy) = resolve(
        &dir,
        &args.command,
        &args.overrides,
        &config.join("config.toml"),
    )?;
    let machine = load_runner(&config.join("runner.toml"))
        .context("the settings of this machine are missing or wrong, see: diwork runner install")?;
    let (env, skipped) = environment(std::env::vars_os());
    if !skipped.is_empty() {
        let names = skipped.join(", ");
        say(&format!(
            "variables that are not valid UTF-8 are left out: {names}"
        ));
    }
    for name in &args.env {
        ensure!(env.contains_key(name), "--env {name}: it is not set");
    }
    if machine.is_remote() {
        // The coordinator is elsewhere and does not take commands from here.
        return Ok(Prepared::Elsewhere(Box::new(elsewhere(
            &dir,
            &args.command,
            &machine,
        )?)));
    }
    let may_copy = !args.detach && !holds_home(&copy.root);
    let agent = agent::agent(&env);
    let submit = Box::new(Submit {
        origin: machine.name.clone(),
        project: project(&dir),
        dir,
        command: args.command,
        agent_session: agent.as_deref().and_then(|a| agent::session(a, &env)),
        agent,
        task,
        env,
        detach: args.detach,
        force: args.force,
        max_wait_s: args.max_wait.map(|d| d.as_secs()),
        // Nobody is left to copy for one that is detached.
        copy: may_copy.then_some(CopySpec {
            env: args.env,
            ..copy
        }),
    });
    let request = match args.why {
        true => Request::Why(submit),
        false => Request::Submit(submit),
    };
    Ok(Prepared::Here(Box::new(Asked {
        request,
        socket,
        machine,
    })))
}

/// On a machine without the coordinator: a command that the command of a run has called
/// is a part of it. It ends with the run, as its descendant.
fn elsewhere(dir: &Path, command: &str, machine: &RunnerConfig) -> anyhow::Result<Command> {
    ensure!(
        is_nested(),
        "the coordinator of this machine is at {}, give commands to diwork there",
        machine.coordinator
    );
    let setup = machine.setup.as_deref().unwrap_or_default();
    let mut bash = Command::new("bash");
    bash.arg("-c").arg(format!("{setup}\n{command}"));
    bash.current_dir(dir).envs(&machine.env);
    Ok(bash)
}

/// The variables that can be sent, and the names of the others.
fn environment(
    vars: impl Iterator<Item = (OsString, OsString)>,
) -> (BTreeMap<String, String>, Vec<String>) {
    let mut env = BTreeMap::new();
    let mut skipped = Vec::new();
    for (name, value) in vars {
        match (name.into_string(), value.into_string()) {
            (Ok(name), Ok(value)) => {
                env.insert(name, value);
            }
            (Ok(name), Err(_)) => skipped.push(name),
            (Err(name), _) => skipped.push(name.to_string_lossy().into_owned()),
        }
    }
    (env, skipped)
}

/// The name of the git repository `dir` is in, which a linked worktree shares
/// with the main one, or of the directory itself.
fn project(dir: &Path) -> String {
    let root = git_root(dir).unwrap_or(dir);
    let main = main_repository(&root.join(".git"));
    let name = main.as_deref().unwrap_or(root).file_name();
    // Only the root of the file system has no name.
    name.map_or("/".into(), |name| name.to_string_lossy().into_owned())
}

/// Where the main repository is, if `git` is the `.git` file of a linked worktree.
fn main_repository(git: &Path) -> Option<PathBuf> {
    let read = |path: &Path| Some(std::fs::read_to_string(path).ok()?.trim_end().to_string());
    let text = read(git)?;
    // `join` keeps an absolute path as it is.
    let own = git.parent()?.join(text.strip_prefix("gitdir: ")?);
    // Not there for a submodule, which is a project of its own.
    let common = own.join(read(&own.join("commondir"))?);
    let common = common.canonicalize().ok()?;
    match common.file_name()? == ".git" {
        true => common.parent().map(Path::to_path_buf),
        // A bare repository, often named `project.git`.
        false => Some(match common.extension() {
            Some(extension) if extension == "git" => common.with_extension(""),
            _ => common,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::ffi::OsStringExt;

    use super::*;

    #[test]
    fn a_coordinator_that_cannot_start_says_where_its_log_is() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("coordinator.log");
        let shown = log.display();
        let message = || not_started("it is not running", &Launchd::Knows, &log);
        assert_eq!(
            message(),
            format!("it is not running and did not start, see {shown}")
        );
        let lines = "old\ndiwork: cannot open the database: \x1b[1mdisk full\n\n  \n";
        std::fs::write(&log, "x".repeat(100_000) + lines).unwrap();
        let last = "diwork: cannot open the database: \u{fffd}[1mdisk full";
        assert_eq!(
            message(),
            format!("it is not running and did not start. The last line of {shown}: {last}")
        );
        // Whatever an earlier installation has left there.
        let message = not_started("it is not running", &Launchd::HasNothing, &log);
        let expected = "it is not running and could not be started. \
                        To install it: diwork coordinator install";
        assert_eq!(message, expected);
        // An update is not over, or somebody has unloaded it.
        let list = Launchd::HasOnly("/u/x.plist".into());
        let message = not_started("it is not running", &list, &log);
        assert!(!message.contains("diwork coordinator install"), "{message}");
        assert!(message.contains("It is installed"), "{message}");
        #[cfg(target_os = "macos")]
        assert!(message.ends_with(" '/u/x.plist'"), "{message}");
    }

    #[test]
    fn only_the_default_coordinator_is_started() {
        assert!(is_service(None));
        assert!(is_service(Some("".as_ref())));
        assert!(!is_service(Some("/tmp/state".as_ref())));
        let command = format!("{:?}", kickstart());
        let uid = unsafe { libc::getuid() };
        let expected = match cfg!(target_os = "macos") {
            true => format!(r#""launchctl" "kickstart" "gui/{uid}/dev.diwork.coordinator""#),
            false => r#""systemctl" "--user" "start" "diwork-coordinator.service""#.into(),
        };
        assert_eq!(command, expected);
    }

    #[test]
    fn variables_that_are_not_text_are_named_without_their_value() {
        let bad = || OsString::from_vec(b"x\xff".to_vec());
        let vars = [
            ("A".into(), "1".into()),
            ("B".into(), bad()),
            (bad(), "2".into()),
        ];
        let (env, skipped) = environment(vars.into_iter());
        assert_eq!(env, BTreeMap::from([("A".into(), "1".into())]));
        assert_eq!(skipped, ["B", "x\u{fffd}"]);
    }

    /// Creates files, or directories where the name ends with a slash.
    fn tree(files: &[(&str, &str)]) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        for (name, text) in files {
            let path = root.path().join(name);
            if name.ends_with('/') {
                std::fs::create_dir_all(path).unwrap();
            } else {
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, text).unwrap();
            }
        }
        root
    }

    #[test]
    fn project_is_the_repository_or_the_directory() {
        let root = tree(&[("shop/.git/", ""), ("shop/apps/web/", ""), ("plain/", "")]);
        assert_eq!(project(&root.path().join("shop")), "shop");
        assert_eq!(project(&root.path().join("shop/apps/web")), "shop");
        assert_eq!(project(&root.path().join("plain")), "plain");
        assert_eq!(project(Path::new("/")), "/");
    }

    #[test]
    fn a_linked_worktree_has_the_name_of_the_main_repository() {
        let root = tree(&[
            ("shop/.git/worktrees/fix/commondir", "../..\n"),
            ("relative/.git", "gitdir: ../shop/.git/worktrees/fix\n"),
            ("bare.git/worktrees/fix/commondir", "../..\n"),
            ("of-bare/.git", "gitdir: ../bare.git/worktrees/fix\n"),
            ("shop/.git/modules/lib/", ""),
            ("shop/lib/.git", "gitdir: ../.git/modules/lib\n"),
            ("broken/.git", "something else"),
        ]);
        let git = root.path().join("shop/.git/worktrees/fix");
        std::fs::create_dir(root.path().join("absolute")).unwrap();
        let text = format!("gitdir: {}\n", git.display());
        std::fs::write(root.path().join("absolute/.git"), text).unwrap();
        for (dir, expected) in [
            ("relative", "shop"),
            ("absolute", "shop"),
            ("of-bare", "bare"),
            ("shop/lib", "lib"),
            ("broken", "broken"),
        ] {
            assert_eq!(project(&root.path().join(dir)), expected);
        }
    }
}

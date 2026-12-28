//! Starts the services and clients of a test, and ends whatever is left of them.

use std::cell::RefCell;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use diwork::runner::procs::{group, start_time};
use libc::{SIGHUP, SIGINT, SIGKILL, SIGTERM, c_int};
use serde_json::{Value, json};

/// Ends a test that hangs. Far above what any of them needs.
pub const PATIENCE: Duration = Duration::from_secs(60);
/// Long enough to notice something that must not happen.
pub const MOMENT: Duration = Duration::from_millis(400);
const PATH: &str = "/usr/bin:/bin:/usr/sbin:/sbin";

/// The binary to test, in a place of its own: every call of cargo replaces the
/// original, which then is not there for a moment.
pub fn binary() -> &'static Path {
    static COPY: OnceLock<PathBuf> = OnceLock::new();
    extern "C" fn remove() {
        if let Some(copy) = COPY.get() {
            let _ = std::fs::remove_file(copy);
        }
    }
    COPY.get_or_init(|| {
        let name = format!("diwork-{}", std::process::id());
        let copy = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        eventually("the binary", || {
            std::fs::copy(env!("CARGO_BIN_EXE_diwork"), &copy).ok()
        });
        unsafe { libc::atexit(remove) };
        copy
    })
}

/// The settings of the runner of a test, with more of them after the usual ones. The load
/// that it sees is 0 already, because of `DIWORK_TEST_PROCS`. The limit makes sure that no
/// run waits because the machine is busy, should that ever change.
pub fn runner_toml(more: &str) -> String {
    format!("name = \"box\"\nslots = 8\nmax_load_per_core = 1000.0\n{more}")
}

/// The directories and services of one test. Ends every process when dropped.
pub struct Place {
    dir: tempfile::TempDir,
    services: RefCell<Vec<(&'static str, Child)>>,
    /// Processes of commands: pid and start time.
    seen: RefCell<Vec<(i32, u64)>>,
}

impl Place {
    /// Without any service.
    pub fn new() -> Place {
        let place = Place {
            // The path of a socket must be short.
            dir: tempfile::tempdir_in("/tmp").unwrap(),
            services: RefCell::default(),
            seen: RefCell::default(),
        };
        for dir in ["work", "config", "state", "home"] {
            std::fs::create_dir(place.path(dir)).unwrap();
        }
        let config = "[[external]]\nname = \"editor\"\nprocess = [\"Editor\"]\n\
                      slots = 3\nblock_from = 4\n";
        std::fs::write(place.path("config/runner.toml"), runner_toml(config)).unwrap();
        place.processes(json!([]));
        place
    }

    pub fn running() -> Place {
        let place = Place::new();
        place.start("coordinator");
        place.start("runner");
        place
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// A file in the directory of the commands.
    pub fn work(&self, name: &str) -> PathBuf {
        self.path("work").join(name)
    }

    pub fn go(&self) {
        std::fs::write(self.work("go"), "").unwrap();
    }

    /// What the runner sees outside of runs from now on. Replaced by rename, or it
    /// could read half a file.
    pub fn processes(&self, processes: Value) {
        std::fs::write(self.path("new.json"), processes.to_string()).unwrap();
        std::fs::rename(self.path("new.json"), self.path("procs.json")).unwrap();
    }

    pub fn command(&self, program: impl AsRef<OsStr>) -> Command {
        let mut command = Command::new(program);
        command
            .env_clear()
            .env("PATH", PATH)
            // So that nothing can ever reach the real directories.
            .env("HOME", self.path("home"))
            .env("DIWORK_STATE_DIR", self.path("state"))
            .env("DIWORK_CONFIG_DIR", self.path("config"))
            .current_dir(self.dir.path())
            .stdin(Stdio::null());
        // A shell that starts the tests in the background makes them ignore Ctrl+C.
        let heed = || {
            for signal in [SIGINT, SIGTERM, SIGHUP] {
                unsafe { libc::signal(signal, libc::SIG_DFL) };
            }
            Ok(())
        };
        unsafe { command.pre_exec(heed) };
        command
    }

    pub fn diwork(&self) -> Command {
        self.command(binary())
    }

    pub fn start(&self, service: &'static str) {
        self.start_with(service, &[]);
    }

    /// With more variables.
    pub fn start_with(&self, service: &'static str, env: &[(&str, &str)]) {
        self.spawn(service, service, env);
        if service == "coordinator" {
            eventually("a coordinator", || {
                UnixStream::connect(self.path("state/diwork.sock")).ok()
            });
        } else {
            eventually("a runner", || {
                // Online is not enough: runs wait until it has said what it sees.
                let task = json!({"id": "x", "kind": "other", "weight": 1, "timeout_s": 60,
                                  "described": true});
                let why = json!({"type": "why", "origin": "box", "dir": "/", "project": "x",
                                 "command": "true", "task": task});
                (self.ask(why)["runner"] == "box").then_some(())
            });
        }
    }

    /// Starts a service under a name, which its log has too.
    pub fn spawn(&self, name: &'static str, service: &str, env: &[(&str, &str)]) {
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.path(name))
            .unwrap();
        let child = self
            .diwork()
            .args(["daemon", service])
            .env("DIWORK_TEST_PROCS", self.path("procs.json"))
            .envs(env.iter().copied())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        self.services.borrow_mut().push((name, child));
    }

    /// Sends a signal to a service and waits for its end.
    pub fn end(&self, service: &str, signal: c_int) -> std::process::ExitStatus {
        let mut services = self.services.borrow_mut();
        let i = services.iter().position(|(s, _)| *s == service).unwrap();
        let (_, mut child) = services.remove(i);
        send_signal(&child, signal);
        wait(&mut child)
    }

    /// Starts a client with these arguments.
    pub fn client<A: AsRef<OsStr>>(&self, args: impl IntoIterator<Item = A>) -> Client {
        let mut command = self.diwork();
        command.args(args);
        Client::start(command)
    }

    /// Starts a client for a command in `work`.
    pub fn run(&self, command: &str) -> Client {
        self.client(["work", command])
    }

    pub fn ask(&self, request: Value) -> Value {
        let mut stream = UnixStream::connect(self.path("state/diwork.sock")).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        writeln!(stream, "{request}").unwrap();
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).unwrap();
        serde_json::from_str(&answer).unwrap()
    }

    pub fn runs(&self) -> Vec<Value> {
        let status = self.ask(json!({"type": "status"}));
        status["runs"].as_array().unwrap().clone()
    }

    pub fn until_state(&self, state: &str) -> Value {
        eventually(state, || {
            self.runs().into_iter().find(|r| r["state"] == state)
        })
    }

    /// Waits for a command to write a pid to a file in `work`.
    pub fn process(&self, file: &str) -> (i32, u64) {
        let pid = eventually(file, || {
            let text = std::fs::read_to_string(self.work(file)).ok()?;
            text.strip_suffix('\n')?.parse().ok()
        });
        let process = (pid, start_time(pid).expect("it has already ended"));
        self.seen.borrow_mut().push(process);
        process
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        for (_, child) in self.services.get_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
        // The runner is gone, so nothing new starts and the file does not change.
        let mut left = std::mem::take(self.seen.get_mut());
        if let Ok(saved) = std::fs::read(self.path("state/runs.json")) {
            let saved: Value = serde_json::from_slice(&saved).unwrap_or_default();
            for run in saved.as_array().into_iter().flatten() {
                let (Some(pid), Some(start)) = (run["pid"].as_i64(), run["start"].as_u64()) else {
                    continue;
                };
                let pid = pid as i32;
                // The number may belong to somebody else by now.
                if start_time(pid).is_none_or(|now| now == start) {
                    let members = group(pid).unwrap_or_default();
                    left.extend(members.into_iter().filter(|(_, s)| *s >= start));
                }
            }
        }
        for process in left {
            if process.0 > 1 && alive(process) {
                unsafe { libc::kill(process.0, SIGKILL) };
            }
        }
        if std::thread::panicking() {
            for service in ["coordinator", "runner", "far"] {
                let log = std::fs::read_to_string(self.path(service)).unwrap_or_default();
                eprintln!("--- {service}:\n{log}");
            }
        }
    }
}

/// A client whose output goes to files. Killed when dropped.
pub struct Client {
    pub child: Child,
    dir: tempfile::TempDir,
}

/// How a client ended and what it wrote.
#[derive(Debug, PartialEq)]
pub struct Ended {
    pub code: Option<i32>,
    pub out: Vec<u8>,
    pub err: Vec<u8>,
}

impl Ended {
    pub fn out(&self) -> &str {
        std::str::from_utf8(&self.out).unwrap()
    }

    pub fn err(&self) -> &str {
        std::str::from_utf8(&self.err).unwrap()
    }

    /// Checks the code and that nothing was written but messages with this in it.
    #[track_caller]
    pub fn failed_with(&self, message: &str) {
        assert_eq!(self.code, Some(125), "{self:?}");
        assert!(self.err().contains(message), "{}", self.err());
        assert!(self.err().starts_with("diwork: "), "{}", self.err());
        assert_eq!(self.out(), "");
    }
}

impl Client {
    pub fn start(command: Command) -> Client {
        Client::start_in(command, None, None)
    }

    /// With its stdout somewhere else.
    pub fn start_with_stdout(command: Command, out: Stdio) -> Client {
        Client::start_in(command, Some(out), None)
    }

    /// With its stderr somewhere else.
    pub fn start_with_stderr(command: Command, err: Stdio) -> Client {
        Client::start_in(command, None, Some(err))
    }

    fn start_in(mut command: Command, out: Option<Stdio>, err: Option<Stdio>) -> Client {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let file = |name| Stdio::from(File::create(dir.path().join(name)).unwrap());
        let (out_file, err_file) = (file("out"), file("err"));
        command.stdout(out.unwrap_or(out_file));
        command.stderr(err.unwrap_or(err_file));
        let child = command.spawn().unwrap();
        Client { child, dir }
    }

    pub fn signal(&self, signal: c_int) {
        send_signal(&self.child, signal);
    }

    pub fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    pub fn read(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.dir.path().join(name)).unwrap()
    }

    pub fn until_err(&self, text: &str) {
        eventually(text, || {
            let err = String::from_utf8_lossy(&self.read("err")).into_owned();
            err.contains(text).then_some(())
        });
    }

    pub fn until_out(&self, text: &str) {
        eventually(text, || {
            let out = String::from_utf8_lossy(&self.read("out")).into_owned();
            out.contains(text).then_some(())
        });
    }

    pub fn end(mut self) -> Ended {
        let code = wait(&mut self.child).code();
        Ended {
            code,
            out: self.read("out"),
            err: self.read("err"),
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn send_signal(child: &Child, signal: c_int) {
    // Not reaped yet, so the number is right.
    assert_eq!(unsafe { libc::kill(child.id() as i32, signal) }, 0);
}

pub fn wait(child: &mut Child) -> std::process::ExitStatus {
    eventually("the end of a process", || child.try_wait().unwrap())
}

#[track_caller]
pub fn eventually<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let begin = Instant::now();
    loop {
        if let Some(found) = ready() {
            return found;
        }
        assert!(begin.elapsed() < PATIENCE, "waited too long for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub fn alive((pid, start): (i32, u64)) -> bool {
    start_time(pid) == Some(start)
}

#[track_caller]
pub fn ends(process: (i32, u64)) {
    eventually("the end of a command", || (!alive(process)).then_some(()));
}

pub fn canonical(path: &Path) -> String {
    path.canonicalize().unwrap().to_str().unwrap().into()
}

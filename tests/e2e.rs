//! The binary as it is used: a coordinator, a runner and clients, each a process
//! of its own. Every test has its own directories. The processes that the runner
//! sees outside of runs come from a file.

use std::cell::RefCell;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use diwork::runner::procs::{group, start_time};
use libc::{SIGHUP, SIGINT, SIGKILL, SIGTERM, c_int};
use serde_json::{Value, json};

/// Ends a test that hangs. Far above what any of them needs.
const PATIENCE: Duration = Duration::from_secs(60);
/// Long enough to notice something that must not happen.
const MOMENT: Duration = Duration::from_millis(400);
const PATH: &str = "/usr/bin:/bin:/usr/sbin:/sbin";
const WAIT_FOR_GO: &str = "until [ -e go ]; do sleep 0.05; done";

// --- helpers -------------------------------------------------------------

/// The directories and services of one test. Ends every process when dropped.
struct Place {
    dir: tempfile::TempDir,
    services: RefCell<Vec<(&'static str, Child)>>,
    /// Processes of commands: pid and start time.
    seen: RefCell<Vec<(i32, u64)>>,
}

impl Place {
    /// Without any service.
    fn new() -> Place {
        let place = Place {
            // The path of a socket must be short.
            dir: tempfile::tempdir_in("/tmp").unwrap(),
            services: RefCell::default(),
            seen: RefCell::default(),
        };
        for dir in ["work", "config", "state", "home"] {
            std::fs::create_dir(place.path(dir)).unwrap();
        }
        let config = "name = \"box\"\nslots = 8\n\
                      [[external]]\nname = \"editor\"\nprocess = [\"Editor\"]\n\
                      slots = 3\nblock_from = 4\n";
        std::fs::write(place.path("config/runner.toml"), config).unwrap();
        place.processes(json!([]));
        place
    }

    fn running() -> Place {
        let place = Place::new();
        place.start("coordinator");
        place.start("runner");
        place
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// A file in the directory of the commands.
    fn work(&self, name: &str) -> PathBuf {
        self.path("work").join(name)
    }

    fn go(&self) {
        std::fs::write(self.work("go"), "").unwrap();
    }

    /// What the runner sees outside of runs from now on. Replaced by rename, or it
    /// could read half a file.
    fn processes(&self, processes: Value) {
        std::fs::write(self.path("new.json"), processes.to_string()).unwrap();
        std::fs::rename(self.path("new.json"), self.path("procs.json")).unwrap();
    }

    fn command(&self, program: impl AsRef<OsStr>) -> Command {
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

    fn diwork(&self) -> Command {
        self.command(env!("CARGO_BIN_EXE_diwork"))
    }

    fn start(&self, service: &'static str) {
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.path(service))
            .unwrap();
        let child = self
            .diwork()
            .args(["daemon", service])
            .env("DIWORK_TEST_PROCS", self.path("procs.json"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        self.services.borrow_mut().push((service, child));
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

    /// Sends a signal to a service and waits for its end.
    fn end(&self, service: &str, signal: c_int) -> std::process::ExitStatus {
        let mut services = self.services.borrow_mut();
        let i = services.iter().position(|(s, _)| *s == service).unwrap();
        let (_, mut child) = services.remove(i);
        send_signal(&child, signal);
        wait(&mut child)
    }

    /// Starts a client with these arguments.
    fn client<A: AsRef<OsStr>>(&self, args: impl IntoIterator<Item = A>) -> Client {
        let mut command = self.diwork();
        command.args(args);
        Client::start(command)
    }

    /// Starts a client for a command in `work`.
    fn run(&self, command: &str) -> Client {
        self.client(["work", command])
    }

    fn ask(&self, request: Value) -> Value {
        let mut stream = UnixStream::connect(self.path("state/diwork.sock")).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        writeln!(stream, "{request}").unwrap();
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).unwrap();
        serde_json::from_str(&answer).unwrap()
    }

    fn runs(&self) -> Vec<Value> {
        let status = self.ask(json!({"type": "status"}));
        status["runs"].as_array().unwrap().clone()
    }

    fn until_state(&self, state: &str) -> Value {
        eventually(state, || {
            self.runs().into_iter().find(|r| r["state"] == state)
        })
    }

    /// Waits for a command to write a pid to a file in `work`.
    fn process(&self, file: &str) -> (i32, u64) {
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
            for service in ["coordinator", "runner"] {
                let log = std::fs::read_to_string(self.path(service)).unwrap_or_default();
                eprintln!("--- {service}:\n{log}");
            }
        }
    }
}

/// A client whose output goes to files. Killed when dropped.
struct Client {
    child: Child,
    dir: tempfile::TempDir,
}

/// How a client ended and what it wrote.
#[derive(Debug, PartialEq)]
struct Ended {
    code: Option<i32>,
    out: Vec<u8>,
    err: Vec<u8>,
}

impl Ended {
    fn out(&self) -> &str {
        std::str::from_utf8(&self.out).unwrap()
    }

    fn err(&self) -> &str {
        std::str::from_utf8(&self.err).unwrap()
    }

    /// Checks the code and that nothing was written but messages with this in it.
    #[track_caller]
    fn failed_with(&self, message: &str) {
        assert_eq!(self.code, Some(125), "{self:?}");
        assert!(self.err().contains(message), "{}", self.err());
        assert!(self.err().starts_with("diwork: "), "{}", self.err());
        assert_eq!(self.out(), "");
    }
}

impl Client {
    fn start(command: Command) -> Client {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let out = File::create(dir.path().join("out")).unwrap();
        Client::start_in(dir, command, out.into())
    }

    /// With its stdout somewhere else.
    fn start_with(command: Command, out: Stdio) -> Client {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        File::create(dir.path().join("out")).unwrap();
        Client::start_in(dir, command, out)
    }

    fn start_in(dir: tempfile::TempDir, mut command: Command, out: Stdio) -> Client {
        let err = File::create(dir.path().join("err")).unwrap();
        let child = command.stdout(out).stderr(err).spawn().unwrap();
        Client { child, dir }
    }

    fn signal(&self, signal: c_int) {
        send_signal(&self.child, signal);
    }

    fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    fn read(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.dir.path().join(name)).unwrap()
    }

    fn until_err(&self, text: &str) {
        eventually(text, || {
            let err = String::from_utf8_lossy(&self.read("err")).into_owned();
            err.contains(text).then_some(())
        });
    }

    fn until_out(&self, text: &str) {
        eventually(text, || {
            let out = String::from_utf8_lossy(&self.read("out")).into_owned();
            out.contains(text).then_some(())
        });
    }

    fn end(mut self) -> Ended {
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

fn send_signal(child: &Child, signal: c_int) {
    // Not reaped yet, so the number is right.
    assert_eq!(unsafe { libc::kill(child.id() as i32, signal) }, 0);
}

fn wait(child: &mut Child) -> std::process::ExitStatus {
    eventually("the end of a process", || child.try_wait().unwrap())
}

#[track_caller]
fn eventually<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let begin = Instant::now();
    loop {
        if let Some(found) = ready() {
            return found;
        }
        assert!(begin.elapsed() < PATIENCE, "waited too long for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn alive((pid, start): (i32, u64)) -> bool {
    start_time(pid) == Some(start)
}

#[track_caller]
fn ends(process: (i32, u64)) {
    eventually("the end of a command", || (!alive(process)).then_some(()));
}

fn canonical(path: &Path) -> String {
    path.canonicalize().unwrap().to_str().unwrap().into()
}

// --- like a direct run ---------------------------------------------------

#[test]
fn output_streams_and_exit_code_match_a_direct_run() {
    let place = Place::running();
    // No newline for megabytes, every byte, and nothing at the end.
    let bytes: Vec<u8> = (0..3_000_001u32).map(|i| (i * 7 + i / 251) as u8).collect();
    let out: Vec<u8> = bytes.iter().copied().filter(|b| *b != b'\n').collect();
    std::fs::write(place.work("out.bin"), &out).unwrap();
    std::fs::write(place.work("err.bin"), &bytes).unwrap();
    let command = "cat out.bin; cat err.bin >&2; printf '\\0last'; exit 7";
    let mut direct = place.command("bash");
    direct.args(["-c", command]).current_dir(place.path("work"));
    let direct = Client::start(direct).end();
    let ours = place.run(command).end();
    assert_eq!(direct.code, Some(7));
    // Not assert_eq, which would print megabytes.
    assert!(ours == direct, "{:?}", ours.code);
}

#[test]
fn a_command_ended_by_a_signal_gives_128_and_its_number() {
    let place = Place::running();
    let ended = place.run("kill -9 $$").end();
    assert_eq!((ended.code, ended.err()), (Some(137), ""));
}

#[test]
fn the_command_gets_the_environment_of_the_client_and_nothing_of_ours() {
    let place = Place::running();
    let command = "env | sort; ls /dev/fd | wc -l; ulimit -n >&2";
    let mut direct = place.command("bash");
    direct.args(["-c", command]).current_dir(place.path("work"));
    direct.env("PLAIN", "a b\nc");
    let direct = Client::start(direct).end();
    let mut ours = place.diwork();
    ours.args(["work", command]).env("PLAIN", "a b\nc");
    ours.env("NOT_TEXT", OsString::from_vec(b"s3cr3t\xff".to_vec()));
    let ours = Client::start(ours).end();
    assert_eq!(ours.code, Some(0));
    // The services have DIWORK_TEST_PROCS, sockets and locks.
    assert_eq!(ours.out(), direct.out());
    let err = ours.err();
    assert_eq!(err.matches("diwork: ").count(), 1, "{err}");
    assert!(err.contains("NOT_TEXT") && !err.contains("s3cr3t"), "{err}");
}

#[test]
fn a_closed_stdout_ends_the_client_quietly_and_the_command_too() {
    let place = Place::running();
    let mut command = place.diwork();
    command.args(["work", "echo $$ >pid; exec yes"]);
    let (mut reader, writer) = std::io::pipe().unwrap();
    let client = Client::start_with(command, writer.into());
    let command = place.process("pid");
    // Like `head -1`.
    let mut line = [0; 2];
    reader.read_exact(&mut line).unwrap();
    drop(reader);
    let ended = client.end();
    assert_eq!((&line, ended.err()), (b"y\n", ""));
    assert_eq!(ended.code, Some(128 + libc::SIGPIPE));
    ends(command);
}

// --- waiting -------------------------------------------------------------

#[test]
fn build_waits_for_the_editor_and_starts_when_it_closes() {
    let place = Place::running();
    place.processes(json!([{
        "pid": 999_999, "ppid": 1, "pgid": 999_999, "start": 1,
        "exe": "Editor", "args": "", "cpu_cores": 0.0,
    }]));
    let mut build = place.client(["--kind", "build", "work", "echo built"]);
    build.until_err("diwork: waiting: box: waiting for editor to close\n");
    // A smaller one does not wait. It is in another directory.
    let small = place.client(["config", "echo small"]).end();
    assert_eq!((small.code, small.out()), (Some(0), "small\n"));
    assert!(build.is_running());
    place.processes(json!([]));
    let ended = build.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "built\n"));
    let reason = "waiting for editor to close";
    assert_eq!(ended.err().matches(reason).count(), 1, "{}", ended.err());
}

#[test]
fn symlinked_directory_shares_the_lock_with_the_real_one() {
    let place = Place::running();
    std::os::unix::fs::symlink(place.path("work"), place.path("link")).unwrap();
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let second = place.client(["link", "echo second"]);
    second.until_err("diwork: waiting: directory in use by r-");
    let dirs: Vec<Value> = place.runs().iter().map(|r| r["dir"].clone()).collect();
    assert_eq!(dirs, vec![json!(canonical(&place.path("work"))); 2]);
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert_eq!(second.end().out(), "second\n");
}

#[test]
fn a_run_that_does_not_start_within_max_wait_is_cancelled() {
    let place = Place::running();
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let late = place.client(["--max-wait", "1s", "work", "touch late"]);
    late.end().failed_with("did not start within 1 s");
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert!(!place.work("late").exists());
}

#[test]
fn why_prints_the_decision_and_queues_nothing() {
    let place = Place::running();
    let why = |args: &[&str]| {
        let args = ["--why"].iter().chain(args).chain(&["work", "touch ran"]);
        let ended = place.client(args).end();
        assert_eq!((ended.code, ended.err()), (Some(0), ""));
        ended.out().to_string()
    };
    assert_eq!(
        why(&[]),
        "would start on box\nbox: can start now with 1 slots\n"
    );
    assert_eq!(
        why(&["--needs", "gpu"]),
        "would not start now\nno known runner can take it: box: has no gpu\n"
    );
    assert_eq!(place.runs(), Vec::<Value>::new());
    assert!(!place.work("ran").exists());
}

// --- how a run ends ------------------------------------------------------

#[test]
fn ctrl_c_kills_the_command_and_exits_130() {
    let place = Place::running();
    let client =
        place.run("trap 'echo cleaned; exit 3' TERM; echo $$ >pid; while :; do sleep 0.05; done");
    let command = place.process("pid");
    client.signal(SIGINT);
    let ended = client.end();
    // What it writes on its way out still arrives.
    assert_eq!((ended.code, ended.out()), (Some(130), "cleaned\n"));
    ends(command);
}

#[test]
fn a_second_ctrl_c_leaves_at_once() {
    let place = Place::running();
    let mut client = place.run("trap '' TERM; echo $$ >pid; while :; do sleep 0.05; done");
    place.process("pid");
    client.signal(SIGINT);
    std::thread::sleep(MOMENT);
    assert!(client.is_running());
    let begin = Instant::now();
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));
    assert!(begin.elapsed() < Duration::from_secs(5));
}

#[test]
fn ctrl_c_while_waiting_leaves_nothing_in_the_queue() {
    let place = Place::running();
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let second = place.run("touch second");
    second.until_err("diwork: waiting: ");
    second.signal(SIGINT);
    assert_eq!(second.end().code, Some(130));
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert!(!place.work("second").exists());
}

#[test]
fn sigterm_and_sighup_end_the_command_with_128_and_their_number() {
    let place = Place::running();
    for signal in [SIGTERM, SIGHUP] {
        let client = place.run("echo $$ >pid; exec sleep 100");
        let command = place.process("pid");
        client.signal(signal);
        assert_eq!(client.end().code, Some(128 + signal));
        ends(command);
        std::fs::remove_file(place.work("pid")).unwrap();
    }
}

#[test]
fn a_signal_ends_the_client_also_when_the_coordinator_is_away() {
    let place = Place::running();
    let client = place.run("echo $$ >pid; exec sleep 100");
    place.process("pid");
    place.until_state("running");
    place.end("coordinator", SIGKILL);
    let begin = Instant::now();
    client.signal(SIGTERM);
    let ended = client.end();
    assert_eq!(ended.code, Some(128 + SIGTERM));
    assert!(ended.err().contains("may still be going"), "{ended:?}");
    assert!(begin.elapsed() < Duration::from_secs(20));
}

#[test]
fn a_signal_ignored_when_the_client_starts_stays_ignored() {
    let place = Place::running();
    let mut nohup = place.diwork();
    nohup.args(["work", WAIT_FOR_GO]);
    let ignore = || {
        unsafe { libc::signal(SIGHUP, libc::SIG_IGN) };
        Ok(())
    };
    unsafe { nohup.pre_exec(ignore) };
    let mut client = Client::start(nohup);
    place.until_state("running");
    client.signal(SIGHUP);
    std::thread::sleep(MOMENT);
    assert!(client.is_running());
    place.go();
    assert_eq!(client.end().code, Some(0));
}

#[test]
fn sigkill_of_the_client_kills_the_command() {
    let place = Place::running();
    let client = place.run("sleep 100 & echo $! >child; echo $$ >pid; wait");
    let (command, child) = (place.process("pid"), place.process("child"));
    client.signal(SIGKILL);
    ends(command);
    ends(child);
    let run = place.until_state("cancelled");
    assert_eq!(run["reason"], "the client is gone");
}

#[test]
fn detach_prints_the_run_id_and_survives_the_client() {
    let place = Place::running();
    let command = format!("{WAIT_FOR_GO}; echo done >result");
    let ended = place.client(["--detach", "work", &command]).end();
    assert_eq!((ended.code, ended.err()), (Some(0), ""));
    let id = ended.out().strip_suffix('\n').unwrap();
    std::thread::sleep(MOMENT);
    assert_eq!(place.until_state("running")["run"], id);
    place.go();
    assert_eq!(place.until_state("finished")["exit_code"], 0);
    assert!(place.work("result").exists());
}

#[test]
fn a_run_without_a_code_is_125_and_says_why() {
    let place = Place::running();
    let limited = place.client(["--timeout", "1s", "work", "echo $$ >pid; exec sleep 100"]);
    let command = place.process("pid");
    limited.end().failed_with("timeout");
    ends(command);

    let cancelled = place.client(["config", "exec sleep 100"]);
    let run = place.until_state("running")["run"].clone();
    let answer = place.ask(json!({"type": "cancel", "run": run}));
    assert_eq!(answer["type"], "ok");
    cancelled.end().failed_with("cancelled");
}

// --- services that end ---------------------------------------------------

#[test]
fn client_survives_a_coordinator_restart_without_losing_output() {
    let place = Place::running();
    let count = |to: u32| (0..to).map(|i| format!("{i}\n")).collect::<String>();
    // Output from before, during and after both restarts.
    let client = place.run(
        "i=0; while [ ! -e go ]; do echo $i; echo $i >&2; i=$((i+1)); sleep 0.01; done; \
         echo $i >count; exit 5",
    );
    client.until_out("\n10\n");
    for signal in [SIGKILL, SIGTERM] {
        place.end("coordinator", signal);
        std::thread::sleep(MOMENT);
        place.start("coordinator");
        let so_far = client.read("out").len();
        eventually("more output", || {
            (client.read("out").len() > so_far + 100).then_some(())
        });
    }
    place.go();
    let ended = client.end();
    let n = std::fs::read_to_string(place.work("count")).unwrap();
    let expected = count(n.trim().parse().unwrap());
    assert_eq!(ended.code, Some(5));
    assert!(ended.out() == expected, "{}", ended.out());
    assert!(ended.err() == expected, "{}", ended.err());
}

#[test]
fn a_running_and_a_queued_run_survive_kill_9_of_the_coordinator() {
    let place = Place::running();
    let first = place.run(&format!("echo one >>ran; {WAIT_FOR_GO}; echo first"));
    place.until_state("running");
    let second = place.run("echo two >>ran; echo second; exit 4");
    second.until_err("diwork: waiting: directory in use");
    place.end("coordinator", SIGKILL);
    // One ends while nobody can hear of it.
    place.go();
    std::thread::sleep(MOMENT);
    place.start("coordinator");
    let (first, second) = (first.end(), second.end());
    assert_eq!((first.code, first.out()), (Some(0), "first\n"));
    assert_eq!((second.code, second.out()), (Some(4), "second\n"));
    let ran = std::fs::read_to_string(place.work("ran")).unwrap();
    assert_eq!(ran, "one\ntwo\n");
}

#[test]
fn sigterm_of_the_runner_ends_its_run_and_the_runner() {
    let place = Place::running();
    // It does not end by itself, so this takes the longest way.
    let client = place.run("trap '' TERM; echo $$ >pid; while :; do sleep 0.05; done");
    let command = place.process("pid");
    let begin = Instant::now();
    let status = place.end("runner", SIGTERM);
    assert!(begin.elapsed() < Duration::from_secs(15));
    assert_eq!(status.code(), Some(0));
    assert!(!alive(command));
    client.end().failed_with("the runner was stopped");
    assert!(begin.elapsed() < Duration::from_secs(20));
}

#[test]
fn after_kill_9_of_the_runner_its_run_is_lost_and_nothing_is_left() {
    let place = Place::running();
    let client = place.run("sleep 100 & echo $! >child; echo $$ >pid; wait");
    let (command, child) = (place.process("pid"), place.process("child"));
    place.until_state("running");
    place.end("runner", SIGKILL);
    assert!(alive(command) && alive(child));
    place.start("runner");
    client
        .end()
        .failed_with("was lost: box came back without it");
    assert!(!alive(command) && !alive(child));
}

#[test]
fn no_coordinator_means_125_and_the_command_does_not_run() {
    let place = Place::new();
    let ended = place.run("touch ran").end();
    ended.failed_with("the coordinator is not running");
    // What a crashed one leaves behind is no coordinator either.
    drop(UnixListener::bind(place.path("state/diwork.sock")).unwrap());
    let ended = place.run("touch ran").end();
    ended.failed_with("the coordinator is not running");
    assert!(!place.work("ran").exists());
}

#[test]
fn a_connection_lost_before_the_answer_is_not_tried_again() {
    let place = Place::new();
    let listener = UnixListener::bind(place.path("state/diwork.sock")).unwrap();
    let client = place.run("touch ran");
    listener.set_nonblocking(true).unwrap();
    let (stream, _) = eventually("a client", || listener.accept().ok());
    stream.set_nonblocking(false).unwrap();
    let mut request = String::new();
    BufReader::new(stream).read_line(&mut request).unwrap();
    let request: Value = serde_json::from_str(&request).unwrap();
    assert_eq!(request["type"], "submit");
    client
        .end()
        .failed_with("it is not known whether the command was queued");
    assert!(listener.accept().is_err());
}

// --- arguments -----------------------------------------------------------

#[test]
fn wrong_arguments_are_125_with_a_message() {
    let place = Place::new();
    std::fs::write(place.path("file"), "").unwrap();
    for (args, message) in [
        (vec![], "expected"),
        (vec!["work"], "expected"),
        (vec!["work", "echo", "a"], "in quotes"),
        (vec!["work", " "], "the command is empty"),
        (vec!["--id", "x", "work", ""], "the command is empty"),
        (vec!["missing", "true"], "missing"),
        (vec!["file", "true"], "not a directory"),
        (vec!["--timeout", "0s", "work", "true"], "--timeout"),
        (vec!["--max-wait", "0s", "work", "true"], "--max-wait"),
        (vec!["--weight", "0", "work", "true"], "--weight"),
        (vec!["--output", "x", "work", "true"], "remote runners"),
        (vec!["--env", "X", "work", "true"], "remote runners"),
        (vec!["--nonsense", "work", "true"], "--nonsense"),
        (vec!["daemon"], "coordinator or runner"),
    ] {
        eprintln!("{args:?}");
        place.client(args).end().failed_with(message);
    }
    let not_text = OsString::from_vec(b"dir\xff".to_vec());
    place
        .client([not_text, "true".into()])
        .end()
        .failed_with("dir");
}

#[test]
fn a_subcommand_wins_over_a_directory_of_that_name() {
    let place = Place::running();
    std::fs::create_dir(place.path("daemon")).unwrap();
    let ended = place.client(["daemon", "echo x"]).end();
    ended.failed_with("coordinator or runner");
    assert_eq!(place.client(["./daemon", "echo x"]).end().out(), "x\n");
}

#[test]
fn a_relative_state_directory_is_an_error() {
    let place = Place::new();
    let mut command = place.diwork();
    command
        .args(["work", "true"])
        .env("DIWORK_STATE_DIR", "state");
    Client::start(command)
        .end()
        .failed_with("DIWORK_STATE_DIR must be an absolute path");
}

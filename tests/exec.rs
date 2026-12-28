//! Real commands, started and ended the way the runner does it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use diwork::config::{Kind, TaskSpec};
use diwork::proto::{Stream, Submit};
use diwork::runner::exec::{Exit, Known, Output, Owned, Running, Settings, spawn};
use diwork::runner::procs::{group, start_time};
use diwork::runner::runlog::{LogWriter, read_from};
use diwork::runner::scope::Scope;
use tokio::sync::watch;

const GRACE: Duration = Duration::from_secs(1);
/// Ends a test that hangs. Far above what any of them needs.
const PATIENCE: Duration = Duration::from_secs(30);

type Pids = Arc<Mutex<Vec<(i32, u64)>>>;

/// One run in its own directory. Kills everything it knows of when dropped.
struct Run {
    dir: tempfile::TempDir,
    submit: Submit,
    setup: Option<String>,
    runner_env: BTreeMap<String, String>,
    nice: i32,
    grace: Duration,
    shared: Vec<String>,
    /// What the runner knows about the run besides its process group.
    owned: Pids,
    /// The runner fails to say what it knows.
    owned_fails: bool,
    /// Set for a command inside of another one.
    scope: Option<Scope>,
    /// Everything to clean up: main processes, whose group goes too, and others.
    started: Vec<(i32, u64)>,
    grew: watch::Receiver<u64>,
}

impl Run {
    fn new(command: &str) -> Run {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let submit = Submit {
            origin: "here".into(),
            dir: dir.path().to_path_buf(),
            project: "project".into(),
            command: command.into(),
            agent: None,
            agent_session: None,
            task: TaskSpec {
                id: "task".into(),
                kind: Kind::Other,
                weight: 1,
                weight_on: BTreeMap::new(),
                needs: BTreeSet::new(),
                prefer: Vec::new(),
                on: None,
                locks: Vec::new(),
                priority: 0,
                timeout: Duration::from_secs(3600),
                keep_children: false,
                described: true,
            },
            env: BTreeMap::from([("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into())]),
            detach: false,
            force: false,
            max_wait_s: None,
            copy: None,
        };
        Run {
            dir,
            submit,
            setup: None,
            runner_env: BTreeMap::new(),
            nice: 0,
            grace: GRACE,
            shared: Vec::new(),
            owned: Pids::default(),
            owned_fails: false,
            scope: None,
            started: Vec::new(),
            grew: watch::channel(0).1,
        }
    }

    fn log(&self) -> PathBuf {
        self.dir.path().join("log")
    }

    async fn start(&mut self) -> Running {
        let log = LogWriter::create(&self.log()).unwrap();
        self.start_with(log).await.unwrap()
    }

    async fn start_with(&mut self, log: LogWriter) -> std::io::Result<Running> {
        let (grew, seen) = watch::channel(0);
        self.grew = seen;
        let known = self.owned.clone();
        let owned: Owned = match self.owned_fails {
            true => Arc::new(|| panic!("for the test")),
            false => Arc::new(move || Known {
                owned: known.lock().unwrap().clone(),
                shared: Vec::new(),
            }),
        };
        let settings = Settings {
            setup: self.setup.as_deref(),
            env: &self.runner_env,
            nice: self.nice,
            shared: &self.shared,
            grace: self.grace,
            scope: self.scope.clone(),
        };
        let running = spawn(&self.submit, &settings, Output::Log(log, grew), owned)?;
        self.started.push((running.pid, running.start));
        Ok(running)
    }

    async fn finish(&mut self) -> Exit {
        let running = self.start().await;
        end(running).await
    }

    /// Waits for a process to write its pid to a file, and will clean it up.
    async fn child(&mut self, file: &str) -> (i32, u64) {
        let path = self.dir.path().join(file);
        let pid = eventually(|| std::fs::read_to_string(&path).ok()?.trim().parse().ok()).await;
        let child = (pid, start_time(pid).unwrap());
        self.started.push(child);
        child
    }

    /// All of the output, stdout and stderr.
    fn output(&self) -> (Vec<u8>, Vec<u8>) {
        output(&self.log())
    }

    fn stdout(&self) -> String {
        String::from_utf8(self.output().0).unwrap()
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        for &(pid, start) in &self.started {
            let mut left = group(pid).unwrap_or_default();
            // The number may belong to somebody else once the run is over.
            left.retain(|member| self.started.contains(member) || start_time(pid) == Some(start));
            left.push((pid, start));
            for (pid, start) in left {
                if pid > 1 && start_time(pid) == Some(start) {
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
            }
        }
    }
}

fn output(log: &Path) -> (Vec<u8>, Vec<u8>) {
    let (mut out, mut err, mut offset) = (Vec::new(), Vec::new(), 0);
    loop {
        let (records, next) = read_from(log, offset, 256 * 1024).unwrap();
        if records.is_empty() {
            return (out, err);
        }
        for record in records {
            let data = STANDARD.decode(&record.data_b64).unwrap();
            assert!(data.len() <= 64 * 1024);
            match record.stream {
                Stream::Out => out.extend(data),
                Stream::Err => err.extend(data),
            }
        }
        offset = next;
    }
}

async fn end(running: Running) -> Exit {
    let done = tokio::time::timeout(PATIENCE, running.done).await;
    done.expect("the run hangs").unwrap()
}

async fn eventually<T>(mut look: impl FnMut() -> Option<T>) -> T {
    let begin = Instant::now();
    loop {
        if let Some(found) = look() {
            return found;
        }
        assert!(begin.elapsed() < PATIENCE, "it never happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// One that has ended may wait for a moment until the system reaps it.
async fn gone(process: (i32, u64)) {
    eventually(|| (start_time(process.0) != Some(process.1)).then_some(())).await;
}

fn alive(process: (i32, u64)) -> bool {
    start_time(process.0) == Some(process.1)
}

/// Runs perl code in a session of its own, away from the run's process group.
fn in_own_session(code: &str) -> String {
    format!(
        "perl -MPOSIX -e 'exit if fork; POSIX::setsid(); {code} \
         open F, \">pid.new\"; print F $$; close F; rename \"pid.new\", \"pid\"; sleep 60'"
    )
}

#[tokio::test]
async fn exit_code_is_passed_through() {
    let mut run = Run::new("exit 7");
    let exit = run.finish().await;
    assert_eq!((exit.code, exit.reason), (Some(7), None));
    assert!(exit.duration < PATIENCE);
}

#[tokio::test]
async fn signal_becomes_128_plus_n() {
    let exit = Run::new("kill -9 $$").finish().await;
    assert_eq!((exit.code, exit.reason), (Some(137), None));
}

#[tokio::test]
async fn stdout_and_stderr_are_separate_and_binary_safe() {
    let mut run = Run::new(
        "printf '\\377\\000a'; printf 'e\\376' >&2; \
         perl -e 'print pack(\"N*\", 0..1310719)'; printf 'end' >&2",
    );
    assert_eq!(run.finish().await.code, Some(0));
    let mut expected = b"\xff\0a".to_vec();
    expected.extend((0..1310719u32 + 1).flat_map(u32::to_be_bytes));
    let (out, err) = run.output();
    assert_eq!(out.len(), 3 + 5 * 1024 * 1024);
    assert!(out == expected);
    assert_eq!(err, b"e\xfeend");
    // The last length announced is the whole file.
    let len = std::fs::metadata(run.log()).unwrap().len();
    assert_eq!(*run.grew.borrow(), len);
}

#[tokio::test]
async fn output_can_be_read_while_the_command_runs() {
    let mut run = Run::new("echo first; until [ -e go ]; do sleep 0.05; done; echo second");
    let running = run.start().await;
    let grew = tokio::time::timeout(PATIENCE, run.grew.wait_for(|len| *len > 0)).await;
    let len = *grew.unwrap().unwrap();
    let (records, next) = read_from(&run.log(), 0, u32::MAX).unwrap();
    assert_eq!((records.len(), next), (1, len));
    assert_eq!(run.stdout(), "first\n");
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    assert_eq!(end(running).await.code, Some(0));
    assert_eq!(run.stdout(), "first\nsecond\n");
}

#[tokio::test]
async fn background_child_holding_stdout_does_not_delay_the_end() {
    let mut run =
        Run::new("sleep 60 & echo $! > pid; until [ -e go ]; do sleep 0.05; done; echo x");
    let running = run.start().await;
    let child = run.child("pid").await;
    let begin = Instant::now();
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(0), None));
    assert!(begin.elapsed() < Duration::from_secs(5));
    gone(child).await;
    assert_eq!(run.stdout(), "x\n");
}

#[tokio::test]
async fn an_unknown_process_holding_stdout_delays_the_end_only_shortly() {
    // It leaves the group and nobody tells `owned` about it.
    let mut run = Run::new(&format!(
        "{}; until [ -e pid ]; do sleep 0.05; done; echo x",
        in_own_session("")
    ));
    let running = run.start().await;
    let child = run.child("pid").await;
    let begin = Instant::now();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(0), None));
    assert!(begin.elapsed() < Duration::from_secs(5));
    assert!(alive(child));
    assert_eq!(run.stdout(), "x\n");
}

#[tokio::test]
async fn keep_children_leaves_it_alive() {
    // The child still writes after the end of the run, which must not kill it.
    let mut run = Run::new(
        "(until [ -e go ]; do sleep 0.05; done; echo late; echo late; echo yes > wrote; \
         exec sleep 60) & echo $! > pid; echo x",
    );
    run.submit.task.keep_children = true;
    let running = run.start().await;
    let child = run.child("pid").await;
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(0), None));
    assert!(alive(child));
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    let wrote = run.dir.path().join("wrote");
    eventually(|| wrote.exists().then_some(())).await;
    assert!(alive(child));
    assert_eq!(run.stdout(), "x\n");
}

#[tokio::test]
async fn nothing_is_heard_of_the_log_after_the_end_even_with_kept_children() {
    let mut run = Run::new("sleep 60 & echo $! > pid; echo x");
    run.submit.task.keep_children = true;
    let running = run.start().await;
    run.child("pid").await;
    end(running).await;
    let closed = async { while run.grew.changed().await.is_ok() {} };
    let closed = tokio::time::timeout(Duration::from_secs(1), closed).await;
    assert!(closed.is_ok(), "still open");
    assert!(*run.grew.borrow() > 0);
}

#[tokio::test]
async fn keep_children_does_not_apply_to_a_cancelled_run() {
    let mut run = Run::new("sleep 60 & echo $! > pid; wait");
    run.submit.task.keep_children = true;
    let running = run.start().await;
    let child = run.child("pid").await;
    running.kill.send("cancelled".into()).await.unwrap();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (None, Some("cancelled".into())));
    gone(child).await;
}

#[tokio::test]
async fn child_in_its_own_session_is_killed_when_owned() {
    let mut run = Run::new(&format!(
        "{}; until [ -e go ]; do sleep 0.05; done",
        in_own_session("")
    ));
    let running = run.start().await;
    let child = run.child("pid").await;
    run.owned.lock().unwrap().push(child);
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(0), None));
    gone(child).await;
}

#[tokio::test]
async fn not_knowing_what_is_left_is_said_and_the_group_is_ended_all_the_same() {
    let mut run = Run::new("(trap '' TERM; sleep 60) & echo $! > pid; exit 7");
    run.owned_fails = true;
    let running = run.start().await;
    let child = run.child("pid").await;
    let exit = end(running).await;
    assert_eq!(exit.code, Some(7));
    let reason = "it is not known whether all its processes ended";
    assert_eq!(exit.reason.as_deref(), Some(reason));
    gone(child).await;
}

#[tokio::test]
async fn a_process_that_got_the_pid_of_an_owned_one_is_left_alone() {
    let mut run = Run::new("true");
    let mut other = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    let pid = other.id() as i32;
    let start = start_time(pid).unwrap();
    let me = std::process::id() as i32;
    // Numbers that must never get a signal, whatever the caller says.
    let mut owned = vec![(pid, start - 1), (0, 0), (-1, 0), (-pid, start)];
    owned.push((me, start_time(me).unwrap()));
    run.owned.lock().unwrap().extend(owned);
    let exit = run.finish().await;
    let state = other.try_wait();
    other.kill().unwrap();
    other.wait().unwrap();
    assert_eq!((exit.code, exit.reason), (Some(0), None));
    assert!(exit.duration < GRACE);
    assert_eq!(state.unwrap(), None);
}

#[tokio::test]
async fn term_ignoring_child_gets_sigkill_after_10s() {
    let mut run = Run::new(
        "(trap '' TERM; echo $$ > ready; while :; do sleep 0.1; done) & echo $! > pid; until [ -e ready ]; do sleep 0.05; done",
    );
    let running = run.start().await;
    let child = run.child("pid").await;
    let begin = Instant::now();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(0), None));
    assert!(begin.elapsed() >= GRACE, "{:?}", begin.elapsed());
    gone(child).await;
}

#[tokio::test]
async fn a_process_that_appears_while_ending_is_killed_too() {
    // On SIGTERM it starts another one, which ignores the signal and leaves the group.
    let late = in_own_session("$SIG{TERM} = \"IGNORE\";");
    let mut run = Run::new(&format!(
        "trap '{}' TERM; echo > ready; while :; do sleep 0.05; done",
        late.replace('\'', r"'\''")
    ));
    run.grace = Duration::from_secs(3);
    let running = run.start().await;
    let ready = run.dir.path().join("ready");
    eventually(|| ready.exists().then_some(())).await;
    running.kill.send("cancelled".into()).await.unwrap();
    let child = run.child("pid").await;
    run.owned.lock().unwrap().push(child);
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (None, Some("cancelled".into())));
    gone(child).await;
}

#[tokio::test]
async fn a_command_may_clean_up_after_sigterm() {
    let mut run = Run::new(
        "trap 'sleep 0.3; echo cleaned; exit 3' TERM; echo > ready; while :; do sleep 0.05; done",
    );
    let running = run.start().await;
    let ready = run.dir.path().join("ready");
    eventually(|| ready.exists().then_some(())).await;
    running.kill.send("cancelled".into()).await.unwrap();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (None, Some("cancelled".into())));
    assert_eq!(run.stdout(), "cleaned\n");
}

#[tokio::test]
async fn timeout_ends_with_reason_timeout() {
    let mut run = Run::new("echo x; sleep 60; echo y");
    run.submit.task.timeout = Duration::from_millis(500);
    let running = run.start().await;
    let main = (running.pid, running.start);
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (None, Some("timeout".into())));
    assert!(exit.duration >= Duration::from_millis(500));
    assert!(!alive(main));
    assert_eq!(run.stdout(), "x\n");
}

#[tokio::test]
async fn a_command_that_ended_before_the_kill_keeps_its_code() {
    let mut run = Run::new("exit 7");
    let running = run.start().await;
    // This thread also runs the run, so it cannot notice the end by itself yet.
    std::thread::sleep(Duration::from_millis(500));
    running.kill.try_send("cancelled".into()).unwrap();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(7), None));
}

#[tokio::test]
async fn a_run_nobody_can_kill_any_more_still_ends_by_itself() {
    let mut run = Run::new("sleep 0.3; exit 7");
    let Running { kill, done, .. } = run.start().await;
    drop(kill);
    let exit = tokio::time::timeout(PATIENCE, done).await.unwrap().unwrap();
    assert_eq!((exit.code, exit.reason), (Some(7), None));
}

#[tokio::test]
async fn file_limit_is_at_least_10240() {
    let limit = |new: Option<libc::rlim_t>| unsafe {
        let mut limit = std::mem::zeroed::<libc::rlimit>();
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        let before = limit.rlim_cur;
        if let Some(new) = new {
            limit.rlim_cur = new;
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
        }
        before
    };
    let mut run = Run::new("ulimit -n");
    // For the whole test process, so not lower than the other tests need.
    let before = limit(Some(256));
    let running = run.start().await;
    limit(Some(before));
    assert_eq!(end(running).await.code, Some(0));
    let given: u64 = run.stdout().trim().parse().unwrap();
    assert!(given >= 10240, "{given}");
}

#[tokio::test]
async fn nice_lowers_the_priority() {
    let mut run = Run::new("ps -o nice= -p $$");
    run.nice = 5;
    assert_eq!(run.finish().await.code, Some(0));
    let own = unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) };
    assert_eq!(run.stdout().trim(), (own + 5).to_string());
}

#[tokio::test]
async fn stdin_is_empty_and_setup_runs_before_the_command() {
    let mut run = Run::new("cat; echo \"$greeting\"; pwd -P");
    // As written in a config file, with a comment and a newline at the end.
    run.setup = Some("greeting=hello # for the command\n".into());
    assert_eq!(run.finish().await.code, Some(0));
    let dir = run.dir.path().canonicalize().unwrap();
    assert_eq!(run.stdout(), format!("hello\n{}\n", dir.display()));
}

#[tokio::test]
async fn missing_directory_is_an_error_not_a_hang() {
    let mut run = Run::new("true");
    run.submit.dir = run.dir.path().join("missing");
    let log = LogWriter::create(&run.log()).unwrap();
    let started = tokio::time::timeout(PATIENCE, run.start_with(log)).await;
    let error = started.unwrap().err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert!(error.to_string().contains("missing"), "{error}");
}

#[tokio::test]
async fn a_missing_bash_is_named() {
    let mut run = Run::new("true");
    run.submit.env.insert("PATH".into(), "/nowhere".into());
    let log = LogWriter::create(&run.log()).unwrap();
    let error = run.start_with(log).await.err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert!(error.to_string().contains("bash"), "{error}");
}

#[tokio::test]
async fn the_command_has_a_session_of_its_own() {
    let mut run = Run::new("until [ -e go ]; do sleep 0.05; done");
    let running = run.start().await;
    // So it has no terminal, whatever the runner has.
    let of = |f: unsafe extern "C" fn(i32) -> i32| unsafe { f(running.pid) };
    assert_eq!(of(libc::getsid), running.pid);
    assert_eq!(of(libc::getpgid), running.pid);
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    assert_eq!(end(running).await.code, Some(0));
}

#[tokio::test]
async fn submit_env_is_used_and_runner_env_overrides_it() {
    let mut run = Run::new("env");
    run.submit.env.insert("BOTH".into(), "submit".into());
    run.submit.env.insert("SUBMIT".into(), "1".into());
    run.runner_env.insert("BOTH".into(), "runner".into());
    run.runner_env.insert("RUNNER".into(), "2".into());
    assert_eq!(run.finish().await.code, Some(0));
    let output = run.stdout();
    // bash adds a few of its own, and macOS one more.
    let added = [
        "PATH",
        "PWD",
        "OLDPWD",
        "SHLVL",
        "_",
        "__CF_USER_TEXT_ENCODING",
    ];
    let mut given: Vec<&str> = output
        .lines()
        .filter(|line| !added.contains(&line.split('=').next().unwrap()))
        .collect();
    given.sort();
    assert_eq!(given, ["BOTH=runner", "RUNNER=2", "SUBMIT=1"]);
}

#[tokio::test]
async fn a_full_log_does_not_stop_the_command() {
    for code in [0, 7] {
        let mut run = Run::new(&format!(
            "echo first; head -c 20000000 /dev/zero; echo x > after; exit {code}"
        ));
        let log = LogWriter::create(&run.log()).unwrap().with_max(1_000_000);
        let running = run.start_with(log).await.unwrap();
        let exit = end(running).await;
        assert_eq!((exit.code, exit.incomplete), (Some(code), true));
        let reason = "its log is not complete: it has reached the limit of 1MB, \
                      which is `max_log` in runner.toml";
        assert_eq!(exit.reason.as_deref(), Some(reason));
        assert!(run.dir.path().join("after").exists());
        let len = std::fs::metadata(run.log()).unwrap().len();
        assert!((800_000..=1_000_000).contains(&len), "{len}");
        assert!(run.stdout().starts_with("first\n"));
    }
}

// --- programs that others use too ----------------------------------------

/// A shell script that starts `server` in the background, which starts a `sleep`.
/// Their pids get into `server.pid` and `worker.pid`. The server says something
/// whenever `talk` appears.
const SERVER: &str = r#"cp /bin/bash server; ./server -c '
    echo $$ > server.pid; /bin/sleep 60 & echo $! > worker.pid
    until [ -e talk ]; do /bin/sleep 0.05; done; echo hello; echo > talked; wait' &
    until [ -e worker.pid ]; do sleep 0.05; done; "#;

impl Run {
    fn with_server(then: &str) -> Run {
        let mut run = Run::new(&format!("{SERVER}{then}"));
        run.shared = vec!["server".into()];
        run
    }

    /// The server and what it started live, and may still write.
    async fn server_lives(&self, processes: [(i32, u64); 2]) {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(processes.into_iter().all(alive), "{processes:?}");
        std::fs::write(self.dir.path().join("talk"), "").unwrap();
        let talked = self.dir.path().join("talked");
        eventually(|| talked.exists().then_some(())).await;
        assert!(processes.into_iter().all(alive), "{processes:?}");
    }
}

#[tokio::test]
async fn a_shared_program_survives_the_normal_end_and_others_do_not() {
    let mut run =
        Run::with_server("sleep 60 & echo $! > pid; until [ -e go ]; do sleep 0.05; done; exit 7");
    run.grace = Duration::from_secs(20);
    let running = run.start().await;
    let server = [run.child("server.pid").await, run.child("worker.pid").await];
    let other = run.child("pid").await;
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    let begin = Instant::now();
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (Some(7), None));
    assert!(begin.elapsed() < run.grace / 2, "{:?}", begin.elapsed());
    gone(other).await;
    run.server_lives(server).await;
}

#[tokio::test]
async fn a_shared_program_survives_a_cancel_with_sigkill() {
    let mut run = Run::with_server("trap '' TERM; echo > ready; while :; do sleep 0.05; done");
    run.grace = Duration::from_secs(1);
    let running = run.start().await;
    let server = [run.child("server.pid").await, run.child("worker.pid").await];
    let ready = run.dir.path().join("ready");
    eventually(|| ready.exists().then_some(())).await;
    running.kill.send("cancelled".into()).await.unwrap();
    let main = (running.pid, running.start);
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (None, Some("cancelled".into())));
    assert!(!alive(main));
    run.server_lives(server).await;
}

#[tokio::test]
async fn a_shared_program_survives_a_timeout() {
    let mut run = Run::with_server("sleep 60");
    run.submit.task.timeout = Duration::from_secs(2);
    let running = run.start().await;
    let server = [run.child("server.pid").await, run.child("worker.pid").await];
    let exit = end(running).await;
    assert_eq!((exit.code, exit.reason), (None, Some("timeout".into())));
    run.server_lives(server).await;
}

#[tokio::test]
async fn a_shared_program_survives_when_nobody_knows_the_processes() {
    let mut run = Run::with_server("until [ -e go ]; do sleep 0.05; done; exit 7");
    run.owned_fails = true;
    let running = run.start().await;
    let server = [run.child("server.pid").await, run.child("worker.pid").await];
    std::fs::write(run.dir.path().join("go"), "").unwrap();
    assert_eq!(end(running).await.code, Some(7));
    run.server_lives(server).await;
}

#[tokio::test]
async fn a_command_that_became_a_shared_program_is_left_alone_too() {
    let command = "cp /bin/bash server; sleep 60 & echo $! > pid; \
                   exec ./server -c 'echo $$ > server.pid; until [ -e end ]; do sleep 0.05; done'";
    let mut run = Run::new(command);
    run.shared = vec!["server".into()];
    run.grace = Duration::from_secs(20);
    let running = run.start().await;
    let (server, other) = (run.child("server.pid").await, run.child("pid").await);
    assert_eq!(server.0, running.pid);
    // The other one was there before the server was, but is its child.
    running.kill.send("cancelled".into()).await.unwrap();
    let begin = Instant::now();
    let exit = end(running).await;
    let reason = "cancelled; its main process is a shared program and goes on";
    assert_eq!((exit.code, exit.reason.as_deref()), (None, Some(reason)));
    assert!(begin.elapsed() < run.grace / 2);
    assert!(alive(server) && alive(other));
    std::fs::write(run.dir.path().join("end"), "").unwrap();
    // It is still our child, which somebody has to reap.
    gone(server).await;
}

#[tokio::test]
async fn a_command_that_became_a_shared_program_may_end_by_itself() {
    let mut run = Run::new("cp /bin/bash server; exec ./server -c 'echo x; exit 7'");
    run.shared = vec!["server".into()];
    let exit = run.finish().await;
    assert_eq!((exit.code, exit.reason), (Some(7), None));
    assert_eq!(run.stdout(), "x\n");
}

/// Ends a command inside of another one, which is ended as well before or after the
/// start of this one. Returns whether it got a SIGTERM from here.
async fn passes_the_signal_on(outer_ends_first: bool) -> bool {
    let mut run = Run::new("trap 'echo got; exit' TERM; echo >ready; while :; do sleep 0.02; done");
    let outer = Scope::of_run(&run.dir.path().join("scopes"), "r-1");
    run.scope = Scope::inside(outer.variable().to_str());
    if outer_ends_first {
        outer.mark().unwrap();
    }
    let running = run.start().await;
    let ready = run.dir.path().join("ready");
    eventually(|| ready.exists().then_some(())).await;
    if !outer_ends_first {
        outer.mark().unwrap();
    }
    running.kill.send("cancelled".into()).await.unwrap();
    end(running).await;
    run.stdout() == "got\n"
}

#[tokio::test]
async fn a_command_that_started_too_late_for_the_signal_around_it_gets_one_from_here() {
    // The signal may have come before the command was there to get it.
    assert!(passes_the_signal_on(true).await);
    assert!(!passes_the_signal_on(false).await);
}

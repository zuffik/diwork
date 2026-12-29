//! The runner as a service, with real commands. The coordinator is the real one,
//! except where a test needs to say when a message comes: there it plays it.

use std::collections::{BTreeMap, BTreeSet};
use std::future::pending;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use diwork::config::{ExternalRule, Kind, RunnerConfig, TaskSpec, When};
use diwork::coordinator::server;
use diwork::coordinator::state::Timing;
use diwork::proto::*;
use diwork::runner::health::CalmHealth;
use diwork::runner::procs::{Proc, ProcSource, SystemProcs, start_time};
use diwork::runner::serve_until;
use diwork::wire::{Lines, send};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::BufReader;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::runtime::Runtime;
use tokio::sync::{RwLock, RwLockReadGuard, oneshot};
use tokio::task::JoinHandle;

/// Ends a test that hangs. Far above what any of them needs.
const PATIENCE: Duration = Duration::from_secs(40);
/// Long enough to notice something that must not happen.
const MOMENT: Duration = Duration::from_millis(300);
const SECRET: &str = "s3cr3t-value";

/// All tests are one process, so the one that counts its children runs alone.
static CHILDREN: RwLock<()> = RwLock::const_new(());

// --- helpers -------------------------------------------------------------

/// The state directory of one test, in which its commands run as well. Kills
/// what they left when dropped.
struct Place {
    dir: tempfile::TempDir,
    started: Mutex<Vec<(i32, u64)>>,
    _others: Option<RwLockReadGuard<'static, ()>>,
}

impl Place {
    async fn new() -> Place {
        Place::with(Some(CHILDREN.read().await))
    }

    /// For the test that has `CHILDREN` for itself.
    #[cfg(target_os = "macos")]
    fn alone() -> Place {
        Place::with(None)
    }

    fn with(others: Option<RwLockReadGuard<'static, ()>>) -> Place {
        Place {
            dir: tempfile::tempdir_in("/tmp").unwrap(),
            started: Mutex::default(),
            _others: others,
        }
    }

    fn state(&self) -> PathBuf {
        self.dir.path().join("state")
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn touch(&self, name: &str) {
        std::fs::write(self.file(name), "").unwrap();
    }

    /// Waits for a command to write a pid to a file.
    async fn process(&self, file: &str) -> (i32, u64) {
        let path = self.file(file);
        let pid = eventually(|| std::fs::read_to_string(&path).ok()?.trim().parse().ok()).await;
        let process = (pid, start_time(pid).unwrap());
        self.started.lock().unwrap().push(process);
        process
    }

    async fn coordinator(&self) -> Service {
        let timing = Timing {
            tick: Duration::from_millis(50),
            ..Timing::default()
        };
        let socket = self.state().join("diwork.sock");
        self.again(|| {
            let (dir, timing) = (self.state(), timing.clone());
            Service::start(|stop| async move {
                server::serve_until(&dir, timing, Vec::new(), stopped(stop)).await
            })
        })
        .await
        .once(|| std::os::unix::net::UnixStream::connect(&socket).is_ok())
        .await
    }

    /// Starts a service, more than once if need be. In the real world each is a
    /// process of its own. Here, a command that another test is just starting
    /// holds for a moment all files of this process, and so the lock of the
    /// service that was there before.
    async fn again(&self, start: impl Fn() -> Service) -> Service {
        let begin = Instant::now();
        loop {
            let mut service = start();
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !service.task.is_finished() {
                return service;
            }
            let error = service.ended().await.unwrap_err().to_string();
            assert!(error.ends_with("is already running"), "{error}");
            assert!(begin.elapsed() < PATIENCE, "{error}");
        }
    }

    fn runner(&self, cfg: RunnerConfig, procs: impl ProcSource + 'static) -> Service {
        let dir = self.state();
        Service::start(|stop| async move {
            let (procs, health) = (Box::new(procs), Box::new(CalmHealth));
            serve_until(cfg, &dir, procs, health, stopped(stop)).await
        })
    }

    /// Listens like a coordinator, for tests that play one.
    fn listen(&self) -> UnixListener {
        std::fs::create_dir_all(self.state()).unwrap();
        let socket = self.state().join("diwork.sock");
        let _ = std::fs::remove_file(&socket);
        UnixListener::bind(socket).unwrap()
    }

    /// A detached run of 1 slot in a directory of its own.
    fn submit(&self, name: &str, command: &str) -> Submit {
        let dir = self.file(name);
        std::fs::create_dir_all(&dir).unwrap();
        Submit {
            origin: "box".into(),
            dir,
            project: name.into(),
            command: format!("cd ..; {command}"),
            agent: None,
            agent_session: None,
            task: TaskSpec {
                id: name.into(),
                kind: Kind::Other,
                weight: 1,
                weight_on: BTreeMap::new(),
                needs: BTreeSet::new(),
                prefer: Vec::new(),
                on: None,
                locks: Vec::new(),
                priority: 0,
                timeout: Duration::from_secs(600),
                keep_children: false,
                described: true,
            },
            env: BTreeMap::from([
                ("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()),
                ("TOKEN".into(), SECRET.into()),
            ]),
            detach: true,
            force: false,
            max_wait_s: None,
            copy: None,
        }
    }

    async fn ask(&self, request: Request) -> Response {
        let stream = UnixStream::connect(self.state().join("diwork.sock")).await;
        let mut peer = Peer::new(stream.unwrap());
        peer.send(&ClientRequest::from(request)).await;
        peer.recv().await
    }

    async fn submitted(&self, submit: Submit) -> RunId {
        match self.ask(Request::Submit(Box::new(submit))).await {
            Response::Accepted { run } => run,
            other => panic!("not accepted: {other:?}"),
        }
    }

    async fn status(&self) -> Snapshot {
        match self.ask(Request::Status).await {
            Response::Snapshot(snapshot) => snapshot,
            other => panic!("not a snapshot: {other:?}"),
        }
    }

    /// Checks the snapshot until it is as expected.
    async fn until(&self, expected: impl Fn(&Snapshot) -> bool) -> Snapshot {
        let begin = Instant::now();
        loop {
            let now = self.status().await;
            if expected(&now) {
                return now;
            }
            assert!(begin.elapsed() < PATIENCE, "{now:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn until_state(&self, run: &str, state: RunState) -> RunInfo {
        let is = |r: &&RunInfo| r.run == run && r.state == state;
        let now = self.until(|now| now.runs.iter().any(|r| is(&r))).await;
        now.runs.iter().find(is).unwrap().clone()
    }

    async fn until_runner_reports(&self) {
        self.until(|now| now.runners.iter().any(|r| r.online)).await;
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut started = self.started.lock().unwrap().clone();
        // And what a test that failed did not get to.
        if let Ok(saved) = std::fs::read(self.state().join("runs.json")) {
            let saved: Value = serde_json::from_slice(&saved).unwrap_or_default();
            for run in saved.as_array().into_iter().flatten() {
                let owned = serde_json::from_value(run["owned"].clone());
                started.extend(owned.unwrap_or_else(|_| Vec::<(i32, u64)>::new()));
            }
        }
        for process in started {
            if process.0 > 1 && alive(process) {
                unsafe { libc::kill(process.0, libc::SIGKILL) };
            }
        }
    }
}

/// A coordinator or a runner on a thread of its own, so that it can crash.
struct Service {
    /// None once it has ended.
    runtime: Option<Runtime>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Service {
    fn start<F>(serve: impl FnOnce(oneshot::Receiver<()>) -> F) -> Service
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (stop, stopping) = oneshot::channel();
        let task = runtime.spawn(serve(stopping));
        Service {
            runtime: Some(runtime),
            stop: Some(stop),
            task,
        }
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.ended().await.unwrap();
    }

    async fn ended(&mut self) -> anyhow::Result<()> {
        let ended = tokio::time::timeout(PATIENCE, &mut self.task).await;
        ended.expect("it does not end").unwrap()
    }

    async fn once(self, ready: impl Fn() -> bool) -> Service {
        eventually(|| ready().then_some(())).await;
        self
    }

    /// Nothing gets a chance to clean up.
    async fn crash(mut self) {
        self.runtime.take().unwrap().shutdown_background();
        // Until everything it held has been dropped.
        assert!((&mut self.task).await.unwrap_err().is_cancelled());
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A test that ends early drops the sender, which must not count as a stop.
async fn stopped(stop: oneshot::Receiver<()>) {
    if stop.await.is_err() {
        pending::<()>().await;
    }
}

struct Peer {
    lines: Lines<BufReader<OwnedReadHalf>>,
    writer: OwnedWriteHalf,
}

impl Peer {
    fn new(stream: UnixStream) -> Peer {
        let (reader, writer) = stream.into_split();
        Peer {
            lines: Lines::new(BufReader::new(reader)),
            writer,
        }
    }

    async fn send(&mut self, message: &impl Serialize) {
        send(&mut self.writer, message).await.unwrap();
    }

    async fn recv<T: DeserializeOwned>(&mut self) -> T {
        let next = tokio::time::timeout(PATIENCE, self.lines.next()).await;
        let next = next.expect("no message in time").unwrap();
        next.expect("connection closed")
    }

    /// The next message that is not about the state or the length of a log.
    async fn news(&mut self) -> FromRunner {
        loop {
            match self.recv().await {
                FromRunner::State(_) | FromRunner::LogGrew { .. } => {}
                other => return other,
            }
        }
    }

    /// No news arrive for a moment.
    async fn silent(&mut self) {
        let news = tokio::time::timeout(MOMENT, self.news()).await;
        assert!(news.is_err(), "{news:?}");
    }

    async fn give(&mut self, run: &str, submit: &Submit) {
        self.send(&ToRunner::Start {
            run: run.into(),
            submit: Box::new(submit.clone()),
            weight: submit.task.weight,
        })
        .await;
    }

    async fn started(&mut self, run: &str) {
        match self.news().await {
            FromRunner::Started { run: started, .. } if started == run => {}
            other => panic!("not started: {other:?}"),
        }
    }

    async fn finished(&mut self, run: &str) -> (Option<i32>, Option<String>) {
        match self.news().await {
            FromRunner::Finished {
                run: finished,
                exit_code,
                reason,
                ..
            } if finished == run => (exit_code, reason),
            other => panic!("not finished: {other:?}"),
        }
    }
}

/// Takes the connection of a runner up to its hello.
async fn hello(listener: &UnixListener) -> (Peer, RunnerHello) {
    let accepted = tokio::time::timeout(PATIENCE, listener.accept()).await;
    let mut peer = Peer::new(accepted.expect("nobody connected").unwrap().0);
    match peer.recv::<ClientRequest>().await.request {
        Request::RunnerHello(hello) => (peer, hello),
        other => panic!("not a hello: {other:?}"),
    }
}

/// Takes the connection of a runner and its first message, which is its state.
async fn joined(listener: &UnixListener) -> (Peer, RunnerHello, RunnerReport) {
    let (mut peer, hello) = hello(listener).await;
    peer.send(&Response::Ok).await;
    match peer.recv().await {
        FromRunner::State(report) => (peer, hello, report),
        other => panic!("not a state: {other:?}"),
    }
}

/// Processes as the test says. Clones share them.
#[derive(Clone, Default)]
struct Procs {
    now: Arc<Mutex<Vec<Proc>>>,
    looks: Arc<AtomicU32>,
}

impl ProcSource for Procs {
    fn snapshot(&mut self) -> Vec<Proc> {
        self.looks.fetch_add(1, Ordering::SeqCst);
        self.now.lock().unwrap().clone()
    }
}

impl Procs {
    fn open_editor(&self) {
        *self.now.lock().unwrap() = vec![Proc {
            pid: 999_999,
            ppid: 1,
            pgid: 999_999,
            start: 1,
            exe: "Editor".into(),
            args: String::new(),
            cpu_cores: 0.0,
        }];
    }

    /// Waits for a look, after which the next regular one is 2 s away.
    async fn looked_at(&self) {
        let before = self.looks.load(Ordering::SeqCst);
        eventually(|| (self.looks.load(Ordering::SeqCst) > before).then_some(())).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The processes of this machine, but looking at them takes as long as the test
/// holds the gate.
struct Gated {
    gate: Arc<tokio::sync::Mutex<()>>,
    procs: SystemProcs,
}

impl ProcSource for Gated {
    fn snapshot(&mut self) -> Vec<Proc> {
        drop(self.gate.blocking_lock());
        self.procs.snapshot()
    }
}

/// Eight slots and a rule for an editor, next to which nothing with 4 or more
/// slots starts.
fn config() -> RunnerConfig {
    RunnerConfig {
        name: "box".into(),
        coordinator: "unix".into(),
        slots: 8,
        priority: 0,
        capabilities: BTreeSet::new(),
        setup: None,
        nice: 0,
        env: BTreeMap::new(),
        start_on_memory_warning: false,
        max_load_per_core: Some(1.5),
        external: vec![rule("editor", "Editor", Some(4))],
        shared: Vec::new(),
        max_log: 1_000_000_000,
        ssh: None,
    }
}

fn rule(name: &str, process: &str, block_from: Option<u32>) -> ExternalRule {
    ExternalRule {
        name: name.into(),
        process: vec![process.into()],
        args_contain: None,
        slots: 3,
        when: When::Running,
        block_from,
        per_instance: false,
        locks: BTreeSet::new(),
    }
}

fn system() -> SystemProcs {
    SystemProcs::new(&[])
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

/// One that has ended may wait for a moment until it is reaped.
async fn gone(process: (i32, u64)) {
    eventually(|| (!alive(process)).then_some(())).await;
}

fn alive(process: (i32, u64)) -> bool {
    start_time(process.0) == Some(process.1)
}

const WAIT_FOR_GO: &str = "until [ -e go ]; do sleep 0.05; done";

// --- with the real coordinator -------------------------------------------

#[tokio::test]
async fn reports_external_programs_within_three_seconds() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let procs = Procs::default();
    let _runner = place.runner(config(), procs.clone());
    place.until_runner_reports().await;
    assert_eq!(place.status().await.runners[0].used, 0);
    let begin = Instant::now();
    procs.open_editor();
    let now = place.until(|now| now.runners[0].used == 3).await;
    assert!(begin.elapsed() < Duration::from_secs(3));
    let editor = ExternalInfo {
        name: "editor".into(),
        slots: 3,
        block_from: Some(4),
        locks: BTreeSet::new(),
    };
    assert_eq!(now.runners[0].external, [editor]);
}

#[tokio::test]
async fn checks_processes_again_right_before_a_start() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let procs = Procs::default();
    let _runner = place.runner(config(), procs.clone());
    place.until_runner_reports().await;
    let stream = UnixStream::connect(place.state().join("diwork.sock")).await;
    let mut events = Peer::new(stream.unwrap());
    let subscribe = Request::Subscribe {
        since: None,
        project: Some("app".into()),
        runner: None,
        run: None,
    };
    events.send(&ClientRequest::from(subscribe)).await;
    assert!(matches!(events.recv().await, Response::Snapshot(_)));

    let mut submit = place.submit("app", "touch ran");
    submit.task.weight = 4;
    procs.looked_at().await;
    procs.open_editor();
    let run = place.submitted(submit.clone()).await;
    // The coordinator did not know about the editor yet.
    let mut seen = Vec::new();
    loop {
        let event: Event = events.recv().await;
        match event.body {
            EventBody::RunQueued(e) if e.runner.is_some() => {
                assert_eq!(e.runner.as_deref(), Some("box"));
                break;
            }
            other => seen.push(other),
        }
    }
    let assigned = |e: &EventBody| matches!(e, EventBody::RunAssigned(_));
    assert!(seen.iter().any(assigned), "{seen:?}");
    let waits = place.until_state(&run, RunState::Queued).await;
    let why = "box: waiting for editor to close";
    assert_eq!(waits.waiting_for.as_deref(), Some(why));
    assert!(!place.file("ran").exists());

    // Force does not ask.
    let mut forced = place.submit("forced", "touch forced-ran");
    forced.task.weight = 4;
    forced.force = true;
    let forced = place.submitted(forced).await;
    place.until_state(&forced, RunState::Finished).await;
    assert!(place.file("forced-ran").exists());
    assert!(!place.file("ran").exists());
}

#[tokio::test]
async fn output_and_exit_code_arrive() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let mut cfg = config();
    cfg.setup = Some("greeting=hello".into());
    cfg.env.insert("NAME".into(), "world".into());
    let _runner = place.runner(cfg, system());
    let mut submit = place.submit("app", "echo $greeting $NAME; echo oops >&2; exit 7");
    submit.detach = false;
    let stream = UnixStream::connect(place.state().join("diwork.sock")).await;
    let mut client = Peer::new(stream.unwrap());
    let request = Request::Submit(Box::new(submit));
    client.send(&ClientRequest::from(request)).await;
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let mut ended = false;
    let last = loop {
        match client.recv().await {
            Response::Log {
                stream, data_b64, ..
            } => match stream {
                Stream::Out => out.extend(STANDARD.decode(data_b64).unwrap()),
                Stream::Err => err.extend(STANDARD.decode(data_b64).unwrap()),
            },
            Response::LogEnd => ended = true,
            Response::Run(info) if ended => break info,
            Response::Run(_) | Response::Accepted { .. } => {}
            other => panic!("{other:?}"),
        }
    };
    assert_eq!((last.state, last.exit_code), (RunState::Finished, Some(7)));
    assert_eq!(
        (&out[..], &err[..]),
        (&b"hello world\n"[..], &b"oops\n"[..])
    );
    assert!(last.duration_s.unwrap() > 0.0);
}

#[tokio::test]
async fn a_missing_directory_ends_the_run_and_says_why() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let _runner = place.runner(config(), system());
    let mut submit = place.submit("app", "true");
    submit.dir = place.file("missing");
    let run = place.submitted(submit).await;
    let ended = place.until_state(&run, RunState::Cancelled).await;
    let reason = ended.reason.unwrap();
    assert!(reason.starts_with("could not be started: "), "{reason}");
    assert!(reason.contains("missing"), "{reason}");
}

#[tokio::test]
async fn a_cancelled_run_ends_with_its_processes() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let _runner = place.runner(config(), system());
    let run = place.submitted(place.submit("app", "sleep 60 & echo $! > pid; wait"));
    let run = run.await;
    let child = place.process("pid").await;
    let cancel = Request::Cancel { run: run.clone() };
    assert_eq!(place.ask(cancel).await, Response::Ok);
    let ended = place.until_state(&run, RunState::Cancelled).await;
    assert_eq!(ended.reason.as_deref(), Some("cancelled"));
    gone(child).await;
}

#[tokio::test]
async fn kept_children_count_as_external_programs() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let mut cfg = config();
    // A program that nobody else on this machine runs.
    let program = format!("kept-{}", std::process::id());
    cfg.external = vec![rule("server", &program, None)];
    let _runner = place.runner(cfg, system());
    let command = format!("{}echo $! > pid; sleep 3", waits_as(&program));
    let mut submit = place.submit("app", &command);
    submit.task.keep_children = true;
    let run = place.submitted(submit).await;
    let child = place.process("pid").await;
    // As a part of the run it takes no more than the run was seen to take.
    let now = place.until(|now| now.runners[0].used == 3).await;
    assert_eq!(now.runners[0].external, []);
    place.until_state(&run, RunState::Finished).await;
    let now = place.until(|now| !now.runners[0].external.is_empty()).await;
    assert_eq!(now.runners[0].used, 3);
    assert!(alive(child));
}

#[tokio::test]
async fn reconnects_and_reports_active_and_finished_runs() {
    let place = Place::new().await;
    let coordinator = place.coordinator().await;
    let _runner = place.runner(config(), system());
    let short = place.submit("short", "until [ -e end ]; do sleep 0.05; done; exit 7");
    let short = place.submitted(short).await;
    let long = place.submit("long", &format!("{WAIT_FOR_GO}; exit 8"));
    let long = place.submitted(long).await;
    place.until_state(&short, RunState::Running).await;
    place.until_state(&long, RunState::Running).await;

    coordinator.stop().await;
    let file = place.state().join("runs.json");
    let has_short = || std::fs::read_to_string(&file).unwrap().contains(&short);
    assert!(has_short());
    place.touch("end");
    eventually(|| (!has_short()).then_some(())).await;

    let _coordinator = place.coordinator().await;
    let ended = place.until_state(&short, RunState::Finished).await;
    assert_eq!(ended.exit_code, Some(7));
    place.until(|now| now.runners[0].online).await;
    place.until_state(&long, RunState::Running).await;
    place.touch("go");
    let ended = place.until_state(&long, RunState::Finished).await;
    assert_eq!(ended.exit_code, Some(8));
}

#[tokio::test]
async fn restart_kills_leftovers_of_its_previous_runs() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let runner = place.runner(config(), system());
    // One of its processes is in a session of its own. Its parent stays long
    // enough to be seen.
    let command = "echo $$ > main; perl -MPOSIX -e 'if (fork) { sleep 3; exit } POSIX::setsid(); \
                   open F, \">pid.new\"; print F $$; close F; rename \"pid.new\", \"pid\"; \
                   sleep 60'; wait; sleep 60";
    let run = place.submitted(place.submit("app", command)).await;
    let main = place.process("main").await;
    let child = place.process("pid").await;
    let file = place.state().join("runs.json");
    let saved = eventually(|| {
        let text = std::fs::read_to_string(&file).ok()?;
        text.contains(&child.0.to_string()).then_some(text)
    })
    .await;
    assert!(!saved.contains(SECRET) && !saved.contains("TOKEN") && !saved.contains("perl"));
    let mode = std::fs::metadata(&file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    runner.crash().await;
    assert!(alive(main) && alive(child));

    // A process that has the pid of an old one by now.
    let mut other = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    let pid = other.id() as i32;
    let start = start_time(pid).unwrap();
    let mut saved: Value = serde_json::from_str(&saved).unwrap();
    saved[0]["owned"]
        .as_array_mut()
        .unwrap()
        .push(json!([pid, start - 1]));
    let stale = json!({"run": "r-00000000", "pid": pid, "start": start - 1, "owned": []});
    saved.as_array_mut().unwrap().push(stale);
    std::fs::write(&file, saved.to_string()).unwrap();
    // The command is still a child of this process, which has to reap it.
    std::thread::spawn(move || unsafe { libc::waitpid(main.0, std::ptr::null_mut(), 0) });

    let _runner = place.again(|| place.runner(config(), system())).await;
    let ended = place.until_state(&run, RunState::Lost).await;
    let state = other.try_wait();
    other.kill().unwrap();
    other.wait().unwrap();
    assert_eq!(ended.reason.as_deref(), Some("box came back without it"));
    assert_eq!(ended.exit_code, None);
    gone(main).await;
    gone(child).await;
    assert_eq!(state.unwrap(), None);
}

#[tokio::test]
async fn what_a_run_started_after_the_crash_is_ended_too() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let runner = place.runner(config(), system());
    let command = format!("echo $$ > main; {WAIT_FOR_GO}; sleep 60 & echo $! > late; wait");
    let run = place.submitted(place.submit("app", &command)).await;
    let main = place.process("main").await;
    place.until_state(&run, RunState::Running).await;
    runner.crash().await;
    place.touch("go");
    let late = place.process("late").await;
    let saved = std::fs::read_to_string(place.state().join("runs.json")).unwrap();
    assert!(!saved.contains(&format!("[{},", late.0)), "{saved}");
    let mut unrelated = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    std::thread::spawn(move || unsafe { libc::waitpid(main.0, std::ptr::null_mut(), 0) });

    let _runner = place.again(|| place.runner(config(), system())).await;
    place.until_state(&run, RunState::Lost).await;
    let state = unrelated.try_wait();
    unrelated.kill().unwrap();
    unrelated.wait().unwrap();
    let late_is_left = alive(late);
    assert!(!late_is_left);
    gone(main).await;
    assert_eq!(state.unwrap(), None);
}

#[tokio::test]
async fn old_output_is_deleted_and_asking_for_it_says_so() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let runner = place.runner(config(), system());
    let run = place.submitted(place.submit("app", "echo x")).await;
    place.until_state(&run, RunState::Finished).await;
    let going = place.submitted(place.submit("going", WAIT_FOR_GO)).await;
    place.until_state(&going, RunState::Running).await;
    let log = |run: &str| place.state().join("logs").join(format!("{run}.log"));
    let age = |file: &std::path::Path| {
        let long_ago = std::time::SystemTime::now() - Duration::from_secs(31 * 24 * 60 * 60);
        let file = std::fs::File::options().write(true).open(file).unwrap();
        file.set_modified(long_ago).unwrap();
    };
    std::fs::write(log("mine"), "").unwrap();
    age(&log("mine"));
    age(&log(&run));
    place.touch("go");
    place.until_state(&going, RunState::Finished).await;
    assert!(log(&run).exists());
    runner.stop().await;
    let _runner = place.again(|| place.runner(config(), system())).await;
    eventually(|| (!log(&run).exists()).then_some(())).await;
    assert!(log("mine").exists() && log(&going).exists());
    place.until(|now| now.runners[0].online).await;
    let ask = Request::Logs {
        run: run.clone(),
        offset: 0,
        follow: false,
    };
    match place.ask(ask).await {
        Response::Error { message, .. } => {
            let expected = format!(
                "there is no output of {run}, it is deleted after 30 days or by diwork cleanup"
            );
            assert!(message.contains(&expected), "{message}");
        }
        other => panic!("not an error: {other:?}"),
    }
}

#[tokio::test]
async fn only_one_runner_uses_a_state_directory() {
    let place = Place::new().await;
    let first = place.runner(config(), Procs::default());
    let lock = place.state().join("runner.lock");
    eventually(|| lock.exists().then_some(())).await;
    tokio::time::sleep(MOMENT).await;
    let mut second = place.runner(config(), Procs::default());
    let error = second.ended().await.unwrap_err();
    assert_eq!(error.to_string(), "a runner is already running");
    first.stop().await;
}

#[tokio::test]
async fn told_to_end_it_ends_its_runs_and_reports_them() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let runner = place.runner(config(), system());
    // The second one has to be killed.
    let polite = place.submit("polite", "sleep 60 & echo $! > polite.pid; wait");
    let polite = place.submitted(polite).await;
    let rude = "trap '' TERM; echo $$ > rude.pid; while :; do sleep 0.1; done";
    let rude = place.submitted(place.submit("rude", rude)).await;
    let processes = [
        place.process("polite.pid").await,
        place.process("rude.pid").await,
    ];
    place.until_state(&polite, RunState::Running).await;
    place.until_state(&rude, RunState::Running).await;
    let begin = Instant::now();
    runner.stop().await;
    let took = begin.elapsed();
    assert!(took < Duration::from_secs(15), "{took:?}");
    for run in [polite, rude] {
        let ended = place.until_state(&run, RunState::Cancelled).await;
        assert_eq!(ended.reason.as_deref(), Some("the runner was stopped"));
    }
    for process in processes {
        gone(process).await;
    }
}

/// Starts a program of this name in the background, which waits for a minute. Not a copy of
/// `sleep`: on some systems that is one program for many commands, and goes by its name.
fn waits_as(name: &str) -> String {
    format!("cp /bin/bash {name}; mkfifo {name}.wait; ./{name} -c 'read -t 60 <> {name}.wait' & ")
}

/// Starts a shared program in the process group of the command, one in a session of
/// its own, and a `sleep` below the first one, whose parent then ends. Their pids
/// get into files, and that of an ordinary process into `other`.
const SERVERS: &str = r#"cp /bin/bash server; cp /bin/bash passer
    ./server -c 'echo $$ > near; sleep 60 & echo $! > worker; wait' > /dev/null 2>&1 &
    ./passer -c './server -c "sleep 60 & echo \$! > orphan; sleep 3; true"; echo > ready; sleep 60' &
    perl -MPOSIX -e 'POSIX::setsid(); exec "./server", "-c",
        "echo \$\$ > away; sleep 60 & wait"' > /dev/null 2>&1 &
    sleep 60 & echo $! > other; until [ -e ready ]; do sleep 0.05; done; echo > started; "#;

/// Has a run with these processes, ends it with `end`, and looks who is left.
async fn survive(then: &str, end: impl AsyncFnOnce(&Place, Service, &str)) {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let mut cfg = config();
    cfg.shared = vec!["server".into()];
    let runner = place.runner(cfg, system());
    let submit = place.submit("app", &format!("{SERVERS}{then}"));
    let run = place.submitted(submit).await;
    let mut shared = Vec::new();
    for file in ["near", "worker", "orphan", "away"] {
        shared.push(place.process(file).await);
    }
    let other = place.process("other").await;
    eventually(|| place.file("started").exists().then_some(())).await;
    // Until the runner has noted them.
    tokio::time::sleep(Duration::from_secs(3)).await;
    end(&place, runner, &run).await;
    gone(other).await;
    tokio::time::sleep(MOMENT).await;
    let left: Vec<bool> = shared.into_iter().map(alive).collect();
    assert_eq!(left, [true; 4]);
}

fn with_server() -> RunnerConfig {
    RunnerConfig {
        shared: vec!["server".into()],
        ..config()
    }
}

#[tokio::test]
async fn shared_programs_survive_the_normal_end_of_a_run() {
    let end = async |place: &Place, _runner: Service, run: &str| {
        place.touch("go");
        let ended = place.until_state(run, RunState::Finished).await;
        assert_eq!((ended.exit_code, ended.reason), (Some(0), None));
    };
    survive(WAIT_FOR_GO, end).await;
}

#[tokio::test]
async fn shared_programs_survive_a_cancel() {
    let end = async |place: &Place, _runner: Service, run: &str| {
        place.ask(Request::Cancel { run: run.into() }).await;
        place.until_state(run, RunState::Cancelled).await;
    };
    survive("wait", end).await;
}

#[tokio::test]
async fn shared_programs_survive_the_stop_of_the_runner() {
    let end = async |_: &Place, runner: Service, _: &str| runner.stop().await;
    survive("wait", end).await;
}

#[tokio::test]
async fn shared_programs_survive_a_crash_of_the_runner() {
    let end = async |place: &Place, runner: Service, run: &str| {
        let saved = std::fs::read(place.state().join("runs.json")).unwrap();
        let saved: Value = serde_json::from_slice(&saved).unwrap();
        let main = saved[0]["pid"].as_i64().unwrap() as i32;
        runner.crash().await;
        std::thread::spawn(move || unsafe { libc::waitpid(main, std::ptr::null_mut(), 0) });
        let _runner = place.again(|| place.runner(with_server(), system())).await;
        place.until_state(run, RunState::Lost).await;
    };
    survive("wait", end).await;
}

#[tokio::test]
async fn a_shared_program_takes_slots_only_by_a_rule_and_never_as_a_part_of_a_run() {
    let place = Place::new().await;
    let _coordinator = place.coordinator().await;
    let mut cfg = with_server();
    // The names are of this test only: the processes of others count as well.
    let program = format!("server-{}", std::process::id());
    cfg.shared = vec![program.clone(), "unnoticed".into()];
    cfg.external = vec![rule("server", &program, None)];
    let _runner = place.runner(cfg, system());
    let command = format!(
        "{}echo $! > first; {}echo $! > second; {WAIT_FOR_GO}",
        waits_as("unnoticed"),
        waits_as(&program)
    );
    let run = place.submitted(place.submit("app", &command)).await;
    place.process("first").await;
    place.process("second").await;
    let now = place.until(|now| !now.runners[0].external.is_empty()).await;
    assert_eq!((now.runners[0].used, now.runs[0].weight), (4, 1));
    place.touch("go");
    place.until_state(&run, RunState::Finished).await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn sleep_is_prevented_only_while_runs_exist() {
    let _alone = CHILDREN.write().await;
    let place = Place::alone();
    let helpers = || {
        let mine = std::process::id() as i32;
        let mut procs = system().snapshot();
        procs.retain(|p| p.ppid == mine && p.exe == "caffeinate");
        procs.len()
    };
    let _coordinator = place.coordinator().await;
    let _runner = place.runner(config(), system());
    place.until_runner_reports().await;
    assert_eq!(helpers(), 0);
    let first = place.submit("first", "until [ -e end ]; do sleep 0.05; done");
    let first = place.submitted(first).await;
    let second = place.submitted(place.submit("second", WAIT_FOR_GO)).await;
    place.until_state(&first, RunState::Running).await;
    place.until_state(&second, RunState::Running).await;
    eventually(|| (helpers() == 1).then_some(())).await;
    place.touch("end");
    place.until_state(&first, RunState::Finished).await;
    tokio::time::sleep(MOMENT).await;
    assert_eq!(helpers(), 1);
    place.touch("go");
    place.until_state(&second, RunState::Finished).await;
    eventually(|| (helpers() == 0).then_some(())).await;
}

// --- with a coordinator played by the test -------------------------------

#[tokio::test]
async fn a_run_killed_before_its_start_never_starts() {
    let place = Place::new().await;
    let listener = place.listen();
    let runner = place.runner(config(), system());
    let (mut peer, ..) = joined(&listener).await;
    // In one go, so that the kill is there before the second one's turn.
    let mut lines = Vec::new();
    for (run, name) in [("r-1", "first"), ("r-2", "second")] {
        let submit = place.submit(name, &format!("touch {name}-ran; {WAIT_FOR_GO}"));
        let start = ToRunner::Start {
            run: run.into(),
            submit: Box::new(submit),
            weight: 1,
        };
        send(&mut lines, &start).await.unwrap();
    }
    for run in ["r-2", "r-unknown"] {
        let kill = ToRunner::Kill {
            run: run.into(),
            reason: "cancelled".into(),
        };
        send(&mut lines, &kill).await.unwrap();
    }
    tokio::io::AsyncWriteExt::write_all(&mut peer.writer, &lines)
        .await
        .unwrap();
    let mut news = [peer.news().await, peer.news().await];
    news.sort_by_key(|n| matches!(n, FromRunner::Started { .. }));
    match &news {
        [
            FromRunner::Finished {
                run,
                exit_code: None,
                reason: Some(reason),
                ..
            },
            FromRunner::Started { run: first, .. },
        ] => assert_eq!((&**run, &**reason, &**first), ("r-2", "cancelled", "r-1")),
        other => panic!("{other:?}"),
    }
    place.touch("go");
    assert_eq!(peer.finished("r-1").await, (Some(0), None));
    // The unknown one was ignored.
    peer.silent().await;
    assert!(!place.file("second-ran").exists());
    runner.stop().await;
}

#[tokio::test]
async fn runs_that_no_longer_fit_together_are_refused() {
    let place = Place::new().await;
    let listener = place.listen();
    let _runner = place.runner(config(), system());
    let (mut peer, ..) = joined(&listener).await;
    let mut first = place.submit("first", WAIT_FOR_GO);
    first.task.weight = 5;
    let mut second = place.submit("second", "touch ran");
    second.task.weight = 4;
    peer.give("r-1", &first).await;
    peer.give("r-2", &second).await;
    peer.started("r-1").await;
    match peer.news().await {
        FromRunner::Refused { run, .. } => assert_eq!(run, "r-2"),
        other => panic!("not refused: {other:?}"),
    }
    assert!(!place.file("ran").exists());
    place.touch("go");
    assert_eq!(peer.finished("r-1").await, (Some(0), None));
}

/// The usual settings, but the editor has the lock `studio`.
fn editor_with_lock() -> RunnerConfig {
    let mut cfg = config();
    cfg.external[0].locks.insert("studio".into());
    cfg
}

#[tokio::test]
async fn the_lock_of_a_program_counts_right_before_a_start_also_with_force() {
    let place = Place::new().await;
    let listener = place.listen();
    let procs = Procs::default();
    let _runner = place.runner(editor_with_lock(), procs.clone());
    let (mut peer, _, first) = joined(&listener).await;
    assert!(first.external.is_empty());
    procs.open_editor();
    for force in [false, true] {
        let mut submit = place.submit("app", "touch ran");
        submit.task.locks = vec!["studio".into()];
        submit.force = force;
        peer.give("r-1", &submit).await;
        match peer.news().await {
            FromRunner::Refused { run, report } => {
                assert_eq!(run, "r-1");
                assert!(report.external[0].locks.contains("studio"), "{report:?}");
            }
            other => panic!("not refused: {other:?}"),
        }
    }
    assert!(!place.file("ran").exists());
    // Another lock is free.
    let mut other = place.submit("other", "true");
    other.task.locks = vec!["port".into()];
    peer.give("r-2", &other).await;
    peer.started("r-2").await;
}

#[tokio::test]
async fn a_program_inside_of_a_run_keeps_others_out_right_before_a_start() {
    let place = Place::new().await;
    let listener = place.listen();
    let procs = Procs::default();
    let _runner = place.runner(editor_with_lock(), procs.clone());
    let (mut peer, ..) = joined(&listener).await;
    let command = format!("echo $$ >new && mv new pid; {WAIT_FOR_GO}");
    peer.give("r-1", &place.submit("first", &command)).await;
    peer.started("r-1").await;
    let read = || std::fs::read_to_string(place.file("pid")).ok();
    let pid: i32 = eventually(read).await.trim().parse().unwrap();
    procs.open_editor();
    {
        let mut now = procs.now.lock().unwrap();
        (now[0].pid, now[0].pgid) = (pid, pid);
        now[0].start = start_time(pid).unwrap();
    }
    let mut second = place.submit("second", "touch ran");
    second.task.locks = vec!["studio".into()];
    peer.give("r-2", &second).await;
    match peer.news().await {
        FromRunner::Refused { run, report } => {
            assert_eq!((&*run, report.external.len()), ("r-2", 0));
            assert!(report.run_locks["r-1"].contains("studio"), "{report:?}");
        }
        other => panic!("not refused: {other:?}"),
    }
    assert!(!place.file("ran").exists());
    place.touch("go");
}

#[tokio::test]
async fn the_end_of_a_run_is_repeated_in_the_next_hello() {
    let place = Place::new().await;
    let listener = place.listen();
    let _runner = place.runner(config(), system());
    let (mut peer, first, _) = joined(&listener).await;
    assert_eq!((first.active.len(), first.finished.len()), (0, 0));
    assert_eq!(first.protocol, RUNNER_PROTOCOL);
    peer.give("r-1", &place.submit("one", "exit 7")).await;
    peer.started("r-1").await;
    assert_eq!(peer.finished("r-1").await, (Some(7), None));
    peer.give("r-2", &place.submit("two", WAIT_FOR_GO)).await;
    peer.started("r-2").await;
    drop(peer);

    let (peer, again, _) = joined(&listener).await;
    assert_eq!(again.finished.len(), 1);
    let ended = &again.finished[0];
    assert_eq!((&*ended.run, ended.exit_code), ("r-1", Some(7)));
    assert_eq!(again.active, ["r-2"]);
    place.touch("go");
    drop(peer);
    let (_peer, last, _) = joined(&listener).await;
    assert!(last.finished.iter().any(|f| f.run == "r-1"));
}

/// A runner whose look at the processes takes until the guard is dropped.
async fn gated(
    place: &Place,
    listener: &UnixListener,
) -> (Service, Peer, Arc<tokio::sync::Mutex<()>>) {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let procs = Gated {
        gate: gate.clone(),
        procs: system(),
    };
    let runner = place.runner(config(), procs);
    let (peer, ..) = joined(listener).await;
    (runner, peer, gate)
}

#[tokio::test]
async fn a_run_killed_while_it_is_checked_never_starts() {
    let place = Place::new().await;
    let listener = place.listen();
    let (_runner, mut peer, gate) = gated(&place, &listener).await;
    let looking = gate.lock().await;
    peer.give("r-1", &place.submit("one", "touch ran")).await;
    peer.send(&ToRunner::Kill {
        run: "r-1".into(),
        reason: "cancelled".into(),
    })
    .await;
    peer.silent().await;
    drop(looking);
    assert_eq!(peer.finished("r-1").await, (None, Some("cancelled".into())));
    peer.silent().await;
    assert!(!place.file("ran").exists());
}

#[tokio::test]
async fn runs_received_before_the_connection_broke_are_settled_before_the_next_hello() {
    let place = Place::new().await;
    let listener = place.listen();
    let (_runner, mut peer, gate) = gated(&place, &listener).await;
    let looking = gate.lock().await;
    peer.give("r-1", &place.submit("one", WAIT_FOR_GO)).await;
    let mut large = place.submit("two", "touch ran");
    large.task.weight = 8;
    peer.give("r-2", &large).await;
    tokio::time::sleep(MOMENT).await;
    drop(peer);
    let early = tokio::time::timeout(Duration::from_secs(2), listener.accept()).await;
    assert!(early.is_err());
    drop(looking);

    let (mut peer, hello, _) = joined(&listener).await;
    assert_eq!(hello.active, ["r-1"]);
    // It could not be given back.
    assert_eq!(hello.finished.len(), 1);
    let ended = &hello.finished[0];
    assert_eq!((&*ended.run, ended.exit_code), ("r-2", None));
    let reason = ended.reason.as_deref().unwrap();
    assert!(reason.starts_with("not started: "), "{reason}");
    place.touch("go");
    assert_eq!(peer.finished("r-1").await, (Some(0), None));
    assert!(!place.file("ran").exists());
}

#[tokio::test]
async fn every_request_for_a_log_is_answered() {
    let place = Place::new().await;
    let listener = place.listen();
    let _runner = place.runner(config(), system());
    let (mut peer, ..) = joined(&listener).await;
    let command = "head -c 3000000 /dev/zero";
    peer.give("r-1", &place.submit("app", command)).await;
    peer.started("r-1").await;
    assert_eq!(peer.finished("r-1").await, (Some(0), None));
    let mut read = async |run: &str, offset| {
        let request = ToRunner::ReadLog {
            req: 5,
            run: run.into(),
            offset,
            max: u32::MAX,
        };
        peer.send(&request).await;
        match peer.news().await {
            FromRunner::LogChunk {
                req: 5,
                records,
                next,
                eof,
                error,
            } => (records, next, eof, error),
            other => panic!("not a chunk: {other:?}"),
        }
    };
    let (mut offset, mut bytes) = (0, 0);
    loop {
        let (records, next, eof, error) = read("r-1", offset).await;
        assert_eq!(error, None);
        assert!(next - offset <= 2 * 1024 * 1024);
        let data = records.iter().map(|r| STANDARD.decode(&r.data_b64));
        bytes += data.map(|d| d.unwrap().len()).sum::<usize>();
        offset = next;
        if eof {
            break;
        }
    }
    assert_eq!(bytes, 3_000_000);
    std::fs::write(place.state().join("secret.log"), "{}\n").unwrap();
    for (run, offset) in [("r-1", 1), ("r-none", 0), ("../secret", 0), ("", 0)] {
        let (records, next, _, error) = read(run, offset).await;
        assert_eq!((records.len(), next), (0, offset), "{run}");
        assert!(error.is_some(), "{run}");
    }
}

#[tokio::test]
async fn a_name_still_taken_is_tried_again_and_another_protocol_is_not() {
    let place = Place::new().await;
    let listener = place.listen();
    let _runner = place.runner(config(), Procs::default());
    let refuse = |code: &str| Response::Error {
        code: code.into(),
        message: "for the test".into(),
    };
    let (mut peer, _) = hello(&listener).await;
    peer.send(&refuse("runner_name")).await;
    let begin = Instant::now();
    let (mut peer, _) = hello(&listener).await;
    assert!(begin.elapsed() < Duration::from_secs(3));
    peer.send(&refuse("runner_protocol")).await;
    let again = tokio::time::timeout(Duration::from_secs(3), listener.accept()).await;
    assert!(again.is_err());
}

#[tokio::test]
async fn the_state_is_sent_every_ten_seconds_even_if_nothing_changes() {
    let place = Place::new().await;
    let listener = place.listen();
    let _runner = place.runner(config(), Procs::default());
    let (mut peer, ..) = joined(&listener).await;
    let begin = Instant::now();
    assert!(matches!(peer.recv().await, FromRunner::State(_)));
    let after = begin.elapsed().as_secs_f64();
    assert!((9.0..11.0).contains(&after), "{after}");
}

#[tokio::test]
async fn a_runtime_with_a_single_thread_is_enough() {
    let place = Place::new().await;
    let listener = place.listen();
    let (stop, stopping) = oneshot::channel();
    let dir = place.state();
    // On the thread of this test, which is the only one.
    let runner = tokio::spawn(async move {
        let (procs, health) = (Box::new(system()), Box::new(CalmHealth));
        serve_until(config(), &dir, procs, health, stopped(stopping)).await
    });
    let (mut peer, ..) = joined(&listener).await;
    let quick = place.submit("quick", "exit 7");
    peer.give("r-1", &quick).await;
    peer.started("r-1").await;
    assert_eq!(peer.finished("r-1").await, (Some(7), None));
    let slow = place.submit("slow", "sleep 60 & echo $! > pid; wait");
    peer.give("r-2", &slow).await;
    peer.started("r-2").await;
    let child = place.process("pid").await;
    stop.send(()).unwrap();
    let reason = Some("the runner was stopped".into());
    assert_eq!(peer.finished("r-2").await, (None, reason));
    let ended = tokio::time::timeout(PATIENCE, runner).await;
    ended.unwrap().unwrap().unwrap();
    gone(child).await;
}

#[tokio::test]
async fn a_flood_of_output_does_not_keep_a_single_thread_from_the_coordinator() {
    let place = Place::new().await;
    let listener = place.listen();
    let (stop, stopping) = oneshot::channel::<()>();
    let dir = place.state();
    let procs = Box::new(system());
    // A thread of its own, so that only the runner has to share one.
    let runner = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let serve = serve_until(config(), &dir, procs, Box::new(CalmHealth), async {
            let _ = stopping.await;
        });
        runtime.block_on(serve)
    });
    let (mut peer, ..) = joined(&listener).await;
    peer.give("r-1", &place.submit("app", "echo $$ > pid; exec yes"))
        .await;
    peer.started("r-1").await;
    let command = place.process("pid").await;
    let begin = Instant::now();
    for req in 1..=5 {
        let read = ToRunner::ReadLog {
            req,
            run: "r-1".into(),
            offset: 0,
            max: 256 * 1024,
        };
        peer.send(&read).await;
        assert!(matches!(peer.news().await, FromRunner::LogChunk { req: r, .. } if r == req));
    }
    let kill = ToRunner::Kill {
        run: "r-1".into(),
        reason: "cancelled".into(),
    };
    peer.send(&kill).await;
    assert_eq!(peer.finished("r-1").await.1, Some("cancelled".into()));
    assert!(begin.elapsed() < Duration::from_secs(5));
    gone(command).await;
    drop(stop);
    runner.join().unwrap().unwrap();
}

#[tokio::test]
async fn an_end_that_was_never_sent_is_sent_before_the_runner_ends() {
    let place = Place::new().await;
    let listener = place.listen();
    let runner = place.runner(config(), system());
    let (mut peer, ..) = joined(&listener).await;
    let submit = place.submit("app", &format!("{WAIT_FOR_GO}; exit 7"));
    peer.give("r-1", &submit).await;
    peer.started("r-1").await;
    drop(peer);
    // From now on it would try again only in a minute.
    let (mut peer, _) = hello(&listener).await;
    let refusal = Response::Error {
        code: "runner_protocol".into(),
        message: "for the test".into(),
    };
    peer.send(&refusal).await;
    place.touch("go");
    let file = place.state().join("runs.json");
    let ended = || std::fs::read_to_string(&file).unwrap() == "[]";
    eventually(|| ended().then_some(())).await;
    tokio::time::sleep(MOMENT).await;
    let last = async {
        let (_peer, hello, _) = joined(&listener).await;
        hello
    };
    let (_, last) = tokio::join!(runner.stop(), last);
    assert_eq!(last.active, Vec::<RunId>::new());
    let ended = &last.finished[0];
    assert_eq!((&*ended.run, ended.exit_code), ("r-1", Some(7)));
}

#[tokio::test]
async fn a_coordinator_that_hangs_does_not_delay_the_end() {
    let place = Place::new().await;
    let listener = place.listen();
    let runner = place.runner(config(), Procs::default());
    let (peer, _) = hello(&listener).await;
    let begin = Instant::now();
    runner.stop().await;
    assert!(begin.elapsed() < Duration::from_secs(2));
    drop(peer);
}

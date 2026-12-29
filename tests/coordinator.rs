//! The coordinator over its socket. The tests play the runners and the clients.

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use diwork::config::{Kind, TaskSpec};
use diwork::coordinator::server::serve_until;
use diwork::coordinator::state::{Effect, Input, Nested, Now, State, Timing, UsedDir};
use diwork::proto::*;
use diwork::runner::runlog::{LogWriter, read_from};
use diwork::wire::{Lines, send};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Ends a test that hangs. Far above what any of them needs.
const PATIENCE: Duration = Duration::from_secs(30);
/// Long enough to notice something that must not happen.
const MOMENT: Duration = Duration::from_millis(300);
const SECRET: &str = "s3cr3t-value";

// --- helpers -------------------------------------------------------------

fn fast() -> Timing {
    Timing {
        tick: Duration::from_millis(50),
        ..Timing::default()
    }
}

struct Coordinator {
    stop: oneshot::Sender<()>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Coordinator {
    async fn start(dir: &Path) -> Coordinator {
        Self::start_with(dir, fast()).await
    }

    async fn start_with(dir: &Path, timing: Timing) -> Coordinator {
        let (stop, stopped) = oneshot::channel::<()>();
        let state_dir = dir.to_path_buf();
        let task = tokio::spawn(async move {
            serve_until(&state_dir, timing, Vec::new(), async {
                let _ = stopped.await;
            })
            .await
        });
        let started = tokio::time::Instant::now();
        while UnixStream::connect(socket(dir)).await.is_err() {
            assert!(!task.is_finished(), "{:?}", task.await);
            assert!(started.elapsed() < PATIENCE, "coordinator did not start");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Coordinator { stop, task }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap().unwrap();
    }
}

fn state_dir() -> tempfile::TempDir {
    tempfile::tempdir_in("/tmp").unwrap()
}

fn socket(dir: &Path) -> PathBuf {
    dir.join("diwork.sock")
}

struct Peer {
    lines: Lines<BufReader<OwnedReadHalf>>,
    writer: OwnedWriteHalf,
}

impl Peer {
    async fn connect(dir: &Path) -> Peer {
        let (r, writer) = UnixStream::connect(socket(dir)).await.unwrap().into_split();
        Peer {
            lines: Lines::new(BufReader::new(r)),
            writer,
        }
    }

    async fn send(&mut self, message: &impl Serialize) {
        send(&mut self.writer, message).await.unwrap();
    }

    async fn next<T: DeserializeOwned>(&mut self) -> Option<T> {
        tokio::time::timeout(PATIENCE, self.lines.next())
            .await
            .expect("no message in time")
            .unwrap()
    }

    async fn recv<T: DeserializeOwned>(&mut self) -> T {
        self.next().await.expect("connection closed")
    }

    async fn request(&mut self, request: Request) -> Response {
        self.send(&ClientRequest::from(request)).await;
        self.recv().await
    }

    /// Nothing arrives for a moment.
    async fn silent(&mut self) {
        let got = tokio::time::timeout(MOMENT, self.lines.next::<Value>()).await;
        assert!(got.is_err(), "{got:?}");
    }

    async fn event(&mut self) -> Event {
        match self.recv().await {
            Response::Event(event) => event,
            other => panic!("not an event: {other:?}"),
        }
    }

    /// Reads until the state of the run on this attached connection is `state`.
    async fn run_in(&mut self, state: RunState) -> RunInfo {
        loop {
            if let Response::Run(info) = self.recv().await
                && info.state == state
            {
                return info;
            }
        }
    }
}

async fn ask(dir: &Path, request: Request) -> Response {
    Peer::connect(dir).await.request(request).await
}

async fn status(dir: &Path) -> Snapshot {
    match ask(dir, Request::Status).await {
        Response::Snapshot(snapshot) => snapshot,
        other => panic!("not a snapshot: {other:?}"),
    }
}

async fn info(dir: &Path, run: &str) -> RunInfo {
    let runs = status(dir).await.runs;
    let found = runs.into_iter().find(|r| r.run == run);
    found.unwrap_or_else(|| panic!("{run} is not in the snapshot"))
}

/// Checks the snapshot until it is as expected.
async fn until(dir: &Path, expected: impl Fn(&Snapshot) -> bool) -> Snapshot {
    let started = tokio::time::Instant::now();
    loop {
        let now = status(dir).await;
        if expected(&now) {
            return now;
        }
        assert!(started.elapsed() < PATIENCE, "still at {}", now.seq);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn until_state(dir: &Path, run: &str, state: RunState) -> RunInfo {
    let started = tokio::time::Instant::now();
    loop {
        let now = info(dir, run).await;
        if now.state == state {
            return now;
        }
        assert!(started.elapsed() < PATIENCE, "{now:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn submit(name: &str, weight: u32) -> Submit {
    Submit {
        origin: "box".into(),
        dir: format!("/work/{name}").into(),
        project: name.into(),
        command: "make".into(),
        agent: None,
        agent_session: None,
        task: TaskSpec {
            id: name.into(),
            kind: Kind::Other,
            weight,
            weight_on: BTreeMap::new(),
            needs: BTreeSet::new(),
            prefer: Vec::new(),
            on: None,
            locks: Vec::new(),
            priority: 0,
            timeout: Duration::from_secs(60),
            keep_children: false,
            described: true,
        },
        env: BTreeMap::new(),
        detach: true,
        force: false,
        max_wait_s: None,
        copy: None,
    }
}

fn owned(submit: Submit) -> Submit {
    Submit {
        detach: false,
        ..submit
    }
}

/// Submits on a connection of its own, which is returned with the run.
async fn submitted(dir: &Path, submit: Submit) -> (Peer, RunId) {
    let mut peer = Peer::connect(dir).await;
    match peer.request(Request::Submit(Box::new(submit))).await {
        Response::Accepted { run } => (peer, run),
        other => panic!("not accepted: {other:?}"),
    }
}

fn config(name: &str, slots: u32) -> RunnerPublic {
    RunnerPublic {
        name: name.into(),
        coordinator: "unix".into(),
        slots,
        priority: 0,
        capabilities: BTreeSet::new(),
        nice: 0,
        start_on_memory_warning: false,
        max_load_per_core: Some(1.5),
        external: Vec::new(),
        ssh: None,
        work: None,
    }
}

fn hello(name: &str, slots: u32) -> RunnerHello {
    RunnerHello {
        protocol: RUNNER_PROTOCOL,
        version: "0.1.0".into(),
        config: config(name, slots),
        active: Vec::new(),
        finished: Vec::new(),
    }
}

fn calm() -> RunnerReport {
    RunnerReport {
        external: Vec::new(),
        observed: BTreeMap::new(),
        run_locks: BTreeMap::new(),
        pressure: Pressure::Normal,
        load_high: false,
    }
}

fn editor_open() -> RunnerReport {
    RunnerReport {
        external: vec![ExternalInfo {
            name: "editor".into(),
            slots: 3,
            block_from: Some(4),
            locks: BTreeSet::new(),
        }],
        ..calm()
    }
}

/// Programs of these names, each with its locks and no slots.
fn holding(programs: &[(&str, &[&str])]) -> RunnerReport {
    let external = |(name, locks): &(&str, &[&str])| ExternalInfo {
        name: name.to_string(),
        slots: 0,
        block_from: None,
        locks: locks.iter().map(|l| l.to_string()).collect(),
    };
    RunnerReport {
        external: programs.iter().map(external).collect(),
        ..calm()
    }
}

/// With the lock `port`.
fn with_port(name: &str) -> Submit {
    let mut submit = submit(name, 1);
    submit.task.locks = vec!["port".into()];
    submit
}

/// Joins as a runner without other programs.
async fn runner(dir: &Path, hello: RunnerHello) -> Peer {
    let mut peer = Peer::connect(dir).await;
    let answer = peer.request(Request::RunnerHello(hello)).await;
    assert_eq!(answer, Response::Ok);
    peer.send(&FromRunner::State(calm())).await;
    peer
}

async fn box_with_8(dir: &Path) -> Peer {
    runner(dir, hello("box", 8)).await
}

impl Peer {
    /// The next message that is not about the output of a followed run.
    async fn order(&mut self) -> ToRunner {
        loop {
            match self.recv().await {
                ToRunner::ReadLog { .. } => {}
                other => return other,
            }
        }
    }

    async fn start(&mut self) -> (RunId, Submit, u32) {
        match self.order().await {
            ToRunner::Start {
                run,
                submit,
                weight,
            } => (run, *submit, weight),
            other => panic!("not a start: {other:?}"),
        }
    }

    async fn started(&mut self, run: &str) {
        self.send(&FromRunner::Started {
            run: run.into(),
            at: "2026-01-01T00:00:00Z".into(),
        })
        .await;
    }

    async fn finished(&mut self, run: &str, exit_code: Option<i32>, reason: Option<&str>) {
        self.send(&FromRunner::Finished {
            run: run.into(),
            exit_code,
            reason: reason.map(Into::into),
            duration_s: 1.5,
            incomplete: false,
        })
        .await;
    }
}

async fn subscribe(dir: &Path) -> (Peer, Snapshot) {
    let mut peer = Peer::connect(dir).await;
    let request = Request::Subscribe {
        since: None,
        project: None,
        runner: None,
        run: None,
    };
    match peer.request(request).await {
        Response::Snapshot(snapshot) => (peer, snapshot),
        other => panic!("not a snapshot: {other:?}"),
    }
}

fn kind(event: &Event) -> String {
    let value = serde_json::to_value(event).unwrap();
    value["type"].as_str().unwrap().to_string()
}

fn run_event(event: &Event) -> Option<&RunEvent> {
    match &event.body {
        EventBody::RunQueued(e)
        | EventBody::RunAssigned(e)
        | EventBody::RunStarted(e)
        | EventBody::RunFinished(e)
        | EventBody::RunCancelled(e)
        | EventBody::RunLost(e) => Some(e),
        _ => None,
    }
}

/// The state alone, with a clock the test moves.
struct Sim {
    state: State,
    now: Now,
    count: u32,
}

impl Sim {
    fn new() -> Sim {
        let now = Now {
            wall: SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000),
            steady: Instant::now(),
        };
        Sim {
            state: State::new(Timing::default(), now),
            now,
            count: 0,
        }
    }

    fn with_box() -> Sim {
        let mut sim = Sim::new();
        sim.apply(Input::RunnerUp(hello("box", 8)));
        sim.report(calm());
        sim
    }

    fn apply(&mut self, input: Input) -> Vec<Effect> {
        self.state.apply(input, self.now)
    }

    /// The coordinator ends and another one goes on with what was stored.
    fn restart(&mut self) {
        let runs = (1..=self.count).map(|i| {
            let run = format!("r-{i}");
            let (record, env) = self.state.record(&run).unwrap();
            (record.clone(), env.cloned())
        });
        let runs = runs.collect();
        let runners = vec![self.state.runner_record("box").unwrap().clone()];
        let (seq, next) = (self.state.seq(), u64::from(self.count) + 1);
        self.state = State::restore(Timing::default(), self.now, seq, next, runs, runners);
    }

    fn after(&mut self, seconds: u64) -> Vec<Effect> {
        self.now += Duration::from_secs(seconds);
        self.apply(Input::Tick)
    }

    /// The Mac slept for so long, or somebody set the clock.
    fn clock_moves(&mut self, seconds: i64) -> Vec<Effect> {
        let by = Duration::from_secs(seconds.unsigned_abs());
        match seconds > 0 {
            true => self.now.wall += by,
            false => self.now.wall -= by,
        }
        self.apply(Input::Tick)
    }

    fn report(&mut self, report: RunnerReport) -> Vec<Effect> {
        self.apply(Input::Report {
            runner: "box".into(),
            report,
        })
    }

    fn submit(&mut self, submit: Submit) -> RunId {
        self.count += 1;
        let run = format!("r-{}", self.count);
        self.apply(Input::Submitted {
            run: run.clone(),
            submit: Box::new(submit),
        });
        run
    }

    fn started(&mut self, run: &str) -> Vec<Effect> {
        self.apply(Input::Started {
            runner: "box".into(),
            run: run.into(),
            at: "2026-01-01T00:00:00Z".into(),
        })
    }

    fn refuse(&mut self, run: &str, report: RunnerReport) -> Vec<Effect> {
        self.apply(Input::Refused {
            runner: "box".into(),
            run: run.into(),
            report,
        })
    }

    fn finish(&mut self, run: &str) -> Vec<Effect> {
        self.apply(Input::Finished {
            runner: "box".into(),
            ended: ended(run, Some(0)),
        })
    }

    fn info(&self, run: &str) -> RunInfo {
        let runs = self.state.snapshot().runs;
        runs.into_iter().find(|r| r.run == run).unwrap()
    }

    fn state_of(&self, run: &str) -> RunState {
        self.info(run).state
    }
}

fn ended(run: &str, exit_code: Option<i32>) -> FinishedRun {
    FinishedRun {
        run: run.into(),
        exit_code,
        reason: None,
        duration_s: 1.5,
        incomplete: false,
    }
}

fn events(effects: &[Effect]) -> Vec<String> {
    let event = |e: &Effect| match e {
        Effect::Emit(event) => Some(kind(event)),
        _ => None,
    };
    effects.iter().filter_map(event).collect()
}

fn to_runner(effects: &[Effect]) -> Vec<&ToRunner> {
    let mut messages = Vec::new();
    for effect in effects {
        if let Effect::ToRunner(_, message) = effect {
            messages.push(message);
        }
    }
    messages
}

fn kills(effects: &[Effect], run: &str) -> bool {
    to_runner(effects)
        .iter()
        .any(|m| matches!(m, ToRunner::Kill { run: r, .. } if r == run))
}

// --- the life of a run ---------------------------------------------------

#[tokio::test]
async fn submit_assign_start_finish_emits_events_in_order() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut events, snapshot) = subscribe(dir.path()).await;
    let (_client, run) = submitted(dir.path(), submit("app", 2)).await;
    assert!(run.len() == 10 && run.starts_with("r-"), "{run}");

    let (given, sent, weight) = runner.start().await;
    assert_eq!((given, weight), (run.clone(), 2));
    assert_eq!(sent.command, "make");
    runner.started(&run).await;
    runner.finished(&run, Some(3), None).await;

    let mut seq = snapshot.seq;
    for expected in ["run.queued", "run.assigned", "run.started", "run.finished"] {
        let event = events.event().await;
        assert_eq!(kind(&event), expected);
        seq += 1;
        assert_eq!(event.seq, seq);
        assert_eq!(run_event(&event).unwrap().run, run);
        if expected == "run.finished" {
            let e = run_event(&event).unwrap();
            assert_eq!((e.exit_code, e.duration_s), (Some(3), Some(1.5)));
        }
    }
    let ended = info(dir.path(), &run).await;
    assert_eq!(ended.state, RunState::Finished);
    assert_eq!(ended.exit_code, Some(3));
    assert!(ended.submitted_at.ends_with('Z'), "{ended:?}");
    assert_eq!(ended.started_at.as_deref(), Some("2026-01-01T00:00:00Z"));
    coordinator.stop().await;
}

#[tokio::test]
async fn fifty_parallel_submits_never_exceed_the_slots() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut events, _) = subscribe(dir.path()).await;
    // Runs what it is given and ends the oldest whenever nothing new comes.
    tokio::spawn(async move {
        let mut running = std::collections::VecDeque::new();
        loop {
            let wait = Duration::from_millis(2);
            match tokio::time::timeout(wait, runner.lines.next::<ToRunner>()).await {
                Ok(Ok(Some(ToRunner::Start { run, .. }))) => {
                    runner.started(&run).await;
                    running.push_back(run);
                }
                Ok(Ok(Some(_))) => {}
                Ok(_) => return,
                Err(_) => {
                    if let Some(run) = running.pop_front() {
                        runner.finished(&run, Some(0), None).await;
                    }
                }
            }
        }
    });
    let clients: Vec<_> = (0..50)
        .map(|i| {
            let dir = dir.path().to_path_buf();
            let weight = [1, 2, 4, 3, 8][i % 5];
            tokio::spawn(async move { submitted(&dir, submit(&format!("p{i}"), weight)).await.1 })
        })
        .collect();

    let mut used = BTreeMap::new();
    let (mut ended, mut most) = (0, 0);
    while ended < 50 {
        let event = events.event().await;
        let Some(e) = run_event(&event) else { continue };
        match kind(&event).as_str() {
            "run.assigned" => {
                assert_eq!(used.insert(e.run.clone(), e.weight), None);
            }
            "run.finished" => {
                assert!(used.remove(&e.run).is_some());
                ended += 1;
            }
            _ => {}
        }
        let sum: u32 = used.values().sum();
        assert!(sum <= 8, "{used:?}");
        most = most.max(sum);
    }
    assert_eq!(most, 8);
    let mut ids = BTreeSet::new();
    for client in clients {
        ids.insert(client.await.unwrap());
    }
    assert_eq!(ids.len(), 50);
}

#[test]
fn observed_weight_raises_used() {
    let mut sim = Sim::with_box();
    let run = sim.submit(submit("app", 1));
    sim.started(&run);
    assert_eq!(sim.state.snapshot().runners[0].used, 1);
    let seen = |slots| RunnerReport {
        observed: [(run.clone(), slots)].into(),
        ..calm()
    };
    sim.report(seen(4));
    assert_eq!(sim.state.snapshot().runners[0].used, 4);
    let build = sim.submit(submit("build", 5));
    assert_eq!(sim.state_of(&build), RunState::Queued);
    // What it was given still counts when it takes less.
    sim.report(seen(0));
    assert_eq!(sim.state.snapshot().runners[0].used, 6);
    assert_eq!(sim.state_of(&build), RunState::Assigned);
}

#[test]
fn a_program_holds_its_locks_and_rules_of_one_name_hold_theirs_together() {
    let mut sim = Sim::with_box();
    let rules = [("server", &["disk"][..]), ("server", &["disk", "port"])];
    assert_eq!(events(&sim.report(holding(&rules))), ["external.started"]);
    let external = sim.state.snapshot().runners[0].external.clone();
    assert_eq!(external, holding(&[("server", &["disk", "port"])]).external);
    let waiting = sim.submit(with_port("a"));
    let forced = sim.submit(Submit {
        force: true,
        ..with_port("b")
    });
    for run in [&waiting, &forced] {
        let why = sim.info(run).waiting_for;
        assert_eq!(why.as_deref(), Some("box: lock port held by server"));
    }
    // One of the rules no longer applies: only the locks are different.
    let effects = sim.report(holding(&rules[..1]));
    let expected = ["external.started", "run.assigned"];
    assert_eq!(events(&effects), expected);
    assert_eq!(sim.state_of(&waiting), RunState::Assigned);
}

#[test]
fn a_run_holds_the_locks_seen_in_it_but_nobody_may_rely_on_them() {
    let mut sim = Sim::with_box();
    let outer = sim.submit(submit("outer", 1));
    sim.started(&outer);
    let seen = RunnerReport {
        run_locks: [(outer.clone(), ["port".into()].into())].into(),
        ..calm()
    };
    sim.report(seen.clone());
    // A nested command asks for the locks that are told here.
    assert!(sim.info(&outer).locks.is_empty());
    let waiting = sim.submit(with_port("a"));
    let why = sim.info(&waiting).waiting_for;
    assert_eq!(why, Some(format!("box: lock port held by {outer}")));
    sim.report(calm());
    assert_eq!(sim.state_of(&waiting), RunState::Assigned);
    // A refusal tells of them as well.
    sim.refuse(&waiting, seen);
    assert_eq!(sim.state_of(&waiting), RunState::Queued);
    sim.finish(&outer);
    sim.after(60);
    assert_eq!(sim.state_of(&waiting), RunState::Assigned);
}

fn prioritise(run: &str, priority: i32) -> Input {
    Input::Prioritise {
        run: run.into(),
        priority,
    }
}

#[test]
fn a_changed_priority_counts_at_once_and_is_stored() {
    let mut sim = Sim::with_box();
    let active = sim.submit(submit("active", 6));
    let older = sim.submit(submit("older", 6));
    let run = sim.submit(submit("run", 6));
    let effects = sim.apply(prioritise(&run, 10));
    // Although its reason has just been announced.
    assert_eq!(events(&effects), ["run.queued"]);
    assert!(effects.contains(&Effect::Persist(run.clone())));
    let Some(Effect::Emit(event)) = effects.iter().find(|e| matches!(e, Effect::Emit(_))) else {
        panic!()
    };
    let (event, info) = (run_event(event).unwrap(), sim.info(&run));
    assert_eq!((event.priority, info.priority), (10, 10));
    assert_eq!(event.waiting_for, info.waiting_for);
    assert!(event.runner.is_none() && event.waiting_for.is_some());
    // The free slots are held for it from now on.
    let small = sim.submit(submit("small", 1));
    let why = sim.info(&small).waiting_for;
    assert_eq!(why, Some(format!("box: free slots are held for {run}")));
    assert!(sim.apply(prioritise(&run, 10)).is_empty());

    sim.restart();
    sim.apply(Input::RunnerUp(RunnerHello {
        active: vec![active.clone()],
        ..hello("box", 8)
    }));
    sim.report(calm());
    assert_eq!(sim.info(&run).priority, 10);
    // The snapshot keeps the order of submission.
    let runs = sim.state.snapshot().runs;
    let ids: Vec<_> = runs.iter().map(|r| &r.run).collect();
    assert_eq!(ids, [&active, &older, &run, &small]);
    sim.finish(&active);
    assert_eq!(sim.state_of(&run), RunState::Assigned);
    assert_eq!(sim.state_of(&older), RunState::Queued);
    // Too late: nothing changes any more.
    assert!(sim.apply(prioritise(&run, 5)).is_empty());
    assert_eq!(sim.info(&run).priority, 10);
}

#[test]
fn a_changed_priority_can_start_a_run_at_once() {
    let mut sim = Sim::with_box();
    sim.submit(submit("active", 4));
    let mut big = submit("big", 6);
    big.task.priority = 1;
    sim.submit(big);
    let small = sim.submit(submit("small", 1));
    assert_eq!(sim.state_of(&small), RunState::Queued);
    let effects = sim.apply(prioritise(&small, 1));
    assert_eq!(events(&effects), ["run.queued", "run.assigned"]);
}

#[test]
fn why_takes_the_priority_into_account() {
    let mut sim = Sim::with_box();
    sim.submit(submit("active", 4));
    let big = sim.submit(submit("big", 6));
    sim.after(300);
    let why = |priority| {
        let mut asked = submit("asked", 1);
        asked.task.priority = priority;
        sim.state.why(&asked, sim.now)
    };
    let held = format!("box: free slots are held for {big}");
    assert_eq!(why(0), (None, held));
    let starts = "box: can start now with 1 slots".to_string();
    assert_eq!(why(1), (Some("box".into()), starts));
}

#[tokio::test]
async fn only_the_priority_of_a_waiting_run_can_be_changed() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (_a, ended) = submitted(dir.path(), submit("ended", 8)).await;
    runner.start().await;
    runner.finished(&ended, Some(0), None).await;
    let (_b, active) = submitted(dir.path(), submit("active", 8)).await;
    until_state(dir.path(), &active, RunState::Assigned).await;
    let (_c, waiting) = submitted(dir.path(), submit("waiting", 8)).await;
    let set = |run: &str| {
        let run = run.to_string();
        ask(dir.path(), Request::Priority { run, priority: -4 })
    };
    assert_eq!(set(&waiting).await, Response::Ok);
    assert_eq!(info(dir.path(), &waiting).await.priority, -4);
    for (run, expected) in [
        (&*ended, "run_ended"),
        (&active, "not_waiting"),
        ("r-00000000", "unknown_run"),
    ] {
        match set(run).await {
            Response::Error { code, .. } => assert_eq!(code, expected),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(info(dir.path(), &active).await.priority, 0);
}

#[tokio::test]
async fn owner_disconnect_cancels_but_detached_run_continues() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (owner, mine) = submitted(dir.path(), owned(submit("mine", 1))).await;
    runner.start().await;
    runner.started(&mine).await;
    let (client, detached) = submitted(dir.path(), submit("detached", 1)).await;
    runner.start().await;
    runner.started(&detached).await;
    until_state(dir.path(), &detached, RunState::Running).await;

    drop(client);
    drop(owner);
    match runner.order().await {
        ToRunner::Kill { run, .. } => assert_eq!(run, mine),
        other => panic!("not a kill: {other:?}"),
    }
    // Its slots stay taken until the runner says it is over.
    assert_eq!(status(dir.path()).await.runners[0].used, 2);
    runner.finished(&mine, None, Some("client is gone")).await;
    let ended = until_state(dir.path(), &mine, RunState::Cancelled).await;
    assert_eq!(ended.reason.as_deref(), Some("client is gone"));
    runner.silent().await;
    assert_eq!(info(dir.path(), &detached).await.state, RunState::Running);
}

#[tokio::test]
async fn closing_the_owner_of_a_queued_run_removes_it() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let (owner, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    drop(owner);
    let ended = until_state(dir.path(), &run, RunState::Cancelled).await;
    assert!(ended.reason.is_some());
    let mut runner = box_with_8(dir.path()).await;
    runner.silent().await;
}

#[test]
fn cancel_of_an_assigned_run_reaches_the_runner() {
    let mut sim = Sim::with_box();
    let run = sim.submit(submit("app", 1));
    let effects = sim.apply(Input::Cancel(run.clone()));
    assert!(kills(&effects, &run));
    assert_eq!(sim.state_of(&run), RunState::Assigned);
    // Refusing it now must not put it back into the queue.
    let effects = sim.refuse(&run, calm());
    assert_eq!(events(&effects), ["run.cancelled"]);
    assert_eq!(sim.info(&run).reason.as_deref(), Some("cancelled"));
}

#[test]
fn max_wait_ends_the_queued_run_with_reason() {
    let mut sim = Sim::with_box();
    let running = sim.submit(submit("first", 8));
    let run = sim.submit(Submit {
        max_wait_s: Some(30),
        ..submit("app", 1)
    });
    sim.after(29);
    assert_eq!(sim.state_of(&run), RunState::Queued);
    assert_eq!(events(&sim.after(1)), ["run.cancelled"]);
    let ended = sim.info(&run);
    assert_eq!(ended.state, RunState::Cancelled);
    assert_eq!(ended.exit_code, None);
    let reason = ended.reason.unwrap();
    assert!(reason.contains("30 s"), "{reason}");
    assert_eq!(sim.state_of(&running), RunState::Assigned);
    // With no patience at all, a run may still start at once.
    sim.finish(&running);
    let run = sim.submit(Submit {
        max_wait_s: Some(0),
        ..submit("app", 1)
    });
    assert_eq!(sim.state_of(&run), RunState::Assigned);
}

const HOUR: i64 = 60 * 60;

#[test]
fn max_wait_counts_neither_sleep_nor_changes_of_the_clock() {
    for moves in [HOUR, -HOUR] {
        let mut sim = Sim::with_box();
        sim.submit(submit("first", 8));
        let run = sim.submit(Submit {
            max_wait_s: Some(30),
            ..submit("app", 1)
        });
        sim.after(10);
        sim.clock_moves(moves);
        sim.after(19);
        assert_eq!(sim.state_of(&run), RunState::Queued, "{moves}");
        sim.after(1);
        assert_eq!(sim.state_of(&run), RunState::Cancelled, "{moves}");
    }
}

#[test]
fn the_wait_before_a_restart_counts_and_owners_have_a_minute_awake() {
    let mut sim = Sim::with_box();
    let running = sim.submit(submit("first", 8));
    let patient = sim.submit(Submit {
        detach: false,
        ..submit("app", 1)
    });
    let run = sim.submit(Submit {
        max_wait_s: Some(100),
        ..submit("other", 1)
    });
    sim.after(50);
    sim.restart();
    sim.clock_moves(HOUR);
    sim.after(49);
    for waits in [&patient, &run] {
        assert_eq!(sim.state_of(waits), RunState::Queued);
    }
    sim.after(1);
    let reason = |sim: &Sim, run| sim.info(run).reason.unwrap();
    assert!(reason(&sim, &run).contains("100 s"));
    sim.after(9);
    assert_eq!(sim.state_of(&patient), RunState::Queued);
    sim.after(1);
    assert_eq!(reason(&sim, &patient), "the client did not come back");
    // It counts as active until its runner says that it ended.
    assert_eq!(sim.state_of(&running), RunState::Assigned);
}

#[test]
fn a_pause_after_a_refusal_does_not_follow_the_clock() {
    let mut sim = Sim::with_box();
    let run = sim.submit(submit("app", 1));
    sim.refuse(&run, calm());
    sim.clock_moves(HOUR);
    assert_eq!(sim.state_of(&run), RunState::Queued);
    sim.clock_moves(-2 * HOUR);
    sim.after(1);
    assert_eq!(sim.state_of(&run), RunState::Assigned);
}

#[test]
fn refused_run_returns_to_its_place_in_the_queue() {
    let mut sim = Sim::with_box();
    let first = sim.submit(submit("first", 4));
    sim.submit(submit("other", 4));
    let second = sim.submit(submit("second", 4));
    assert_eq!(sim.state_of(&first), RunState::Assigned);
    let effects = sim.refuse(&first, editor_open());
    assert_eq!(events(&effects), ["external.started", "run.queued"]);
    // Who watches only this runner sees the run leave it.
    let Some(Effect::Emit(event)) = effects.iter().rfind(|e| matches!(e, Effect::Emit(_))) else {
        panic!()
    };
    assert_eq!(run_event(event).unwrap().runner.as_deref(), Some("box"));
    let waiting = sim.info(&first);
    assert_eq!(waiting.state, RunState::Queued);
    assert_eq!(waiting.runner, None);
    let reason = "box: waiting for editor to close";
    assert_eq!(waiting.waiting_for.as_deref(), Some(reason));

    // Room for one only: the older one gets it, with its environment.
    let effects = sim.report(calm());
    assert_eq!(sim.state_of(&first), RunState::Assigned);
    assert_eq!(sim.state_of(&second), RunState::Queued);
    assert!(matches!(to_runner(&effects)[..], [ToRunner::Start { run, .. }] if *run == first));
}

#[test]
fn a_refusal_without_a_visible_reason_is_not_repeated_at_once() {
    let mut sim = Sim::with_box();
    let run = sim.submit(submit("app", 1));
    let mut starts = 0;
    for _ in 0..120 {
        if sim.state_of(&run) == RunState::Assigned {
            starts += 1;
            let effects = sim.refuse(&run, calm());
            assert!(to_runner(&effects).is_empty());
            // Another report does not shorten the wait.
            assert!(to_runner(&sim.report(calm())).is_empty());
            let why = sim.info(&run).waiting_for.unwrap();
            assert!(why.contains("refused"), "{why}");
            // Nor does it stand in the way of the others.
            let other = sim.submit(submit("other", 8));
            assert_eq!(sim.state_of(&other), RunState::Assigned);
            sim.finish(&other);
        }
        sim.after(1);
    }
    assert!((5..=10).contains(&starts), "{starts}");
}

#[tokio::test]
async fn closing_the_editor_starts_the_waiting_build() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    runner.send(&FromRunner::State(editor_open())).await;
    let (_client, build) = submitted(dir.path(), submit("build", 4)).await;
    // The report and the submission came over two connections.
    let first = runner.lines.next::<ToRunner>();
    if let Ok(got) = tokio::time::timeout(MOMENT, first).await {
        assert!(matches!(got, Ok(Some(ToRunner::Start { .. }))), "{got:?}");
        let run = build.clone();
        let report = editor_open();
        runner.send(&FromRunner::Refused { run, report }).await;
    }
    let waiting = until_state(dir.path(), &build, RunState::Queued).await;
    let reason = "box: waiting for editor to close";
    assert_eq!(waiting.waiting_for.as_deref(), Some(reason));
    runner.send(&FromRunner::State(calm())).await;
    assert_eq!(runner.start().await.0, build);
}

#[test]
fn a_changed_reason_is_announced_but_a_flickering_one_is_not() {
    let mut sim = Sim::with_box();
    sim.submit(submit("a", 6));
    let run = sim.submit(submit("app", 4));
    let first = sim.info(&run).waiting_for;
    assert_eq!(first.as_deref(), Some("box: 2 of 4 slots free"));
    let external = |slots| RunnerReport {
        external: vec![ExternalInfo {
            name: "server".into(),
            slots,
            block_from: None,
            locks: BTreeSet::new(),
        }],
        ..calm()
    };
    let queued = |effects: Vec<Effect>| {
        let events = events(&effects);
        events.iter().filter(|e| *e == "run.queued").count()
    };
    assert_eq!(queued(sim.report(external(1))), 0);
    // A subscriber and a snapshot never disagree.
    assert_eq!(sim.info(&run).waiting_for, first);
    assert_eq!(queued(sim.report(calm())), 0);
    assert_eq!(queued(sim.after(10)), 0);
    assert_eq!(queued(sim.report(external(1))), 1);
    assert_eq!(queued(sim.report(external(2))), 0);
    assert_eq!(queued(sim.after(4)), 0);
    assert_eq!(queued(sim.after(1)), 1);
    let last = sim.info(&run).waiting_for;
    assert_eq!(last.as_deref(), Some("box: 0 of 4 slots free"));
}

#[test]
fn an_impossible_run_is_refused_only_once_the_runners_had_time_to_return() {
    let mut sim = Sim::with_box();
    let impossible = || submit("huge", 9);
    let early = sim.submit(impossible());
    assert_eq!(sim.state_of(&early), RunState::Queued);
    sim.after(59);
    assert_eq!(sim.state_of(&early), RunState::Queued);
    // Why it waited was already said, so there is nothing to add but the end.
    assert_eq!(events(&sim.after(1)), ["run.cancelled"]);
    assert_eq!(sim.state_of(&early), RunState::Cancelled);
    let late = sim.submit(impossible());
    let ended = sim.info(&late);
    assert_eq!(ended.state, RunState::Cancelled);
    assert!(ended.reason.unwrap().contains("has 8 slots, 9 needed"));
}

#[test]
fn nothing_is_assigned_before_the_first_report_of_a_runner() {
    let mut sim = Sim::new();
    let run = sim.submit(submit("build", 4));
    assert!(to_runner(&sim.apply(Input::RunnerUp(hello("box", 8)))).is_empty());
    assert_eq!(sim.state_of(&run), RunState::Queued);
    sim.report(editor_open());
    assert_eq!(sim.state_of(&run), RunState::Queued);
    sim.report(calm());
    assert_eq!(sim.state_of(&run), RunState::Assigned);
}

#[test]
fn an_exit_code_means_finished_and_none_means_cancelled() {
    let mut sim = Sim::with_box();
    for (code, reason, state, shown) in [
        (
            Some(0),
            Some("log is full"),
            RunState::Finished,
            "log is full",
        ),
        (None, Some("time limit"), RunState::Cancelled, "time limit"),
        (
            None,
            None,
            RunState::Cancelled,
            "ended without an exit code",
        ),
    ] {
        let run = sim.submit(submit("app", 1));
        sim.started(&run);
        sim.apply(Input::Finished {
            runner: "box".into(),
            ended: FinishedRun {
                reason: reason.map(Into::into),
                ..ended(&run, code)
            },
        });
        let info = sim.info(&run);
        assert_eq!((info.state, info.exit_code), (state, code));
        assert_eq!(info.reason.as_deref(), Some(shown));
    }
}

#[test]
fn a_run_nobody_asked_for_is_killed() {
    let mut sim = Sim::with_box();
    assert!(kills(&sim.started("r-unknown"), "r-unknown"));
    let run = sim.submit(submit("app", 1));
    sim.started(&run);
    sim.finish(&run);
    sim.apply(Input::RunnerDown("box".into()));
    let effects = sim.apply(Input::RunnerUp(RunnerHello {
        active: vec![run.clone()],
        ..hello("box", 8)
    }));
    assert!(kills(&effects, &run));
    assert_eq!(sim.state_of(&run), RunState::Finished);
}

#[test]
fn ended_runs_leave_the_snapshot_after_a_minute() {
    let mut sim = Sim::with_box();
    let run = sim.submit(submit("app", 1));
    sim.started(&run);
    sim.finish(&run);
    sim.after(59);
    assert_eq!(sim.state.snapshot().runs.len(), 1);
    sim.after(1);
    assert!(sim.state.snapshot().runs.is_empty());
}

#[test]
fn a_blocked_runner_says_so_and_says_when_it_is_over() {
    let mut sim = Sim::with_box();
    let low = RunnerReport {
        pressure: Pressure::Warning,
        ..calm()
    };
    assert_eq!(events(&sim.report(low.clone())), ["runner.blocked"]);
    assert!(events(&sim.report(low)).is_empty());
    let blocked = sim.state.snapshot().runners[0].blocked.clone();
    assert_eq!(blocked.as_deref(), Some("memory is low"));
    assert_eq!(events(&sim.report(calm())), ["runner.free"]);
    let drain = |on| Input::Drain {
        runner: "box".into(),
        on,
    };
    let started = events(&sim.apply(drain(true)));
    assert_eq!(started, ["runner.draining", "runner.blocked"]);
    let run = sim.submit(submit("app", 1));
    assert_eq!(sim.state_of(&run), RunState::Queued);
    sim.apply(drain(false));
    assert_eq!(sim.state_of(&run), RunState::Assigned);
}

// --- subscriptions -------------------------------------------------------

#[tokio::test]
async fn subscriber_gets_snapshot_then_events_without_a_gap() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    // Events keep coming while the others subscribe.
    let submitter = {
        let dir = dir.path().to_path_buf();
        tokio::spawn(async move {
            let mut peer = Peer::connect(&dir).await;
            for i in 0..100 {
                let request = Request::Submit(Box::new(submit(&format!("p{i}"), 1)));
                peer.request(request).await;
            }
        })
    };
    let mut subscribers = Vec::new();
    for _ in 0..20 {
        subscribers.push(subscribe(dir.path()).await);
        tokio::task::yield_now().await;
    }
    submitter.await.unwrap();
    let last = status(dir.path()).await;
    assert_eq!(last.runs.len(), 100);
    for (mut peer, snapshot) in subscribers {
        let mut runs: Vec<RunId> = snapshot.runs.iter().map(|r| r.run.clone()).collect();
        for seq in snapshot.seq + 1..=last.seq {
            let event = peer.event().await;
            assert_eq!(event.seq, seq);
            runs.push(run_event(&event).unwrap().run.clone());
        }
        let all: Vec<RunId> = last.runs.iter().map(|r| r.run.clone()).collect();
        assert_eq!(runs, all);
    }
}

fn since(seq: u64) -> Request {
    Request::Subscribe {
        since: Some(seq),
        project: None,
        runner: None,
        run: None,
    }
}

/// `count` programs outside diwork, which all start or stop at once.
fn programs(count: usize) -> FromRunner {
    let external = |i| ExternalInfo {
        name: format!("program {i}"),
        slots: 0,
        block_from: None,
        locks: BTreeSet::new(),
    };
    FromRunner::State(RunnerReport {
        external: (0..count).map(external).collect(),
        ..calm()
    })
}

#[tokio::test]
async fn since_replays_or_falls_back_to_a_snapshot() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut live, start) = subscribe(dir.path()).await;
    for i in 0..3 {
        submitted(dir.path(), submit(&format!("p{i}"), 8)).await;
    }
    let first = live.event().await;
    let now = status(dir.path()).await.seq;
    assert!(now > first.seq);

    let mut late = Peer::connect(dir.path()).await;
    late.send(&ClientRequest::from(since(start.seq))).await;
    assert_eq!(late.event().await, first);
    for seq in first.seq + 1..=now {
        assert_eq!(late.event().await.seq, seq);
    }
    // Up to date: nothing to replay, and the next event still comes.
    let mut current = Peer::connect(dir.path()).await;
    current.send(&ClientRequest::from(since(now))).await;
    current.silent().await;
    runner.send(&programs(1)).await;
    assert_eq!(current.event().await.seq, now + 1);

    // More than is kept, a number from the future, and another life.
    for i in 0..26 {
        runner
            .send(&programs(if i % 2 == 0 { 401 } else { 1 }))
            .await;
    }
    until(dir.path(), |s| s.seq > now + 26 * 400).await;
    for seq in [start.seq, u64::MAX] {
        let answer = ask(dir.path(), since(seq)).await;
        assert!(matches!(answer, Response::Snapshot(_)), "{answer:?}");
    }
    let last = status(dir.path()).await.seq;
    let answer = ask(dir.path(), since(last - 5000)).await;
    assert!(matches!(answer, Response::Event(e) if e.seq == last - 4999));
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;
    let answer = ask(dir.path(), since(last)).await;
    assert!(matches!(answer, Response::Snapshot(s) if s.seq > last));
}

#[tokio::test]
async fn slow_subscriber_is_dropped_and_runs_go_on() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut slow, first) = subscribe(dir.path()).await;
    for i in 0..10 {
        runner
            .send(&programs(if i % 2 == 0 { 400 } else { 0 }))
            .await;
    }
    let (_client, run) = submitted(dir.path(), submit("app", 1)).await;
    assert_eq!(runner.start().await.0, run);
    runner.started(&run).await;
    runner.finished(&run, Some(0), None).await;
    until_state(dir.path(), &run, RunState::Finished).await;

    // It gets what was already on the way, in order, and then the end.
    let mut seen = 0;
    loop {
        match tokio::time::timeout(PATIENCE, slow.lines.next::<Event>()).await {
            Ok(Ok(Some(event))) => {
                seen += 1;
                assert_eq!(event.seq, first.seq + seen);
            }
            // The last line may be cut.
            Ok(Ok(None) | Err(_)) => break,
            Err(_) => panic!("still connected"),
        }
    }
    assert!(seen < 4000, "{seen}");
}

#[tokio::test]
async fn filters_by_project_runner_and_run() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut boxed = box_with_8(dir.path()).await;
    let mut attic = runner(dir.path(), hello("attic", 8)).await;
    let on = |name: &str, runner: &str| {
        let mut s = submit(name, 1);
        s.task.on = Some(runner.into());
        s
    };
    let (_a, first) = submitted(dir.path(), on("one", "box")).await;
    let filter = |project: Option<&str>, runner: Option<&str>, run: Option<&str>| {
        ClientRequest::from(Request::Subscribe {
            since: None,
            project: project.map(Into::into),
            runner: runner.map(Into::into),
            run: run.map(Into::into),
        })
    };
    let mut seen = Vec::new();
    for request in [
        filter(Some("two"), None, None),
        filter(None, Some("attic"), None),
        filter(None, None, Some(&first)),
    ] {
        let mut peer = Peer::connect(dir.path()).await;
        peer.send(&request).await;
        let Response::Snapshot(s) = peer.recv().await else {
            panic!()
        };
        let runners: Vec<_> = s.runners.iter().map(|r| r.name.clone()).collect();
        seen.push((peer, runners.join(","), s.runs.len()));
    }
    let (_b, second) = submitted(dir.path(), on("two", "attic")).await;
    boxed.start().await;
    boxed.started(&first).await;
    until_state(dir.path(), &first, RunState::Running).await;
    attic.start().await;
    attic.started(&second).await;
    until_state(dir.path(), &second, RunState::Running).await;
    attic.send(&programs(1)).await;

    for ((mut peer, runners, runs), (in_snapshot, run_count, run, expected)) in
        seen.into_iter().zip([
            (
                "",
                0,
                &second,
                &["run.queued", "run.assigned", "run.started"][..],
            ),
            (
                "attic",
                0,
                &second,
                &["run.assigned", "run.started", "external.started"],
            ),
            ("", 1, &first, &["run.started"]),
        ])
    {
        assert_eq!((runners.as_str(), runs), (in_snapshot, run_count));
        for name in expected {
            let event = peer.event().await;
            assert_eq!(kind(&event), *name);
            if let Some(e) = run_event(&event) {
                assert_eq!(e.run, *run);
            }
        }
        peer.silent().await;
    }
}

/// What an app knows that has a snapshot and applies events to it, as docs/api.md
/// says. Runs and runners by name.
#[derive(Clone, Debug, PartialEq)]
struct App {
    runners: BTreeMap<String, Value>,
    runs: BTreeMap<String, Value>,
}

impl App {
    fn new(snapshot: &Snapshot) -> App {
        let snapshot = serde_json::to_value(snapshot).unwrap();
        let by = |list: &str, key: &str| {
            let list = snapshot[list].as_array().unwrap().iter();
            list.map(|v| (v[key].as_str().unwrap().to_string(), v.clone()))
                .collect()
        };
        App {
            runners: by("runners", "name"),
            runs: by("runs", "run"),
        }
    }

    fn apply(&mut self, event: &Event) {
        let mut event = serde_json::to_value(event).unwrap();
        let fields = event.as_object_mut().unwrap();
        let kind = fields.remove("type").unwrap();
        fields.remove("seq");
        fields.remove("ts");
        let kind = kind.as_str().unwrap();
        if let Some(state) = kind.strip_prefix("run.") {
            let state = if state == "started" { "running" } else { state };
            fields.insert("state".into(), json!(state));
            if state == "queued" {
                fields.remove("runner");
            }
            // All of it is new, also what is not there any more.
            self.runs
                .insert(event["run"].as_str().unwrap().into(), event);
        } else {
            let runner = fields.remove("runner").unwrap();
            let name = runner.as_str().unwrap();
            if kind == "runner.forgotten" {
                self.runners.remove(name);
            } else if kind == "runner.online" {
                fields.insert("name".into(), runner.clone());
                fields.insert("online".into(), json!(true));
                self.runners.insert(name.into(), event);
            } else {
                self.about_runner(name, kind, &event);
            }
        }
        for run in self.runs.values_mut() {
            let active = run["state"] == "assigned" || run["state"] == "running";
            let runner = run["runner"].as_str().and_then(|r| self.runners.get(r));
            let run = run.as_object_mut().unwrap();
            run.remove("runner_offline");
            if active && runner.is_none_or(|r| r["online"] == false) {
                run.insert("runner_offline".into(), json!(true));
            }
        }
        for (name, runner) in &mut self.runners {
            let sum = |list: Vec<&Value>, key: &str| -> u64 {
                list.iter().map(|v| v[key].as_u64().unwrap()).sum()
            };
            let on_it = |r: &&Value| {
                r["runner"] == **name && (r["state"] == "assigned" || r["state"] == "running")
            };
            let runs = self.runs.values().filter(on_it).collect();
            let programs = runner["external"].as_array().unwrap().iter().collect();
            runner["used"] = json!(sum(runs, "weight") + sum(programs, "slots"));
        }
    }

    fn about_runner(&mut self, name: &str, kind: &str, event: &Value) {
        let runner = self.runners.get_mut(name).unwrap().as_object_mut().unwrap();
        match kind {
            "runner.offline" => {
                runner.insert("online".into(), json!(false));
                runner.insert("blocked".into(), Value::Null);
                runner.remove("version");
            }
            "runner.blocked" => {
                runner.insert("blocked".into(), event["reason"].clone());
            }
            "runner.free" => {
                runner.insert("blocked".into(), Value::Null);
            }
            "runner.draining" => {
                runner.insert("draining".into(), json!(true));
            }
            "runner.resumed" => {
                runner.remove("draining");
            }
            _ => {
                let programs = runner["external"].as_array_mut().unwrap();
                programs.retain(|p| p["name"] != event["name"]);
                if kind == "external.started" {
                    programs.push(event.clone());
                    programs.sort_by_key(|p| p["name"].to_string());
                }
            }
        }
    }
}

#[test]
fn a_snapshot_and_events_give_the_next_snapshot() {
    let mut sim = Sim::new();
    let mut app = App::new(&sim.state.snapshot());
    let mut seen = BTreeSet::new();
    let mut check = |sim: &Sim, what: &str, effects: Vec<Effect>| {
        for effect in effects {
            if let Effect::Emit(event) = effect {
                seen.insert(kind(&event));
                app.apply(&event);
            }
        }
        assert_eq!(app, App::new(&sim.state.snapshot()), "{what}");
    };
    let up = |hello| Input::RunnerUp(hello);
    let submit_as = |id: &str, submit| Input::Submitted {
        run: id.into(),
        submit: Box::new(submit),
    };
    let report = |external: &[(&str, u32, Option<u32>)], pressure| Input::Report {
        runner: "box".into(),
        report: RunnerReport {
            external: external
                .iter()
                .map(|(name, slots, block_from)| ExternalInfo {
                    name: name.to_string(),
                    slots: *slots,
                    block_from: *block_from,
                    locks: BTreeSet::new(),
                })
                .collect(),
            pressure,
            ..calm()
        },
    };
    let locking = |lock: &str| {
        let mut report = editor_open();
        let editor = &mut report.external[0];
        (editor.slots, editor.block_from) = (2, Some(2));
        editor.locks.insert(lock.into());
        let runner = "box".into();
        Input::Report { runner, report }
    };
    let finished = |run: &str, code, reason: Option<&str>| Input::Finished {
        runner: "box".into(),
        ended: FinishedRun {
            reason: reason.map(Into::into),
            ..ended(run, code)
        },
    };
    let drain = |on| Input::Drain {
        runner: "box".into(),
        on,
    };
    let started = |run: &str| Input::Started {
        runner: "box".into(),
        run: run.into(),
        at: "2026-01-01T00:00:00Z".into(),
    };
    let mut with_lock = submit("a", 4);
    with_lock.task.locks = vec!["port".into()];
    let mut bigger = hello("box", 12);
    bigger.config.capabilities = ["node".into()].into();
    let active = |hello: &RunnerHello, runs: &[&str]| RunnerHello {
        active: runs.iter().map(|r| r.to_string()).collect(),
        ..hello.clone()
    };
    use Pressure::*;
    for (what, input) in [
        ("waits for a runner", submit_as("a", with_lock)),
        ("a new runner", up(hello("box", 8))),
        ("its first report", report(&[], Normal)),
        ("starts", started("a")),
        ("a program", report(&[("editor", 1, None)], Normal)),
        ("blocks", report(&[("editor", 1, Some(2))], Normal)),
        ("more slots", report(&[("editor", 2, Some(2))], Normal)),
        ("a lock too", locking("port")),
        ("another lock", locking("studio")),
        ("has to wait", submit_as("b", submit("b", 2))),
        (
            "more urgent",
            Input::Prioritise {
                run: "b".into(),
                priority: 7,
            },
        ),
        ("low memory", report(&[("editor", 2, Some(2))], Critical)),
        ("drained", drain(true)),
        ("away", Input::RunnerDown("box".into())),
        ("back, but another", up(active(&bigger, &["a"]))),
        ("resumed", drain(false)),
        (
            "two of one name",
            report(&[("game", 1, None), ("game", 2, Some(9))], Normal),
        ),
        ("one of them", report(&[("game", 1, None)], Normal)),
        (
            "given back",
            Input::Refused {
                runner: "box".into(),
                run: "b".into(),
                report: calm(),
            },
        ),
        ("ended", finished("a", Some(1), Some("something"))),
        ("cancelled", Input::Cancel("b".into())),
        ("another", submit_as("c", submit("c", 1))),
        ("ends without a start", finished("c", Some(0), None)),
        ("one more", submit_as("d", submit("d", 1))),
        ("starts too", started("d")),
        ("away again", Input::RunnerDown("box".into())),
        ("comes back without it", up(hello("box", 8))),
    ] {
        let effects = sim.apply(input);
        check(&sim, what, effects);
    }
    let effects = sim.apply(Input::RunnerDown("box".into()));
    check(&sim, "gone", effects);
    let effects = sim.apply(Input::Forget("box".into()));
    check(&sim, "forgotten", effects);
    // Nothing was left out.
    let all = [
        "external.started",
        "external.stopped",
        "run.assigned",
        "run.cancelled",
        "run.finished",
        "run.lost",
        "run.queued",
        "run.started",
        "runner.blocked",
        "runner.draining",
        "runner.forgotten",
        "runner.free",
        "runner.offline",
        "runner.online",
        "runner.resumed",
    ];
    assert!(seen.iter().eq(&all), "{seen:?}");
}

#[tokio::test]
async fn whoever_follows_a_project_hears_whether_its_runner_is_there() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let filter = |project: Option<&str>, runner: Option<&str>, run: Option<&str>| {
        ClientRequest::from(Request::Subscribe {
            since: None,
            project: project.map(Into::into),
            runner: runner.map(Into::into),
            run: run.map(Into::into),
        })
    };
    let mut hears = Vec::new();
    for (request, expected) in [
        (filter(Some("app"), None, None), true),
        (filter(None, None, Some("r-00000000")), true),
        (filter(Some("app"), Some("box"), None), true),
        (filter(Some("app"), Some("attic"), None), false),
        (filter(None, Some("attic"), None), false),
    ] {
        let mut peer = Peer::connect(dir.path()).await;
        peer.send(&request).await;
        peer.recv::<Value>().await;
        hears.push((peer, expected));
    }
    let boxed = box_with_8(dir.path()).await;
    let drain = Request::Drain {
        runner: "box".into(),
        on: true,
    };
    ask(dir.path(), drain).await;
    drop(boxed);
    for (mut peer, expected) in hears {
        if expected {
            for kind in ["runner.online", "runner.offline"] {
                assert_eq!(peer.recv::<Value>().await["type"], kind);
            }
        }
        peer.silent().await;
    }
}

#[tokio::test]
async fn a_state_of_a_later_version_is_neither_ended_nor_free() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (_c, held) = submitted(dir.path(), submit("held", 8)).await;
    first.start().await;
    first.started(&held).await;
    until_state(dir.path(), &held, RunState::Running).await;
    let (_c, next) = submitted(dir.path(), submit("next", 1)).await;
    coordinator.stop().await;
    let db = rusqlite::Connection::open(dir.path().join("diwork.db")).unwrap();
    let sql = "UPDATE runs SET record = replace(replace(record, '\"running\"', '\"paused\"'),
               '\"other\"', '\"deploy\"') WHERE run = ?";
    assert_eq!(db.execute(sql, [&held]).unwrap(), 1);
    drop(db);

    let _coordinator = Coordinator::start(dir.path()).await;
    let shown = |status: Value| {
        let run = status["runs"][0].clone();
        (run["state"].clone(), run["kind"].clone())
    };
    let status = async || {
        let mut peer = Peer::connect(dir.path()).await;
        peer.send(&json!({"type": "status"})).await;
        peer.recv::<Value>().await
    };
    let later = (json!("paused"), json!("deploy"));
    assert_eq!(shown(status().await), later);
    let hello = RunnerHello {
        active: vec![held.clone()],
        ..hello("box", 8)
    };
    let mut second = runner(dir.path(), hello).await;
    second.silent().await;
    let now = status().await;
    assert_eq!(now["runners"][0]["used"], 8);
    // The runner says that it is going, so that is known now.
    assert_eq!(now["runs"][0]["state"], "running");
    second.finished(&held, Some(0), None).await;
    assert_eq!(second.start().await.0, next);
}

#[tokio::test]
async fn an_unknown_kind_cannot_be_submitted() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    for request in ["submit", "why"] {
        let mut message = serde_json::to_value(submit("app", 1)).unwrap();
        message["type"] = json!(request);
        message["task"]["kind"] = json!("deploy");
        let mut peer = Peer::connect(dir.path()).await;
        peer.send(&message).await;
        assert_eq!(peer.recv::<Value>().await["code"], "bad_request");
        assert!(peer.next::<Value>().await.is_none());
    }
    assert!(status(dir.path()).await.runs.is_empty());
}

// --- restarts and outages ------------------------------------------------

#[tokio::test]
async fn restart_keeps_queue_and_running_runs() {
    let dir = state_dir();
    let timing = Timing {
        restart_grace: Duration::from_secs(2),
        ..fast()
    };
    let coordinator = Coordinator::start_with(dir.path(), timing.clone()).await;
    let mut runner_1 = box_with_8(dir.path()).await;
    let with_env = |s| Submit {
        env: BTreeMap::from([("TOKEN".into(), SECRET.into())]),
        ..s
    };
    let (_o1, kept) = submitted(dir.path(), owned(submit("kept", 6))).await;
    let (_o2, left) = submitted(dir.path(), owned(submit("left", 2))).await;
    for run in [&kept, &left] {
        runner_1.start().await;
        runner_1.started(run).await;
        until_state(dir.path(), run, RunState::Running).await;
    }
    let (_c, second) = submitted(dir.path(), with_env(submit("second", 3))).await;
    let (_c, third) = submitted(dir.path(), submit("third", 3)).await;
    ask(
        dir.path(),
        Request::Drain {
            runner: "box".into(),
            on: true,
        },
    )
    .await;
    let before = status(dir.path()).await;
    coordinator.stop().await;
    // Nobody is killed.
    while let Some(message) = runner_1.next::<ToRunner>().await {
        assert!(matches!(message, ToRunner::ReadLog { .. }), "{message:?}");
    }

    let _coordinator = Coordinator::start_with(dir.path(), timing).await;
    let after = status(dir.path()).await;
    let order = |s: &Snapshot| -> Vec<_> {
        let state = |r: &RunInfo| (r.run.clone(), r.state.clone());
        s.runs.iter().map(state).collect()
    };
    assert_eq!(order(&after), order(&before));
    assert!(after.seq > before.seq);
    let known = &after.runners[0];
    assert!(!known.online && known.draining);
    assert_eq!((known.slots, known.used), (8, 8));

    let mut owner = Peer::connect(dir.path()).await;
    let attached = owner
        .request(Request::Attach {
            run: kept.clone(),
            owner: true,
            offset: 0,
        })
        .await;
    assert!(matches!(attached, Response::Run(r) if r.state == RunState::Running));
    let mut runner_2 = runner(
        dir.path(),
        RunnerHello {
            active: vec![kept.clone(), left.clone()],
            ..hello("box", 8)
        },
    )
    .await;
    // Only the run whose client stayed away is cancelled.
    loop {
        match runner_2.recv().await {
            ToRunner::Kill { run, .. } => {
                assert_eq!(run, left);
                break;
            }
            ToRunner::ReadLog { req, .. } => {
                runner_2
                    .send(&FromRunner::LogChunk {
                        req,
                        records: Vec::new(),
                        next: 0,
                        eof: true,
                        error: None,
                    })
                    .await;
            }
            other => panic!("{other:?}"),
        }
    }
    runner_2.finished(&left, None, None).await;
    runner_2.finished(&kept, Some(0), None).await;
    until_state(dir.path(), &kept, RunState::Finished).await;
    ask(
        dir.path(),
        Request::Drain {
            runner: "box".into(),
            on: false,
        },
    )
    .await;
    let mut starts = Vec::new();
    while starts.len() < 2 {
        match runner_2.recv().await {
            ToRunner::Start { run, submit, .. } => starts.push((run, submit.env)),
            ToRunner::ReadLog { .. } => {}
            other => panic!("{other:?}"),
        }
    }
    let env = with_env(submit("x", 1)).env;
    assert_eq!(starts, [(second, env), (third, BTreeMap::new())]);
}

#[tokio::test]
async fn a_lost_connection_keeps_the_runs_and_their_slots() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (_c, run) = submitted(dir.path(), submit("app", 8)).await;
    first.start().await;
    first.started(&run).await;
    until_state(dir.path(), &run, RunState::Running).await;
    let (mut events, _) = subscribe(dir.path()).await;
    drop(first);
    assert_eq!(kind(&events.event().await), "runner.offline");
    let now = status(dir.path()).await;
    assert_eq!(now.runs[0].state, RunState::Running);
    assert_eq!((now.runners[0].online, now.runners[0].used), (false, 8));

    // Cancelled meanwhile: the runner hears of it when it is back.
    let cancel = Request::Cancel { run: run.clone() };
    assert_eq!(ask(dir.path(), cancel).await, Response::Ok);
    assert_eq!(info(dir.path(), &run).await.state, RunState::Running);
    let mut second = runner(
        dir.path(),
        RunnerHello {
            active: vec![run.clone()],
            ..hello("box", 8)
        },
    )
    .await;
    let message = second.recv::<ToRunner>().await;
    assert!(matches!(message, ToRunner::Kill { run: r, .. } if r == run));
}

#[tokio::test]
async fn a_cancel_is_remembered_over_a_restart() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (_c, run) = submitted(dir.path(), submit("app", 1)).await;
    first.start().await;
    first.started(&run).await;
    until_state(dir.path(), &run, RunState::Running).await;
    drop(first);
    ask(dir.path(), Request::Cancel { run: run.clone() }).await;
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut second = runner(
        dir.path(),
        RunnerHello {
            active: vec![run.clone()],
            ..hello("box", 8)
        },
    )
    .await;
    let message = second.recv::<ToRunner>().await;
    assert!(matches!(message, ToRunner::Kill { run: r, .. } if r == run));
}

#[tokio::test]
async fn run_finished_during_the_outage_is_reported() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (_c, run) = submitted(dir.path(), submit("app", 1)).await;
    let (_d, unheard) = submitted(dir.path(), submit("unheard", 1)).await;
    for _ in 0..2 {
        first.start().await;
    }
    first.started(&run).await;
    until_state(dir.path(), &run, RunState::Running).await;
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;
    let (mut events, _) = subscribe(dir.path()).await;
    let finished = vec![ended(&run, Some(7)), ended(&unheard, Some(0))];
    let back = || RunnerHello {
        finished: finished.clone(),
        ..hello("box", 8)
    };
    let second = runner(dir.path(), back()).await;
    let names = ["runner.online", "run.finished", "run.finished"];
    for name in names {
        assert_eq!(kind(&events.event().await), name);
    }
    let over = info(dir.path(), &run).await;
    assert_eq!((over.state, over.exit_code), (RunState::Finished, Some(7)));
    // Its start was never heard of, but it did run.
    assert!(info(dir.path(), &unheard).await.started_at.is_some());
    // A runner may repeat itself.
    drop(second);
    assert_eq!(kind(&events.event().await), "runner.offline");
    let _third = runner(dir.path(), back()).await;
    assert_eq!(kind(&events.event().await), "runner.online");
    events.silent().await;
}

#[tokio::test]
async fn run_unknown_to_a_returning_runner_is_lost() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 8))).await;
    let (_c, next) = submitted(dir.path(), submit("next", 8)).await;
    first.start().await;
    first.started(&run).await;
    client.run_in(RunState::Running).await;
    drop(first);
    let mut second = box_with_8(dir.path()).await;
    // Its log may be gone as well. The client still learns how it ended.
    let mut started = false;
    let answer = async {
        while let Some(message) = second.next::<ToRunner>().await {
            match message {
                ToRunner::ReadLog { req, .. } => {
                    second
                        .send(&FromRunner::LogChunk {
                            req,
                            records: Vec::new(),
                            next: 0,
                            eof: true,
                            error: Some("no such log".into()),
                        })
                        .await;
                }
                ToRunner::Start { run, .. } => started = run == next,
                other => panic!("{other:?}"),
            }
        }
    };
    let lost = tokio::select! {
        lost = client.run_in(RunState::Lost) => lost,
        _ = answer => panic!("runner was dropped"),
    };
    assert!(lost.reason.unwrap().contains("box"));
    // Its slots are free again.
    if !started {
        assert_eq!(second.start().await.0, next);
    }
}

#[tokio::test]
async fn a_cancelled_run_unknown_to_a_returning_runner_is_cancelled() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (_client, run) = submitted(dir.path(), submit("app", 8)).await;
    first.start().await;
    first.started(&run).await;
    until_state(dir.path(), &run, RunState::Running).await;
    let cancel = Request::Cancel { run: run.clone() };
    assert_eq!(ask(dir.path(), cancel).await, Response::Ok);
    // It crashes before it could say that the run has ended.
    drop(first);
    let _second = box_with_8(dir.path()).await;
    let ended = until(dir.path(), |now| {
        let run = now.runs.iter().find(|r| r.run == run).unwrap();
        !matches!(run.state, RunState::Assigned | RunState::Running)
    })
    .await;
    assert_eq!(ended.runs[0].state, RunState::Cancelled);
    assert_eq!(ended.runs[0].reason.as_deref(), Some("cancelled"));
}

#[tokio::test]
async fn a_state_that_cannot_be_stored_ends_the_coordinator() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let db = rusqlite::Connection::open(dir.path().join("diwork.db")).unwrap();
    db.execute_batch("DROP TABLE runs").unwrap();
    let mut client = Peer::connect(dir.path()).await;
    let request = Request::Submit(Box::new(submit("app", 1)));
    client.send(&ClientRequest::from(request)).await;
    // Neither accepted nor started, as a restart would not know about it.
    assert!(client.next::<Value>().await.is_none());
    assert!(runner.next::<Value>().await.is_none());
    let ended = tokio::time::timeout(PATIENCE, coordinator.task).await;
    let error = ended.unwrap().unwrap().unwrap_err();
    assert!(error.to_string().contains("cannot store"), "{error}");
}

#[tokio::test]
async fn a_damaged_run_harms_nobody_else() {
    let dir = state_dir();
    let timing = Timing {
        keep_ended: Duration::ZERO,
        ..fast()
    };
    let coordinator = Coordinator::start_with(dir.path(), timing.clone()).await;
    let mut runner_1 = box_with_8(dir.path()).await;
    let (_c, old) = submitted(dir.path(), submit("old", 1)).await;
    runner_1.start().await;
    runner_1.finished(&old, Some(0), None).await;
    until(dir.path(), |s| s.runs.is_empty()).await;
    let (_c, running) = submitted(dir.path(), submit("running", 8)).await;
    runner_1.start().await;
    let secret = Submit {
        env: BTreeMap::from([("TOKEN".into(), SECRET.into())]),
        ..submit("no-env", 1)
    };
    let (_c, no_env) = submitted(dir.path(), secret).await;
    let (_c, garbage) = submitted(dir.path(), submit("garbage", 1)).await;
    let (_c, good) = submitted(dir.path(), submit("good", 1)).await;

    let db = rusqlite::Connection::open(dir.path().join("diwork.db")).unwrap();
    let change = |sql: &str, run: &str| assert_eq!(db.execute(sql, [run]).unwrap(), 1);
    let garble = "UPDATE runs SET record = 'not json' WHERE run = ?";
    change(garble, &old);
    // One bad row is not a broken database.
    let mut client = Peer::connect(dir.path()).await;
    for request in [
        Request::Cancel { run: old.clone() },
        Request::Logs {
            run: old.clone(),
            offset: 0,
            follow: true,
        },
    ] {
        match client.request(request).await {
            Response::Error { code, .. } => assert_eq!(code, "damaged_run"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(status(dir.path()).await.runs.len(), 4);
    coordinator.stop().await;

    change(garble, &garbage);
    change(
        "UPDATE runs SET record = replace(record, '\"state\"', '\"later\"') WHERE run = ?",
        &running,
    );
    let of_run = "WHERE ord = (SELECT ord FROM runs WHERE run = ?)";
    change(&format!("UPDATE env SET env = x'00' {of_run}"), &no_env);
    db.execute("UPDATE runners SET record = '{}'", []).unwrap();
    drop(db);
    let coordinator = Coordinator::start(dir.path()).await;
    let now = status(dir.path()).await;
    assert!(now.runners.is_empty());
    let shown: Vec<_> = now.runs.iter().map(|r| (&r.run, &r.state)).collect();
    let lost = &RunState::Lost;
    let expected = [
        (&running, lost),
        (&no_env, lost),
        (&garbage, lost),
        (&good, &RunState::Queued),
    ];
    assert_eq!(shown, expected);
    // What can still be read is kept.
    assert_eq!(now.runs[0].project, "running");
    assert_eq!(now.runs[0].runner.as_deref(), Some("box"));
    for run in &now.runs[..3] {
        assert!(run.reason.as_ref().unwrap().contains("damaged"), "{run:?}");
    }
    let mut runner_2 = box_with_8(dir.path()).await;
    assert_eq!(runner_2.start().await.0, good);
    // It is repaired for good.
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;
    let again = status(dir.path()).await;
    assert_eq!(again.runs[..3], now.runs[..3]);
}

// --- a runner that is gone ------------------------------------------------

#[tokio::test]
async fn a_runner_is_forgotten_for_good_unless_it_is_needed() {
    let dir = state_dir();
    let timing = Timing {
        restart_grace: Duration::ZERO,
        ..fast()
    };
    let coordinator = Coordinator::start_with(dir.path(), timing).await;
    let names = async || {
        let runners = status(dir.path()).await.runners;
        runners.into_iter().map(|r| r.name).collect::<Vec<_>>()
    };
    let only_there = |name: &str| {
        let mut submit = submit(name, 1);
        submit.task.on = Some("box".into());
        submit
    };
    let forget = async |name: &str| {
        let request = Request::Forget {
            runner: name.into(),
        };
        match Peer::connect(dir.path()).await.request(request).await {
            Response::Ok => "ok".to_string(),
            Response::Error { code, .. } => code,
            other => panic!("{other:?}"),
        }
    };
    let _other = runner(dir.path(), hello("other", 8)).await;
    let boxed = box_with_8(dir.path()).await;
    assert_eq!(forget("attic").await, "unknown_runner");
    assert_eq!(forget("box").await, "runner_in_use");
    // It may come back with this run.
    let (_c, run) = submitted(dir.path(), owned(only_there("app"))).await;
    until_state(dir.path(), &run, RunState::Assigned).await;
    drop(boxed);
    until(dir.path(), |s| !s.runners[0].online).await;
    assert_eq!(forget("box").await, "runner_in_use");
    ask(dir.path(), Request::Cancel { run }).await;
    let boxed = box_with_8(dir.path()).await;
    until(dir.path(), |s| s.runs.iter().all(|r| r.state.is_over())).await;
    drop(boxed);
    until(dir.path(), |s| !s.runners[0].online).await;
    let (_c, waiting) = submitted(dir.path(), only_there("late")).await;
    assert_eq!(forget("box").await, "ok");
    assert_eq!(names().await, ["other"]);
    let ended = until_state(dir.path(), &waiting, RunState::Cancelled).await;
    let reason = "no known runner can take it: there is no box, only other";
    assert_eq!(ended.reason.as_deref(), Some(reason));
    assert_eq!(forget("box").await, "unknown_runner");
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;
    assert_eq!(names().await, ["other"]);
    let _boxed = box_with_8(dir.path()).await;
    assert_eq!(names().await, ["box", "other"]);
}

// --- the command and the history ------------------------------------------

async fn history(dir: &Path, request: Request) -> (Vec<RunInfo>, Option<RunId>) {
    match Peer::connect(dir).await.request(request).await {
        Response::History { runs, next } => (runs, next),
        other => panic!("not a history: {other:?}"),
    }
}

fn older(before: Option<&str>, limit: u32) -> Request {
    Request::History {
        before: before.map(Into::into),
        limit: Some(limit),
        project: None,
        dir: None,
    }
}

fn names(runs: &[RunInfo]) -> Vec<&str> {
    runs.iter().map(|r| r.project.as_str()).collect()
}

#[tokio::test]
async fn ended_runs_are_told_page_by_page_also_after_a_restart() {
    let dir = state_dir();
    let timing = Timing {
        keep_ended: Duration::ZERO,
        ..fast()
    };
    let coordinator = Coordinator::start_with(dir.path(), timing.clone()).await;
    assert_eq!(history(dir.path(), older(None, 5)).await, (vec![], None));
    let mut runner = box_with_8(dir.path()).await;
    let mut ids = Vec::new();
    for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
        let (_c, run) = submitted(dir.path(), submit(name, 1)).await;
        runner.start().await;
        runner.finished(&run, Some(i as i32), None).await;
        until(dir.path(), |s| s.runs.is_empty()).await;
        ids.push(run);
    }
    let (_c, active) = submitted(dir.path(), submit("active", 1)).await;
    runner.start().await;
    drop(runner);
    coordinator.stop().await;
    let _coordinator = Coordinator::start_with(dir.path(), timing).await;

    let (runs, next) = history(dir.path(), older(None, 2)).await;
    assert_eq!(names(&runs), ["e", "d"]);
    assert_eq!(next.as_ref(), Some(&ids[3]));
    let first = &runs[0];
    assert_eq!(
        (&first.state, first.exit_code),
        (&RunState::Finished, Some(4))
    );
    assert_eq!((first.command.as_str(), &first.run), ("make", &ids[4]));
    let (runs, next) = history(dir.path(), older(next.as_deref(), 2)).await;
    assert_eq!(names(&runs), ["c", "b"]);
    // Exactly the rest, and nothing after it.
    let (runs, next) = history(dir.path(), older(next.as_deref(), 1)).await;
    assert_eq!((names(&runs), next), (vec!["a"], None));
    // All that has ended is before a run that has not.
    let (runs, _) = history(dir.path(), older(Some(&active), 200)).await;
    assert_eq!(runs.len(), 5);
    // Without a limit, or with none that makes sense.
    let (runs, _) = history(dir.path(), older(None, 0)).await;
    assert_eq!(names(&runs), ["e"]);
    let mut client = Peer::connect(dir.path()).await;
    client.send(&json!({"api": 1, "type": "history"})).await;
    match client.recv::<Response>().await {
        Response::History { runs, next: None } => assert_eq!(runs.len(), 5),
        other => panic!("{other:?}"),
    }
    match client.request(older(Some("r-00000000"), 5)).await {
        Response::Error { code, .. } => assert_eq!(code, "unknown_run"),
        other => panic!("{other:?}"),
    }

    // One that cannot be read is left out.
    let db = rusqlite::Connection::open(dir.path().join("diwork.db")).unwrap();
    let garble = "UPDATE runs SET record = 'not json' WHERE run = ?";
    assert_eq!(db.execute(garble, [&ids[2]]).unwrap(), 1);
    let (runs, _) = history(dir.path(), older(None, 200)).await;
    assert_eq!(names(&runs), ["e", "d", "b", "a"]);
}

#[tokio::test]
async fn the_history_of_a_project_or_a_directory() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    for path in [
        "/work/shop",
        "/work/shop/web",
        "/work/shop-old",
        "/work/game",
    ] {
        let submit = Submit {
            dir: path.into(),
            ..submit(path.rsplit('/').next().unwrap(), 1)
        };
        let (_c, run) = submitted(dir.path(), submit).await;
        runner.start().await;
        runner.finished(&run, Some(0), None).await;
        let is_over = |s: &Snapshot| s.runs.iter().all(|r| r.state.is_over());
        until(dir.path(), is_over).await;
    }
    let of = |project: Option<&str>, path: Option<&str>, limit| Request::History {
        before: None,
        limit: Some(limit),
        project: project.map(Into::into),
        dir: path.map(Into::into),
    };
    let (runs, next) = history(dir.path(), of(None, Some("/work/shop"), 9)).await;
    assert_eq!((names(&runs), next), (vec!["web", "shop"], None));
    let (runs, _) = history(dir.path(), of(Some("shop"), None, 9)).await;
    assert_eq!(names(&runs), ["shop"]);
    let (runs, _) = history(dir.path(), of(Some("game"), Some("/work/shop"), 9)).await;
    assert!(runs.is_empty());
    let (runs, next) = history(dir.path(), of(None, Some("/work/shop"), 1)).await;
    assert_eq!(names(&runs), ["web"]);
    assert_eq!(next, Some(runs[0].run.clone()));
}

#[tokio::test]
async fn a_very_long_command_is_told_only_in_part() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let long = Submit {
        // The cut would be inside of a character.
        command: format!("x{}", "é".repeat(100_000)),
        ..submit("long", 1)
    };
    let (_c, _) = submitted(dir.path(), long.clone()).await;
    let shown = status(dir.path()).await.runs.remove(0).command;
    assert!(shown.len() < 8 * 1024 + 4 && shown.ends_with("é…"));
    // All of it runs.
    let mut runner = box_with_8(dir.path()).await;
    assert_eq!(runner.start().await.1.command, long.command);
}

// --- a hold of the installer ----------------------------------------------

#[tokio::test]
async fn a_hold_ends_with_its_connection_and_leaves_the_drain_alone() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut mac = box_with_8(dir.path()).await;
    let hold = |runners: &[&str]| Request::Hold {
        runners: runners.iter().map(|r| r.to_string()).collect(),
    };
    let drain = |on| Request::Drain {
        runner: "box".into(),
        on,
    };
    // Its own connection, as every command of the user has one.
    let ask = async |request| {
        let answer = Peer::connect(dir.path()).await.request(request).await;
        assert_eq!(answer, Response::Ok);
    };
    let mut first = Peer::connect(dir.path()).await;
    let mut second = Peer::connect(dir.path()).await;
    assert_eq!(first.request(hold(&["box", "new"])).await, Response::Ok);
    assert_eq!(second.request(hold(&["box"])).await, Response::Ok);
    let (_client, run) = submitted(dir.path(), submit("app", 1)).await;
    let reason = "diwork is being updated or removed there";
    let now = until(dir.path(), |s| s.runs[0].waiting_for.is_some()).await;
    assert_eq!(now.runs[0].waiting_for, Some(format!("box: {reason}")));
    assert_eq!(now.runners[0].blocked.as_deref(), Some(reason));
    assert!(!now.runners[0].draining);

    // The user drains and resumes meanwhile, which ends no hold.
    ask(drain(true)).await;
    assert!(status(dir.path()).await.runners[0].draining);
    ask(drain(false)).await;
    drop(second);
    // It also counts for one that connects only now.
    let _new = runner(dir.path(), hello("new", 1)).await;
    let new = until(dir.path(), |s| s.runners.len() == 2).await;
    assert!(
        new.runners
            .iter()
            .all(|r| r.blocked.as_deref() == Some(reason))
    );
    assert_eq!(new.runs[0].state, RunState::Queued);
    drop(first);
    assert_eq!(mac.start().await.0, run);
    let now = until(dir.path(), |s| s.runners[0].blocked.is_none()).await;
    assert!(!now.runners[0].draining);

    // Nor does its end resume what the user has drained.
    let mut third = Peer::connect(dir.path()).await;
    assert_eq!(third.request(hold(&["box"])).await, Response::Ok);
    ask(drain(true)).await;
    drop(third);
    let drained = |s: &Snapshot| s.runners[0].blocked.as_deref() == Some("draining");
    until(dir.path(), drained).await;
}

#[tokio::test]
async fn a_runner_that_connects_while_it_is_held_is_online_before_it_is_blocked() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut holder = Peer::connect(dir.path()).await;
    let hold = Request::Hold {
        runners: vec!["box".into()],
    };
    assert_eq!(holder.request(hold).await, Response::Ok);
    let (mut events, _) = subscribe(dir.path()).await;
    let _runner = box_with_8(dir.path()).await;
    let mut kinds = Vec::new();
    for _ in 0..2 {
        kinds.push(kind(&events.event().await));
    }
    assert_eq!(kinds, ["runner.online", "runner.blocked"]);
    drop(holder);
    assert_eq!(kind(&events.event().await), "runner.free");
}

// --- who may connect -----------------------------------------------------

#[tokio::test]
async fn old_protocol_runner_is_refused_with_a_clear_message() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    // Of its own time: the rest of the message looks different.
    let old = json!({"type":"runner_hello","protocol":0,"version":"0.0.9",
        "config":{"name":"box"},"jobs":3});
    let refused = |answer: Response| match answer {
        Response::Error { code, message } => {
            assert_eq!(code, "runner_protocol");
            assert!(message.contains("0.0.9"), "{message}");
            assert!(message.contains("update"), "{message}");
        }
        other => panic!("{other:?}"),
    };
    let mut peer = Peer::connect(dir.path()).await;
    peer.send(&old).await;
    refused(peer.recv().await);
    assert!(peer.next::<Value>().await.is_none());

    // The status of a runner that was here before says so too.
    drop(box_with_8(dir.path()).await);
    until(dir.path(), |s| !s.runners[0].online).await;
    let mut peer = Peer::connect(dir.path()).await;
    peer.send(&old).await;
    refused(peer.recv().await);
    let runner = status(dir.path()).await.runners.remove(0);
    assert!(runner.blocked.unwrap().contains("0.0.9"));
    assert_eq!(runner.version.as_deref(), Some("0.0.9"));
    let _back = box_with_8(dir.path()).await;
    let runner = status(dir.path()).await.runners.remove(0);
    assert_eq!(runner.blocked, None);
    assert_eq!(runner.version.as_deref(), Some("0.1.0"));
}

#[tokio::test]
async fn a_runner_that_was_turned_away_counts_only_while_it_tries() {
    let dir = state_dir();
    let timing = Timing {
        turned_away: Duration::from_millis(300),
        ..fast()
    };
    let _coordinator = Coordinator::start_with(dir.path(), timing).await;
    drop(box_with_8(dir.path()).await);
    until(dir.path(), |s| !s.runners[0].online).await;
    let old = json!({"type":"runner_hello","protocol":0,"version":"0.0.9",
        "config":{"name":"box"}});
    let is_known = |s: &Snapshot| s.runners[0].version.as_deref() == Some("0.0.9");
    for _ in 0..3 {
        let mut peer = Peer::connect(dir.path()).await;
        peer.send(&old).await;
        assert!(matches!(peer.recv().await, Response::Error { .. }));
        assert!(is_known(&status(dir.path()).await));
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let now = until(dir.path(), |s| !is_known(s)).await;
    let runner = &now.runners[0];
    assert_eq!((&runner.version, &runner.blocked), (&None, &None));
}

#[tokio::test]
async fn the_versions_of_the_services_are_known_while_they_are_connected() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let runner = box_with_8(dir.path()).await;
    let now = status(dir.path()).await;
    assert_eq!(now.version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
    assert_eq!(now.runners[0].version.as_deref(), Some("0.1.0"));
    drop(runner);
    let now = until(dir.path(), |s| !s.runners[0].online).await;
    assert_eq!(now.runners[0].version, None);
}

#[tokio::test]
async fn second_runner_with_a_connected_name_is_refused() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let mut second = Peer::connect(dir.path()).await;
    let request = Request::RunnerHello(hello("box", 2));
    match second.request(request).await {
        Response::Error { code, message } => {
            assert_eq!(code, "runner_name");
            assert!(message.contains("box"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    assert!(second.next::<Value>().await.is_none());
    let runners = status(dir.path()).await.runners;
    assert_eq!((runners.len(), runners[0].slots), (1, 8));
    assert!(runners[0].online);
    let (_c, run) = submitted(dir.path(), submit("app", 1)).await;
    assert_eq!(first.start().await.0, run);
}

#[tokio::test]
async fn stale_socket_file_is_replaced_but_a_live_coordinator_is_not() {
    let dir = state_dir();
    drop(std::os::unix::net::UnixListener::bind(socket(dir.path())).unwrap());
    assert!(socket(dir.path()).exists());
    let coordinator = Coordinator::start(dir.path()).await;

    let second = serve_until(dir.path(), fast(), Vec::new(), std::future::pending());
    let error = tokio::time::timeout(PATIENCE, second)
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("already running"), "{error}");
    status(dir.path()).await;
    coordinator.stop().await;
    assert!(!socket(dir.path()).exists());

    // Whoever listens there is left alone, even without the lock.
    let other = std::os::unix::net::UnixListener::bind(socket(dir.path())).unwrap();
    let second = serve_until(dir.path(), fast(), Vec::new(), std::future::pending());
    assert!(second.await.is_err());
    drop(other);
    std::fs::remove_file(socket(dir.path())).unwrap();
    std::fs::write(socket(dir.path()), "a file of somebody").unwrap();
    let second = serve_until(dir.path(), fast(), Vec::new(), std::future::pending());
    assert!(second.await.is_err());
    assert!(socket(dir.path()).exists());
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// Every file of the state directory that contains `text`.
fn files_with(dir: &Path, text: &str) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let Ok(bytes) = std::fs::read(&path) else {
            continue; // the socket
        };
        if bytes.windows(text.len()).any(|w| w == text.as_bytes()) {
            found.push(path.file_name().unwrap().to_string_lossy().into_owned());
        }
    }
    found
}

#[tokio::test]
async fn socket_is_0600_and_env_is_absent_from_snapshot_events_and_db_after_start() {
    let outer = state_dir();
    let dir = outer.path().join("state");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let coordinator = Coordinator::start(&dir).await;
    assert_eq!(mode(&dir), 0o700);
    assert_eq!(mode(&socket(&dir)), 0o600);

    let (mut events, _) = subscribe(&dir).await;
    let secret = Submit {
        env: BTreeMap::from([("TOKEN".into(), SECRET.into())]),
        ..owned(submit("app", 1))
    };
    let (mut client, run) = submitted(&dir, secret).await;
    // It waits for a runner, so a restart must still find it.
    assert!(!files_with(&dir, SECRET).is_empty());
    for name in ["diwork.db", "diwork.db-wal", "diwork.db-shm"] {
        assert_eq!(mode(&dir.join(name)), 0o600, "{name}");
    }
    let mut runner = box_with_8(&dir).await;
    let (_, given, _) = runner.start().await;
    assert_eq!(given.env["TOKEN"], SECRET);
    runner.started(&run).await;
    let mut shown = String::new();
    loop {
        let message: Value = client.recv().await;
        shown += &message.to_string();
        if message["state"] == "running" {
            break;
        }
    }
    assert_eq!(files_with(&dir, SECRET), Vec::<String>::new());
    shown += &serde_json::to_string(&status(&dir).await).unwrap();
    loop {
        let event = events.event().await;
        shown += &serde_json::to_string(&event).unwrap();
        if kind(&event) == "run.started" {
            break;
        }
    }
    assert!(
        !shown.contains(SECRET) && !shown.contains("TOKEN"),
        "{shown}"
    );
    coordinator.stop().await;
    assert_eq!(files_with(&dir, SECRET), Vec::<String>::new());
}

#[tokio::test]
async fn a_reader_of_the_database_holds_up_nobody() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let secret = Submit {
        env: BTreeMap::from([("TOKEN".into(), SECRET.into())]),
        ..submit("app", 1)
    };
    let (_c, run) = submitted(dir.path(), secret).await;
    let reader = rusqlite::Connection::open(dir.path().join("diwork.db")).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let count = "SELECT count(*) FROM env";
    let envs: i64 = reader.query_row(count, [], |r| r.get(0)).unwrap();
    assert_eq!(envs, 1);

    // The environment goes, but the reader still needs the old pages.
    let mut runner = box_with_8(dir.path()).await;
    runner.start().await;
    runner.started(&run).await;
    until_state(dir.path(), &run, RunState::Running).await;
    let begun = tokio::time::Instant::now();
    for i in 0..10 {
        submitted(dir.path(), submit(&format!("p{i}"), 8)).await;
        status(dir.path()).await;
    }
    // One wait of a second for each of them would take far longer.
    let took = begun.elapsed();
    assert!(took < Duration::from_secs(3), "{took:?}");
    assert!(!files_with(dir.path(), SECRET).is_empty());

    reader.execute_batch("COMMIT").unwrap();
    let gone = async {
        while !files_with(dir.path(), SECRET).is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(PATIENCE, gone).await.unwrap();
}

#[tokio::test]
async fn an_unreadable_request_gets_one_error_without_its_content() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut wrong = serde_json::to_value(ClientRequest::from(Request::Submit(Box::new(submit(
        "app", 1,
    )))))
    .unwrap();
    wrong["env"] = json!(SECRET);
    for (line, expected) in [
        (format!("{{\"env\":\"{SECRET}"), "bad_request"),
        (wrong.to_string(), "bad_request"),
        (json!({"type": SECRET}).to_string(), "bad_request"),
        (json!([SECRET]).to_string(), "bad_request"),
        (
            json!({"api":2,"type":"status"}).to_string(),
            "unsupported_api",
        ),
    ] {
        let mut peer = Peer::connect(dir.path()).await;
        let line = format!("{line}\n{{\"type\":\"status\"}}\n");
        peer.writer.write_all(line.as_bytes()).await.unwrap();
        let answer: Value = peer.recv().await;
        assert_eq!(
            (&answer["type"], &answer["code"]),
            (&json!("error"), &json!(expected))
        );
        assert!(!answer.to_string().contains(SECRET), "{answer}");
        assert!(peer.next::<Value>().await.is_none(), "{line}");
    }
    assert!(status(dir.path()).await.runs.is_empty());
}

#[tokio::test]
async fn requests_that_make_no_sense_are_answered_with_an_error() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut peer = Peer::connect(dir.path()).await;
    let relative = Submit {
        dir: "work".into(),
        ..submit("app", 1)
    };
    let mut nothing_there = submit("app", 1);
    nothing_there.task.weight_on = [("box".into(), 0)].into();
    let boxed = |s| Request::Submit(Box::new(s));
    let unknown = || "r-00000000".to_string();
    // One connection serves them all.
    for (request, expected) in [
        (boxed(submit("app", 0)), "invalid_submit"),
        (boxed(nothing_there), "invalid_submit"),
        (boxed(relative.clone()), "invalid_submit"),
        (Request::Why(Box::new(relative)), "invalid_submit"),
        (Request::Cancel { run: unknown() }, "unknown_run"),
        (
            Request::Attach {
                run: unknown(),
                owner: true,
                offset: 0,
            },
            "unknown_run",
        ),
        (
            Request::Logs {
                run: unknown(),
                offset: 0,
                follow: true,
            },
            "unknown_run",
        ),
        (
            Request::Drain {
                runner: "attic".into(),
                on: true,
            },
            "unknown_runner",
        ),
    ] {
        match peer.request(request).await {
            Response::Error { code, .. } => assert_eq!(code, expected),
            other => panic!("{other:?}"),
        }
    }
    assert!(status(dir.path()).await.runs.is_empty());
}

#[tokio::test]
async fn why_shows_the_decision_and_queues_nothing() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let why = |weight| Request::Why(Box::new(submit("app", weight)));
    let mut answer = ask(dir.path(), why(8)).await;
    // The first report may still be on its way.
    let begun = tokio::time::Instant::now();
    while matches!(&answer, Response::Why { runner: None, .. }) {
        assert!(begun.elapsed() < PATIENCE, "{answer:?}");
        answer = ask(dir.path(), why(8)).await;
    }
    assert!(matches!(answer, Response::Why { runner: Some(r), .. } if r == "box"));
    submitted(dir.path(), submit("other", 5)).await;
    runner.start().await;
    match ask(dir.path(), why(4)).await {
        Response::Why { runner, reason } => {
            assert_eq!(runner, None);
            assert_eq!(reason, "box: 3 of 4 slots free");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(status(dir.path()).await.runs.len(), 1);
    runner.silent().await;
}

// --- output --------------------------------------------------------------

/// Answers one `ReadLog` from a real log file.
async fn answer_read(runner: &mut Peer, log: &Path) {
    let order = runner.recv().await;
    reply(runner, log, order).await;
}

async fn reply(runner: &mut Peer, log: &Path, order: ToRunner) {
    let ToRunner::ReadLog {
        req, offset, max, ..
    } = order
    else {
        panic!("not a read");
    };
    assert_eq!(max, 256 * 1024);
    let (records, next, error) = match read_from(log, offset, max) {
        Ok((records, next)) => (records, next, None),
        Err(e) => (Vec::new(), offset, Some(e.to_string())),
    };
    let eof = next == std::fs::metadata(log).unwrap().len();
    runner
        .send(&FromRunner::LogChunk {
            req,
            records,
            next,
            eof,
            error,
        })
        .await;
}

/// Reads up to `LogEnd`. Every piece must start where the one before ended.
async fn output(peer: &mut Peer, mut at: u64) -> (Vec<(Stream, Vec<u8>)>, Vec<u64>) {
    let (mut pieces, mut positions) = (Vec::new(), vec![at]);
    loop {
        match peer.recv().await {
            Response::Log {
                offset,
                next,
                stream,
                data_b64,
            } => {
                assert_eq!(offset, at);
                at = next;
                positions.push(at);
                pieces.push((stream, STANDARD.decode(data_b64).unwrap()));
            }
            Response::Run(_) => {}
            Response::LogEnd => return (pieces, positions),
            other => panic!("{other:?}"),
        }
    }
}

#[tokio::test]
async fn the_owner_gets_the_output_and_then_the_result() {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    runner.start().await;
    runner.started(&run).await;
    let mut writer = LogWriter::create(&log).unwrap();
    answer_read(&mut runner, &log).await;
    let first = b"\xff\0 not text".to_vec();
    let len = writer.append(Stream::Out, &first).unwrap();
    let grew = |len| FromRunner::LogGrew {
        run: run.clone(),
        len,
    };
    runner.send(&grew(len)).await;
    answer_read(&mut runner, &log).await;
    // Live: it is there before the run ends.
    loop {
        match client.recv().await {
            Response::Log { data_b64, .. } => {
                assert_eq!(STANDARD.decode(data_b64).unwrap(), first);
                break;
            }
            Response::Run(_) => {}
            other => panic!("{other:?}"),
        }
    }
    // More than one piece, written right before the end.
    let long: Vec<u8> = (0..600_000).map(|i| i as u8).collect();
    let all = writer.append(Stream::Err, &long).unwrap();
    runner.finished(&run, Some(7), None).await;
    let serve = async {
        loop {
            answer_read(&mut runner, &log).await;
        }
    };
    let (pieces, positions) = tokio::select! {
        got = output(&mut client, len) => got,
        _ = serve => unreachable!(),
    };
    assert!(pieces.iter().all(|p| p.0 == Stream::Err));
    assert!(pieces.into_iter().flat_map(|p| p.1).eq(long));
    assert_eq!(positions.last(), Some(&all));
    let Response::Run(result) = client.recv().await else {
        panic!()
    };
    assert_eq!(result.state, RunState::Finished);
    assert_eq!(result.exit_code, Some(7));
    // The connection is free for the next request.
    let answer = client.request(Request::Status).await;
    assert!(matches!(answer, Response::Snapshot(_)));

    // Coming back in the middle repeats nothing.
    let middle = positions[positions.len() - 2];
    let mut again = Peer::connect(dir.path()).await;
    let attach = Request::Attach {
        run: run.clone(),
        owner: true,
        offset: middle,
    };
    again.send(&ClientRequest::from(attach)).await;
    answer_read(&mut runner, &log).await;
    let (pieces, _) = output(&mut again, middle).await;
    assert_eq!(pieces.len(), 1);
}

#[tokio::test]
async fn logs_of_a_run_that_left_the_snapshot_are_still_there() {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let timing = Timing {
        keep_ended: Duration::ZERO,
        ..fast()
    };
    let coordinator = Coordinator::start_with(dir.path(), timing).await;
    let mut first = box_with_8(dir.path()).await;
    let (_c, run) = submitted(dir.path(), submit("app", 1)).await;
    first.start().await;
    first.started(&run).await;
    let mut writer = LogWriter::create(&log).unwrap();
    writer.append(Stream::Out, b"one").unwrap();
    let end = writer.append(Stream::Err, b"two").unwrap();
    first.finished(&run, Some(0), None).await;
    until(dir.path(), |s| s.runs.is_empty()).await;
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;

    let logs = |offset| {
        ClientRequest::from(Request::Logs {
            run: run.clone(),
            offset,
            follow: true,
        })
    };
    let mut client = Peer::connect(dir.path()).await;
    client.send(&logs(0)).await;
    let answer: Response = client.recv().await;
    assert!(matches!(answer, Response::Error { code, .. } if code == "runner_offline"));

    let mut second = box_with_8(dir.path()).await;
    client.send(&logs(0)).await;
    answer_read(&mut second, &log).await;
    let (pieces, positions) = output(&mut client, 0).await;
    let expected = [
        (Stream::Out, b"one".to_vec()),
        (Stream::Err, b"two".to_vec()),
    ];
    assert_eq!(pieces, expected);
    assert_eq!(positions[2], end);
    // From the second record, and from the middle of one.
    client.send(&logs(positions[1])).await;
    answer_read(&mut second, &log).await;
    assert_eq!(output(&mut client, positions[1]).await.0, expected[1..]);
    client.send(&logs(1)).await;
    answer_read(&mut second, &log).await;
    let answer: Response = client.recv().await;
    assert!(matches!(answer, Response::Error { code, .. } if code == "log"));
}

#[tokio::test]
async fn output_continues_when_the_runner_is_back() {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    first.start().await;
    first.started(&run).await;
    // It goes away with a request unanswered.
    let request: ToRunner = first.recv().await;
    assert!(matches!(request, ToRunner::ReadLog { .. }));
    drop(first);
    let mut writer = LogWriter::create(&log).unwrap();
    writer.append(Stream::Out, b"meanwhile").unwrap();
    let mut second = runner(
        dir.path(),
        RunnerHello {
            finished: vec![ended(&run, Some(0))],
            ..hello("box", 8)
        },
    )
    .await;
    answer_read(&mut second, &log).await;
    let (pieces, _) = output(&mut client, 0).await;
    assert_eq!(pieces, [(Stream::Out, b"meanwhile".to_vec())]);
    client.run_in(RunState::Finished).await;
}

#[tokio::test]
async fn who_follows_a_run_hears_that_its_runner_is_away_and_back() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    first.start().await;
    first.started(&run).await;
    assert!(!client.run_in(RunState::Running).await.runner_offline);
    drop(first);
    assert!(client.run_in(RunState::Running).await.runner_offline);
    assert!(info(dir.path(), &run).await.runner_offline);
    let hello = RunnerHello {
        active: vec![run.clone()],
        ..hello("box", 8)
    };
    let _second = runner(dir.path(), hello).await;
    assert!(!client.run_in(RunState::Running).await.runner_offline);
    assert!(!info(dir.path(), &run).await.runner_offline);
}

/// Shorter than a moment.
fn impatient() -> Timing {
    Timing {
        restart_grace: MOMENT / 3,
        ..fast()
    }
}

#[tokio::test]
async fn output_of_an_ended_run_waits_for_its_runner_as_long_as_it_takes() {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let _coordinator = Coordinator::start_with(dir.path(), impatient()).await;
    let mut first = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    first.start().await;
    first.started(&run).await;
    let request: ToRunner = first.recv().await;
    assert!(matches!(request, ToRunner::ReadLog { .. }));
    first.finished(&run, Some(3), None).await;
    until_state(dir.path(), &run, RunState::Finished).await;
    drop(first);
    // The result is known. That it is not the last word is known as well.
    let ended = client.run_in(RunState::Finished).await;
    assert_eq!((ended.exit_code, ended.runner_offline), (Some(3), true));
    client.silent().await;

    let mut writer = LogWriter::create(&log).unwrap();
    writer.append(Stream::Out, b"late").unwrap();
    let mut second = box_with_8(dir.path()).await;
    answer_read(&mut second, &log).await;
    let (pieces, _) = output(&mut client, 0).await;
    assert_eq!(pieces, [(Stream::Out, b"late".to_vec())]);
    let last = client.run_in(RunState::Finished).await;
    assert_eq!((last.exit_code, last.runner_offline), (Some(3), false));
}

#[tokio::test]
async fn a_connected_runner_that_does_not_send_the_output_is_not_waited_for() {
    let dir = state_dir();
    let _coordinator = Coordinator::start_with(dir.path(), impatient()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    runner.start().await;
    runner.started(&run).await;
    client.run_in(RunState::Running).await;
    // While it is running, the output may still come.
    client.silent().await;
    runner.finished(&run, Some(0), None).await;
    let answer: Response = client.recv().await;
    assert!(matches!(answer, Response::Error { code, .. } if code == "log"));
    assert_eq!(client.recv::<Response>().await, Response::LogEnd);
    client.run_in(RunState::Finished).await;
}

#[tokio::test]
async fn a_log_that_could_not_be_written_whole_is_said_to_miss_output() {
    // What the reason says does not matter.
    said_to_miss_output(json!({"incomplete": true}), true).await;
    let reason = json!({"reason": "its log is not complete: disk full"});
    said_to_miss_output(reason, false).await;
}

async fn said_to_miss_output(ending: Value, expected: bool) {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    runner.start().await;
    runner.started(&run).await;
    let mut writer = LogWriter::create(&log).unwrap();
    writer.append(Stream::Out, b"some").unwrap();
    answer_read(&mut runner, &log).await;
    let mut finished = json!({"type": "finished", "run": run, "exit_code": 0, "duration_s": 1.5});
    let fields = finished.as_object_mut().unwrap();
    fields.extend(ending.as_object().unwrap().clone());
    runner.send(&finished).await;
    answer_read(&mut runner, &log).await;
    assert_eq!(error_before_the_end(&mut client).await, expected);

    // It is still known after a restart.
    coordinator.stop().await;
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let mut client = Peer::connect(dir.path()).await;
    let attach = Request::Attach {
        run,
        owner: false,
        offset: 0,
    };
    client.send(&ClientRequest::from(attach)).await;
    answer_read(&mut runner, &log).await;
    assert_eq!(error_before_the_end(&mut client).await, expected);
}

async fn error_before_the_end(client: &mut Peer) -> bool {
    let mut error = false;
    loop {
        match client.recv().await {
            Response::Error { code, .. } => {
                assert_eq!(code, "log");
                error = true;
            }
            Response::LogEnd => break,
            _ => {}
        }
    }
    client.run_in(RunState::Finished).await;
    error
}

#[tokio::test]
async fn output_that_was_read_to_its_end_is_not_waited_for() {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let _coordinator = Coordinator::start_with(dir.path(), Timing::default()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (mut client, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    runner.start().await;
    runner.started(&run).await;
    let mut writer = LogWriter::create(&log).unwrap();
    writer.append(Stream::Out, b"all").unwrap();
    answer_read(&mut runner, &log).await;
    // It ends the run and then itself, without answering anything more.
    runner.finished(&run, None, Some("stopped")).await;
    drop(runner);
    let begin = tokio::time::Instant::now();
    let (pieces, _) = output(&mut client, 0).await;
    assert_eq!(pieces, [(Stream::Out, b"all".to_vec())]);
    client.run_in(RunState::Cancelled).await;
    assert!(begin.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn a_client_that_stops_reading_holds_up_nobody() {
    let dir = state_dir();
    let log = dir.path().join("test.log");
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (stuck, run) = submitted(dir.path(), owned(submit("app", 1))).await;
    runner.start().await;
    runner.started(&run).await;
    let mut writer = LogWriter::create(&log).unwrap();
    writer.append(Stream::Out, &vec![b'x'; 20_000_000]).unwrap();
    // Read a few times and never again, because the client does not take it. How often
    // depends on how much the socket keeps, which is more on Linux.
    let mut pieces = 0;
    while let Ok(order) = tokio::time::timeout(MOMENT, runner.recv::<ToRunner>()).await {
        reply(&mut runner, &log, order).await;
        pieces += 1;
        assert!(pieces < 40, "it reads all of it");
    }
    assert!(pieces > 0);
    let (_c, other) = submitted(dir.path(), submit("other", 1)).await;
    assert_eq!(runner.start().await.0, other);
    status(dir.path()).await;
    // Its end is still noticed.
    drop(stuck);
    let message: ToRunner = runner.recv().await;
    assert!(matches!(message, ToRunner::Kill { run: r, .. } if r == run));
}

impl Sim {
    fn nested(&mut self, run: &str, id: &str, dir: &str) -> Vec<Effect> {
        let used = UsedDir {
            origin: "box".into(),
            dir: format!("/work/{dir}").into(),
        };
        let (run, id) = (run.into(), id.into());
        self.apply(Input::Nested {
            run,
            nested: Nested { id, used },
        })
    }

    fn nest_ended(&mut self, run: &str, id: &str) -> Vec<Effect> {
        let (run, id) = (run.into(), id.into());
        self.apply(Input::NestEnded { run, id })
    }

    /// The runner is back after a restart, with this run.
    fn back_with(&mut self, run: &str) {
        self.apply(Input::RunnerUp(RunnerHello {
            active: vec![run.into()],
            ..hello("box", 8)
        }));
        self.report(calm());
    }
}

#[test]
fn a_directory_is_in_use_until_the_last_nested_command_there_has_ended() {
    let mut sim = Sim::with_box();
    let outer = sim.submit(submit("app", 1));
    let stored = |effects: &[Effect], run: &str| effects.contains(&Effect::Persist(run.into()));
    assert!(stored(&sim.nested(&outer, "a", "lib"), &outer));
    sim.nested(&outer, "b", "lib");
    // It takes the directory and nothing else.
    assert_eq!(sim.state.snapshot().runners[0].used, 1);
    let next = sim.submit(submit("lib", 1));
    let elsewhere = sim.submit(Submit {
        origin: "attic".into(),
        ..submit("lib", 1)
    });
    assert_eq!(sim.state_of(&elsewhere), RunState::Assigned);
    let reason = format!("directory in use by {outer} on box");
    assert_eq!(sim.info(&next).waiting_for, Some(reason));
    sim.nest_ended(&outer, "a");
    // Said twice, as when the answer was lost.
    sim.nest_ended(&outer, "a");
    assert_eq!(sim.state_of(&next), RunState::Queued);
    assert!(stored(&sim.nest_ended(&outer, "b"), &outer));
    assert_eq!(sim.state_of(&next), RunState::Assigned);
}

#[test]
fn over_a_restart_a_directory_stays_in_use_however_long_it_takes() {
    let mut sim = Sim::with_box();
    let outer = sim.submit(submit("app", 1));
    sim.nested(&outer, "a", "lib");
    sim.nested(&outer, "b", "lib");
    sim.restart();
    sim.back_with(&outer);
    let next = sim.submit(submit("lib", 1));
    sim.nest_ended(&outer, "a");
    sim.after(3600);
    assert_eq!(sim.state_of(&next), RunState::Queued);
    sim.nest_ended(&outer, "b");
    assert_eq!(sim.state_of(&next), RunState::Assigned);
}

#[test]
fn any_end_of_the_outer_run_frees_the_directories_inside_of_it() {
    for (exit_code, state) in [
        (Some(0), RunState::Finished),
        (None, RunState::Cancelled),
        (None, RunState::Lost),
    ] {
        let mut sim = Sim::with_box();
        let outer = sim.submit(submit("app", 1));
        sim.nested(&outer, "a", "lib");
        let next = sim.submit(submit("lib", 1));
        if state == RunState::Lost {
            sim.apply(Input::RunnerDown("box".into()));
            // It has a chance to come back with it.
            assert_eq!(sim.state_of(&next), RunState::Queued);
            sim.apply(Input::RunnerUp(hello("box", 8)));
            sim.report(calm());
        } else {
            sim.apply(Input::Cancel(outer.clone()));
            assert_eq!(sim.state_of(&next), RunState::Queued);
            sim.apply(Input::Finished {
                runner: "box".into(),
                ended: ended(&outer, exit_code),
            });
        }
        assert_eq!(sim.state_of(&outer), state);
        assert_eq!(sim.state_of(&next), RunState::Assigned);
        sim.nest_ended(&outer, "a");
    }
}

#[tokio::test]
async fn a_nested_command_is_refused_where_another_run_is() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (_c, app) = submitted(dir.path(), submit("app", 1)).await;
    runner.start().await;
    let (_c, lib) = submitted(dir.path(), submit("lib", 1)).await;
    runner.start().await;
    let (_c, waits) = submitted(dir.path(), submit("app", 1)).await;
    let nest = |run: &str, dir: &str| Request::Nest {
        run: run.into(),
        id: format!("{run} in {dir}"),
        origin: "box".into(),
        dir: dir.into(),
        why: false,
    };
    let mut nested = Peer::connect(dir.path()).await;
    for (run, dir, code) in [
        (&*app, "/work/lib", "directory_in_use"),
        (&waits, "/work/tool", "not_running"),
        ("r-00000000", "/work/tool", "unknown_run"),
        (&app, "work/tool", "invalid_submit"),
    ] {
        match nested.request(nest(run, dir)).await {
            Response::Error { code: got, message } => {
                assert_eq!(got, code);
                assert!(code != "directory_in_use" || message.contains(&lib));
            }
            other => panic!("{other:?}"),
        }
    }
    // Its own directory, another one, and that one from another run.
    assert_eq!(nested.request(nest(&app, "/work/app")).await, Response::Ok);
    assert_eq!(nested.request(nest(&app, "/work/tool")).await, Response::Ok);
    let refused = ask(dir.path(), nest(&lib, "/work/tool")).await;
    assert!(matches!(refused, Response::Error { message, .. } if message.contains(&app)));
    // Closing the connection gives nothing back.
    drop(nested);
    tokio::time::sleep(MOMENT).await;
    let refused = ask(dir.path(), nest(&lib, "/work/tool")).await;
    assert!(matches!(refused, Response::Error { .. }));
    let end = |run: &str| Request::NestEnd {
        run: run.into(),
        id: format!("{app} in /work/tool"),
    };
    for run in [&*lib, "r-00000000", &*app, &*app] {
        assert_eq!(ask(dir.path(), end(run)).await, Response::Ok);
    }
    // Asking takes nothing.
    let why = Request::Nest {
        run: app.clone(),
        id: "why".into(),
        origin: "box".into(),
        dir: "/work/tool".into(),
        why: true,
    };
    assert_eq!(ask(dir.path(), why).await, Response::Ok);
    let taken = nest(&lib, "/work/tool");
    assert_eq!(ask(dir.path(), taken).await, Response::Ok);
}

#[tokio::test]
async fn a_hold_ends_with_its_connection_and_a_nested_command_does_not() {
    let dir = state_dir();
    let _coordinator = Coordinator::start(dir.path()).await;
    let mut runner = box_with_8(dir.path()).await;
    let (_c, app) = submitted(dir.path(), submit("app", 1)).await;
    runner.start().await;
    // Both over the same connection.
    let mut peer = Peer::connect(dir.path()).await;
    let hold = Request::Hold {
        runners: vec!["box".into()],
    };
    assert_eq!(peer.request(hold).await, Response::Ok);
    // It starts nothing new on the runner.
    let nest = Request::Nest {
        run: app.clone(),
        id: "1".into(),
        origin: "box".into(),
        dir: "/work/tool".into(),
        why: false,
    };
    assert_eq!(peer.request(nest).await, Response::Ok);
    let (_c, tool) = submitted(dir.path(), submit("tool", 1)).await;
    let (_c, lib) = submitted(dir.path(), submit("lib", 1)).await;
    let held = until(dir.path(), |s| s.runners[0].blocked.is_some()).await;
    assert_eq!(held.runners[0].used, 1);
    for run in &held.runs[1..] {
        assert_eq!(run.state, RunState::Queued);
    }
    drop(peer);
    // Only the directory is still in use.
    assert_eq!(runner.start().await.0, lib);
    let reason = format!("directory in use by {app} on box");
    let is_waiting = |s: &Snapshot| s.runs[1].waiting_for.as_ref() == Some(&reason);
    let now = until(dir.path(), is_waiting).await;
    assert_eq!((&now.runs[1].run, &now.runners[0].blocked), (&tool, &None));
    let end = Request::NestEnd {
        run: app,
        id: "1".into(),
    };
    assert_eq!(ask(dir.path(), end).await, Response::Ok);
    assert_eq!(runner.start().await.0, tool);
}

// --- cleanup -------------------------------------------------------------

#[tokio::test]
async fn every_runner_cleans_up_and_who_cannot_is_named() {
    let dir = state_dir();
    let coordinator = Coordinator::start(dir.path()).await;
    let mut first = box_with_8(dir.path()).await;
    let gone = runner(dir.path(), hello("attic", 8)).await;
    let mut leaves = runner(dir.path(), hello("cellar", 8)).await;
    drop(gone);
    let mut client = Peer::connect(dir.path()).await;
    let request = Request::Cleanup {
        older_than_s: 60,
        dry_run: true,
    };
    client.send(&ClientRequest::from(request)).await;
    let cleaned = |runner: &str, logs, error: Option<&str>| Cleaned {
        runner: runner.into(),
        logs,
        copies: 0,
        bytes: logs * 10,
        error: error.map(Into::into),
    };
    let ToRunner::Cleanup {
        req,
        older_than_s: 60,
        dry_run: true,
        ..
    } = first.order().await
    else {
        panic!("not a cleanup");
    };
    let answer = FromRunner::Cleaned {
        req,
        cleaned: cleaned("box", 3, None),
    };
    first.send(&answer).await;
    assert!(matches!(leaves.order().await, ToRunner::Cleanup { .. }));
    drop(leaves);
    let Response::Cleanup { mut runners } = client.recv().await else {
        panic!("not the answer");
    };
    runners.sort_by(|a, b| a.runner.cmp(&b.runner));
    let expected = [
        cleaned("attic", 0, Some("not connected")),
        cleaned("box", 3, None),
        cleaned("cellar", 0, Some("not connected")),
    ];
    assert_eq!(runners, expected);
    // The connection goes on.
    let answer = client.request(Request::Status).await;
    assert!(matches!(answer, Response::Snapshot(_)));
    coordinator.stop().await;
}

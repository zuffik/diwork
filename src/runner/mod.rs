//! What runs on this machine: its processes, the slots they take and its health.
//! And the runs themselves: starting them, ending them and keeping their output.
//!
//! `serve` is the service that joins it all and talks to the coordinator. One
//! task, `Service`, decides everything. What takes long is done by others, which
//! report back with an `Event`.

mod awake;
pub mod exec;
pub mod external;
pub mod health;
mod leftovers;
mod link;
mod machine;
pub mod procs;
pub mod runlog;
mod trouble;

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::{Context, bail, ensure};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};

use crate::config::RunnerConfig;
use crate::paths;
use crate::proto::{
    FinishedRun, FromRunner, LogRecord, RUNNER_PROTOCOL, RunId, RunnerHello, RunnerPublic,
    RunnerReport, Submit, ToRunner,
};
use crate::scheduler::{Active, Outcome, Queued, RunnerView, decide};
use awake::Awake;
use exec::{Exit, Running};
use health::{CalmHealth, Health, SystemHealth};
use leftovers::{RunsFile, end_leftovers};
use link::{Limits, Link, stopped};
use machine::Machine;
use procs::{FakeProcs, ProcSource, SystemProcs};
use runlog::read_from;
use trouble::Trouble;

/// What the processes of a run get between SIGTERM and SIGKILL.
const GRACE: Duration = Duration::from_secs(10);
/// How long the runner may take to end its runs when it has to end itself.
const STOP_WITHIN: Duration = Duration::from_secs(14);
/// A state is sent at least this often.
const STATE_EVERY: Duration = Duration::from_secs(10);
/// The end of a run is not acknowledged, so it is repeated for this long.
const REPEAT_FINISHED: Duration = Duration::from_secs(10 * 60);
/// The growth of a log is announced at most this often.
const GREW_EVERY: Duration = Duration::from_millis(50);
/// The most of a log in one message, except for a single longer record.
const MAX_LOG_READ: u32 = 1024 * 1024;

/// Where `serve` looks: at this machine, or for tests at the processes in the
/// file that `DIWORK_TEST_PROCS` names.
pub fn sources(cfg: &RunnerConfig) -> (Box<dyn ProcSource>, Box<dyn Health>) {
    match std::env::var_os("DIWORK_TEST_PROCS") {
        Some(file) => {
            let file = PathBuf::from(file);
            eprintln!(
                "diwork: DIWORK_TEST_PROCS is set: the processes come from {}, not from this machine",
                file.display()
            );
            (Box::new(FakeProcs(file)), Box::new(CalmHealth))
        }
        None => (
            Box::new(SystemProcs::new(&cfg.external)),
            Box::new(SystemHealth::default()),
        ),
    }
}

/// Runs the runner until it is told to end by SIGTERM or SIGINT. Its runs end
/// with it.
pub async fn serve(
    cfg: RunnerConfig,
    state_dir: &Path,
    procs: Box<dyn ProcSource>,
    health: Box<dyn Health>,
) -> anyhow::Result<()> {
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let stop = async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
    };
    serve_until(cfg, state_dir, procs, health, stop).await
}

/// `serve` with its own end, for tests.
#[doc(hidden)]
pub async fn serve_until(
    cfg: RunnerConfig,
    state_dir: &Path,
    procs: Box<dyn ProcSource>,
    health: Box<dyn Health>,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    ensure!(
        cfg.coordinator == "unix",
        "`coordinator` must be \"unix\", other machines are not supported yet"
    );
    let logs = state_dir.join("logs");
    for dir in [state_dir, &logs] {
        paths::private_dir(dir).with_context(|| format!("cannot use {}", dir.display()))?;
    }
    // Another runner would take the runs of this one for leftovers.
    let Some(_lock) = paths::lock(&state_dir.join("runner.lock"))? else {
        bail!("a runner is already running");
    };

    let mut stop = pin!(stop);
    let file = RunsFile::new(state_dir.join("runs.json"));
    let leftovers = file.load();
    let ended = tokio::select! {
        ended = end_leftovers(&leftovers, GRACE) => ended,
        // The file stays, so the next one goes on with it.
        _ = &mut stop => return Ok(()),
    };

    let cfg = Arc::new(cfg);
    let machine = Arc::new(Machine::new(cfg.clone(), procs, health, file));
    let mut tasks = JoinSet::new();
    tasks.spawn(machine.clone().keep_looking());
    let (stopping, stopped) = watch::channel(false);
    let (sender, events) = mpsc::channel(64);
    let service = Service {
        cfg,
        logs,
        socket: state_dir.join("diwork.sock"),
        machine,
        tasks,
        events: sender,
        pending: VecDeque::new(),
        starting: None,
        active: BTreeMap::new(),
        finished: ended.into_iter().map(Finished::new).collect(),
        link: None,
        retry_at: Instant::now(),
        last_state: None,
        link_trouble: Trouble::default(),
        limits: Limits {
            stopped,
            deadline: None,
        },
    };
    let stop = async {
        stop.await;
        stopping.send_replace(true);
        std::future::pending().await
    };
    tokio::select! {
        _ = service.run(events) => Ok(()),
        never = stop => never,
    }
}

struct Service {
    cfg: Arc<RunnerConfig>,
    logs: PathBuf,
    socket: PathBuf,
    machine: Arc<Machine>,
    /// Ended along with the service.
    tasks: JoinSet<()>,
    events: mpsc::Sender<Event>,
    /// Runs to start, one after another: whether one fits depends on those before.
    pending: VecDeque<Start>,
    starting: Option<Starting>,
    active: BTreeMap<RunId, ActiveRun>,
    finished: Vec<Finished>,
    link: Option<Link>,
    /// When to connect again.
    retry_at: Instant,
    /// The last report that was sent on this connection, and when.
    last_state: Option<(RunnerReport, Instant)>,
    link_trouble: Trouble,
    limits: Limits,
}

struct Start {
    run: RunId,
    submit: Box<Submit>,
    weight: u32,
}

/// The run that is being checked and started right now.
struct Starting {
    run: RunId,
    slot: Active,
    /// Set to keep it from starting. It may be too late for that.
    cancelled: Arc<AtomicBool>,
    /// Why it is to be ended, if so.
    kill: Option<String>,
}

struct ActiveRun {
    slot: Active,
    kill: mpsc::Sender<String>,
}

struct Finished {
    run: FinishedRun,
    first_sent: Option<Instant>,
}

impl Finished {
    fn new(run: FinishedRun) -> Finished {
        Finished {
            run,
            first_sent: None,
        }
    }
}

enum Event {
    /// `Service::starting` is started or not.
    Settled(Settled),
    Grew {
        run: RunId,
        len: u64,
    },
    /// None when it is not known how, because of a bug.
    Ended {
        run: RunId,
        exit: Option<Exit>,
    },
}

enum Settled {
    Started {
        at: SystemTime,
        running: Running,
        log_len: watch::Receiver<u64>,
    },
    /// It does not fit any more.
    Refused(RunnerReport),
    Cancelled,
    Failed(String),
}

impl Service {
    async fn run(mut self, mut events: mpsc::Receiver<Event>) {
        let mut reports = self.machine.reports();
        // Dropped with the service, whatever ends it.
        let mut awake = Awake::default();
        loop {
            self.start_next();
            awake.set(!self.active.is_empty());
            let settled = self.starting.is_none();
            let stopping = self.limits.deadline;
            if stopping.is_some() && settled && self.active.is_empty() {
                return;
            }
            let state_due = self.last_state.as_ref().map(|(_, at)| *at + STATE_EVERY);
            let now = Instant::now();
            tokio::select! {
                _ = stopped(&mut self.limits.stopped), if stopping.is_none() => self.stop().await,
                _ = sleep_until(stopping.unwrap_or(now)), if stopping.is_some() => {
                    eprintln!("diwork: ending although some processes of runs are still there");
                    return;
                }
                Some(event) = events.recv() => self.happened(event).await,
                message = next(&mut self.link) => match message {
                    Ok(message) => self.told(message).await,
                    Err(why) => self.lose_link(&why),
                },
                Ok(()) = reports.changed() => self.send_state().await,
                _ = sleep_until(state_due.unwrap_or(now)), if state_due.is_some() => {
                    self.send_state().await;
                }
                // A run that is neither active nor finished would count as lost.
                _ = sleep_until(self.retry_at), if self.link.is_none() && settled => {
                    self.connect().await;
                }
            }
        }
    }

    // --- the coordinator ---

    async fn connect(&mut self) {
        self.forget_old_ends();
        let hello = RunnerHello {
            protocol: RUNNER_PROTOCOL,
            version: env!("CARGO_PKG_VERSION").into(),
            config: RunnerPublic::from(&*self.cfg),
            active: self.active.keys().cloned().collect(),
            finished: self.finished.iter().map(|f| f.run.clone()).collect(),
        };
        // Nothing else happens meanwhile, so the hello stays true.
        match Link::open(&self.socket, hello, &mut self.limits).await {
            Ok(link) => {
                self.link = Some(link);
                if self.link_trouble.over() {
                    eprintln!("diwork: connected to the coordinator");
                }
                for finished in &mut self.finished {
                    finished.first_sent.get_or_insert_with(Instant::now);
                }
                // Nothing is given to us before this.
                self.machine.look().await;
                self.send_state().await;
            }
            Err(no) => {
                self.retry_at = Instant::now() + no.retry;
                self.link_trouble.say(no.why);
            }
        }
    }

    fn lose_link(&mut self, why: &str) {
        self.link = None;
        self.last_state = None;
        self.retry_at = Instant::now() + link::RETRY;
        self.link_trouble
            .say(format!("lost the coordinator: {why}"));
    }

    /// Whether the message was sent.
    async fn send(&mut self, message: FromRunner) -> bool {
        let Some(link) = &mut self.link else {
            return false;
        };
        match link.send(&message, &mut self.limits).await {
            Ok(()) => true,
            Err(why) => {
                self.lose_link(&why);
                false
            }
        }
    }

    /// Sends the last report if it is new or due.
    async fn send_state(&mut self) {
        let report = self.machine.reports().borrow().clone();
        let known = self.last_state.as_ref();
        if known.is_some_and(|(last, at)| *last == report && at.elapsed() < STATE_EVERY) {
            return;
        }
        if self.send(FromRunner::State(report.clone())).await {
            self.last_state = Some((report, Instant::now()));
        }
    }

    async fn told(&mut self, message: ToRunner) {
        match message {
            ToRunner::Start {
                run,
                submit,
                weight,
            } => {
                let known = self.active.contains_key(&run)
                    || self.starting.as_ref().is_some_and(|s| s.run == run)
                    || self.pending.iter().any(|s| s.run == run);
                if known {
                    return;
                }
                if self.limits.deadline.is_some() {
                    let report = self.machine.reports().borrow().clone();
                    return self.refuse(run, report).await;
                }
                self.pending.push_back(Start {
                    run,
                    submit,
                    weight,
                });
            }
            ToRunner::Kill { run, reason } => self.kill(&run, reason).await,
            ToRunner::ReadLog {
                req,
                run,
                offset,
                max,
            } => {
                let path = self.log(&run);
                let read = move || read_log(&path?, offset, max.min(MAX_LOG_READ));
                let read = tokio::task::spawn_blocking(read).await;
                let (records, next, eof, error) = match read.unwrap_or_else(|e| Err(e.into())) {
                    Ok((records, next, eof)) => (records, next, eof, None),
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        let error = format!("there is no output of {run}");
                        (Vec::new(), offset, true, Some(error))
                    }
                    Err(e) => (Vec::new(), offset, true, Some(e.to_string())),
                };
                let chunk = FromRunner::LogChunk {
                    req,
                    records,
                    next,
                    eof,
                    error,
                };
                self.send(chunk).await;
            }
        }
    }

    /// Where the output of a run is. The name comes from outside, so it must not
    /// lead anywhere else.
    fn log(&self, run: &str) -> io::Result<PathBuf> {
        let safe = |c: char| c.is_ascii_alphanumeric() || c == '-';
        if run.is_empty() || !run.chars().all(safe) {
            return Err(io::Error::other("this is not the name of a run"));
        }
        Ok(self.logs.join(format!("{run}.log")))
    }

    // --- runs ---

    /// Starts the oldest pending run in the background, unless one is starting.
    fn start_next(&mut self) {
        // Forgets the tasks that have ended.
        while self.tasks.try_join_next().is_some() {}
        if self.starting.is_some() {
            return;
        }
        let Some(start) = self.pending.pop_front() else {
            return;
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        self.starting = Some(Starting {
            run: start.run.clone(),
            slot: Active {
                run: start.run.clone(),
                runner: self.cfg.name.clone(),
                origin: start.submit.origin.clone(),
                dir: start.submit.dir.clone(),
                weight: start.weight,
                locks: start.submit.task.locks.clone(),
            },
            cancelled: cancelled.clone(),
            kill: None,
        });
        let log = self.log(&start.run);
        let active = self.active.values().map(|a| a.slot.clone()).collect();
        let (cfg, machine) = (self.cfg.clone(), self.machine.clone());
        let events = self.events.clone();
        self.tasks.spawn(async move {
            let settled = settle(&cfg, &machine, start, active, log, &cancelled).await;
            // Fails only when the service has ended.
            let _ = events.send(Event::Settled(settled)).await;
        });
    }

    async fn happened(&mut self, event: Event) {
        match event {
            Event::Settled(settled) => {
                if let Some(starting) = self.starting.take() {
                    self.settled(starting, settled).await;
                }
            }
            Event::Grew { run, len } => {
                self.send(FromRunner::LogGrew { run, len }).await;
            }
            Event::Ended { run, exit } => {
                self.active.remove(&run);
                // First what it left behind, then that its slots are free.
                self.machine.forget(&run).await;
                self.send_state().await;
                let ended = match exit {
                    Some(exit) => FinishedRun {
                        run,
                        exit_code: exit.code,
                        reason: exit.reason,
                        duration_s: exit.duration.as_secs_f64(),
                    },
                    None => not_run(run, "internal error of the runner".into()),
                };
                self.finish(ended).await;
            }
        }
    }

    async fn settled(&mut self, starting: Starting, settled: Settled) {
        let Starting {
            run, slot, kill, ..
        } = starting;
        let report = match settled {
            Settled::Started {
                at,
                running,
                log_len,
            } => {
                if let Some(reason) = kill {
                    // The channel is empty, so there is room.
                    let _ = running.kill.try_send(reason);
                }
                let active = ActiveRun {
                    slot,
                    kill: running.kill,
                };
                self.active.insert(run.clone(), active);
                let events = self.events.clone();
                self.tasks
                    .spawn(follow(run.clone(), log_len, running.done, events));
                let at = humantime::format_rfc3339_seconds(at).to_string();
                self.send(FromRunner::Started { run, at }).await;
                return;
            }
            Settled::Failed(why) => return self.finish(not_run(run, why)).await,
            Settled::Refused(report) => report,
            Settled::Cancelled => self.machine.reports().borrow().clone(),
        };
        match kill.filter(|_| self.limits.deadline.is_none()) {
            Some(reason) => self.finish(not_run(run, reason)).await,
            None => self.refuse(run, report).await,
        }
    }

    /// Gives a run back that was not started.
    async fn refuse(&mut self, run: RunId, report: RunnerReport) {
        let refused = FromRunner::Refused {
            run: run.clone(),
            report,
        };
        if !self.send(refused).await {
            // A run can only be given back on the connection it came by.
            let why = "not started: it had to wait again, but the coordinator was away";
            self.finish(not_run(run, why.into())).await;
        }
    }

    async fn finish(&mut self, run: FinishedRun) {
        let message = FromRunner::Finished {
            run: run.run.clone(),
            exit_code: run.exit_code,
            reason: run.reason.clone(),
            duration_s: run.duration_s,
        };
        let first_sent = self.send(message).await.then(Instant::now);
        self.finished.push(Finished { run, first_sent });
        self.forget_old_ends();
    }

    fn forget_old_ends(&mut self) {
        self.finished.retain(|f| {
            let sent = f.first_sent.map(|at| at.elapsed());
            sent.is_none_or(|ago| ago < REPEAT_FINISHED)
        });
    }

    async fn kill(&mut self, run: &str, reason: String) {
        if let Some(active) = self.active.get(run) {
            // Fails when it is already being ended.
            let _ = active.kill.try_send(reason);
        } else if let Some(starting) = self.starting.as_mut().filter(|s| s.run == run) {
            starting.cancelled.store(true, Ordering::SeqCst);
            starting.kill.get_or_insert(reason);
        } else if let Some(i) = self.pending.iter().position(|s| s.run == run) {
            self.pending.remove(i);
            self.finish(not_run(run.into(), reason)).await;
        }
    }

    /// Ends all runs. What has not started yet goes back to the queue.
    async fn stop(&mut self) {
        self.limits.deadline = Some(Instant::now() + STOP_WITHIN);
        let reason = "the runner was stopped";
        for active in self.active.values() {
            let _ = active.kill.try_send(reason.into());
        }
        if let Some(starting) = &mut self.starting {
            starting.cancelled.store(true, Ordering::SeqCst);
            starting.kill.get_or_insert(reason.into());
        }
        let report = self.machine.reports().borrow().clone();
        for start in std::mem::take(&mut self.pending) {
            self.refuse(start.run, report.clone()).await;
        }
    }
}

/// The next message, or never without a connection.
async fn next(link: &mut Option<Link>) -> Result<ToRunner, String> {
    match link {
        Some(link) => link.next().await,
        None => std::future::pending().await,
    }
}

/// Looks at the machine once more and starts the run if it still fits.
async fn settle(
    cfg: &RunnerConfig,
    machine: &Arc<Machine>,
    start: Start,
    active: Vec<Active>,
    log: io::Result<PathBuf>,
    cancelled: &AtomicBool,
) -> Settled {
    if !start.submit.force {
        let report = machine.look().await;
        if !fits(cfg, &report, &start, active) {
            return Settled::Refused(report);
        }
    }
    let started = async {
        let (run, submit) = (&start.run, &start.submit);
        machine.start(run, submit, log?, GRACE, cancelled).await
    };
    match started.await {
        Ok(Some((running, log_len))) => Settled::Started {
            at: SystemTime::now(),
            running,
            log_len,
        },
        Ok(None) => Settled::Cancelled,
        Err(e) => Settled::Failed(format!("could not be started: {e}")),
    }
}

/// Asks the scheduler, as if this were the only runner and the only run waiting.
fn fits(cfg: &RunnerConfig, report: &RunnerReport, start: &Start, mut active: Vec<Active>) -> bool {
    for a in &mut active {
        let observed = report.observed.get(&a.run).copied().unwrap_or(0);
        a.weight = a.weight.max(observed);
    }
    let runner = RunnerView {
        name: cfg.name.clone(),
        online: true,
        // It has decided about that when it gave us the run.
        draining: false,
        slots: cfg.slots,
        priority: cfg.priority,
        capabilities: cfg.capabilities.clone(),
        external: report.external.clone(),
        pressure: report.pressure,
        load_high: report.load_high,
        start_on_memory_warning: cfg.start_on_memory_warning,
        last_assigned: 0,
    };
    let run = Queued {
        run: start.run.clone(),
        origin: start.submit.origin.clone(),
        dir: start.submit.dir.clone(),
        task: start.submit.task.clone(),
        force: false,
        waited: Duration::ZERO,
    };
    let decision = decide(&[run], &[runner], &active).pop();
    matches!(decision, Some((_, Outcome::Assign { .. })))
}

/// Passes on what happens to a run, in order.
async fn follow(
    run: RunId,
    mut log_len: watch::Receiver<u64>,
    done: oneshot::Receiver<Exit>,
    events: mpsc::Sender<Event>,
) {
    // Closed right before the run is done, but the last length still comes.
    while log_len.changed().await.is_ok() {
        let len = *log_len.borrow_and_update();
        let run = run.clone();
        if events.send(Event::Grew { run, len }).await.is_err() {
            return;
        }
        tokio::time::sleep(GREW_EVERY).await;
    }
    let exit = done.await.ok();
    // Fails only when the service has ended.
    let _ = events.send(Event::Ended { run, exit }).await;
}

fn not_run(run: RunId, reason: String) -> FinishedRun {
    FinishedRun {
        run,
        exit_code: None,
        reason: Some(reason),
        duration_s: 0.0,
    }
}

/// Records from `offset`, where the next one starts and whether that was the end.
fn read_log(path: &Path, offset: u64, max: u32) -> io::Result<(Vec<LogRecord>, u64, bool)> {
    let len = std::fs::metadata(path)?.len();
    let (records, next) = read_from(path, offset, max)?;
    // A last line that is not whole counts as nothing.
    let eof = records.is_empty() || next >= len;
    Ok((records, next, eof))
}

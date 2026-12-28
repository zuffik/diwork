//! What runs on this machine: its processes, the slots they take and its health.
//! And the runs themselves: starting them, ending them and keeping their output.
//!
//! `serve` is the service that joins it all and talks to the coordinator. One
//! task, `Service`, decides everything. What takes long is done by others, which
//! report back with an `Event`.

pub(crate) mod awake;
mod copies;
pub mod exec;
pub mod external;
pub mod health;
mod leftovers;
mod lifecycle;
mod link;
mod machine;
pub mod procs;
pub mod runlog;
pub mod scope;
pub(crate) mod trouble;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::{Context, bail, ensure};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};

use crate::config::RunnerConfig;
use crate::paths;
use crate::proto::{
    Cleaned, FinishedRun, FromRunner, LogRecord, RUNNER_PROTOCOL, RunId, RunnerHello, RunnerPublic,
    RunnerReport, ToRunner,
};
use crate::scheduler::Active;
use crate::version::version;
use crate::workdir::is_plain;
use awake::Awake;
use copies::{KEEP_COPIES, delete_copies};
use health::{CalmHealth, Health, SystemHealth};
use leftovers::{RunsFile, SavedRun, end_leftovers};
use lifecycle::{Event, Settled, Start, follow, not_run, settle};
use link::{Limits, Link, Target, stopped};
use machine::Machine;
use procs::{FakeProcs, ProcSource, SystemProcs};
use runlog::{Deleted, KEEP, Old, delete_old, read_from};
use trouble::Trouble;

/// Tells a command which run it belongs to, and so diwork when the command calls it.
pub const RUN_VARIABLE: &str = "DIWORK_RUN";
/// What the processes of a run get between SIGTERM and SIGKILL.
pub(crate) const GRACE: Duration = Duration::from_secs(10);
/// How long the runner may take to end its runs when it has to end itself.
const STOP_WITHIN: Duration = Duration::from_secs(14);
/// A state is sent at least this often.
const STATE_EVERY: Duration = Duration::from_secs(10);
/// The end of a run is not acknowledged, so it is repeated for this long. Only the time
/// with a connection counts: without one, nobody can have heard of it.
const REPEAT_FINISHED: Duration = Duration::from_secs(10 * 60);
/// Old logs are deleted when the runner starts and then once in this time.
const CLEAN_EVERY: Duration = Duration::from_secs(24 * 60 * 60);
/// How often to look whether that time is over. The day has to include sleep, which a
/// timer does not count.
const CLEAN_CHECK: Duration = Duration::from_secs(10 * 60);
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

/// Whether a runner can work with these settings.
pub(crate) fn check(cfg: &RunnerConfig) -> anyhow::Result<()> {
    if cfg.is_remote() {
        ensure!(
            cfg.ssh.is_some(),
            "`ssh` is needed when the coordinator is on another machine: the user and address \
             of this one, as `ssh` takes them there"
        );
        ensure!(
            cfg.coordinator
                .rsplit_once(':')
                .is_some_and(|(h, p)| { !h.is_empty() && p.parse::<u16>().is_ok_and(|p| p > 0) }),
            "`coordinator` must be \"unix\" or an address with a port, not \"{}\"",
            cfg.coordinator
        );
    }
    Ok(())
}

/// The runs with living processes, as the runner has last noted them.
pub(crate) fn living_runs(state_dir: &Path) -> Vec<SavedRun> {
    let mut runs = RunsFile::new(state_dir.join("runs.json")).load();
    let lives = |(pid, start): (i32, u64)| procs::start_time(pid) == Some(start);
    runs.retain(|r| lives((r.pid, r.start)) || r.owned.iter().copied().any(lives));
    runs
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
    check(&cfg)?;
    let logs = state_dir.join("logs");
    let work = state_dir.join("work");
    if cfg.is_remote() {
        ensure!(
            is_plain(&work.to_string_lossy()),
            "{} has characters in its path that a shell would need quotes for",
            work.display()
        );
    }
    for dir in [state_dir, &logs, &work] {
        paths::private_dir(dir).with_context(|| format!("cannot use {}", dir.display()))?;
    }
    // Another runner would take the runs of this one for leftovers.
    let Some(_lock) = paths::lock(&state_dir.join("runner.lock"))? else {
        bail!("a runner is already running");
    };

    let mut stop = pin!(stop);
    let mut file = RunsFile::new(state_dir.join("runs.json"));
    tokio::select! {
        // The coordinator will miss them in the hello and call them lost.
        _ = end_leftovers(&mut file, &cfg.shared, GRACE) => {}
        // The file stays, so the next one goes on with it.
        _ = &mut stop => return Ok(()),
    }

    let cfg = Arc::new(cfg);
    let machine = Arc::new(Machine::new(cfg.clone(), procs, health, file, work));
    let mut tasks = JoinSet::new();
    tasks.spawn(machine.clone().keep_looking());
    let (stopping, stopped) = watch::channel(false);
    let (sender, events) = mpsc::channel(64);
    let service = Service::new(cfg, state_dir, machine, tasks, sender, stopped);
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
    work: PathBuf,
    coordinator: Target,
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
    connected: Connected,
    /// When to connect again.
    retry_at: Instant,
    /// The last report that was sent on this connection, and when.
    last_state: Option<(RunnerReport, Instant)>,
    link_trouble: Trouble,
    /// When old logs were last deleted.
    cleaned: Option<SystemTime>,
    /// When to look at that again.
    clean_check: Instant,
    limits: Limits,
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
    /// How long there had been a connection when it was first sent.
    first_sent: Option<Duration>,
}

impl Finished {
    fn new(run: FinishedRun) -> Finished {
        Finished {
            run,
            first_sent: None,
        }
    }

    fn sent(&mut self, connected: &Connected) {
        self.first_sent.get_or_insert(connected.time());
    }

    /// Whether the coordinator had enough time to deal with it.
    fn is_old(&self, connected: &Connected) -> bool {
        let sent = self.first_sent;
        sent.is_some_and(|at| connected.time() - at >= REPEAT_FINISHED)
    }
}

/// How long there has been a connection to the coordinator, all in all.
#[derive(Default)]
struct Connected {
    before: Duration,
    since: Option<Instant>,
}

impl Connected {
    fn set(&mut self, is_on: bool) {
        self.before = self.time();
        self.since = is_on.then(Instant::now);
    }

    fn time(&self) -> Duration {
        self.before + self.since.map_or(Duration::ZERO, |since| since.elapsed())
    }
}

impl Service {
    fn new(
        cfg: Arc<RunnerConfig>,
        state_dir: &Path,
        machine: Arc<Machine>,
        tasks: JoinSet<()>,
        events: mpsc::Sender<Event>,
        stopped: watch::Receiver<bool>,
    ) -> Service {
        Service {
            logs: state_dir.join("logs"),
            work: state_dir.join("work"),
            coordinator: match cfg.is_remote() {
                true => Target::Network(cfg.coordinator.clone()),
                false => Target::Socket(state_dir.join("diwork.sock")),
            },
            cfg,
            machine,
            tasks,
            events,
            pending: VecDeque::new(),
            starting: None,
            active: BTreeMap::new(),
            finished: Vec::new(),
            link: None,
            connected: Connected::default(),
            retry_at: Instant::now(),
            last_state: None,
            link_trouble: Trouble::default(),
            cleaned: None,
            clean_check: Instant::now(),
            limits: Limits {
                stopped,
                deadline: None,
            },
        }
    }

    async fn run(mut self, mut events: mpsc::Receiver<Event>) {
        let mut reports = self.machine.reports();
        // Dropped with the service, whatever ends it.
        let mut awake = Awake::default();
        loop {
            // First, because a start may hold up what this starts.
            awake.set(!self.active.is_empty());
            self.start_next();
            let settled = self.starting.is_none();
            let stopping = self.limits.deadline;
            if stopping.is_some() && settled && self.active.is_empty() {
                let unsent = self.finished.iter().any(|f| f.first_sent.is_none());
                if self.link.is_none() && unsent {
                    // Nobody will know how they ended after this.
                    self.connect().await;
                }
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
                _ = sleep_until(self.clean_check) => self.clean_logs(),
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
        let mut config = RunnerPublic::from(&*self.cfg);
        if self.cfg.is_remote() {
            config.work = Some(self.work.to_string_lossy().into_owned());
        }
        let hello = RunnerHello {
            protocol: RUNNER_PROTOCOL,
            version: version().into(),
            config,
            active: self.active.keys().cloned().collect(),
            finished: self.finished.iter().map(|f| f.run.clone()).collect(),
        };
        // Nothing else happens meanwhile, so the hello stays true.
        match Link::open(&self.coordinator, hello, &mut self.limits).await {
            Ok(link) => {
                self.link = Some(link);
                self.connected.set(true);
                if self.link_trouble.over() {
                    eprintln!("diwork: connected to the coordinator");
                }
                for finished in &mut self.finished {
                    finished.sent(&self.connected);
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
        self.connected.set(false);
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
                        let error = format!(
                            "there is no output of {run}, it is deleted after 30 days or by diwork cleanup"
                        );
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
            ToRunner::Cleanup {
                req,
                older_than_s,
                dry_run,
                keep,
            } => {
                let age = Duration::from_secs(older_than_s);
                let old = self.old_logs(age, dry_run);
                let (logs, work) = (self.logs.clone(), self.work.clone());
                let keep = keep.into_iter().collect();
                let delete = move || {
                    let now = SystemTime::now();
                    let mut deleted = delete_old(&logs, &old, now);
                    delete_copies(&work, age, &keep, dry_run, now, &mut deleted);
                    deleted
                };
                let (runner, events) = (self.cfg.name.clone(), self.events.clone());
                // A large copy takes a while, and the coordinator must hear from us meanwhile.
                self.tasks.spawn(async move {
                    let deleted = tokio::task::spawn_blocking(delete).await;
                    let deleted = deleted.unwrap_or_else(|e| Deleted {
                        problem: Some(e.into()),
                        ..Deleted::default()
                    });
                    let cleaned = Cleaned {
                        runner,
                        logs: deleted.logs,
                        copies: deleted.copies,
                        bytes: deleted.bytes,
                        error: deleted.problem.map(|e| e.to_string()),
                    };
                    let _ = events.send(Event::Cleaned { req, cleaned }).await;
                });
            }
            // It was heard.
            ToRunner::Ping => {}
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

    /// Deletes old logs in the background, if it is time to.
    fn clean_logs(&mut self) {
        self.clean_check = Instant::now() + CLEAN_CHECK;
        let now = SystemTime::now();
        if !cleaning_due(self.cleaned, now) {
            return;
        }
        self.cleaned = Some(now);
        let old = self.old_logs(KEEP, false);
        let (logs, work) = (self.logs.clone(), self.work.clone());
        self.tasks.spawn_blocking(move || {
            if let Some(e) = delete_old(&logs, &old, now).problem {
                eprintln!("diwork: cannot delete old logs in {}: {e}", logs.display());
            }
            let mut deleted = Deleted::default();
            // One in use was used a short while ago.
            delete_copies(
                &work,
                KEEP_COPIES,
                &Default::default(),
                false,
                now,
                &mut deleted,
            );
            if let Some(e) = deleted.problem {
                eprintln!(
                    "diwork: cannot delete old copies in {}: {e}",
                    work.display()
                );
            }
        });
    }

    /// Those of that age, except of runs that are not over or whose end is still told.
    fn old_logs(&self, age: Duration, dry_run: bool) -> Old {
        let starting = self.starting.iter().map(|s| &s.run);
        let pending = self.pending.iter().map(|s| &s.run);
        let finished = self.finished.iter().map(|f| &f.run.run);
        let needed = self.active.keys().chain(starting).chain(pending);
        Old {
            age,
            needed: needed.chain(finished).cloned().collect(),
            dry_run,
        }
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
            let settled = settle(&cfg, &machine, start, active, log, cancelled).await;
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
            Event::Cleaned { req, cleaned } => {
                self.send(FromRunner::Cleaned { req, cleaned }).await;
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
                        incomplete: exit.incomplete,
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
                let machine = self.machine.clone();
                self.tasks
                    .spawn(follow(machine, run.clone(), log_len, running.done, events));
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
            incomplete: run.incomplete,
        };
        let mut finished = Finished::new(run);
        if self.send(message).await {
            finished.sent(&self.connected);
        }
        self.finished.push(finished);
        self.forget_old_ends();
    }

    fn forget_old_ends(&mut self) {
        self.finished.retain(|f| !f.is_old(&self.connected));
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

/// Also when the clock was set back.
fn cleaning_due(last: Option<SystemTime>, now: SystemTime) -> bool {
    let ago = last.and_then(|last| now.duration_since(last).ok());
    ago.is_none_or(|ago| ago >= CLEAN_EVERY)
}

/// The next message, or never without a connection.
async fn next(link: &mut Option<Link>) -> Result<ToRunner, String> {
    match link {
        Some(link) => link.next().await,
        None => std::future::pending().await,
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

//! The state together with its disk and its connections. An input is applied,
//! stored and then acted upon, all under one lock and without waiting for any
//! connection: messages go to bounded queues, and who lets one fill up is
//! dropped.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::bail;
use tokio::sync::{mpsc, oneshot, watch};

use super::model::{Effect, Input, Nested, Now, Timing};
use super::state::{Kept, State};
use super::store::{Damaged, Store};
use crate::proto::{
    Cleaned, Event, EventBody, FinishedRun, FromRunner, LogRecord, RunEvent, RunId, RunInfo,
    RunState, RunnerEvent, RunnerHello, RunnerOnline, Snapshot, Submit, ToRunner,
};

/// Events kept for `since`.
const HISTORY: usize = 10_000;
/// Ended runs, and the `before` for older ones.
pub type Page = (Vec<RunInfo>, Option<RunId>);

/// How many ended runs one answer with a filter looks at.
const LOOKED_AT: usize = 1000;
/// Messages that may wait for one subscriber or runner.
const QUEUE: usize = 1024;
/// How much of a log is asked for at once.
const LOG_READ: u32 = 256 * 1024;

/// The coordinator is ending, so the connection has to end as well.
#[derive(Debug)]
pub struct Stopped;

type ConnId = u64;

pub struct Core {
    inner: Mutex<Inner>,
}

struct Inner {
    state: State,
    store: Store,
    timing: Timing,
    closing: bool,
    /// The state could not be stored. It must not be acted upon any more.
    failed: Option<anyhow::Error>,
    history: VecDeque<Arc<Event>>,
    subscribers: Vec<Subscriber>,
    runners: HashMap<String, Link>,
    /// The connection that waits for a run and cancels it by closing.
    owners: HashMap<RunId, ConnId>,
    followed: HashMap<RunId, watch::Sender<Progress>>,
    reads: HashMap<u64, Read>,
    cleanups: HashMap<u64, Cleaning>,
    next_id: u64,
}

struct Subscriber {
    filter: Filter,
    events: mpsc::Sender<Arc<Event>>,
    /// Dropping it closes the connection, also in the middle of a write.
    _kick: oneshot::Sender<()>,
}

struct Link {
    conn: ConnId,
    messages: mpsc::Sender<ToRunner>,
    kick: Option<oneshot::Sender<()>>,
    /// Which connection of this runner it is.
    generation: u64,
}

struct Read {
    runner: String,
    reply: oneshot::Sender<Chunk>,
}

struct Cleaning {
    runner: String,
    reply: oneshot::Sender<Cleaned>,
}

pub struct Chunk {
    pub records: Vec<LogRecord>,
    pub next: u64,
    pub eof: bool,
    pub error: Option<String>,
}

/// The runner is not connected, or stopped being so before it answered.
pub struct Offline;

/// Why there is nothing to say about a run.
#[derive(Debug, PartialEq)]
pub enum Missing {
    Unknown,
    /// It has ended, and what is stored about it cannot be read.
    Damaged,
}

/// Why a command must not run inside of a run.
pub enum NotNested {
    Missing(Missing),
    NotRunning,
    /// Another run uses the directory.
    InUse {
        run: RunId,
        runner: String,
    },
}

/// How far a run is, for those who follow it.
#[derive(Clone)]
pub struct Progress {
    pub info: RunInfo,
    /// Whether some of its output could not be stored.
    pub incomplete: bool,
    /// Length of its log, 0 when not known.
    pub len: u64,
    /// Changes when its runner connects.
    pub generation: u64,
}

#[derive(Default)]
pub struct Filter {
    pub project: Option<String>,
    pub runner: Option<String>,
    pub run: Option<RunId>,
}

/// Messages for one connection, which has to close when `kicked` resolves.
pub struct Queue<T> {
    pub messages: mpsc::Receiver<T>,
    pub kicked: oneshot::Receiver<()>,
}

pub enum First {
    Snapshot(Snapshot),
    Missed(Vec<Arc<Event>>),
}

impl Filter {
    fn wants_run(&self, run: &str, project: &str, runner: Option<&str>) -> bool {
        self.run.as_deref().is_none_or(|r| r == run)
            && self.project.as_deref().is_none_or(|p| p == project)
            && self.runner.as_deref().is_none_or(|r| Some(r) == runner)
    }

    /// Who asked for a run or a project hears about the runners only whether they
    /// are there.
    fn wants_runner(&self, runner: &str) -> bool {
        self.run.is_none()
            && self.project.is_none()
            && self.runner.as_deref().is_none_or(|r| r == runner)
    }

    fn wants(&self, event: &Event) -> bool {
        match &event.body {
            // It also says something about the runs of the runner.
            EventBody::RunnerOnline(RunnerOnline { runner, .. })
            | EventBody::RunnerOffline(RunnerEvent { runner }) => {
                self.runner.as_deref().is_none_or(|r| r == runner)
            }
            EventBody::RunnerFree(e)
            | EventBody::RunnerDraining(e)
            | EventBody::RunnerResumed(e)
            | EventBody::RunnerForgotten(e) => self.wants_runner(&e.runner),
            EventBody::RunnerBlocked { runner, .. } => self.wants_runner(runner),
            EventBody::ExternalStarted(e) | EventBody::ExternalStopped(e) => {
                self.wants_runner(&e.runner)
            }
            body => run_event(body)
                .is_some_and(|e| self.wants_run(&e.run, &e.project, e.runner.as_deref())),
        }
    }

    fn narrow(&self, mut snapshot: Snapshot) -> Snapshot {
        snapshot.runners.retain(|r| self.wants_runner(&r.name));
        snapshot
            .runs
            .retain(|r| self.wants_run(&r.run, &r.project, r.runner.as_deref()));
        snapshot
    }
}

fn run_event(body: &EventBody) -> Option<&RunEvent> {
    match body {
        EventBody::RunQueued(e)
        | EventBody::RunSyncing(e)
        | EventBody::RunAssigned(e)
        | EventBody::RunPulling(e)
        | EventBody::RunStarted(e)
        | EventBody::RunFinished(e)
        | EventBody::RunCancelled(e)
        | EventBody::RunLost(e) => Some(e),
        _ => None,
    }
}

impl Core {
    /// Goes on with what `store` has.
    pub fn new(mut store: Store, timing: Timing) -> anyhow::Result<Core> {
        let now = Now::read();
        let ended_after = now.wall.checked_sub(timing.keep_ended);
        let saved = store.load(ended_after.unwrap_or(now.wall), now.wall)?;
        // The runners went offline and no event said so. The skipped number
        // makes every subscriber from before start with a snapshot.
        let state = State::restore(
            timing.clone(),
            now,
            saved.seq + 1,
            saved.next_order,
            saved.runs,
            saved.runners,
        );
        let mut inner = Inner {
            state,
            store,
            timing,
            closing: false,
            failed: None,
            history: VecDeque::new(),
            subscribers: Vec::new(),
            runners: HashMap::new(),
            owners: HashMap::new(),
            followed: HashMap::new(),
            reads: HashMap::new(),
            cleanups: HashMap::new(),
            next_id: 0,
        };
        inner.store.save(inner.state.seq(), &[], &[], &[])?;
        if inner.apply(Input::Tick).is_err() {
            return Err(inner.failed.unwrap_or_else(|| anyhow::anyhow!("stopped")));
        }
        Ok(Core {
            inner: Mutex::new(inner),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Inner>, Stopped> {
        // Poisoned: something panicked half-way, so the state cannot be trusted.
        match self.inner.lock() {
            Ok(inner) if !inner.closing && inner.failed.is_none() => Ok(inner),
            _ => Err(Stopped),
        }
    }

    /// Lets time pass. An error is the end of the coordinator.
    pub fn tick(&self) -> anyhow::Result<()> {
        if let Ok(mut inner) = self.lock() {
            let inner = &mut *inner;
            inner
                .followed
                .retain(|_, progress| progress.receiver_count() > 0);
            // One that hears nothing any more would never be found by an event.
            inner.subscribers.retain(|s| !s.events.is_closed());
            if let Err(e) = inner.store.scrub() {
                inner.failed = Some(e);
            } else if inner.apply(Input::Tick).is_ok() {
                return Ok(());
            }
        }
        match self.inner.lock() {
            Ok(mut inner) => match inner.failed.take() {
                Some(e) => {
                    inner.closing = true;
                    Err(e.context("cannot store the state"))
                }
                None => Ok(()),
            },
            Err(_) => bail!("internal error"),
        }
    }

    /// From now on closing connections mean nothing.
    pub fn close(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.closing = true;
        }
    }

    pub fn restart_grace(&self) -> Result<Duration, Stopped> {
        Ok(self.lock()?.timing.restart_grace)
    }

    pub fn connect(self: &Arc<Core>) -> Result<Conn, Stopped> {
        Ok(Conn {
            core: self.clone(),
            id: self.lock()?.id(),
        })
    }

    pub fn snapshot(&self) -> Result<Snapshot, Stopped> {
        Ok(self.lock()?.state.snapshot())
    }

    pub fn why(&self, submit: &Submit) -> Result<(Option<String>, String), Stopped> {
        Ok(self.lock()?.state.why(submit, Now::read()))
    }

    /// The first part is up to date with the first message of the queue.
    pub fn subscribe(
        &self,
        since: Option<u64>,
        filter: Filter,
    ) -> Result<(First, Queue<Arc<Event>>), Stopped> {
        let mut inner = self.lock()?;
        let first = match since.and_then(|seq| inner.missed(seq)) {
            Some(missed) => First::Missed(missed.filter(|e| filter.wants(e)).cloned().collect()),
            None => First::Snapshot(filter.narrow(inner.state.snapshot())),
        };
        let (events, messages) = mpsc::channel(QUEUE);
        let (kick, kicked) = oneshot::channel();
        inner.subscribers.push(Subscriber {
            filter,
            events,
            _kick: kick,
        });
        Ok((first, Queue { messages, kicked }))
    }

    /// Follows any run there ever was.
    pub fn follow(&self, run: &str) -> Result<Result<watch::Receiver<Progress>, Missing>, Stopped> {
        let mut inner = self.lock()?;
        if let Some(progress) = inner.followed.get(run) {
            return Ok(Ok(progress.subscribe()));
        }
        let (info, incomplete) = match inner.info(run)? {
            Ok(found) => found,
            Err(missing) => return Ok(Err(missing)),
        };
        let runner = info.runner.as_ref().and_then(|r| inner.runners.get(r));
        let (progress, follower) = watch::channel(Progress {
            generation: runner.map_or(0, |r| r.generation),
            info,
            incomplete,
            len: 0,
        });
        inner.followed.insert(run.into(), progress);
        Ok(Ok(follower))
    }

    /// The next piece of the log of a run, from the runner that has it.
    pub async fn read_log(&self, run: &str, runner: &str, offset: u64) -> Result<Chunk, Offline> {
        let answer = {
            let mut inner = self.lock().map_err(|_| Offline)?;
            let req = inner.id();
            let link = inner.runners.get_mut(runner).ok_or(Offline)?;
            let request = ToRunner::ReadLog {
                req,
                run: run.into(),
                offset,
                max: LOG_READ,
            };
            if link.messages.try_send(request).is_err() {
                // It does not read, as in `apply`.
                link.kick = None;
                return Err(Offline);
            }
            let (reply, answer) = oneshot::channel();
            let runner = runner.into();
            inner.reads.insert(req, Read { runner, reply });
            answer
        };
        answer.await.map_err(|_| Offline)
    }

    /// Has every runner delete the output of old runs, all at once.
    pub async fn cleanup(&self, older_than_s: u64, dry_run: bool) -> Result<Vec<Cleaned>, Stopped> {
        let (answers, within) = {
            let mut inner = self.lock()?;
            let mut answers = Vec::new();
            for runner in inner.state.snapshot().runners {
                let runner = runner.name;
                let (reply, answer) = oneshot::channel();
                let req = inner.id();
                let request = ToRunner::Cleanup {
                    req,
                    older_than_s,
                    dry_run,
                    keep: inner.state.copies_in_use(&runner),
                };
                if let Some(link) = inner.runners.get_mut(&runner) {
                    if link.messages.try_send(request).is_ok() {
                        let runner = runner.clone();
                        inner.cleanups.insert(req, Cleaning { runner, reply });
                    } else {
                        // It does not read, as in `apply`.
                        link.kick = None;
                    }
                }
                answers.push((req, runner, answer));
            }
            (answers, inner.timing.restart_grace)
        };
        let until = tokio::time::Instant::now() + within;
        let mut all = Vec::new();
        for (req, runner, answer) in answers {
            let problem = match tokio::time::timeout_at(until, answer).await {
                Ok(Ok(cleaned)) => {
                    all.push(Cleaned { runner, ..cleaned });
                    continue;
                }
                Ok(Err(_)) => "not connected",
                Err(_) => {
                    self.lock()?.cleanups.remove(&req);
                    "does not answer"
                }
            };
            all.push(Cleaned {
                runner,
                logs: 0,
                copies: 0,
                bytes: 0,
                error: Some(problem.into()),
            });
        }
        Ok(all)
    }

    /// Whether the run was still going.
    /// The last one first. `None` when there never was a run `before`.
    pub fn history(
        &self,
        before: Option<&str>,
        limit: usize,
        wanted: Option<impl Fn(&RunInfo) -> bool>,
    ) -> Result<Option<Page>, Stopped> {
        // Everybody waits meanwhile, so a filter that finds little gives up early.
        let look_at = if wanted.is_some() {
            LOOKED_AT
        } else {
            limit + 1
        };
        let mut inner = self.lock()?;
        let ended = match inner.store.ended(before, look_at) {
            Ok(Some(ended)) => ended,
            Ok(None) => return Ok(None),
            Err(e) => {
                inner.failed = Some(e);
                return Err(Stopped);
            }
        };
        drop(inner);
        let (mut runs, mut next) = (Vec::new(), None);
        let is_all = ended.len() < look_at;
        let mut ended = ended.into_iter().peekable();
        while let Some((run, record)) = ended.next() {
            let info = record.map(|r| r.info());
            runs.extend(info.filter(|i| wanted.as_ref().is_none_or(|w| w(i))));
            let is_last = ended.peek().is_none();
            if is_last && !is_all || runs.len() == limit && !is_last {
                next = Some(run);
                break;
            }
        }
        Ok(Some((runs, next)))
    }

    pub fn cancel(&self, run: &str) -> Result<Result<bool, Missing>, Stopped> {
        let mut inner = self.lock()?;
        let going = inner.info(run)?.map(|(info, _)| !info.state.is_over());
        if going == Ok(true) {
            inner.apply(Input::Cancel(run.into()))?;
        }
        Ok(going)
    }

    /// Changes the priority if the run is waiting. Returns the state it was in.
    pub fn prioritise(
        &self,
        run: &str,
        priority: i32,
    ) -> Result<Result<RunState, Missing>, Stopped> {
        let mut inner = self.lock()?;
        let state = inner.info(run)?.map(|(info, _)| info.state);
        if state == Ok(RunState::Queued) {
            let run = run.into();
            inner.apply(Input::Prioritise { run, priority })?;
        }
        Ok(state)
    }

    /// Counts a directory as used by a command inside of `run`, or with `why` only says
    /// whether it could. Checked and done in one step, as the lock is held.
    pub fn nest(
        &self,
        run: &str,
        nested: Nested,
        why: bool,
    ) -> Result<Result<(), NotNested>, Stopped> {
        let mut inner = self.lock()?;
        match inner.info(run)? {
            Ok((info, _)) if info.state.is_active() => {}
            Ok(_) => return Ok(Err(NotNested::NotRunning)),
            Err(missing) => return Ok(Err(NotNested::Missing(missing))),
        }
        if let Some((run, runner)) = inner.state.other_in(run, &nested.used) {
            return Ok(Err(NotNested::InUse { run, runner }));
        }
        let state = &inner.state;
        // Its own directory is its own until its end anyway.
        let is_known = state.is_in(run, &nested.used) || state.has_nested(run, &nested.id);
        if !why && !is_known {
            let run = run.into();
            inner.apply(Input::Nested { run, nested })?;
        }
        Ok(Ok(()))
    }

    /// Changes nothing if there is no such command, or not any more.
    pub fn nest_end(&self, run: &str, id: String) -> Result<(), Stopped> {
        let mut inner = self.lock()?;
        if inner.state.has_nested(run, &id) {
            let run = run.into();
            inner.apply(Input::NestEnded { run, id })?;
        }
        Ok(())
    }

    /// Whether there is such a runner.
    pub fn drain(&self, runner: String, on: bool) -> Result<bool, Stopped> {
        let mut inner = self.lock()?;
        let known = inner.state.runner_record(&runner).is_some();
        if known {
            inner.apply(Input::Drain { runner, on })?;
        }
        Ok(known)
    }

    pub fn forget(&self, runner: String) -> Result<Result<(), Kept>, Stopped> {
        let mut inner = self.lock()?;
        let may = inner.state.may_forget(&runner);
        if may.is_ok() {
            inner.apply(Input::Forget(runner))?;
        }
        Ok(may)
    }

    /// Whether this is the name of a runner that uses the socket.
    pub fn is_ours(&self, runner: &str) -> Result<bool, Stopped> {
        let inner = self.lock()?;
        let known = inner.state.runner_record(runner);
        Ok(known.is_some_and(|r| !r.config.is_remote()))
    }

    /// Whether this copy was asked for.
    pub fn copied(&self, run: RunId, id: u64, error: Option<String>) -> Result<bool, Stopped> {
        let mut inner = self.lock()?;
        let known = inner.state.is_copying(&run, id);
        if known {
            inner.apply(Input::Copied { run, id, error })?;
        }
        Ok(known)
    }

    pub fn runner_outdated(&self, runner: String, version: String) -> Result<(), Stopped> {
        self.lock()?
            .apply(Input::RunnerOutdated { runner, version })
    }

    pub fn runner_says(&self, runner: &str, message: FromRunner) -> Result<(), Stopped> {
        let mut inner = self.lock()?;
        let runner = runner.to_string();
        let input = match message {
            FromRunner::State(report) => Input::Report { runner, report },
            FromRunner::Started { run, at } => Input::Started { runner, run, at },
            FromRunner::Refused { run, report } => Input::Refused {
                runner,
                run,
                report,
            },
            FromRunner::Finished {
                run,
                exit_code,
                reason,
                duration_s,
                incomplete,
            } => Input::Finished {
                runner,
                ended: FinishedRun {
                    run,
                    exit_code,
                    reason,
                    duration_s,
                    incomplete,
                },
            },
            FromRunner::LogGrew { run, len } => {
                if let Some(progress) = inner.followed.get(&run) {
                    progress.send_modify(|p| p.len = len);
                }
                return Ok(());
            }
            FromRunner::LogChunk {
                req,
                records,
                next,
                eof,
                error,
            } => {
                if let Some(read) = inner.reads.remove(&req) {
                    // Who asked may be gone.
                    let _ = read.reply.send(Chunk {
                        records,
                        next,
                        eof,
                        error,
                    });
                }
                return Ok(());
            }
            FromRunner::Cleaned { req, cleaned } => {
                if let Some(cleanup) = inner.cleanups.remove(&req) {
                    // Who asked may be gone.
                    let _ = cleanup.reply.send(cleaned);
                }
                return Ok(());
            }
        };
        inner.apply(input)
    }
}

impl Inner {
    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn apply(&mut self, input: Input) -> Result<(), Stopped> {
        let effects = self.state.apply(input, Now::read());
        if effects.is_empty() {
            return Ok(());
        }
        if let Err(e) = self.persist(&effects) {
            self.failed = Some(e);
            return Err(Stopped);
        }
        let mut changed = BTreeSet::new();
        for effect in effects {
            match effect {
                Effect::ToRunner(runner, message) => {
                    if let Some(link) = self.runners.get_mut(&runner)
                        && link.messages.try_send(message).is_err()
                    {
                        // It does not read. Its runs wait for it to come back.
                        link.kick = None;
                    }
                }
                Effect::Emit(event) => {
                    if let Some(e) = run_event(&event.body) {
                        changed.insert(e.run.clone());
                    }
                    if let EventBody::RunnerOnline(RunnerOnline { runner, .. })
                    | EventBody::RunnerOffline(RunnerEvent { runner }) = &event.body
                    {
                        let on_it = |p: &watch::Sender<Progress>| {
                            p.borrow().info.runner.as_ref() == Some(runner)
                        };
                        let followed = self.followed.iter().filter(|(_, p)| on_it(p));
                        changed.extend(followed.map(|(run, _)| run.clone()));
                    }
                    self.publish(event.into());
                }
                Effect::Persist(run) => {
                    changed.insert(run);
                }
                Effect::PersistRunner(_) => {}
            }
        }
        for run in changed {
            let Some((info, incomplete)) = self.known(&run) else {
                continue;
            };
            if info.state.is_over() {
                self.owners.remove(&run);
            }
            if let Some(progress) = self.followed.get(&run) {
                progress.send_modify(|p| (p.info, p.incomplete) = (info, incomplete));
            }
        }
        Ok(())
    }

    fn persist(&mut self, effects: &[Effect]) -> anyhow::Result<()> {
        let (mut runs, mut runners) = (BTreeSet::new(), BTreeSet::new());
        for effect in effects {
            match effect {
                Effect::Persist(run) => {
                    runs.insert(run);
                }
                Effect::PersistRunner(runner) => {
                    runners.insert(runner);
                }
                _ => {}
            }
        }
        let runs: Vec<_> = runs.iter().filter_map(|r| self.state.record(r)).collect();
        let (known, forgotten): (Vec<_>, Vec<_>) = runners
            .into_iter()
            .partition(|r| self.state.runner_record(r).is_some());
        let known: Vec<_> = known
            .into_iter()
            .filter_map(|r| self.state.runner_record(r))
            .collect();
        self.store.save(self.state.seq(), &runs, &known, &forgotten)
    }

    fn publish(&mut self, event: Arc<Event>) {
        self.subscribers
            .retain(|s| !s.filter.wants(&event) || s.events.try_send(event.clone()).is_ok());
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        self.history.push_back(event);
    }

    /// Events after `seq`, or `None` if they are not all here.
    fn missed(&self, seq: u64) -> Option<impl Iterator<Item = &Arc<Event>>> {
        let last = self.state.seq();
        let first = self.history.front().map_or(last + 1, |e| e.seq);
        (seq <= last && seq + 1 >= first)
            .then(|| self.history.iter().skip((seq + 1 - first) as usize))
    }

    /// Any run there ever was. Only an error of the database is fatal.
    fn known(&self, run: &str) -> Option<(RunInfo, bool)> {
        let (record, _) = self.state.record(run)?;
        Some((self.state.info(run)?, record.incomplete))
    }

    /// Also whether some of its output could not be stored.
    fn info(&mut self, run: &str) -> Result<Result<(RunInfo, bool), Missing>, Stopped> {
        if let Some(known) = self.known(run) {
            return Ok(Ok(known));
        }
        match self.store.run(run) {
            Ok(Some(Ok(record))) => Ok(Ok((record.info(), record.incomplete))),
            Ok(Some(Err(Damaged))) => Ok(Err(Missing::Damaged)),
            Ok(None) => Ok(Err(Missing::Unknown)),
            Err(e) => {
                self.failed = Some(e);
                Err(Stopped)
            }
        }
    }

    fn new_run_id(&mut self) -> Result<RunId, Stopped> {
        loop {
            let id = match getrandom::u32() {
                Ok(id) => format!("r-{id:08x}"),
                Err(e) => {
                    self.failed = Some(anyhow::anyhow!("no random numbers: {e}"));
                    return Err(Stopped);
                }
            };
            if self.info(&id)? == Err(Missing::Unknown) {
                return Ok(id);
            }
        }
    }
}

/// A connection. When it is dropped, for whatever reason, the runs it owns are
/// cancelled, the runner it belongs to is offline and what it holds is free.
pub struct Conn {
    pub core: Arc<Core>,
    id: ConnId,
}

impl Conn {
    /// Nothing new starts on these runners as long as this connection is there.
    pub fn hold(&self, runners: Vec<String>) -> Result<(), Stopped> {
        let holder = self.id;
        let hold = Input::Hold { holder, runners };
        self.core.lock()?.apply(hold)
    }

    pub fn submit(&self, submit: Submit) -> Result<RunId, Stopped> {
        let mut inner = self.core.lock()?;
        let run = inner.new_run_id()?;
        if !submit.detach {
            inner.owners.insert(run.clone(), self.id);
        }
        inner.apply(Input::Submitted {
            run: run.clone(),
            submit: Box::new(submit),
        })?;
        Ok(run)
    }

    /// Makes this connection the owner of a run, unless it is detached or over.
    pub fn own(&self, run: &str) -> Result<(), Stopped> {
        let mut inner = self.core.lock()?;
        let owned = inner
            .state
            .record(run)
            .is_some_and(|(r, _)| !r.submit.detach && !r.state.is_over());
        if owned {
            inner.owners.insert(run.into(), self.id);
            inner.apply(Input::OwnerBack(run.into()))?;
        }
        Ok(())
    }

    /// Messages for the runner, or `None` if one with this name is connected.
    pub fn runner_up(&self, hello: RunnerHello) -> Result<Option<Queue<ToRunner>>, Stopped> {
        let mut inner = self.core.lock()?;
        let name = hello.config.name.clone();
        if inner.runners.contains_key(&name) {
            return Ok(None);
        }
        let (sender, messages) = mpsc::channel(QUEUE);
        let (kick, kicked) = oneshot::channel();
        let generation = inner.id();
        inner.runners.insert(
            name.clone(),
            Link {
                conn: self.id,
                messages: sender,
                kick: Some(kick),
                generation,
            },
        );
        inner.apply(Input::RunnerUp(hello))?;
        for progress in inner.followed.values() {
            progress.send_if_modified(|p| {
                let its = p.info.runner.as_ref() == Some(&name);
                if its {
                    p.generation = generation;
                }
                its
            });
        }
        Ok(Some(Queue { messages, kicked }))
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        let Ok(mut inner) = self.core.lock() else {
            return;
        };
        let inner = &mut *inner;
        if inner.state.is_holder(self.id) && inner.apply(Input::Release(self.id)).is_err() {
            return;
        }
        let mine = |(run, conn): (&RunId, &ConnId)| (*conn == self.id).then(|| run.clone());
        let runs: Vec<RunId> = inner.owners.iter().filter_map(mine).collect();
        for run in runs {
            inner.owners.remove(&run);
            if inner.apply(Input::OwnerGone(run)).is_err() {
                return;
            }
        }
        let runner = inner.runners.iter().find(|(_, l)| l.conn == self.id);
        if let Some(name) = runner.map(|(name, _)| name.clone()) {
            inner.runners.remove(&name);
            inner.reads.retain(|_, read| read.runner != name);
            inner.cleanups.retain(|_, cleanup| cleanup.runner != name);
            // An error is seen at the next tick.
            let _ = inner.apply(Input::RunnerDown(name));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_subscriber_that_left_is_forgotten_without_an_event() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("db")).unwrap();
        let core = Core::new(store, Timing::default()).unwrap();
        // No event of this run will ever come.
        let filter = || Filter {
            run: Some("r-00000000".into()),
            ..Filter::default()
        };
        let stays = core.subscribe(None, filter()).unwrap();
        drop(core.subscribe(None, filter()).unwrap());
        core.tick().unwrap();
        assert_eq!(core.lock().unwrap().subscribers.len(), 1);
        drop(stays);
    }
}

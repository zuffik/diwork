//! What the coordinator knows and what follows from a change. No I/O: the clock
//! is an argument and everything to be done is returned as `Effect`s.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

pub use super::model::{Effect, Env, Input, Nested, Now, RunRecord, RunnerRecord, Timing, UsedDir};
use super::model::{Run, Runner, queued, rfc3339, since};
use crate::proto::{
    API, CopyTo, Event, EventBody, ExternalEvent, ExternalInfo, FinishedRun, RunEvent, RunId,
    RunInfo, RunState, RunnerEvent, RunnerHello, RunnerOnline, RunnerReport, Snapshot, Submit,
    ToRunner,
};
use crate::scheduler::{Active, Outcome, Queued, RunnerView, decide};
use crate::version::version;
use crate::workdir::copy_name;

/// The longest pause before a runner is given a run again that it keeps refusing.
const MAX_RETRY_S: u64 = 30;

/// Why a runner cannot be forgotten.
#[derive(Debug, PartialEq)]
pub enum Kept {
    Unknown,
    Connected,
    /// This run is there, and perhaps more.
    Runs(RunId),
}

/// Everything the coordinator knows. There is one, behind one mutex.
pub struct State {
    timing: Timing,
    /// From here on, a run that no known runner can take is refused.
    reject_from: Instant,
    seq: u64,
    next_order: u64,
    /// By `order`: a new run goes to the end and none ever moves.
    runs: Vec<Run>,
    runners: BTreeMap<String, Runner>,
    /// The runners that a connection holds. Not stored, as no connection survives.
    holds: BTreeMap<u64, Vec<String>>,
    effects: Vec<Effect>,
}

impl State {
    pub fn new(timing: Timing, now: Now) -> State {
        State {
            reject_from: now.steady + timing.restart_grace,
            timing,
            seq: 0,
            next_order: 1,
            runs: Vec::new(),
            runners: BTreeMap::new(),
            holds: BTreeMap::new(),
            effects: Vec::new(),
        }
    }

    /// The state after a restart. `runs` are ordered by their `order`.
    pub fn restore(
        timing: Timing,
        now: Now,
        seq: u64,
        next_order: u64,
        runs: Vec<(RunRecord, Option<Env>)>,
        runners: Vec<RunnerRecord>,
    ) -> State {
        let mut state = State::new(timing, now);
        state.seq = seq;
        state.next_order = next_order;
        let owner_due = now.steady + state.timing.restart_grace;
        for (record, env) in runs {
            let owned = !record.submit.detach && !record.state.is_over();
            let mut run = Run::new(record, env, now);
            run.owner_due = owned.then_some(owner_due);
            if run.record.state == RunState::Syncing {
                // Its runner is not connected yet, so nothing could start there.
                run.back_to_queue();
            }
            state.runs.push(run);
        }
        for record in runners {
            let mut runner = Runner::new(record);
            runner.blocked = runner.why_blocked();
            state.runners.insert(runner.name().to_string(), runner);
        }
        state
    }

    pub fn apply(&mut self, input: Input, now: Now) -> Vec<Effect> {
        match input {
            Input::Submitted { run, submit } => self.submitted(run, *submit, now),
            Input::OwnerBack(run) => {
                if let Some(i) = self.find(&run) {
                    self.runs[i].owner_due = None;
                }
            }
            Input::OwnerGone(run) => self.cancel(&run, "the client is gone", now),
            Input::Cancel(run) => self.cancel(&run, "cancelled", now),
            Input::Prioritise { run, priority } => self.prioritise(&run, priority, now),
            Input::RunnerUp(hello) => self.runner_up(hello, now),
            Input::RunnerOutdated { runner, version } => {
                if let Some(r) = self.runners.get_mut(&runner).filter(|r| !r.online) {
                    r.outdated = Some((version, now.steady));
                    self.refresh_blocked(&runner, now);
                }
            }
            Input::RunnerDown(runner) => self.runner_down(&runner, now),
            Input::Report { runner, report } => self.report(&runner, report, now),
            Input::Started { runner, run, at } => self.started(&runner, &run, at, now),
            Input::Refused {
                runner,
                run,
                report,
            } => self.refused(&runner, &run, report, now),
            Input::Copied { run, id, error } => self.copied(&run, id, error, now),
            Input::Finished { runner, ended } => {
                if let Some(i) = self.active_on(&ended.run, &runner) {
                    self.finished(i, ended, now);
                }
            }
            Input::Drain { runner, on } => {
                if let Some(r) = self.runners.get_mut(&runner)
                    && r.record.draining != on
                {
                    r.record.draining = on;
                    self.effects.push(Effect::PersistRunner(runner.clone()));
                    let event = RunnerEvent {
                        runner: runner.clone(),
                    };
                    let body = match on {
                        true => EventBody::RunnerDraining(event),
                        false => EventBody::RunnerResumed(event),
                    };
                    self.emit(body, now);
                    self.refresh_blocked(&runner, now);
                }
            }
            Input::Forget(runner) => {
                if self.may_forget(&runner).is_ok() {
                    self.runners.remove(&runner);
                    self.effects.push(Effect::PersistRunner(runner.clone()));
                    self.emit(EventBody::RunnerForgotten(RunnerEvent { runner }), now);
                }
            }
            Input::Hold { holder, runners } => {
                self.holds.entry(holder).or_default().extend(runners);
                self.refresh_holds(now);
            }
            Input::Release(holder) => {
                self.holds.remove(&holder);
                self.refresh_holds(now);
            }
            Input::Nested { run, nested } => {
                if let Some(i) = self.find(&run) {
                    self.runs[i].record.nested.push(nested);
                    self.effects.push(Effect::Persist(run));
                }
            }
            Input::NestEnded { run, id } => {
                if let Some(i) = self.find(&run) {
                    self.runs[i].record.nested.retain(|n| n.id != id);
                    self.effects.push(Effect::Persist(run));
                }
            }
            Input::Tick => {}
        }
        self.settle(now);
        std::mem::take(&mut self.effects)
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn is_holder(&self, holder: u64) -> bool {
        self.holds.contains_key(&holder)
    }

    pub fn snapshot(&self) -> Snapshot {
        let active = self.active();
        Snapshot {
            api: API,
            version: Some(version().into()),
            seq: self.seq,
            runners: self.runners.values().map(|r| r.info(&active)).collect(),
            runs: self.runs.iter().map(|r| self.info_of(r)).collect(),
        }
    }

    pub fn info(&self, run: &str) -> Option<RunInfo> {
        self.find(run).map(|i| self.info_of(&self.runs[i]))
    }

    fn info_of(&self, run: &Run) -> RunInfo {
        let mut info = run.info();
        let runner = info.runner.as_ref().and_then(|r| self.runners.get(r));
        // What is left to do while it is `pulling` does not need the runner.
        let needs_it = info.state.is_active() && info.state != RunState::Pulling;
        info.runner_offline = needs_it && !runner.is_some_and(|r| r.online);
        info
    }

    /// What to store about a run, with its environment as long as it has one.
    pub fn record(&self, run: &str) -> Option<(&RunRecord, Option<&Env>)> {
        let run = &self.runs[self.find(run)?];
        Some((&run.record, run.env.as_ref()))
    }

    pub fn runner_record(&self, runner: &str) -> Option<&RunnerRecord> {
        self.runners.get(runner).map(|r| &r.record)
    }

    pub fn may_forget(&self, runner: &str) -> Result<(), Kept> {
        let known = self.runners.get(runner).ok_or(Kept::Unknown)?;
        if known.online {
            return Err(Kept::Connected);
        }
        // They wait for it to come back.
        let is_there =
            |r: &&Run| r.record.state.is_active() && r.record.runner.as_deref() == Some(runner);
        match self.runs.iter().find(is_there) {
            Some(run) => Err(Kept::Runs(run.record.run.clone())),
            None => Ok(()),
        }
    }

    /// Where the run would start now, or `None` and why it would not.
    pub fn why(&self, submit: &Submit, now: Now) -> (Option<String>, String) {
        let mut queue = self.queue(now);
        let this = "this run";
        queue.push(queued(this, submit, Duration::ZERO));
        let decided = decide(&queue, &self.views(), &self.active());
        match decided.into_iter().find(|(run, _)| run == this) {
            Some((_, Outcome::Assign { runner, weight })) => {
                let reason = format!("{runner}: can start now with {weight} slots");
                (Some(runner), reason)
            }
            Some((_, Outcome::Reject { reason })) => (None, impossible(&reason)),
            Some((_, Outcome::Wait { reason })) => (None, reason),
            None => (None, String::new()),
        }
    }

    /// Whether `run` has a nested command with this id.
    pub fn has_nested(&self, run: &str, id: &str) -> bool {
        let nested = self.find(run).map(|i| &self.runs[i].record.nested);
        nested.is_some_and(|nested| nested.iter().any(|n| n.id == id))
    }

    /// Whether `run` is active and uses this directory for its own command.
    pub fn is_in(&self, run: &str, used: &UsedDir) -> bool {
        let submit = self.find(run).map(|i| &self.runs[i].record.submit);
        submit.is_some_and(|s| s.origin == used.origin && s.dir == used.dir)
    }

    /// The other run that uses this directory, and the runner that has it.
    pub fn other_in(&self, run: &str, used: &UsedDir) -> Option<(RunId, String)> {
        let others = self.active().into_iter().filter(|a| a.run != run);
        others
            .filter(|a| a.origin == used.origin && a.dir == used.dir)
            .map(|a| (a.run, a.runner))
            .next()
    }

    // --- inputs ---

    fn submitted(&mut self, run: RunId, mut submit: Submit, now: Now) {
        let env = std::mem::take(&mut submit.env);
        let record = RunRecord {
            order: self.next_order,
            run: run.clone(),
            state: RunState::Queued,
            runner: None,
            weight: submit.task.weight,
            submit,
            submitted: now.wall,
            started_at: None,
            ended: None,
            exit_code: None,
            duration_s: None,
            reason: None,
            incomplete: false,
            cancel: None,
            copy_to: None,
            nested: Vec::new(),
        };
        self.next_order += 1;
        self.runs.push(Run::new(record, Some(env), now));
        self.effects.push(Effect::Persist(run));
    }

    fn cancel(&mut self, run: &str, reason: &str, now: Now) {
        let Some(i) = self.find(run) else { return };
        let run = &mut self.runs[i];
        run.owner_due = None;
        let state = &run.record.state;
        // An unknown state may be one before it has a runner.
        let waits =
            matches!(state, RunState::Queued | RunState::Syncing) || run.record.runner.is_none();
        match state.is_over() {
            // The command itself was not cancelled.
            false if *state == RunState::Pulling => {
                let why = format!("its outputs were not copied back: {reason}");
                self.pulled(i, Some(why), now)
            }
            false if waits => self.end(i, RunState::Cancelled, Some(reason.into()), now),
            false if run.record.cancel.is_none() => {
                run.record.cancel = Some(reason.into());
                self.effects.push(Effect::Persist(run.record.run.clone()));
                self.kill(i);
            }
            _ => {}
        }
    }

    fn prioritise(&mut self, run: &str, priority: i32, now: Now) {
        let Some(i) = self.find(run) else { return };
        let record = &mut self.runs[i].record;
        if record.state != RunState::Queued || record.submit.task.priority == priority {
            return;
        }
        record.submit.task.priority = priority;
        self.effects.push(Effect::Persist(run.into()));
        // At once, however short ago the last reason was announced. A new one follows
        // when it is due.
        let event = self.runs[i].event();
        self.emit(EventBody::RunQueued(event), now);
    }

    fn runner_up(&mut self, hello: RunnerHello, now: Now) {
        let name = hello.config.name.clone();
        let config = hello.config;
        match self.runners.get_mut(&name) {
            Some(runner) => runner.record.config = config,
            None => {
                let runner = Runner::new(RunnerRecord {
                    config,
                    draining: false,
                    last_assigned: 0,
                });
                self.runners.insert(name.clone(), runner);
            }
        }
        self.effects.push(Effect::PersistRunner(name.clone()));
        let active = self.active();
        if let Some(runner) = self.runners.get_mut(&name) {
            runner.online = true;
            runner.reported = false;
            runner.outdated = None;
            runner.version = Some(hello.version);
            let info = runner.info(&active);
            let event = RunnerOnline {
                runner: info.name,
                version: info.version,
                remote: info.remote,
                draining: info.draining,
                slots: info.slots,
                used: info.used,
                blocked: info.blocked,
                capabilities: info.capabilities,
                external: info.external,
            };
            self.emit(EventBody::RunnerOnline(event), now);
        }
        // It may be new.
        self.refresh_holds(now);
        self.refresh_blocked(&name, now);

        for ended in hello.finished {
            if let Some(i) = self.active_on(&ended.run, &name) {
                self.finished(i, ended, now);
            }
        }
        for run in &hello.active {
            match self.active_on(run, &name) {
                Some(i) => {
                    // The message that it started may have been lost.
                    let record = &self.runs[i].record;
                    if record.state != RunState::Running {
                        let at = record.started_at.clone();
                        self.running(i, at.unwrap_or_else(|| rfc3339(now.wall)), now);
                    }
                    self.kill(i);
                }
                None => self.kill_stray(&name, run),
            }
        }
        for i in 0..self.runs.len() {
            let run = &self.runs[i];
            if run.is_active_on(&name) && !hello.active.contains(&run.record.run) {
                let (state, reason) = match &run.record.cancel {
                    Some(reason) => (RunState::Cancelled, reason.clone()),
                    None => (RunState::Lost, format!("{name} came back without it")),
                };
                self.end(i, state, Some(reason), now);
            }
        }
    }

    fn runner_down(&mut self, name: &str, now: Now) {
        let Some(runner) = self.runners.get_mut(name).filter(|r| r.online) else {
            return;
        };
        runner.online = false;
        runner.reported = false;
        runner.version = None;
        // Not known any more. That it is offline says enough.
        runner.blocked = None;
        for i in 0..self.runs.len() {
            let run = &mut self.runs[i];
            if run.record.state == RunState::Syncing && run.record.runner.as_deref() == Some(name) {
                run.back_to_queue();
                self.effects.push(Effect::Persist(run.record.run.clone()));
            }
        }
        let event = RunnerEvent {
            runner: name.into(),
        };
        self.emit(EventBody::RunnerOffline(event), now);
        self.refresh_blocked(name, now);
    }

    fn report(&mut self, name: &str, mut report: RunnerReport, now: Now) {
        report.external = by_name(report.external);
        let Some(runner) = self.runners.get_mut(name).filter(|r| r.online) else {
            return;
        };
        runner.reported = true;
        runner.pressure = report.pressure;
        runner.load_high = report.load_high;
        let before = std::mem::replace(&mut runner.external, report.external.clone());
        for run in self.runs.iter_mut().filter(|r| r.is_active_on(name)) {
            let id = &run.record.run;
            run.observed = report.observed.get(id).copied().unwrap_or(0);
            run.observed_locks = report.run_locks.get(id).cloned().unwrap_or_default();
        }
        let event = |e: &ExternalInfo| ExternalEvent {
            runner: name.into(),
            name: e.name.clone(),
            slots: e.slots,
            block_from: e.block_from,
            locks: e.locks.clone(),
        };
        for gone in &before {
            if !report.external.iter().any(|e| e.name == gone.name) {
                self.emit(EventBody::ExternalStopped(event(gone)), now);
            }
        }
        // Also when it now takes another number of slots, or other locks.
        for new in report.external.iter().filter(|e| !before.contains(e)) {
            self.emit(EventBody::ExternalStarted(event(new)), now);
        }
        self.refresh_blocked(name, now);
    }

    fn started(&mut self, runner: &str, run: &str, at: String, now: Now) {
        let Some(i) = self.active_on(run, runner) else {
            return self.kill_stray(runner, run);
        };
        if self.runs[i].record.state != RunState::Running {
            self.running(i, at, now);
        }
    }

    fn refused(&mut self, name: &str, run: &str, report: RunnerReport, now: Now) {
        self.report(name, report, now);
        let Some(i) = self.active_on(run, name) else {
            return;
        };
        if let Some(reason) = self.runs[i].record.cancel.clone() {
            return self.end(i, RunState::Cancelled, Some(reason), now);
        }
        if self.runs[i].record.state != RunState::Assigned {
            // Its environment is gone, so it cannot be started again.
            let reason = format!("{name} refused it after it had started");
            return self.end(i, RunState::Lost, Some(reason), now);
        }
        let run = &mut self.runs[i];
        run.back_to_queue();
        self.effects.push(Effect::Persist(run.record.run.clone()));

        // Usually the report explains the refusal and the scheduler waits. If it
        // would give the run straight back, it has to be slowed down.
        let q = self.runs[i].queued(now);
        let decision = decide(&[q], &self.views(), &self.active()).pop();
        if let Some((_, Outcome::Assign { runner, .. })) = decision
            && runner == name
        {
            let run = &mut self.runs[i];
            let pause = MAX_RETRY_S.min(1 << run.refusals.min(10));
            run.refusals += 1;
            run.retry_at = Some(now.steady + Duration::from_secs(pause));
        }
    }

    fn copied(&mut self, run: &str, id: u64, error: Option<String>, now: Now) {
        let Some(i) = self.copying(run, id) else {
            return;
        };
        let record = &self.runs[i].record;
        let name = record.runner.clone().unwrap_or_default();
        match (&record.state, error) {
            (RunState::Pulling, error) => {
                let why = error.map(|e| format!("its outputs were not copied back: {e}"));
                self.pulled(i, why, now)
            }
            (_, Some(e)) => {
                let reason = format!("its directory could not be copied to {name}: {e}");
                self.end(i, RunState::Cancelled, Some(reason), now)
            }
            _ => self.start(i, name, now),
        }
    }

    /// The end of a run whose outputs are back, or never will be.
    fn pulled(&mut self, i: usize, problem: Option<String>, now: Now) {
        let known = self.runs[i].record.reason.clone();
        let reasons: Vec<String> = known.into_iter().chain(problem).collect();
        let reason = (!reasons.is_empty()).then(|| reasons.join("; "));
        self.end(i, RunState::Finished, reason, now);
    }

    fn finished(&mut self, i: usize, ended: FinishedRun, now: Now) {
        let record = &mut self.runs[i].record;
        record.exit_code = ended.exit_code;
        record.duration_s = Some(ended.duration_s);
        record.incomplete = ended.incomplete;
        if ended.exit_code.is_some() {
            if record.started_at.is_none() {
                let duration = Duration::try_from_secs_f64(ended.duration_s).unwrap_or_default();
                record.started_at =
                    Some(rfc3339(now.wall.checked_sub(duration).unwrap_or(now.wall)));
            }
            let outputs = record.submit.copy.as_ref().map(|c| !c.outputs.is_empty());
            if let Some(copy_to) = &mut record.copy_to
                && outputs == Some(true)
                && record.cancel.is_none()
            {
                // Not that of the way there, whose `copied` may be repeated.
                copy_to.id = self.seq;
                record.state = RunState::Pulling;
                record.reason = ended.reason;
                let event = EventBody::RunPulling(self.runs[i].event());
                self.effects.push(Effect::Persist(ended.run));
                return self.emit(event, now);
            }
            return self.end(i, RunState::Finished, ended.reason, now);
        }
        let reason = ended
            .reason
            .or_else(|| record.cancel.clone())
            .unwrap_or_else(|| "ended without an exit code".into());
        self.end(i, RunState::Cancelled, Some(reason), now);
    }

    // --- what follows from any input ---

    fn settle(&mut self, now: Now) {
        let keep = self.timing.keep_ended;
        self.runs.retain(|r| match r.record.ended {
            Some(ended) => since(ended, now.wall) < keep || since(ended, now.wall).is_zero(),
            None => true,
        });
        let is_due = |r: &&Run| r.owner_due.is_some_and(|due| now.steady >= due);
        let abandoned: Vec<RunId> = self
            .runs
            .iter()
            .filter(is_due)
            .map(|r| r.record.run.clone())
            .collect();
        for run in abandoned {
            self.cancel(&run, "the client did not come back", now);
        }
        self.forget_turned_away(now);
        self.schedule(now);
        for i in 0..self.runs.len() {
            let run = &self.runs[i];
            if run.record.state == RunState::Queued
                && let Some(limit) = run.record.submit.max_wait_s
                && run.waited(now) >= Duration::from_secs(limit)
            {
                let reason = format!("did not start within {limit} s");
                self.end(i, RunState::Cancelled, Some(reason), now);
            }
        }
    }

    /// A runner that has stopped trying is just offline.
    fn forget_turned_away(&mut self, now: Now) {
        let keep = self.timing.turned_away;
        let is_gone = |r: &&mut Runner| {
            let since = r.outdated.as_ref().map(|(_, at)| *at);
            since.is_some_and(|at| now.steady.saturating_duration_since(at) >= keep)
        };
        let mut names = Vec::new();
        for runner in self.runners.values_mut().filter(is_gone) {
            runner.outdated = None;
            names.push(runner.name().to_string());
        }
        for name in names {
            self.refresh_blocked(&name, now);
        }
    }

    fn schedule(&mut self, now: Now) {
        for (run, outcome) in decide(&self.queue(now), &self.views(), &self.active()) {
            let Some(i) = self.find(&run) else { continue };
            match outcome {
                Outcome::Assign { runner, weight } => self.assign(i, runner, weight, now),
                Outcome::Reject { reason } if now.steady >= self.reject_from => {
                    if self.runs[i].announced.is_none() {
                        self.announce(i, None, now);
                    }
                    let reason = impossible(&reason);
                    self.end(i, RunState::Cancelled, Some(reason), now);
                }
                Outcome::Reject { reason } | Outcome::Wait { reason } => {
                    self.announce(i, Some(reason), now);
                }
            }
        }
        for i in 0..self.runs.len() {
            if self.runs[i].record.state != RunState::Queued || !self.runs[i].is_paused(now) {
                continue;
            }
            let q = self.runs[i].queued(now);
            let reason = match decide(&[q], &self.views(), &self.active()).pop() {
                Some((_, Outcome::Wait { reason } | Outcome::Reject { reason })) => reason,
                Some((_, Outcome::Assign { runner, .. })) => {
                    format!("{runner}: refused to start it, trying again soon")
                }
                None => continue,
            };
            self.announce(i, Some(reason), now);
        }
    }

    fn assign(&mut self, i: usize, runner: String, weight: u32, now: Now) {
        if self.runs[i].announced.is_none() {
            self.announce(i, None, now);
        }
        let last = self.runners.values().map(|r| r.record.last_assigned).max();
        if let Some(r) = self.runners.get_mut(&runner) {
            r.record.last_assigned = last.unwrap_or(0) + 1;
        }
        let config = self.runners.get(&runner).map(|r| &r.record.config);
        let copy_to = config.filter(|c| c.is_remote()).and_then(|config| {
            let name = copy_name(&self.runs[i].record.submit)?;
            Some(CopyTo {
                // Each assignment has events of its own.
                id: self.seq,
                ssh: config.ssh.clone()?,
                path: format!("{}/{name}", config.work.as_ref()?),
            })
        });
        let run = &mut self.runs[i];
        run.record.runner = Some(runner.clone());
        run.record.copy_to = copy_to;
        run.record.weight = weight;
        run.waiting_for = None;
        run.retry_at = None;
        self.effects.push(Effect::PersistRunner(runner.clone()));
        if run.record.copy_to.is_none() {
            return self.start(i, runner, now);
        }
        // Starts once the client has copied the directory.
        run.record.state = RunState::Syncing;
        let event = EventBody::RunSyncing(run.event());
        self.effects.push(Effect::Persist(run.record.run.clone()));
        self.emit(event, now);
    }

    /// Gives a run to its runner.
    fn start(&mut self, i: usize, runner: String, now: Now) {
        let run = &mut self.runs[i];
        run.record.state = RunState::Assigned;
        let id = run.record.run.clone();
        let mut submit = run.record.submit.clone();
        submit.env = run.env.clone().unwrap_or_default();
        if run.record.copy_to.is_some() {
            // The others are about this machine, and may be secret.
            let goes = submit.copy.as_ref().map(|c| c.env.as_slice());
            submit
                .env
                .retain(|name, _| goes.unwrap_or_default().contains(name));
        }
        let weight = run.record.weight;
        let event = EventBody::RunAssigned(run.event());
        self.effects.push(Effect::Persist(id.clone()));
        self.emit(event, now);
        let start = ToRunner::Start {
            run: id,
            submit: Box::new(submit),
            weight,
        };
        self.effects.push(Effect::ToRunner(runner, start));
    }

    /// Announces a queued run, or a new reason why it waits.
    fn announce(&mut self, i: usize, reason: Option<String>, now: Now) {
        let every = self.timing.announce_every;
        let run = &mut self.runs[i];
        let due = match run.announced {
            None => true,
            Some(at) => run.waiting_for != reason && now.steady.duration_since(at) >= every,
        };
        if !due {
            return;
        }
        run.waiting_for = reason;
        run.announced = Some(now.steady);
        let event = RunEvent {
            runner: run.returned_by.take(),
            ..run.event()
        };
        self.emit(EventBody::RunQueued(event), now);
    }

    fn running(&mut self, i: usize, at: String, now: Now) {
        let run = &mut self.runs[i];
        run.record.state = RunState::Running;
        run.record.started_at = Some(at);
        run.env = None;
        let event = EventBody::RunStarted(run.event());
        self.effects.push(Effect::Persist(run.record.run.clone()));
        self.emit(event, now);
    }

    fn end(&mut self, i: usize, state: RunState, reason: Option<String>, now: Now) {
        let run = &mut self.runs[i];
        // The weight it really took, as long as it still counts as active.
        run.record.weight = run.weight();
        run.record.state = state.clone();
        run.record.reason = reason;
        run.record.ended = Some(now.wall);
        run.env = None;
        run.owner_due = None;
        run.record.nested.clear();
        run.waiting_for = None;
        let event = run.event();
        self.effects.push(Effect::Persist(run.record.run.clone()));
        let body = match state {
            RunState::Finished => EventBody::RunFinished(event),
            RunState::Lost => EventBody::RunLost(event),
            _ => EventBody::RunCancelled(event),
        };
        self.emit(body, now);
    }

    /// Tells the runner to end a cancelled run, if it is there to hear it.
    fn kill(&mut self, i: usize) {
        let record = &self.runs[i].record;
        let (Some(name), Some(reason)) = (&record.runner, &record.cancel) else {
            return;
        };
        if self.runners.get(name).is_some_and(|r| r.online) {
            let kill = ToRunner::Kill {
                run: record.run.clone(),
                reason: reason.clone(),
            };
            self.effects.push(Effect::ToRunner(name.clone(), kill));
        }
    }

    fn kill_stray(&mut self, runner: &str, run: &str) {
        let kill = ToRunner::Kill {
            run: run.into(),
            reason: "the coordinator does not expect it to run".into(),
        };
        self.effects.push(Effect::ToRunner(runner.into(), kill));
    }

    fn refresh_holds(&mut self, now: Now) {
        let names: Vec<String> = self.runners.keys().cloned().collect();
        for name in names {
            let held = self.holds.values().flatten().any(|held| *held == name);
            if let Some(runner) = self.runners.get_mut(&name).filter(|r| r.held != held) {
                runner.held = held;
                self.refresh_blocked(&name, now);
            }
        }
    }

    fn refresh_blocked(&mut self, name: &str, now: Now) {
        let Some(runner) = self.runners.get_mut(name) else {
            return;
        };
        let blocked = runner.why_blocked();
        if runner.blocked == blocked {
            return;
        }
        runner.blocked = blocked.clone();
        let runner = name.to_string();
        let body = match blocked {
            Some(reason) => EventBody::RunnerBlocked { runner, reason },
            None => EventBody::RunnerFree(RunnerEvent { runner }),
        };
        self.emit(body, now);
    }

    fn emit(&mut self, body: EventBody, now: Now) {
        self.seq += 1;
        self.effects.push(Effect::Emit(Box::new(Event {
            seq: self.seq,
            ts: rfc3339(now.wall),
            body,
        })));
    }

    // --- looking things up ---

    fn find(&self, run: &str) -> Option<usize> {
        self.runs.iter().position(|r| r.record.run == run)
    }

    /// The run if its client is asked for this copy.
    fn copying(&self, run: &str, id: u64) -> Option<usize> {
        self.find(run).filter(|&i| {
            let record = &self.runs[i].record;
            record.is_copying() && record.copy_to.as_ref().is_some_and(|c| c.id == id)
        })
    }

    pub fn is_copying(&self, run: &str, id: u64) -> bool {
        self.copying(run, id).is_some()
    }

    /// The names of the copies on a runner that clients use now.
    pub fn copies_in_use(&self, runner: &str) -> Vec<String> {
        let runs = self.runs.iter().map(|r| &r.record);
        runs.filter(|r| r.state.is_active() && r.runner.as_deref() == Some(runner))
            .filter_map(|r| copy_name(&r.submit))
            .collect()
    }

    fn active_on(&self, run: &str, runner: &str) -> Option<usize> {
        self.find(run)
            .filter(|&i| self.runs[i].is_active_on(runner))
    }

    /// The runs to decide about, from the oldest, whatever their priorities.
    fn queue(&self, now: Now) -> Vec<Queued> {
        self.runs
            .iter()
            .filter(|r| r.record.state == RunState::Queued && !r.is_paused(now))
            .map(|r| r.queued(now))
            .collect()
    }

    fn views(&self) -> Vec<RunnerView> {
        self.runners.values().map(Runner::view).collect()
    }

    /// Every run that has been assigned and is not known to have ended, also
    /// when its runner is away. The directories of nested commands are entries of
    /// their own, which take nothing else.
    fn active(&self) -> Vec<Active> {
        let mut active = Vec::new();
        for run in self.runs.iter().filter(|r| r.record.state.is_active()) {
            let record = &run.record;
            // Its command has ended, so only the directory is still in use.
            let pulls = record.state == RunState::Pulling;
            let locks = record.submit.task.locks.iter().chain(&run.observed_locks);
            let own = Active {
                run: record.run.clone(),
                runner: record.runner.clone().unwrap_or_default(),
                origin: record.submit.origin.clone(),
                dir: record.submit.dir.clone(),
                weight: if pulls { 0 } else { run.weight() },
                locks: locks.filter(|_| !pulls).cloned().collect(),
            };
            let nested = record.nested.iter().map(|Nested { used, .. }| Active {
                origin: used.origin.clone(),
                dir: used.dir.clone(),
                weight: 0,
                locks: Vec::new(),
                ..own.clone()
            });
            active.extend(nested);
            active.push(own);
        }
        active
    }
}

/// Two rules may have the same name. Outside of the runner they are one program, as
/// whoever follows the events could not tell them apart.
fn by_name(programs: Vec<ExternalInfo>) -> Vec<ExternalInfo> {
    let mut all: Vec<ExternalInfo> = Vec::new();
    for program in programs {
        match all.iter_mut().find(|e| e.name == program.name) {
            Some(same) => {
                same.slots = same.slots.saturating_add(program.slots);
                let limits = [same.block_from, program.block_from];
                same.block_from = limits.into_iter().flatten().min();
                same.locks.extend(program.locks);
            }
            None => all.push(program),
        }
    }
    all
}

fn impossible(reason: &str) -> String {
    format!("no known runner can take it: {reason}")
}

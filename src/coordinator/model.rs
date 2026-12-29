//! What `state` works with: its inputs and effects, a run and a runner.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::AddAssign;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};

use crate::proto::{
    CopyTo, Event, ExternalInfo, FinishedRun, Pressure, RunEvent, RunId, RunInfo, RunState,
    RunnerHello, RunnerInfo, RunnerPublic, RunnerReport, Submit, ToRunner,
};
use crate::scheduler::{Active, HELD, Queued, RunnerView, guard, used};

/// The time on both clocks.
#[derive(Debug, Clone, Copy)]
pub struct Now {
    /// For what people see and what is stored. It counts sleep, and somebody may set
    /// it.
    pub wall: SystemTime,
    /// For how long something takes: it only goes forward, and stands still while the
    /// machine sleeps. It means nothing to another process.
    pub steady: Instant,
}

impl Now {
    pub fn read() -> Now {
        Now {
            wall: SystemTime::now(),
            steady: Instant::now(),
        }
    }
}

impl AddAssign<Duration> for Now {
    fn add_assign(&mut self, time: Duration) {
        self.wall += time;
        self.steady += time;
    }
}

#[derive(Debug, Clone)]
pub struct Timing {
    /// How often the state is looked at when nothing happens.
    pub tick: Duration,
    /// After a start: how long owners have to come back, and how long a run that
    /// no known runner can take still waits.
    pub restart_grace: Duration,
    /// How long an ended run stays in the snapshot.
    pub keep_ended: Duration,
    /// The shortest time between two reasons announced for one waiting run.
    pub announce_every: Duration,
    /// How long a runner that was turned away counts as one that is trying. It comes
    /// again every minute.
    pub turned_away: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            tick: Duration::from_secs(1),
            restart_grace: Duration::from_secs(60),
            keep_ended: Duration::from_secs(60),
            announce_every: Duration::from_secs(5),
            turned_away: Duration::from_secs(150),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    Submitted {
        run: RunId,
        submit: Box<Submit>,
    },
    /// The client that waits for the run is connected again.
    OwnerBack(RunId),
    OwnerGone(RunId),
    Cancel(RunId),
    /// Only for a run that waits.
    Prioritise {
        run: RunId,
        priority: i32,
    },
    RunnerUp(RunnerHello),
    /// A runner was turned away because of its version.
    RunnerOutdated {
        runner: String,
        version: String,
    },
    RunnerDown(String),
    Report {
        runner: String,
        report: RunnerReport,
    },
    Started {
        runner: String,
        run: RunId,
        at: String,
    },
    Refused {
        runner: String,
        run: RunId,
        report: RunnerReport,
    },
    /// The client has copied what it was asked for, or could not.
    Copied {
        run: RunId,
        id: u64,
        error: Option<String>,
    },
    Finished {
        runner: String,
        ended: FinishedRun,
    },
    Drain {
        runner: String,
        on: bool,
    },
    /// Removes a runner, see `State::may_forget`.
    Forget(String),
    /// Nothing new starts on these runners until the connection `holder` is gone.
    Hold {
        holder: u64,
        runners: Vec<String>,
    },
    Release(u64),
    /// A command inside of the run uses a directory.
    Nested {
        run: RunId,
        nested: Nested,
    },
    /// It has ended with all that belongs to it.
    NestEnded {
        run: RunId,
        id: String,
    },
    Tick,
}

/// Persisting comes first, whatever the order here.
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    /// A message to a connected runner, by name.
    ToRunner(String, ToRunner),
    Emit(Box<Event>),
    Persist(RunId),
    /// Also after it was forgotten: then nothing of it stays stored.
    PersistRunner(String),
}

/// A directory and the machine it is on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsedDir {
    pub origin: String,
    pub dir: PathBuf,
}

/// A command inside of a run, in another directory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Nested {
    /// Chosen by its client.
    pub id: String,
    pub used: UsedDir,
}

/// What is kept about a run, on disk for good.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunRecord {
    /// Place in the queue.
    pub order: u64,
    pub run: RunId,
    /// Always without `env`, which is kept apart until the run starts.
    pub submit: Submit,
    pub state: RunState,
    pub runner: Option<String>,
    /// The assigned one, or before that the one of the task.
    pub weight: u32,
    pub submitted: SystemTime,
    pub started_at: Option<String>,
    pub ended: Option<SystemTime>,
    pub exit_code: Option<i32>,
    pub duration_s: Option<f64>,
    pub reason: Option<String>,
    /// Not all of its output could be stored.
    #[serde(default)]
    pub incomplete: bool,
    /// Why it is to be killed. It counts as active until its runner says it ended.
    pub cancel: Option<String>,
    /// Where the copy is, if its runner is on another machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy_to: Option<CopyTo>,
    /// Commands inside of it that use another directory. Only their clients know when
    /// all has ended there, so what one that was killed has left here stays until the
    /// end of the run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nested: Vec<Nested>,
}

impl RunRecord {
    /// Whether it is in the hands of its client, and its runner does not have it.
    pub fn is_copying(&self) -> bool {
        matches!(self.state, RunState::Syncing | RunState::Pulling)
    }

    pub fn info(&self) -> RunInfo {
        RunInfo {
            run: self.run.clone(),
            project: self.submit.project.clone(),
            dir: self.submit.dir.clone(),
            id: self.submit.task.id.clone(),
            kind: self.submit.task.kind.clone(),
            command: shown(&self.submit.command),
            agent: self.submit.agent.clone(),
            agent_session: self.submit.agent_session.clone(),
            state: self.state.clone(),
            runner: self.runner.clone(),
            // Only the state knows.
            runner_offline: false,
            weight: self.weight,
            locks: self.submit.task.locks.clone(),
            priority: self.submit.task.priority,
            submitted_at: rfc3339(self.submitted),
            started_at: self.started_at.clone(),
            waiting_for: None,
            exit_code: self.exit_code,
            duration_s: self.duration_s,
            reason: self.reason.clone(),
            copy_to: self.copy_to.clone().filter(|_| self.is_copying()),
        }
    }
}

/// The longest part of a command that is told to others, in bytes. Every event of the run
/// has it.
const SHOWN_COMMAND: usize = 8 * 1024;

fn shown(command: &str) -> String {
    if command.len() <= SHOWN_COMMAND {
        return command.into();
    }
    let is_end = |i: &usize| command.is_char_boundary(*i);
    let end = (0..=SHOWN_COMMAND).rev().find(is_end).unwrap_or(0);
    format!("{}…", &command[..end])
}

/// What is kept about a runner, so that it is known while it is away.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerRecord {
    pub config: RunnerPublic,
    pub draining: bool,
    pub last_assigned: u64,
}

pub type Env = BTreeMap<String, String>;

pub struct Run {
    pub record: RunRecord,
    /// There until the run starts.
    pub env: Option<Env>,
    /// Slots the run was last seen to take.
    pub observed: u32,
    /// Locks of the programs that were last seen in it. It holds them, but a nested
    /// command must not rely on that, so nobody is told.
    pub observed_locks: BTreeSet<String>,
    /// Cancelled at this time unless its owner comes back.
    pub owner_due: Option<Instant>,
    /// Why it waits, as last announced. The snapshot shows the same, or a
    /// subscriber could be left with a reason that no event corrects.
    pub waiting_for: Option<String>,
    pub announced: Option<Instant>,
    pub returned_by: Option<String>,
    pub refusals: u32,
    pub retry_at: Option<Instant>,
    /// When this process got to know it, and how long it had waited by then. Only the
    /// wall clock says that after a restart.
    known_since: Instant,
    waited_before: Duration,
}

impl Run {
    pub fn new(record: RunRecord, env: Option<Env>, now: Now) -> Run {
        Run {
            known_since: now.steady,
            waited_before: since(record.submitted, now.wall),
            record,
            env,
            observed: 0,
            observed_locks: BTreeSet::new(),
            owner_due: None,
            waiting_for: None,
            announced: None,
            returned_by: None,
            refusals: 0,
            retry_at: None,
        }
    }

    pub fn is_active_on(&self, runner: &str) -> bool {
        let has_it = self.record.state.is_active() && !self.record.is_copying();
        has_it && self.record.runner.as_deref() == Some(runner)
    }

    pub fn weight(&self) -> u32 {
        match self.record.state.is_active() {
            true => self.record.weight.max(self.observed),
            false => self.record.weight,
        }
    }

    pub fn info(&self) -> RunInfo {
        RunInfo {
            weight: self.weight(),
            waiting_for: self.waiting_for.clone(),
            ..self.record.info()
        }
    }

    pub fn event(&self) -> RunEvent {
        let info = self.info();
        RunEvent {
            run: info.run,
            project: info.project,
            dir: info.dir,
            id: info.id,
            kind: info.kind,
            command: info.command,
            agent: info.agent,
            agent_session: info.agent_session,
            runner: info.runner,
            weight: info.weight,
            locks: info.locks,
            priority: info.priority,
            submitted_at: info.submitted_at,
            started_at: info.started_at,
            exit_code: info.exit_code,
            duration_s: info.duration_s,
            waiting_for: info.waiting_for,
            reason: info.reason,
        }
    }

    /// Gives it back from its runner, which has not started it.
    pub fn back_to_queue(&mut self) {
        self.record.state = RunState::Queued;
        self.returned_by = self.record.runner.take();
        self.record.copy_to = None;
        self.record.weight = self.record.submit.task.weight;
        self.observed = 0;
        self.observed_locks.clear();
        self.announced = None;
    }

    pub fn is_paused(&self, now: Now) -> bool {
        self.retry_at.is_some_and(|at| now.steady < at)
    }

    /// How long ago it was submitted.
    pub fn waited(&self, now: Now) -> Duration {
        self.waited_before + now.steady.duration_since(self.known_since)
    }

    pub fn queued(&self, now: Now) -> Queued {
        let record = &self.record;
        queued(&record.run, &record.submit, self.waited(now))
    }
}

pub fn queued(run: &str, submit: &Submit, waited: Duration) -> Queued {
    Queued {
        run: run.into(),
        origin: submit.origin.clone(),
        dir: submit.dir.clone(),
        task: submit.task.clone(),
        force: submit.force,
        waited,
        can_move: submit.copy.is_some(),
    }
}

pub struct Runner {
    pub record: RunnerRecord,
    pub online: bool,
    /// Has said what runs on its machine since it connected. Until then nothing
    /// is given to it.
    pub reported: bool,
    pub external: Vec<ExternalInfo>,
    pub pressure: Pressure,
    pub load_high: bool,
    /// Its diwork is being replaced.
    pub held: bool,
    /// The diwork that it runs, while it is connected.
    pub version: Option<String>,
    /// The version it was turned away with, and when. Forgotten when it does not try
    /// any more.
    pub outdated: Option<(String, Instant)>,
    /// As last announced.
    pub blocked: Option<String>,
}

impl Runner {
    pub fn new(record: RunnerRecord) -> Runner {
        Runner {
            record,
            online: false,
            reported: false,
            external: Vec::new(),
            pressure: Pressure::Normal,
            load_high: false,
            held: false,
            version: None,
            outdated: None,
            blocked: None,
        }
    }

    pub fn name(&self) -> &str {
        &self.record.config.name
    }

    pub fn info(&self, active: &[Active]) -> RunnerInfo {
        let view = self.view();
        let turned_away = || self.outdated.as_ref().map(|(version, _)| version.clone());
        RunnerInfo {
            online: self.online,
            version: self.version.clone().or_else(turned_away),
            remote: view.remote,
            draining: view.draining,
            slots: view.slots,
            used: used(&view, active),
            blocked: self.blocked.clone(),
            name: view.name,
            capabilities: view.capabilities,
            external: view.external,
        }
    }

    pub fn view(&self) -> RunnerView {
        let config = &self.record.config;
        RunnerView {
            name: config.name.clone(),
            online: self.online && self.reported,
            draining: self.record.draining,
            held: self.held,
            slots: config.slots,
            priority: config.priority,
            capabilities: config.capabilities.clone(),
            external: self.external.clone(),
            pressure: self.pressure,
            load_high: self.load_high,
            start_on_memory_warning: config.start_on_memory_warning,
            remote: config.is_remote(),
            last_assigned: self.record.last_assigned,
        }
    }

    pub fn why_blocked(&self) -> Option<String> {
        if let Some((version, _)) = &self.outdated {
            return Some(format!("runs diwork {version}, which needs an update"));
        }
        // It ends by itself, and `draining` has a field of its own.
        if self.held {
            return Some(HELD.into());
        }
        if self.record.draining {
            return Some("draining".into());
        }
        let known = self.online && self.reported;
        known.then(|| guard(&self.view())).flatten().map(Into::into)
    }
}

/// Zero when the clock was set back.
pub fn since(then: SystemTime, now: SystemTime) -> Duration {
    now.duration_since(then).unwrap_or_default()
}

/// The same for a time that no calendar has, as it would panic: times come from runners.
pub fn rfc3339(t: SystemTime) -> String {
    let year_9999 = SystemTime::UNIX_EPOCH + Duration::from_secs(253_402_300_799);
    let t = t.clamp(SystemTime::UNIX_EPOCH, year_9999);
    humantime::format_rfc3339_seconds(t).to_string()
}

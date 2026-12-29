//! Messages on the socket, one JSON object per line. See `wire` for framing.
//!
//! `Request`, `ClientRequest`, `Response` and everything inside them are the
//! public API: within `api` 1, fields and events are only ever added.
//! `RunnerHello`, `RunnerPublic`, `ToRunner` and `FromRunner` are internal and
//! not part of it, although a runner sends its hello as a `Request`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::config::{CopySpec, ExternalRule, Kind, RunnerConfig, TaskSpec};

/// Version of the public API.
pub const API: u32 = 1;
/// Version of the protocol between the coordinator and a runner.
pub const RUNNER_PROTOCOL: u32 = 1;

/// The `coordinator` of a runner that uses the socket.
pub const LOCAL: &str = "unix";

/// `r-` followed by 8 hex digits.
pub type RunId = String;

/// What a client sends: a request and the API it was written for.
///
/// A connection takes one request after another. Closing it, or sending more
/// before the answer to `Submit`, `Attach`, `Logs` or `Subscribe` has ended,
/// ends that answer and the connection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientRequest {
    #[serde(default = "first_api")]
    pub api: u32,
    #[serde(flatten)]
    pub request: Request,
}

/// A request without `api` was written for the first one, whatever `API` is now.
fn first_api() -> u32 {
    1
}

impl From<Request> for ClientRequest {
    fn from(request: Request) -> Self {
        ClientRequest { api: API, request }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Submit(Box<Submit>),
    /// Answers with the decision a `Submit` would get, without running it.
    Why(Box<Submit>),
    /// Follows a run to its end: `Run` whenever it changes, its output from
    /// `offset`, then `LogEnd` and the final `Run`. An `Error` with the code
    /// `log` in between means that output is missing. A `Run` that has ended but
    /// has `runner_offline` is not the final one: the rest of the output waits for
    /// the runner. The same follows `Accepted` after a `Submit` without `detach`.
    Attach {
        run: RunId,
        /// The run is cancelled when this connection closes, unless it is detached.
        owner: bool,
        /// `next` of the last `Log` that arrived.
        #[serde(default, skip_serializing_if = "is_zero")]
        offset: u64,
    },
    Status,
    /// Answers with a snapshot and then sends every event. With `since`, the
    /// events after that number come instead of the snapshot if they are still
    /// known. With `project` or `run`, nothing is sent about the runners except
    /// `runner.online` and `runner.offline`. Who does not keep up is disconnected.
    Subscribe {
        #[serde(skip_serializing_if = "Option::is_none")]
        since: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        project: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        runner: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        run: Option<RunId>,
    },
    Logs {
        run: RunId,
        offset: u64,
        follow: bool,
    },
    /// Answers with runs that have ended, the last one first, however long ago.
    History {
        /// Only those that ended before this one: `next` of the answer before.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before: Option<RunId>,
        /// How many at most, 50 without it, and never more than 200.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<String>,
        /// Only runs in this directory or below it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dir: Option<PathBuf>,
    },
    Cancel {
        run: RunId,
    },
    /// Changes the place of a waiting run in the queue.
    Priority {
        run: RunId,
        priority: i32,
    },
    Drain {
        runner: String,
        on: bool,
    },
    /// Removes a runner that is not connected and has no runs, for example one that has
    /// another name now. It is new when it ever connects again.
    Forget {
        runner: String,
    },
    /// Deletes the output of old runs on every runner that is connected. That of a run
    /// that is active, or has just ended, is kept.
    Cleanup {
        /// How long nobody has written to it.
        older_than_s: u64,
        /// Only says what would be deleted.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        dry_run: bool,
    },
    /// Nothing new starts on these runners until this connection closes. For the
    /// installer. What the user has said with `Drain` is another matter.
    Hold {
        runners: Vec<String>,
    },
    /// The command of `run` is about to run another one in `dir`, without a run of
    /// its own. After `Ok`, the directory is in use by `run` until `NestEnd` or the
    /// end of `run`, whatever happens to this connection. Never waits: it is refused
    /// while another run uses the directory.
    Nest {
        run: RunId,
        /// Chosen by the client, another one for each command. The same one again
        /// changes nothing.
        id: String,
        /// Name of the machine `dir` is on.
        origin: String,
        dir: PathBuf,
        /// Only asks. `Ok` means that it would be allowed now.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        why: bool,
    },
    /// The client has copied what `copy_to` of the run asked for, or could not. Only for
    /// the `id` that is there now: an older one changes nothing and is answered with the
    /// code `not_copying`.
    Copied {
        run: RunId,
        id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    /// The command from `Nest` and all that belongs to it have ended.
    NestEnd {
        run: RunId,
        id: String,
    },
    /// The first message of a runner.
    RunnerHello(RunnerHello),
}

fn is_zero<T: Default + PartialEq>(n: &T) -> bool {
    *n == T::default()
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Submit {
    /// Name of the machine the command comes from.
    pub origin: String,
    pub dir: PathBuf,
    pub project: String,
    pub command: String,
    /// The coding agent that has started it, as far as the client could tell. Left out when
    /// it knows of none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// The id of the agent's session, as the agent itself calls it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session: Option<String>,
    pub task: TaskSpec,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub detach: bool,
    #[serde(default)]
    pub force: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wait_s: Option<u64>,
    /// The client stays and can copy the directory to another machine and back. Without
    /// it the run never leaves its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy: Option<CopySpec>,
}

/// Shows the names of the variables only.
impl std::fmt::Debug for Submit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Submit")
            .field("origin", &self.origin)
            .field("dir", &self.dir)
            .field("project", &self.project)
            .field("command", &self.command)
            .field("agent", &self.agent)
            .field("agent_session", &self.agent_session)
            .field("task", &self.task)
            .field("env", &self.env.keys().collect::<Vec<_>>())
            .field("detach", &self.detach)
            .field("force", &self.force)
            .field("max_wait_s", &self.max_wait_s)
            .field("copy", &self.copy)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Queued,
    /// It has a runner on another machine, and the client copies the directory there.
    Syncing,
    Assigned,
    Running,
    /// The command has ended, and the client copies its outputs back.
    Pulling,
    Finished,
    Cancelled,
    Lost,
    /// Of a later version, as it came. The run counts as active.
    #[serde(untagged)]
    Unknown(String),
}

impl RunState {
    /// Whether it has been given to a runner and has not ended.
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            RunState::Syncing
                | RunState::Assigned
                | RunState::Running
                | RunState::Pulling
                | RunState::Unknown(_)
        )
    }

    /// Whether nothing more can happen to it.
    pub fn is_over(&self) -> bool {
        matches!(
            self,
            RunState::Finished | RunState::Cancelled | RunState::Lost
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunInfo {
    pub run: RunId,
    pub project: String,
    pub dir: PathBuf,
    pub id: String,
    pub kind: Kind,
    /// What was submitted. Cut when it is very long, and then it ends with `…`. Not there
    /// in the first versions.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    /// The coding agent that has started it, as far as the client could tell. Left out when
    /// it knows of none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// The id of the agent's session, as the agent itself calls it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session: Option<String>,
    pub state: RunState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    /// The runner that has the run is not connected, so nothing is known about how
    /// it goes, or its output cannot be read. Left out when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub runner_offline: bool,
    pub weight: u32,
    /// What it holds while it is active. Left out when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks: Vec<String>,
    /// Higher ones leave the queue first. Left out when 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub priority: i32,
    /// RFC 3339 in UTC, like every time here.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub submitted_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_for: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// While it is `syncing` or `pulling`: where the client has to copy to or from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy_to: Option<CopyTo>,
}

/// The copy of a directory on another machine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CopyTo {
    /// Another one each time the run gets a runner, see `Copied`.
    pub id: u64,
    /// The host as `ssh` takes it.
    pub ssh: String,
    /// The copy of the `root`.
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerInfo {
    pub name: String,
    pub online: bool,
    /// The diwork that it runs. There while it is connected, and after it was turned
    /// away because of its version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// It is on another machine than the coordinator. Left out when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remote: bool,
    /// Left out when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub draining: bool,
    pub slots: u32,
    pub used: u32,
    /// Why nothing new starts here, or null.
    pub blocked: Option<String>,
    /// Left out when empty.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<String>,
    pub external: Vec<ExternalInfo>,
}

/// A program outside diwork that currently takes slots.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalInfo {
    pub name: String,
    pub slots: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_from: Option<u32>,
    /// Held by the program as long as it takes slots. Left out when empty.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub locks: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub api: u32,
    /// The diwork that the coordinator is. Not there in the first versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The last event already reflected here.
    pub seq: u64,
    pub runners: Vec<RunnerInfo>,
    pub runs: Vec<RunInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    pub ts: String,
    #[serde(flatten)]
    pub body: EventBody,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum EventBody {
    #[serde(rename = "run.queued")]
    RunQueued(RunEvent),
    #[serde(rename = "run.syncing")]
    RunSyncing(RunEvent),
    #[serde(rename = "run.pulling")]
    RunPulling(RunEvent),
    #[serde(rename = "run.assigned")]
    RunAssigned(RunEvent),
    #[serde(rename = "run.started")]
    RunStarted(RunEvent),
    #[serde(rename = "run.finished")]
    RunFinished(RunEvent),
    #[serde(rename = "run.cancelled")]
    RunCancelled(RunEvent),
    #[serde(rename = "run.lost")]
    RunLost(RunEvent),
    #[serde(rename = "runner.online")]
    RunnerOnline(RunnerOnline),
    #[serde(rename = "runner.offline")]
    RunnerOffline(RunnerEvent),
    #[serde(rename = "runner.blocked")]
    RunnerBlocked { runner: String, reason: String },
    #[serde(rename = "runner.free")]
    RunnerFree(RunnerEvent),
    #[serde(rename = "runner.draining")]
    RunnerDraining(RunnerEvent),
    #[serde(rename = "runner.resumed")]
    RunnerResumed(RunnerEvent),
    /// It is not in snapshots any more.
    #[serde(rename = "runner.forgotten")]
    RunnerForgotten(RunnerEvent),
    #[serde(rename = "external.started")]
    ExternalStarted(ExternalEvent),
    #[serde(rename = "external.stopped")]
    ExternalStopped(ExternalEvent),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunEvent {
    pub run: RunId,
    pub project: String,
    pub dir: PathBuf,
    pub id: String,
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// The id of the agent's session, as the agent itself calls it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session: Option<String>,
    /// In `run.queued`: the runner that gave the run back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    pub weight: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub priority: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub submitted_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_s: Option<f64>,
    /// Why a queued run has not started. `run.queued` is sent again when it changes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_for: Option<String>,
    /// Why a run was cancelled, lost or ended without an exit code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerEvent {
    pub runner: String,
}

/// All that a snapshot has about the runner, as of this event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerOnline {
    pub runner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remote: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub draining: bool,
    pub slots: u32,
    pub used: u32,
    pub blocked: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<String>,
    pub external: Vec<ExternalInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalEvent {
    pub runner: String,
    pub name: String,
    pub slots: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_from: Option<u32>,
    /// Held by the program as long as it takes slots. Left out when empty.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub locks: BTreeSet<String>,
}

/// What the coordinator sends to a client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    Accepted {
        run: RunId,
    },
    Snapshot(Snapshot),
    Log {
        offset: u64,
        next: u64,
        stream: Stream,
        data_b64: String,
    },
    LogEnd,
    Run(RunInfo),
    History {
        runs: Vec<RunInfo>,
        /// The `before` for older ones. Left out when there are none. With a filter there
        /// may be some although `runs` is empty.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next: Option<RunId>,
    },
    Why {
        #[serde(skip_serializing_if = "Option::is_none")]
        runner: Option<String>,
        reason: String,
    },
    Cleanup {
        runners: Vec<Cleaned>,
    },
    Ok,
    Error {
        code: String,
        message: String,
    },
    /// Sent bare: the `type` of an event is its own. Must stay last.
    #[serde(untagged)]
    Event(Event),
}

/// What a runner has deleted, or would delete.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cleaned {
    pub runner: String,
    /// How many runs lose their output.
    pub logs: u64,
    /// How many copies of directories go. Left out when 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub copies: u64,
    /// The size of both.
    pub bytes: u64,
    /// Why there may be more to delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    Out,
    Err,
}

/// A piece of the output of a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogRecord {
    pub stream: Stream,
    pub data_b64: String,
}

/// Coordinator to runner, after the `Response` to its hello: `Ok` or `Error`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToRunner {
    Start {
        run: RunId,
        submit: Box<Submit>,
        weight: u32,
    },
    Kill {
        run: RunId,
        reason: String,
    },
    ReadLog {
        req: u64,
        run: RunId,
        offset: u64,
        max: u32,
    },
    Cleanup {
        req: u64,
        older_than_s: u64,
        dry_run: bool,
        /// Copies that a client uses.
        #[serde(default)]
        keep: Vec<String>,
    },
    /// Only says that the coordinator is there. Sent over a network.
    Ping,
}

/// Runner to coordinator, after its `RunnerHello`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FromRunner {
    State(RunnerReport),
    Started {
        run: RunId,
        at: String,
    },
    /// The runner will not start a run it was given.
    Refused {
        run: RunId,
        report: RunnerReport,
    },
    Finished {
        run: RunId,
        #[serde(skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        duration_s: f64,
        /// Not all of its output could be stored.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        incomplete: bool,
    },
    LogGrew {
        run: RunId,
        len: u64,
    },
    LogChunk {
        req: u64,
        records: Vec<LogRecord>,
        next: u64,
        /// The log had nothing after `next` when it was read.
        eof: bool,
        /// Why nothing could be read.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    Cleaned {
        req: u64,
        #[serde(flatten)]
        cleaned: Cleaned,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerHello {
    pub protocol: u32,
    pub version: String,
    pub config: RunnerPublic,
    /// Runs that were started and have not ended.
    pub active: Vec<RunId>,
    /// Runs that ended while the coordinator was not listening. Repeating one
    /// it knows about does no harm.
    pub finished: Vec<FinishedRun>,
}

/// `RunnerConfig` without `env` and `setup`, which stay on the runner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerPublic {
    pub name: String,
    pub coordinator: String,
    pub slots: u32,
    pub priority: i32,
    pub capabilities: BTreeSet<String>,
    pub nice: i32,
    pub start_on_memory_warning: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_load_per_core: Option<f64>,
    pub external: Vec<ExternalRule>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssh: Option<String>,
    /// The directory with the copies, on a machine without the coordinator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<String>,
}

impl RunnerPublic {
    /// Whether it is on another machine than the coordinator.
    pub fn is_remote(&self) -> bool {
        self.coordinator != LOCAL
    }
}

impl From<&RunnerConfig> for RunnerPublic {
    fn from(c: &RunnerConfig) -> Self {
        RunnerPublic {
            name: c.name.clone(),
            coordinator: c.coordinator.clone(),
            slots: c.slots,
            priority: c.priority,
            capabilities: c.capabilities.clone(),
            nice: c.nice,
            start_on_memory_warning: c.start_on_memory_warning,
            max_load_per_core: c.max_load_per_core,
            external: c.external.clone(),
            ssh: c.ssh.clone(),
            work: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FinishedRun {
    pub run: RunId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub duration_s: f64,
    /// Not all of its output could be stored.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incomplete: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerReport {
    pub external: Vec<ExternalInfo>,
    /// Slots each active run was seen to take.
    pub observed: BTreeMap<RunId, u32>,
    /// Locks of the rules that the processes of an active run match. The run holds them
    /// as well as its own.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub run_locks: BTreeMap<RunId, BTreeSet<String>>,
    pub pressure: Pressure,
    pub load_high: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pressure {
    Normal,
    Warning,
    Critical,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Kind, RunnerConfig, TaskSpec};
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::Duration;

    const SECRET: &str = "s3cr3t-value";

    fn submit() -> Submit {
        Submit {
            origin: "box".into(),
            dir: "/work/webshop".into(),
            project: "webshop".into(),
            command: "make".into(),
            agent: None,
            agent_session: None,
            task: TaskSpec {
                id: "app".into(),
                kind: Kind::Build,
                weight: 4,
                weight_on: BTreeMap::from([("box".into(), 2)]),
                needs: BTreeSet::from(["node".into()]),
                prefer: vec!["box".into()],
                on: None,
                locks: vec!["port".into()],
                priority: -3,
                timeout: Duration::from_secs(60),
                keep_children: false,
                described: true,
            },
            env: BTreeMap::from([("TOKEN".into(), SECRET.into())]),
            detach: false,
            force: true,
            max_wait_s: Some(30),
            copy: None,
        }
    }

    fn runner_config() -> RunnerConfig {
        RunnerConfig {
            name: "box".into(),
            coordinator: "unix".into(),
            slots: 8,
            priority: 1,
            capabilities: BTreeSet::from(["node".into()]),
            setup: Some("true".into()),
            nice: 10,
            env: BTreeMap::from([("TOKEN".into(), SECRET.into())]),
            start_on_memory_warning: false,
            max_load_per_core: Some(1.5),
            external: Vec::new(),
            shared: Vec::new(),
            max_log: 1_000_000_000,
            ssh: None,
        }
    }

    fn run_info() -> RunInfo {
        RunInfo {
            run: "r-91bc".into(),
            project: "webshop".into(),
            dir: "/work/webshop".into(),
            id: "app".into(),
            kind: Kind::Build,
            command: "make".into(),
            agent: Some("codex".into()),
            agent_session: Some("0199-ab".into()),
            state: RunState::Running,
            runner: Some("box".into()),
            runner_offline: false,
            weight: 4,
            locks: Vec::new(),
            priority: 0,
            submitted_at: String::new(),
            started_at: Some("2026-01-01T17:35:50Z".into()),
            waiting_for: None,
            exit_code: None,
            duration_s: None,
            reason: None,
            copy_to: None,
        }
    }

    fn run_event() -> RunEvent {
        RunEvent {
            run: "r-91bc".into(),
            project: "webshop".into(),
            dir: "/work/webshop".into(),
            submitted_at: String::new(),
            started_at: None,
            id: "app".into(),
            kind: Kind::Build,
            command: "make".into(),
            agent: Some("codex".into()),
            agent_session: Some("0199-ab".into()),
            runner: Some("box".into()),
            weight: 4,
            locks: Vec::new(),
            priority: 0,
            exit_code: Some(0),
            duration_s: Some(253.1),
            waiting_for: None,
            reason: None,
        }
    }

    fn report() -> RunnerReport {
        RunnerReport {
            external: vec![ExternalInfo {
                name: "editor".into(),
                slots: 3,
                block_from: Some(4),
                locks: BTreeSet::from(["studio".into()]),
            }],
            observed: BTreeMap::from([("r-91bc".into(), 4)]),
            run_locks: BTreeMap::from([("r-91bc".into(), BTreeSet::from(["port".into()]))]),
            pressure: Pressure::Warning,
            load_high: true,
        }
    }

    fn round_trip<T>(message: T)
    where
        T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let line = serde_json::to_string(&message).unwrap();
        assert!(!line.contains('\n'));
        let back: T = serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line}"));
        assert_eq!(back, message, "{line}");
    }

    #[test]
    fn snapshot_matches_spec_json() {
        let spec = json!({
            "api":1,"type":"snapshot","seq":811,
            "runners":[{"name":"box","online":true,"slots":8,"used":7,"blocked":null,
              "external":[{"name":"editor","slots":3}]}],
            "runs":[
              {"run":"r-91bc","project":"webshop","dir":"/work/webshop","id":"app","kind":"build","command":"make","agent":"codex","agent_session":"0199-ab",
               "state":"running","runner":"box","weight":4,"started_at":"2026-01-01T17:35:50Z"},
              {"run":"r-91bd","project":"game","dir":"/work/game","id":"game-build","kind":"build","command":"make","agent":"codex","agent_session":"0199-ab",
               "state":"queued","weight":4,"waiting_for":"box: 1 free slot of 4 needed"}]
        });
        let message = Response::Snapshot(Snapshot {
            api: API,
            version: None,
            seq: 811,
            runners: vec![RunnerInfo {
                name: "box".into(),
                online: true,
                version: None,
                remote: false,
                draining: false,
                slots: 8,
                used: 7,
                blocked: None,
                capabilities: BTreeSet::new(),
                external: vec![ExternalInfo {
                    name: "editor".into(),
                    slots: 3,
                    block_from: None,
                    locks: BTreeSet::new(),
                }],
            }],
            runs: vec![
                run_info(),
                RunInfo {
                    run: "r-91bd".into(),
                    project: "game".into(),
                    dir: "/work/game".into(),
                    id: "game-build".into(),
                    state: RunState::Queued,
                    runner: None,
                    started_at: None,
                    waiting_for: Some("box: 1 free slot of 4 needed".into()),
                    ..run_info()
                },
            ],
        });
        assert_eq!(serde_json::to_value(&message).unwrap(), spec);
        assert_eq!(serde_json::from_value::<Response>(spec).unwrap(), message);
    }

    #[test]
    fn snapshot_carries_what_the_example_leaves_out() {
        let runner = RunnerInfo {
            name: "box".into(),
            online: true,
            version: Some("0.2.0".into()),
            remote: false,
            draining: true,
            slots: 8,
            used: 0,
            blocked: Some("load".into()),
            capabilities: BTreeSet::from(["node".into()]),
            external: Vec::new(),
        };
        let value = serde_json::to_value(&runner).unwrap();
        assert_eq!(value["draining"], true);
        assert_eq!(value["version"], "0.2.0");
        assert_eq!(value["capabilities"], json!(["node"]));
        assert_eq!(value["blocked"], "load");
        round_trip(runner);

        let run = RunInfo {
            runner_offline: true,
            submitted_at: "2026-01-01T17:35:00Z".into(),
            ..run_info()
        };
        let value = serde_json::to_value(&run).unwrap();
        assert_eq!(value["submitted_at"], "2026-01-01T17:35:00Z");
        assert_eq!(value["runner_offline"], true);
        round_trip(run);
    }

    #[test]
    fn event_matches_spec_json() {
        let spec = json!({
            "seq":812,"ts":"2026-01-01T17:40:03Z","type":"run.finished","run":"r-91bc",
            "project":"webshop","dir":"/work/webshop","id":"app","kind":"build","runner":"box",
            "command":"make","agent":"codex","agent_session":"0199-ab","weight":4,"exit_code":0,"duration_s":253.1
        });
        let event = Event {
            seq: 812,
            ts: "2026-01-01T17:40:03Z".into(),
            body: EventBody::RunFinished(run_event()),
        };
        assert_eq!(serde_json::to_value(&event).unwrap(), spec);
        // The response adds no tag of its own around an event.
        let response = Response::Event(event);
        let line = serde_json::to_string(&response).unwrap();
        assert_eq!(line.matches("\"type\"").count(), 1, "{line}");
        assert_eq!(serde_json::from_str::<Value>(&line).unwrap(), spec);
        assert_eq!(serde_json::from_str::<Response>(&line).unwrap(), response);
    }

    #[test]
    fn run_events_say_why_only_when_there_is_a_why() {
        let event = |run| {
            serde_json::to_value(Event {
                seq: 1,
                ts: "2026-01-01T00:00:00Z".into(),
                body: EventBody::RunQueued(run),
            })
            .unwrap()
        };
        let without = event(run_event());
        assert!(without.get("waiting_for").is_none(), "{without}");
        assert!(without.get("reason").is_none(), "{without}");

        let run = RunEvent {
            waiting_for: Some("box: 1 free slot of 4 needed".into()),
            reason: Some("time limit".into()),
            ..run_event()
        };
        let with = event(run.clone());
        assert_eq!(with["waiting_for"], "box: 1 free slot of 4 needed");
        assert_eq!(with["reason"], "time limit");
        round_trip(Response::Event(Event {
            seq: 1,
            ts: "2026-01-01T00:00:00Z".into(),
            body: EventBody::RunQueued(run),
        }));
    }

    #[test]
    fn event_types_are_the_dotted_names() {
        let runner = || RunnerEvent {
            runner: "box".into(),
        };
        let external = || ExternalEvent {
            runner: "box".into(),
            name: "editor".into(),
            slots: 3,
            block_from: Some(4),
            locks: BTreeSet::from(["studio".into()]),
        };
        let online = RunnerOnline {
            runner: "box".into(),
            version: Some("0.2.0".into()),
            remote: false,
            draining: true,
            slots: 8,
            used: 3,
            blocked: None,
            capabilities: BTreeSet::from(["node".into()]),
            external: report().external,
        };
        for (body, name) in [
            (EventBody::RunQueued(run_event()), "run.queued"),
            (EventBody::RunAssigned(run_event()), "run.assigned"),
            (EventBody::RunStarted(run_event()), "run.started"),
            (EventBody::RunFinished(run_event()), "run.finished"),
            (EventBody::RunCancelled(run_event()), "run.cancelled"),
            (EventBody::RunLost(run_event()), "run.lost"),
            (EventBody::RunnerOnline(online), "runner.online"),
            (EventBody::RunnerOffline(runner()), "runner.offline"),
            (
                EventBody::RunnerBlocked {
                    runner: "box".into(),
                    reason: "load".into(),
                },
                "runner.blocked",
            ),
            (EventBody::RunnerFree(runner()), "runner.free"),
            (EventBody::RunnerDraining(runner()), "runner.draining"),
            (EventBody::RunnerResumed(runner()), "runner.resumed"),
            (EventBody::RunnerForgotten(runner()), "runner.forgotten"),
            (EventBody::ExternalStarted(external()), "external.started"),
            (EventBody::ExternalStopped(external()), "external.stopped"),
        ] {
            let event = Event {
                seq: 1,
                ts: "2026-01-01T00:00:00Z".into(),
                body,
            };
            assert_eq!(serde_json::to_value(&event).unwrap()["type"], name);
            round_trip(Response::Event(event));
        }
    }

    #[test]
    fn a_request_has_an_optional_api_number() {
        let subscribe = Request::Subscribe {
            since: None,
            project: None,
            runner: None,
            run: None,
        };
        let spec = json!({"api":1,"type":"subscribe"});
        let message = ClientRequest::from(subscribe);
        assert_eq!(serde_json::to_value(&message).unwrap(), spec);
        assert_eq!(
            serde_json::from_value::<ClientRequest>(spec).unwrap(),
            message
        );
        let bare: ClientRequest = serde_json::from_str(r#"{"type":"status"}"#).unwrap();
        assert_eq!(bare, ClientRequest::from(Request::Status));
        let newer: ClientRequest = serde_json::from_str(r#"{"api":2,"type":"status"}"#).unwrap();
        assert_eq!(newer.api, 2);
    }

    #[test]
    fn a_submit_without_its_optional_fields_parses() {
        let parsed: Submit = serde_json::from_value(json!({
            "origin":"box","dir":"/work/webshop","project":"webshop","command":"make",
            "task":{"id":"app","kind":"build","weight":4,"timeout_s":60,"described":true}
        }))
        .unwrap();
        let sent = submit();
        let expected = Submit {
            agent: None,
            agent_session: None,
            task: TaskSpec {
                weight_on: BTreeMap::new(),
                needs: BTreeSet::new(),
                prefer: Vec::new(),
                on: None,
                locks: Vec::new(),
                priority: 0,
                keep_children: false,
                ..sent.task
            },
            env: BTreeMap::new(),
            detach: false,
            force: false,
            max_wait_s: None,
            copy: None,
            ..sent
        };
        assert_eq!(parsed, expected);
    }

    #[test]
    fn a_timeout_is_sent_in_whole_seconds_rounded_up() {
        for (timeout, seconds) in [
            (Duration::from_secs(60), 60),
            (Duration::from_millis(1), 1),
            (Duration::from_millis(1500), 2),
        ] {
            let task = TaskSpec {
                timeout,
                ..submit().task
            };
            let value = serde_json::to_value(&task).unwrap();
            assert_eq!(value["timeout_s"], seconds);
            assert!(value.get("timeout").is_none(), "{value}");
            let back: TaskSpec = serde_json::from_value(value).unwrap();
            assert_eq!(back.timeout, Duration::from_secs(seconds));
        }
    }

    #[test]
    fn every_message_survives_the_wire() {
        for request in [
            Request::Submit(Box::new(submit())),
            Request::Why(Box::new(submit())),
            Request::Attach {
                run: "r-1".into(),
                owner: true,
                offset: 7,
            },
            Request::Status,
            Request::Subscribe {
                since: Some(3),
                project: Some("webshop".into()),
                runner: Some("box".into()),
                run: Some("r-1".into()),
            },
            Request::Logs {
                run: "r-1".into(),
                offset: 7,
                follow: true,
            },
            Request::Cancel { run: "r-1".into() },
            Request::History {
                before: Some("r-1".into()),
                limit: Some(20),
                project: Some("webshop".into()),
                dir: Some("/work/webshop".into()),
            },
            Request::Priority {
                run: "r-1".into(),
                priority: -1,
            },
            Request::Cleanup {
                older_than_s: 5,
                dry_run: true,
            },
            Request::Drain {
                runner: "box".into(),
                on: true,
            },
            Request::Forget {
                runner: "box".into(),
            },
            Request::RunnerHello(RunnerHello {
                protocol: RUNNER_PROTOCOL,
                version: "0.1.0".into(),
                config: RunnerPublic::from(&runner_config()),
                active: vec!["r-1".into()],
                finished: vec![FinishedRun {
                    run: "r-2".into(),
                    exit_code: None,
                    reason: Some("time limit".into()),
                    duration_s: 1.5,
                    incomplete: true,
                }],
            }),
        ] {
            round_trip(ClientRequest::from(request));
        }

        for response in [
            Response::Accepted { run: "r-1".into() },
            Response::Log {
                offset: 0,
                next: 9,
                stream: Stream::Err,
                data_b64: "aGk=".into(),
            },
            Response::LogEnd,
            Response::Run(run_info()),
            Response::History {
                runs: vec![run_info()],
                next: Some("r-91bc".into()),
            },
            Response::Why {
                runner: None,
                reason: "no runner".into(),
            },
            Response::Ok,
            Response::Error {
                code: "unknown_run".into(),
                message: "no such run".into(),
            },
        ] {
            round_trip(response);
        }

        for message in [
            ToRunner::Start {
                run: "r-1".into(),
                submit: Box::new(submit()),
                weight: 4,
            },
            ToRunner::Kill {
                run: "r-1".into(),
                reason: "cancelled".into(),
            },
            ToRunner::ReadLog {
                req: 1,
                run: "r-1".into(),
                offset: 0,
                max: 4096,
            },
        ] {
            round_trip(message);
        }

        for message in [
            FromRunner::State(report()),
            FromRunner::Started {
                run: "r-1".into(),
                at: "2026-01-01T00:00:00Z".into(),
            },
            FromRunner::Refused {
                run: "r-1".into(),
                report: report(),
            },
            FromRunner::Finished {
                run: "r-1".into(),
                exit_code: Some(1),
                reason: None,
                duration_s: 2.0,
                incomplete: true,
            },
            FromRunner::LogGrew {
                run: "r-1".into(),
                len: 10,
            },
            FromRunner::LogChunk {
                req: 1,
                records: vec![LogRecord {
                    stream: Stream::Out,
                    data_b64: "aGk=".into(),
                }],
                next: 10,
                eof: true,
                error: None,
            },
        ] {
            round_trip(message);
        }
    }

    #[test]
    fn submit_debug_hides_env() {
        for shown in [
            format!("{:?}", submit()),
            format!(
                "{:#?}",
                ClientRequest::from(Request::Submit(Box::new(submit())))
            ),
            format!(
                "{:?}",
                ToRunner::Start {
                    run: "r-1".into(),
                    submit: Box::new(submit()),
                    weight: 1,
                }
            ),
            format!("{:?}", runner_config()),
        ] {
            assert!(!shown.contains(SECRET), "{shown}");
            assert!(shown.contains("TOKEN"), "{shown}");
        }
    }

    #[test]
    fn the_public_runner_config_has_no_env_or_setup() {
        let value = serde_json::to_value(RunnerPublic::from(&runner_config())).unwrap();
        assert!(value.get("env").is_none() && value.get("setup").is_none());
        assert_eq!(value["slots"], 8);
    }

    #[test]
    fn a_report_and_a_rule_from_before_the_locks_of_programs_are_read() {
        let report: RunnerReport = serde_json::from_value(json!({
            "external": [{"name": "editor", "slots": 3}],
            "observed": {"r-1": 4}, "pressure": "normal", "load_high": false
        }))
        .unwrap();
        assert!(report.external[0].locks.is_empty() && report.run_locks.is_empty());
        // Nothing new is sent as long as nobody uses it.
        let value = serde_json::to_value(&report).unwrap();
        assert!(value.get("run_locks").is_none(), "{value}");
        assert!(value["external"][0].get("locks").is_none(), "{value}");
        let rule: ExternalRule = serde_json::from_value(json!({
            "name": "editor", "process": ["Editor"], "args_contain": null, "slots": 3,
            "when": "running", "block_from": null, "per_instance": false
        }))
        .unwrap();
        assert!(rule.locks.is_empty());
    }

    #[test]
    fn a_priority_of_0_is_left_out_and_one_that_is_not_there_is_0() {
        // This is how the first versions sent and stored it.
        let mut submit = submit();
        submit.task.priority = 0;
        let value = serde_json::to_value(&submit).unwrap();
        assert!(value["task"].get("priority").is_none(), "{value}");
        let back: Submit = serde_json::from_value(value).unwrap();
        assert_eq!(back.task.priority, 0);
        for (priority, expected) in [(0, None), (-2, Some(json!(-2)))] {
            let info = RunInfo {
                priority,
                ..run_info()
            };
            let event = RunEvent {
                priority,
                ..run_event()
            };
            let info = serde_json::to_value(info).unwrap();
            let event = serde_json::to_value(event).unwrap();
            assert_eq!(info.get("priority"), expected.as_ref());
            assert_eq!(event.get("priority"), expected.as_ref());
        }
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let request: ClientRequest =
            serde_json::from_str(r#"{"type":"cancel","run":"r-1","later":[1]}"#).unwrap();
        assert_eq!(request.request, Request::Cancel { run: "r-1".into() });
        let event: Response = serde_json::from_str(
            r#"{"seq":1,"ts":"t","type":"runner.free","runner":"box","later":{}}"#,
        )
        .unwrap();
        assert!(matches!(event, Response::Event(_)), "{event:?}");
    }

    #[test]
    fn unknown_states_and_kinds_keep_their_text() {
        let mut value = serde_json::to_value(run_info()).unwrap();
        value["state"] = json!("paused");
        value["kind"] = json!("deploy");
        let run: RunInfo = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(run.state, RunState::Unknown("paused".into()));
        assert!(run.state.is_active() && !run.state.is_over());
        assert_eq!(run.kind.name(), "deploy");
        assert_eq!(serde_json::to_value(run).unwrap(), value);
        value["state"] = json!(7);
        assert!(serde_json::from_value::<RunInfo>(value).is_err());
    }
}

//! The unix socket: who may listen on it, and what is said on a connection.

use std::fs::Permissions;
use std::io::{self, ErrorKind};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use serde_json::Value;
use tokio::io::BufReader;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;

use super::core::{Conn, Core, Filter, First, Missing, NotNested};
use super::logs::{Mode, closed, follow};
use super::model::{Nested, UsedDir};
use super::state::Timing;
use super::store::Store;
use crate::config::Kind;
use crate::paths;
use crate::proto::{
    API, ClientRequest, FromRunner, RUNNER_PROTOCOL, Request, Response, RunState, RunnerHello,
    Submit,
};
use crate::version::version;
use crate::wire::{Lines, WireError, send};

type Reader = Lines<BufReader<OwnedReadHalf>>;

/// Runs the coordinator until it is told to end by SIGTERM or SIGINT.
pub async fn serve(state_dir: &Path) -> anyhow::Result<()> {
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let stop = async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
    };
    serve_until(state_dir, timing()?, stop).await
}

/// The usual times. For tests, `DIWORK_TEST_GRACE_S` sets how long clients and
/// runners have to come back after a restart.
fn timing() -> anyhow::Result<Timing> {
    let mut timing = Timing::default();
    if let Some(seconds) = std::env::var_os("DIWORK_TEST_GRACE_S") {
        let parsed = seconds.to_str().and_then(|s| s.parse().ok());
        let grace = parsed.context("DIWORK_TEST_GRACE_S is not a number")?;
        eprintln!("diwork: DIWORK_TEST_GRACE_S is set: clients have {grace} s to come back");
        timing.restart_grace = Duration::from_secs(grace);
    }
    Ok(timing)
}

/// `serve` with its own times and end, for tests.
#[doc(hidden)]
pub async fn serve_until(
    state_dir: &Path,
    timing: Timing,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    paths::private_dir(state_dir)
        .with_context(|| format!("cannot use the state directory {}", state_dir.display()))?;
    // Held until the end. Without it, two that start at once could both find a
    // stale socket.
    let Some(_lock) = paths::lock(&state_dir.join("coordinator.lock"))? else {
        bail!("a coordinator is already running");
    };
    let socket = state_dir.join("diwork.sock");
    remove_stale(&socket).await?;
    let tick = timing.tick;
    let core = Arc::new(Core::new(
        Store::open(&state_dir.join("diwork.db"))?,
        timing,
    )?);
    let listener = UnixListener::bind(&socket)
        .with_context(|| format!("cannot listen on {}", socket.display()))?;
    std::fs::set_permissions(&socket, Permissions::from_mode(0o600))?;

    let ended = accept(&core, &listener, tick, stop).await;
    let _ = std::fs::remove_file(&socket);
    ended
}

async fn accept(
    core: &Arc<Core>,
    listener: &UnixListener,
    tick: Duration,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let mut connections = JoinSet::new();
    // Dropped before the connections, whose end must not cancel any run.
    let _closing = Closing(core);
    let mut tick = tokio::time::interval(tick);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut stop = std::pin::pin!(stop);
    let mut accepting = true;
    loop {
        tokio::select! {
            _ = &mut stop => return Ok(()),
            _ = tick.tick() => core.tick()?,
            Some(_) = connections.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    accepting = true;
                    connections.spawn(connection(core.clone(), stream));
                }
                Err(e) => {
                    // Most likely too many open files, which passes. Said once,
                    // as it is tried again ten times a second.
                    if std::mem::replace(&mut accepting, false) {
                        eprintln!("diwork: cannot accept connections: {e}");
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
        }
    }
}

struct Closing<'a>(&'a Core);

impl Drop for Closing<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Removes the socket of a coordinator that crashed, and nothing else.
async fn remove_stale(socket: &Path) -> anyhow::Result<()> {
    match UnixStream::connect(socket).await {
        Ok(_) => bail!("a coordinator is already running"),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) if e.kind() == ErrorKind::ConnectionRefused => Ok(std::fs::remove_file(socket)?),
        Err(e) => Err(e).with_context(|| format!("cannot use {}", socket.display())),
    }
}

pub fn error(code: &str, message: impl Into<String>) -> Response {
    Response::Error {
        code: code.into(),
        message: message.into(),
    }
}

async fn connection(core: Arc<Core>, stream: UnixStream) {
    let (r, mut w) = stream.into_split();
    let mut lines = Lines::new(BufReader::new(r));
    if let Ok(conn) = core.connect() {
        // An error means that the other side is gone, which `conn` takes care of.
        let _ = converse(&conn, &mut lines, &mut w).await;
    }
}

/// Answers one request after another. Returning closes the connection.
async fn converse(conn: &Conn, lines: &mut Reader, w: &mut OwnedWriteHalf) -> io::Result<()> {
    let core = &*conn.core;
    loop {
        let message = match lines.next::<Value>().await {
            Ok(Some(message)) => message,
            Ok(None) => return Ok(()),
            Err(WireError::Io(e)) => return Err(e),
            Err(e) => return send(w, &error("bad_request", e.to_string())).await,
        };
        let request = match parse(message) {
            Ok(request) => request,
            Err(refusal) => {
                if let Some((runner, version)) = refusal.outdated {
                    core.runner_outdated(runner, version).map_err(closed)?;
                }
                return send(w, &refusal.answer).await;
            }
        };
        let answer = match request {
            Request::Status => Response::Snapshot(core.snapshot().map_err(closed)?),
            Request::Why(submit) => match invalid(&submit) {
                Some(why) => error("invalid_submit", why),
                None => {
                    let (runner, reason) = core.why(&submit).map_err(closed)?;
                    Response::Why { runner, reason }
                }
            },
            Request::Cancel { run } => match core.cancel(&run).map_err(closed)? {
                Ok(true) => Response::Ok,
                Ok(false) => error("run_ended", format!("{run} has already ended")),
                Err(why) => missing(&run, why),
            },
            Request::Priority { run, priority } => {
                match core.prioritise(&run, priority).map_err(closed)? {
                    Ok(RunState::Queued) => Response::Ok,
                    Ok(state) if state.is_over() => {
                        error("run_ended", format!("{run} has already ended"))
                    }
                    Ok(_) => {
                        let why = "no longer waits, so its priority cannot change";
                        error("not_waiting", format!("{run} {why}"))
                    }
                    Err(why) => missing(&run, why),
                }
            }
            Request::Drain { runner, on } => {
                let message = format!("there is no runner {runner}");
                match core.drain(runner, on).map_err(closed)? {
                    true => Response::Ok,
                    false => error("unknown_runner", message),
                }
            }
            Request::Cleanup {
                older_than_s,
                dry_run,
            } => {
                let answer = async {
                    let runners = core.cleanup(older_than_s, dry_run).await;
                    let runners = runners.map_err(closed)?;
                    send(w, &Response::Cleanup { runners }).await
                };
                unless_closed(lines, answer).await?;
                continue;
            }
            Request::Hold { runners } => {
                conn.hold(runners).map_err(closed)?;
                Response::Ok
            }
            Request::Nest { dir, .. } if !dir.is_absolute() => error("invalid_submit", RELATIVE),
            Request::Nest {
                run,
                id,
                origin,
                dir,
                why,
            } => {
                let used = UsedDir { origin, dir };
                let answer = core.nest(&run, Nested { id, used }, why);
                match answer.map_err(closed)? {
                    Ok(()) => Response::Ok,
                    Err(NotNested::Missing(why)) => missing(&run, why),
                    Err(NotNested::NotRunning) => {
                        error("not_running", format!("{run} is not running"))
                    }
                    Err(NotNested::InUse { run, runner }) => {
                        // As the scheduler says it.
                        let message = format!("directory in use by {run} on {runner}");
                        error("directory_in_use", message)
                    }
                }
            }
            Request::NestEnd { run, id } => {
                core.nest_end(&run, id).map_err(closed)?;
                Response::Ok
            }
            Request::Submit(submit) => match invalid(&submit) {
                Some(why) => error("invalid_submit", why),
                None => {
                    let detach = submit.detach;
                    let run = conn.submit(*submit).map_err(closed)?;
                    let accepted = Response::Accepted { run: run.clone() };
                    if !detach {
                        let answer = async {
                            send(w, &accepted).await?;
                            stream_run(core, w, &run, 0, Mode::Attach).await
                        };
                        unless_closed(lines, answer).await?;
                        continue;
                    }
                    accepted
                }
            },
            Request::Attach { run, owner, offset } => {
                if owner {
                    conn.own(&run).map_err(closed)?;
                }
                let answer = stream_run(core, w, &run, offset, Mode::Attach);
                unless_closed(lines, answer).await?;
                continue;
            }
            Request::Logs {
                run,
                offset,
                follow,
            } => {
                let mode = if follow { Mode::Follow } else { Mode::Now };
                unless_closed(lines, stream_run(core, w, &run, offset, mode)).await?;
                continue;
            }
            Request::Subscribe {
                since,
                project,
                runner,
                run,
            } => {
                let filter = Filter {
                    project,
                    runner,
                    run,
                };
                return unless_closed(lines, stream_events(core, w, since, filter)).await;
            }
            Request::RunnerHello(hello) => return runner(conn, lines, w, hello).await,
        };
        send(w, &answer).await?;
    }
}

struct Refusal {
    answer: Response,
    /// Name and version of a runner that is too old or too new.
    outdated: Option<(String, String)>,
}

/// The versions are looked at first: what was written for another one may not
/// parse at all. Nothing of the message goes into the answer except for them.
fn parse(message: Value) -> Result<Request, Box<Refusal>> {
    let refuse = |answer| {
        Box::new(Refusal {
            answer,
            outdated: None,
        })
    };
    let api = message.get("api").map_or(Some(1), Value::as_u64);
    if let Some(api) = api.filter(|api| *api != u64::from(API)) {
        let message = format!("this coordinator speaks api {API}, not {api}");
        return Err(refuse(error("unsupported_api", message)));
    }
    if message["type"] == "runner_hello" {
        let protocol = message["protocol"].as_u64();
        if let Some(protocol) = protocol.filter(|p| *p != u64::from(RUNNER_PROTOCOL)) {
            let theirs = message["version"].as_str().unwrap_or("of unknown version");
            let answer = error(
                "runner_protocol",
                format!(
                    "this runner is diwork {theirs} and speaks protocol {protocol}, but the \
                     coordinator is {} and needs {RUNNER_PROTOCOL}: update the older one",
                    version()
                ),
            );
            let name = message["config"]["name"].as_str();
            let outdated = name.map(|name| (name.to_string(), theirs.to_string()));
            return Err(Box::new(Refusal { answer, outdated }));
        }
    }
    // One that is only to be shown may be newer, one that is to run may not.
    let is_known = |request: &Request| match request {
        Request::Submit(s) | Request::Why(s) => !matches!(s.task.kind, Kind::Unknown(_)),
        _ => true,
    };
    match serde_json::from_value::<ClientRequest>(message) {
        Ok(message) if is_known(&message.request) => Ok(message.request),
        _ => {
            let message = "not a request that this coordinator understands";
            Err(refuse(error("bad_request", message)))
        }
    }
}

const RELATIVE: &str = "the directory must be an absolute path";

fn invalid(submit: &Submit) -> Option<&'static str> {
    let task = &submit.task;
    if task.weight == 0 || task.weight_on.values().any(|w| *w == 0) {
        return Some("the weight must be at least 1");
    }
    if !submit.dir.is_absolute() {
        return Some(RELATIVE);
    }
    None
}

fn missing(run: &str, why: Missing) -> Response {
    match why {
        Missing::Unknown => error("unknown_run", format!("there is no run {run}")),
        Missing::Damaged => {
            let message = format!("what is stored about {run} is damaged");
            error("damaged_run", message)
        }
    }
}

/// Does `work` as long as the client is there and silent. An error means that
/// the connection has to be closed, as a message may have been cut.
async fn unless_closed(
    lines: &mut Reader,
    work: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    tokio::select! {
        done = work => done,
        _ = lines.next::<Value>() => Err(io::Error::other("closed, or not waiting for its answer")),
    }
}

async fn stream_run(
    core: &Core,
    w: &mut OwnedWriteHalf,
    run: &str,
    offset: u64,
    mode: Mode,
) -> io::Result<()> {
    match core.follow(run).map_err(closed)? {
        Ok(progress) => follow(core, w, run, progress, offset, mode).await,
        Err(why) => send(w, &missing(run, why)).await,
    }
}

async fn stream_events(
    core: &Core,
    w: &mut OwnedWriteHalf,
    since: Option<u64>,
    filter: Filter,
) -> io::Result<()> {
    let (first, mut queue) = core.subscribe(since, filter).map_err(closed)?;
    let events = async {
        match first {
            First::Snapshot(snapshot) => send(w, &Response::Snapshot(snapshot)).await?,
            First::Missed(events) => {
                for event in events {
                    send(w, &*event).await?;
                }
            }
        }
        while let Some(event) = queue.messages.recv().await {
            send(w, &*event).await?;
        }
        Ok(())
    };
    tokio::select! {
        done = events => done,
        _ = queue.kicked => Err(io::Error::other("too slow")),
    }
}

async fn runner(
    conn: &Conn,
    lines: &mut Reader,
    w: &mut OwnedWriteHalf,
    hello: RunnerHello,
) -> io::Result<()> {
    let name = hello.config.name.clone();
    let Some(mut queue) = conn.runner_up(hello).map_err(closed)? else {
        let message = format!("a runner named {name} is already connected");
        return send(w, &error("runner_name", message)).await;
    };
    let write = async {
        send(w, &Response::Ok).await?;
        while let Some(message) = queue.messages.recv().await {
            send(w, &message).await?;
        }
        io::Result::Ok(())
    };
    let read = async {
        loop {
            match lines.next::<FromRunner>().await {
                Ok(Some(message)) => conn.core.runner_says(&name, message).map_err(closed)?,
                Ok(None) => return Ok(()),
                Err(e) => {
                    eprintln!("diwork: runner {name}: {e}");
                    return Err(io::Error::other("unreadable"));
                }
            }
        }
    };
    tokio::select! {
        done = write => done,
        done = read => done,
        _ = queue.kicked => Err(io::Error::other("too slow")),
    }
}

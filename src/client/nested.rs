//! A command that was called by the command of a run. If it were queued, the two
//! would wait for each other: the outer one for its end, and this one for the
//! directory and the slots that the outer one has. So it runs right here, as a
//! part of the outer run.

use std::io::{self, Write};
use std::path::Path;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use tokio::time::{MissedTickBehavior, interval, sleep};

use super::run::Signals;
use super::{Conn, RETRY, say};
use crate::cli::FAILED;
use crate::config::RunnerConfig;
use crate::proto::{Request, Response, RunInfo, Submit};
use crate::runner::exec::{Exit, Known, Output, Owned, Settings, spawn};
use crate::runner::external::Tracker;
use crate::runner::scope::{SCOPE_VARIABLE, Scope};
use crate::runner::{GRACE, RUN_VARIABLE, procs};

/// How often to look which processes belong to the command, as the runner does.
const LOOK_EVERY: Duration = Duration::from_secs(2);

/// The run that this client is a part of, if it is to be used. What is left of a
/// run that is over has the variable too.
pub async fn outer(
    conn: &mut Conn,
    submit: &Submit,
    machine: &RunnerConfig,
) -> anyhow::Result<Option<RunInfo>> {
    let run = submit.env.get(RUN_VARIABLE).filter(|run| !run.is_empty());
    let Some(run) = run.filter(|_| !submit.detach) else {
        return Ok(None);
    };
    let is_it = |r: &RunInfo| {
        r.run == *run && r.state.is_active() && r.runner.as_ref() == Some(&machine.name)
    };
    Ok(conn.snapshot().await?.runs.into_iter().find(is_it))
}

/// Prints what `run` would do.
pub async fn why(
    submit: &Submit,
    outer: &RunInfo,
    machine: &RunnerConfig,
    mut conn: Conn,
) -> anyhow::Result<i32> {
    // The coordinator is really asked for the directory, and gets it back at once.
    let refusal = match refusal(submit, outer, machine) {
        None => enter(submit, outer, &mut conn, false).await?,
        refusal => refusal,
    };
    drop(conn);
    let (decision, reason) = match refusal {
        Some(why) => ("would be refused", why),
        None => ("would start now", note(submit, outer)),
    };
    writeln!(io::stdout(), "{decision}\n{reason}")?;
    Ok(0)
}

/// Runs the command and returns the exit code of the client. Its processes are
/// descendants of this one, so they belong to the outer run as well.
pub async fn run(
    submit: Submit,
    outer: &RunInfo,
    machine: &RunnerConfig,
    mut conn: Conn,
    socket: &Path,
) -> anyhow::Result<i32> {
    if let Some(why) = refusal(&submit, outer, machine) {
        bail!(why);
    }
    if let Some(why) = enter(&submit, outer, &mut conn, false).await? {
        bail!(why);
    }
    // From here on a signal must not leave the command alone.
    let mut signals = Signals::new()?;
    say(&note(&submit, outer));
    let mut env = machine.env.clone();
    env.insert(RUN_VARIABLE.into(), outer.run.clone());
    let tracker = Arc::new(Mutex::new(
        Tracker::new(Vec::new()).with_shared(&machine.shared),
    ));
    let owned = owned(tracker.clone());
    let mut running = {
        // Whoever asks for its processes has to wait until they are tracked.
        let mut tracked = lock(&tracker);
        let settings = Settings {
            setup: machine.setup.as_deref(),
            env: &env,
            // The outer run is already nice.
            nice: 0,
            shared: &machine.shared,
            grace: GRACE,
            scope: Scope::inside(submit.env.get(SCOPE_VARIABLE).map(String::as_str)),
        };
        let running = spawn(&submit, &settings, Output::Inherited, owned.clone());
        let running = running.context("the command could not be started")?;
        tracked.add_run(RUN.into(), running.pid, running.start);
        running
    };

    let mut look = interval(LOOK_EVERY);
    look.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut told = None;
    let mut staying = true;
    let mut stay = pin!(stay(&submit, outer, conn, socket));
    let exit = loop {
        tokio::select! {
            exit = &mut running.done => break exit.context("internal error: the command was lost")?,
            signal = signals.next() => if told.is_none() {
                told = Some(signal);
                // Whether the processes still have to get a signal is found out there.
                // Fails when it is already being ended.
                let _ = running.kill.try_send(CANCELLED.into());
            },
            _ = &mut stay, if staying => staying = false,
            _ = look.tick() => {
                let owned = owned.clone();
                tokio::task::spawn_blocking(move || owned());
            }
        }
    };
    let (code, message) = verdict(exit, told.is_some());
    if let Some(message) = message {
        say(&message);
    }
    Ok(told.map_or(code, |signal| 128 + signal))
}

/// Asks the coordinator to count the directory as used by the outer run while this
/// connection is open. Returns why not. It does not wait for the directory: two runs
/// that nest into each other would wait forever.
async fn enter(
    submit: &Submit,
    outer: &RunInfo,
    conn: &mut Conn,
    again: bool,
) -> anyhow::Result<Option<String>> {
    if submit.dir == outer.dir {
        return Ok(None);
    }
    let request = Request::Nest {
        run: outer.run.clone(),
        origin: submit.origin.clone(),
        dir: submit.dir.clone(),
        again,
    };
    Ok(match conn.ask(request).await? {
        Response::Ok => None,
        Response::Error { code, .. } if code == "bad_request" => {
            bail!("the coordinator is older than this diwork: restart it")
        }
        other => Some(format!("{}: {}", inside(outer), super::refusal(other))),
    })
}

/// Keeps the directory for the outer run, also when the coordinator is restarted.
/// Whatever happens to it, the command goes on. Returns when there is nothing to keep.
async fn stay(submit: &Submit, outer: &RunInfo, mut conn: Conn, socket: &Path) {
    if submit.dir == outer.dir {
        return;
    }
    loop {
        conn.closed().await;
        conn = loop {
            sleep(RETRY).await;
            let Ok(mut conn) = Conn::open(socket).await else {
                continue;
            };
            match enter(submit, outer, &mut conn, true).await {
                Ok(None) => break conn,
                Ok(Some(why)) => {
                    return say(&format!("the command goes on, although {why}"));
                }
                // It has ended again, or is an older one.
                Err(_) => {}
            }
        };
    }
}

/// The name of the command for the tracker, which knows no other.
const RUN: &str = "nested";
const CANCELLED: &str = "cancelled";

fn owned(tracker: Arc<Mutex<Tracker>>) -> Owned {
    Arc::new(move || {
        let mut tracker = lock(&tracker);
        if let Some(procs) = procs::all() {
            tracker.update(&procs, Instant::now());
        }
        Known {
            owned: tracker.owned(RUN),
            shared: tracker.shared(RUN),
        }
    })
}

fn lock(tracker: &Mutex<Tracker>) -> std::sync::MutexGuard<'_, Tracker> {
    tracker.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why the command cannot run inside of `outer`. To wait would not help: nothing of
/// this changes before the outer run ends.
fn refusal(submit: &Submit, outer: &RunInfo, machine: &RunnerConfig) -> Option<String> {
    let task = &submit.task;
    let inside = inside(outer);
    if let Some(on) = task.on.as_ref().filter(|on| **on != machine.name) {
        return Some(format!("{inside} on {}, not on {on}", machine.name));
    }
    let missing: Vec<&String> = task.needs.difference(&machine.capabilities).collect();
    if !missing.is_empty() {
        let missing = names(&missing);
        return Some(format!("{inside}, and {} has no {missing}", machine.name));
    }
    let missing = task.locks.iter().filter(|l| !outer.locks.contains(l));
    let missing: Vec<&String> = missing.collect();
    let word = if missing.len() == 1 { "lock" } else { "locks" };
    (!missing.is_empty()).then(|| {
        format!(
            "{inside}, which does not hold the {word} {}",
            names(&missing)
        )
    })
}

fn inside(outer: &RunInfo) -> String {
    format!("this runs inside {}", outer.run)
}

fn names(names: &[&String]) -> String {
    names
        .iter()
        .map(|n| n.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn note(submit: &Submit, outer: &RunInfo) -> String {
    let note = format!("running inside {}, no slots of its own", outer.run);
    let task = &submit.task;
    let weight = task.weight_on.get(&submit.origin).unwrap_or(&task.weight);
    match *weight > outer.weight {
        true => format!(
            "{note}; it would take {weight} slots, but that run has {}",
            outer.weight
        ),
        false => note,
    }
}

/// The exit code, and what else there is to say. `told`: the client was told to end.
fn verdict(exit: Exit, told: bool) -> (i32, Option<String>) {
    let reason = exit.reason;
    match exit.code {
        Some(code) => (code, reason.map(|r| format!("the command has ended: {r}"))),
        None => {
            let reason = reason.unwrap_or_else(|| "no reason given".into());
            let expected = told && reason == CANCELLED;
            let message = format!("the command was ended: {reason}");
            (FAILED, (!expected).then_some(message))
        }
    }
}

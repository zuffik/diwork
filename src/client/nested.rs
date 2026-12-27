//! A command that was called by the command of a run. If it were queued, the two
//! would wait for each other: the outer one for its end, and this one for the
//! directory and the slots that the outer one has. So it runs right here, as a
//! part of the outer run.

use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

use super::run::{HEARD_WITHIN, Signals};
use super::{Conn, RETRY, refusal as refused, say, snapshot_in};
use crate::cli::FAILED;
use crate::config::RunnerConfig;
use crate::proto::{Request, Response, RunInfo, Submit};
use crate::runner::exec::{Exit, Known, Output, Owned, Settings, spawn};
use crate::runner::external::{Tracker, shared_among};
use crate::runner::procs::Proc;
use crate::runner::scope::{SCOPE_VARIABLE, Scope};
use crate::runner::{GRACE, RUN_VARIABLE, procs};

/// How often to look which processes belong to the command, as the runner does.
const LOOK_EVERY: Duration = Duration::from_secs(2);
/// How long to say goodbye when the command was never started. If the outer run is being
/// cancelled, the script around this needs the rest of `GRACE` to clean up.
const HEARD_EARLY_WITHIN: Duration = Duration::from_secs(1);
/// How often to look at the end before something counts as left, and how long to wait
/// in between.
const LOOKS_AT_END: u32 = 6;
const LOOK_AGAIN: Duration = Duration::from_millis(100);

/// The run that this client is a part of, if it is to be used. What is left of a
/// run that is over has the variable too.
pub async fn outer(
    conn: &mut Conn,
    submit: &Submit,
    machine: &RunnerConfig,
    socket: &Path,
) -> anyhow::Result<Option<RunInfo>> {
    let run = submit.env.get(RUN_VARIABLE).filter(|run| !run.is_empty());
    let Some(run) = run.filter(|_| !submit.detach) else {
        return Ok(None);
    };
    let is_it = |r: &RunInfo| {
        r.run == *run && r.state.is_active() && r.runner.as_ref() == Some(&machine.name)
    };
    let answer = conn.ask_patiently(socket, Request::Status).await?;
    Ok(snapshot_in(answer)?.runs.into_iter().find(is_it))
}

/// Prints what `run` would do.
pub async fn why(
    submit: &Submit,
    outer: &RunInfo,
    machine: &RunnerConfig,
    mut conn: Conn,
    socket: &Path,
) -> anyhow::Result<i32> {
    let refusal = match (refusal(submit, outer, machine), Place::of(submit, outer)?) {
        (None, Some(place)) => place.enter(&mut conn, socket, true).await?,
        (refusal, _) => refusal,
    };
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
    // From here on a signal must not leave the command alone, or the directory in use.
    let mut signals = Signals::new()?;
    let place = Place::of(&submit, outer)?;
    if let Some(place) = &place {
        let entered = tokio::select! {
            biased;
            signal = signals.next() => {
                place.leave_early(socket, &mut signals).await;
                return Ok(128 + signal);
            }
            entered = place.enter(&mut conn, socket, false) => entered,
        };
        match entered {
            Ok(None) => {}
            Ok(Some(why)) => bail!(why),
            Err(e) => {
                place.leave_early(socket, &mut signals).await;
                return Err(e);
            }
        }
    }
    drop(conn);
    let mut in_use = false;
    let result = command(&submit, outer, machine, &mut signals, &mut in_use).await;
    // What is left there ends with the outer run, and nobody says so before.
    if let Some(place) = place.filter(|_| !in_use) {
        place.leave(socket, HEARD_WITHIN).await;
    }
    result
}

/// `in_use`: whether something of the command may still be there.
async fn command(
    submit: &Submit,
    outer: &RunInfo,
    machine: &RunnerConfig,
    signals: &mut Signals,
    in_use: &mut bool,
) -> anyhow::Result<i32> {
    say(&note(submit, outer));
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
        let running = spawn(submit, &settings, Output::Inherited, owned.clone());
        let running = running.context("the command could not be started")?;
        *in_use = true;
        tracked.add_run(RUN.into(), running.pid, running.start);
        running
    };

    let mut look = interval(LOOK_EVERY);
    look.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut told = None;
    let exit = loop {
        tokio::select! {
            exit = &mut running.done => break exit.context("internal error: the command was lost")?,
            signal = signals.next() => if told.is_none() {
                told = Some(signal);
                // Whether the processes still have to get a signal is found out there.
                // Fails when it is already being ended.
                let _ = running.kill.try_send(CANCELLED.into());
            },
            _ = look.tick() => {
                let owned = owned.clone();
                tokio::task::spawn_blocking(move || owned());
            }
        }
    };
    // The directory of the outer run is its own in any case.
    if submit.dir != outer.dir {
        let (main, shared) = ((running.pid, running.start), machine.shared.clone());
        let looks = tokio::task::spawn_blocking(move || {
            // Another command may be ending just now, and leaves orphans for a moment.
            (0..LOOKS_AT_END).all(|i| {
                std::thread::sleep(LOOK_AGAIN * i.min(1));
                is_anything_left(&tracker, main, &shared)
            })
        });
        *in_use = looks.await.unwrap_or(true);
    }
    let (code, message) = verdict(exit, told.is_some());
    if let Some(message) = message {
        say(&message);
    }
    Ok(told.map_or(code, |signal| 128 + signal))
}

/// Another directory than the one of the outer run. The coordinator counts it as used
/// by that run until it hears that the command has ended. If this client is killed, it
/// never does: the command may go on, and no other run must start beside it.
struct Place<'a> {
    submit: &'a Submit,
    outer: &'a RunInfo,
    id: String,
}

impl Place<'_> {
    /// None in the directory of the outer run, where nothing is to be done.
    fn of<'a>(submit: &'a Submit, outer: &'a RunInfo) -> anyhow::Result<Option<Place<'a>>> {
        if submit.dir == outer.dir {
            return Ok(None);
        }
        let id = getrandom::u64().map_err(|e| anyhow!("no random numbers: {e}"))?;
        Ok(Some(Place {
            submit,
            outer,
            id: format!("{id:016x}"),
        }))
    }

    /// Returns why the command must not run there. It does not wait for the directory:
    /// two runs that nest into each other would wait forever. `why`: only asks.
    async fn enter(
        &self,
        conn: &mut Conn,
        socket: &Path,
        why: bool,
    ) -> anyhow::Result<Option<String>> {
        let request = Request::Nest {
            run: self.outer.run.clone(),
            id: self.id.clone(),
            origin: self.submit.origin.clone(),
            dir: self.submit.dir.clone(),
            why,
        };
        Ok(match conn.ask_patiently(socket, request).await? {
            Response::Ok => None,
            Response::Error { code, .. } if code == "bad_request" => {
                Some("the coordinator is older than this diwork and must be restarted first".into())
            }
            other => Some(format!("{}: {}", inside(self.outer), refused(other))),
        })
    }

    /// Before the command was started. The coordinator may have heard of it all the same.
    /// Another signal ends this at once.
    async fn leave_early(&self, socket: &Path, signals: &mut Signals) {
        tokio::select! {
            biased;
            _ = signals.next() => {}
            () = self.leave(socket, HEARD_EARLY_WITHIN) => {}
        }
    }

    /// The coordinator may just be restarting, so it is told until it hears it.
    async fn leave(&self, socket: &Path, within: Duration) {
        let request = Request::NestEnd {
            run: self.outer.run.clone(),
            id: self.id.clone(),
        };
        let heard = async {
            loop {
                if let Ok(mut conn) = Conn::open(socket).await
                    && conn.ask(request.clone()).await.is_ok()
                {
                    return;
                }
                sleep(RETRY).await;
            }
        };
        if timeout(within, heard).await.is_err() {
            let (dir, run) = (self.submit.dir.display(), &self.outer.run);
            say(&format!(
                "cannot reach the coordinator, {dir} may stay in use until {run} ends"
            ));
        }
    }
}

/// Whether a process of the command may still be there. If in doubt it is, as the
/// directory must not be given to another run then.
fn is_anything_left(tracker: &Mutex<Tracker>, main: (i32, u64), shared: &[String]) -> bool {
    let Some(procs) = procs::all() else {
        return true;
    };
    let mut tracker = lock(tracker);
    tracker.update(&procs, Instant::now());
    let lives = |(pid, start): (i32, u64)| procs::start_time(pid) == Some(start);
    if tracker.owned(RUN).into_iter().any(lives) {
        return true;
    }
    // One that lost its parent before anybody looked cannot be told from others that
    // the outer run left since the command began.
    let apart = shared_among(&procs, shared, &tracker.shared(RUN), main);
    let group = unsafe { libc::getpgrp() };
    let members: Vec<&Proc> = procs.iter().filter(|p| p.pgid == group).collect();
    let has_parent = |p: &Proc| p.pid == group || members.iter().any(|m| m.pid == p.ppid);
    members
        .iter()
        .any(|p| p.start >= main.1 && !has_parent(p) && !apart.contains(&p.pid))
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

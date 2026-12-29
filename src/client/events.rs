//! Prints what happens, as it happens.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::bail;
use serde::Deserialize;
use serde_json::Value;
use tokio::time::{Instant, sleep};

use super::print::{stdout_closed, to_stdout};
use super::status::{DOT, duration, plain, priority, task};
use super::{Conn, QUIET, RETRY, compare_versions, refusal, say};
use crate::proto::{Event, EventBody, ExternalEvent, Request, RunEvent, Snapshot};

/// Goes on until it is ended from outside or nobody reads it any more.
pub async fn events(json: bool, socket: &Path) -> anyhow::Result<i32> {
    let conn = Conn::open_or_start(socket).await?;
    tokio::select! {
        ended = stream(json, conn, socket) => ended,
        closed = stdout_closed() => Err(closed.into()),
    }
}

async fn stream(json: bool, mut conn: Conn, socket: &Path) -> anyhow::Result<i32> {
    // The last event that is known.
    let mut since = None;
    let mut again = false;
    loop {
        let subscribe = Request::Subscribe {
            since,
            project: None,
            runner: None,
            run: None,
        };
        if conn.send(subscribe).await.is_ok() {
            if again {
                say("connected to the coordinator again");
            }
            while let Some(mut line) = conn.next_line().await {
                // Cut off or damaged.
                let Ok(message) = serde_json::from_slice::<Value>(&line) else {
                    continue;
                };
                if message["type"] == "error" {
                    bail!(refusal(serde_json::from_value(message)?));
                }
                if message["type"] == "snapshot" && since.is_some() {
                    say("some events in between may be missing");
                }
                if since.is_none()
                    && let Ok(snapshot) = Snapshot::deserialize(&message)
                {
                    compare_versions(&snapshot);
                }
                since = message["seq"].as_u64().or(since);
                if json {
                    line.push(b'\n');
                    to_stdout(&line)?;
                } else if let Ok(event) = serde_json::from_value(message) {
                    // Anything else is the snapshot or something newer.
                    to_stdout(render(&event).as_bytes())?;
                }
            }
        }
        conn = back(socket).await;
        again = true;
    }
}

/// Waits for the coordinator as long as it takes.
async fn back(socket: &Path) -> Conn {
    let begin = Instant::now();
    let mut said = false;
    loop {
        sleep(RETRY).await;
        if let Ok(conn) = Conn::open(socket).await {
            return conn;
        }
        if !said && begin.elapsed() >= QUIET {
            said = true;
            say("lost the coordinator, waiting for it to come back");
        }
    }
}

/// `17:40:03  run.finished      r-91bc  shop ios (build, 4) · mac · exit code 0 after 4m 13s`
fn render(event: &Event) -> String {
    use EventBody::*;
    let (name, text) = match &event.body {
        RunQueued(e) => ("run.queued", run(e)),
        RunSyncing(e) => ("run.syncing", run(e)),
        RunPulling(e) => ("run.pulling", run(e)),
        RunAssigned(e) => ("run.assigned", run(e)),
        RunStarted(e) => ("run.started", run(e)),
        RunFinished(e) => ("run.finished", run(e)),
        RunCancelled(e) => ("run.cancelled", run(e)),
        RunLost(e) => ("run.lost", run(e)),
        RunnerOnline(e) => ("runner.online", e.runner.clone()),
        RunnerOffline(e) => ("runner.offline", e.runner.clone()),
        RunnerBlocked { runner, reason } => ("runner.blocked", format!("{runner}{DOT}{reason}")),
        RunnerFree(e) => ("runner.free", e.runner.clone()),
        RunnerDraining(e) => ("runner.draining", e.runner.clone()),
        RunnerResumed(e) => ("runner.resumed", e.runner.clone()),
        RunnerForgotten(e) => ("runner.forgotten", e.runner.clone()),
        ExternalStarted(e) => ("external.started", external(e)),
        ExternalStopped(e) => ("external.stopped", external(e)),
    };
    let time = humantime::parse_rfc3339(&event.ts).ok().and_then(local);
    let time = time.as_deref().unwrap_or(&event.ts);
    plain(&format!("{time}  {name:16}  {text}"))
}

fn run(e: &RunEvent) -> String {
    let took = |s| duration(Duration::try_from_secs_f64(s).unwrap_or_default());
    let end = match (e.exit_code, e.duration_s) {
        (Some(code), Some(s)) => Some(format!("exit code {code} after {}", took(s))),
        (Some(code), None) => Some(format!("exit code {code}")),
        (None, Some(s)) => Some(format!("after {}", took(s))),
        (None, None) => None,
    };
    let task = task(&e.project, &e.id, &e.kind, &e.weight.to_string());
    let parts = [
        priority(e.priority),
        e.runner.clone(),
        end,
        e.reason.clone(),
        e.waiting_for.clone(),
    ];
    let mut text = format!("{}  {task}", e.run);
    for part in parts.into_iter().flatten() {
        text = text + DOT + &part;
    }
    text
}

fn external(e: &ExternalEvent) -> String {
    format!("{}{DOT}{} (outside diwork) {}", e.runner, e.name, e.slots)
}

/// The time of day in the time zone of this machine.
fn local(time: SystemTime) -> Option<String> {
    let seconds = time.duration_since(UNIX_EPOCH).ok()?.as_secs();
    let seconds = libc::time_t::try_from(seconds).ok()?;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    if unsafe { libc::localtime_r(&seconds, &mut tm) }.is_null() {
        return None;
    }
    let (h, m, s) = (tm.tm_hour, tm.tm_min, tm.tm_sec);
    Some(format!("{h:02}:{m:02}:{s:02}"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_line_says_what_happened_and_why() {
        let run = json!({"run": "r-91bc", "project": "shop", "dir": "/work/shop", "id": "ios", "kind": "build",
                         "weight": 4});
        let r = "r-91bc  shop ios (build, 4)";
        for (kind, fields, expected) in [
            ("run.queued", json!({}), format!("run.queued        {r}")),
            (
                "run.queued",
                json!({"waiting_for": "mac: load is too high"}),
                format!("run.queued        {r} · mac: load is too high"),
            ),
            (
                "run.queued",
                json!({"priority": -2, "waiting_for": "mac: load is too high"}),
                format!("run.queued        {r} · priority -2 · mac: load is too high"),
            ),
            (
                "run.finished",
                json!({"runner": "mac", "exit_code": 0, "duration_s": 253.1}),
                format!("run.finished      {r} · mac · exit code 0 after 4m 13s"),
            ),
            (
                "run.cancelled",
                json!({"runner": "mac", "duration_s": 1.0, "reason": "timeout"}),
                format!("run.cancelled     {r} · mac · after 1s · timeout"),
            ),
            (
                "runner.blocked",
                json!({"runner": "mac", "reason": "memory is low"}),
                "runner.blocked    mac · memory is low".into(),
            ),
            (
                "external.started",
                json!({"runner": "mac", "name": "a\u{1b}b", "slots": 3}),
                "external.started  mac · a\u{fffd}b (outside diwork) 3".into(),
            ),
        ] {
            let mut event = json!({"seq": 1, "ts": "not a time", "type": kind});
            let event_fields = event.as_object_mut().unwrap();
            if kind.starts_with("run.") {
                event_fields.extend(run.as_object().unwrap().clone());
            }
            event_fields.extend(fields.as_object().unwrap().clone());
            let line = render(&serde_json::from_value(event).unwrap());
            assert_eq!(line, format!("not a time  {expected}\n"));
        }
    }
}

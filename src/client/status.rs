//! What the coordinator knows, as plain text for people: the state of the
//! machines, what runs and why something waits.

use std::cmp::Reverse;
use std::path::Path;
use std::time::{Duration, SystemTime};

use anyhow::{Context, bail};
use serde_json::Value;

use super::print::to_stdout;
use super::{Conn, compare_versions, refusal};
use crate::config::Kind;
use crate::proto::{Request, Response, RunInfo, RunState, RunnerInfo, Snapshot};

/// Between the parts of a line.
pub(super) const DOT: &str = " · ";
const WAITING: &str = "waiting";

pub async fn status(json: bool, socket: &Path) -> anyhow::Result<i32> {
    let mut conn = Conn::open_or_start(socket).await?;
    if !json {
        let snapshot = conn.snapshot().await?;
        compare_versions(&snapshot);
        to_stdout(render_status(&snapshot, SystemTime::now()).as_bytes())?;
        return Ok(0);
    }
    conn.send(Request::Status).await?;
    let mut line = conn.next_line().await.context("no answer")?;
    // As it came, with whatever is newer than this program.
    let message = serde_json::from_slice::<Value>(&line)?;
    if message["type"] != "snapshot" {
        bail!(refusal(serde_json::from_value(message)?));
    }
    if let Ok(snapshot) = serde_json::from_value(message) {
        compare_versions(&snapshot);
    }
    line.push(b'\n');
    to_stdout(&line)?;
    Ok(0)
}

pub async fn runners(socket: &Path) -> anyhow::Result<i32> {
    let snapshot = Conn::open_or_start(socket).await?.snapshot().await?;
    compare_versions(&snapshot);
    to_stdout(render_runners(&snapshot).as_bytes())?;
    Ok(0)
}

/// Starts or ends draining: nothing new starts on a runner that drains.
pub async fn drain(runner: String, on: bool, socket: &Path) -> anyhow::Result<i32> {
    let mut conn = Conn::open_and_compare(socket).await?;
    match conn.ask(Request::Drain { runner, on }).await? {
        Response::Ok => Ok(0),
        other => bail!(refusal(other)),
    }
}

/// Removes a machine that does not come back.
pub async fn forget(runner: String, socket: &Path) -> anyhow::Result<i32> {
    let mut conn = Conn::open_and_compare(socket).await?;
    match conn.ask(Request::Forget { runner }).await? {
        Response::Ok => Ok(0),
        Response::Error { code, .. } if code == "bad_request" => {
            bail!("the coordinator is older than this diwork and must be restarted first")
        }
        other => bail!(refusal(other)),
    }
}

/// A line for each runner with all that takes its slots, then one for each run
/// that waits, in the order of the queue. Runs that have ended are left out.
pub fn render_status(s: &Snapshot, now: SystemTime) -> String {
    let names = width(s.runners.iter().map(|r| r.name.as_str()));
    let mut lines = Vec::new();
    for r in &s.runners {
        let mut parts = troubles(r);
        let programs = r.external.iter();
        parts.extend(programs.map(|e| format!("{} (outside diwork) {}", e.name, e.slots)));
        let runs = s.runs.iter().filter(|run| is_on(run, r));
        parts.extend(runs.map(|run| running(run, now)));
        if parts.is_empty() {
            parts.push("idle".into());
        }
        let runner = format!("{:names$}  {}/{}", r.name, r.used, r.slots);
        lines.push((runner, parts.join(DOT)));
    }
    if s.runners.is_empty() {
        lines.push(("no runner".into(), "none has ever connected".into()));
    }
    let elsewhere = |r: &&RunInfo| !r.state.is_over() && !s.runners.iter().any(|x| is_on(r, x));
    let mut others: Vec<&RunInfo> = s.runs.iter().filter(elsewhere).collect();
    // As the scheduler does it. The snapshot has them from the oldest.
    others.sort_by_key(|r| (r.state == RunState::Queued).then_some(Reverse(r.priority)));
    for run in others {
        let state = match &run.state {
            // Shown as it is.
            RunState::Unknown(state) => state,
            RunState::Queued => WAITING,
            // Its runner is not known.
            _ => "running",
        };
        let task = task(&run.project, &run.id, &run.kind, &run.weight.to_string());
        let priority = priority(run.priority);
        let reason = run.waiting_for.clone();
        let parts: Vec<_> = [Some(task), priority, reason]
            .into_iter()
            .flatten()
            .collect();
        lines.push((state.into(), parts.join(DOT)));
    }
    let lefts = width(lines.iter().map(|(left, _)| left.as_str()).chain([WAITING]));
    let line = |(left, right): &(String, String)| plain(&format!("{left:lefts$}   {right}"));
    lines.iter().map(line).collect()
}

fn render_runners(s: &Snapshot) -> String {
    let rows = s.runners.iter().map(|r| {
        let mut state = troubles(r).join(", ");
        if state.is_empty() {
            state = "online".into();
        }
        let capabilities = r.capabilities.iter().cloned().collect::<Vec<_>>();
        let slots = format!("{}/{}", r.used, r.slots);
        (r.name.as_str(), state, slots, capabilities.join(", "))
    });
    let rows: Vec<_> = rows.collect();
    let names = width(rows.iter().map(|r| r.0));
    let states = width(rows.iter().map(|r| r.1.as_str()));
    let slots = width(rows.iter().map(|r| r.2.as_str()));
    rows.iter()
        .map(|(name, state, used, capabilities)| {
            let line = format!("{name:names$}  {state:states$}  {used:slots$}  {capabilities}");
            plain(line.trim_end())
        })
        .collect()
}

fn is_on(run: &RunInfo, runner: &RunnerInfo) -> bool {
    run.state.is_active() && run.runner.as_ref() == Some(&runner.name)
}

/// Why nothing new starts there, apart from the slots.
fn troubles(r: &RunnerInfo) -> Vec<String> {
    let blocked = r.blocked.as_deref();
    let offline = (!r.online).then_some("offline");
    let draining = (r.draining && blocked != Some("draining")).then_some("draining");
    let all = [offline, draining, blocked].into_iter().flatten();
    all.map(String::from).collect()
}

/// `shop ios (build, 4m 10s) 4`
fn running(run: &RunInfo, now: SystemTime) -> String {
    let started = run.started_at.as_deref();
    let detail = match started.map(humantime::parse_rfc3339) {
        // Nothing when the clock was set back.
        Some(Ok(at)) => duration(now.duration_since(at).unwrap_or_default()),
        Some(Err(_)) => "running".into(),
        None => "starting".into(),
    };
    // Shown as it is.
    let detail = match &run.state {
        RunState::Unknown(state) => state,
        RunState::Syncing => "copying there",
        RunState::Pulling => "copying back",
        _ => &detail,
    };
    let task = task(&run.project, &run.id, &run.kind, detail);
    format!("{task} {}", run.weight)
}

/// `shop ios (build, 4)`
pub(super) fn task(project: &str, id: &str, kind: &Kind, detail: &str) -> String {
    format!("{project} {id} ({}, {detail})", kind.name())
}

/// Nothing for the usual one.
pub(super) fn priority(priority: i32) -> Option<String> {
    (priority != 0).then(|| format!("priority {priority}"))
}

pub(super) fn duration(d: Duration) -> String {
    let s = d.as_secs();
    match (s / 3600, s / 60 % 60, s % 60) {
        (0, 0, s) => format!("{s}s"),
        (0, m, s) => format!("{m}m {s}s"),
        (h, m, _) => format!("{h}h {m}m"),
    }
}

/// A line of text that does nothing to a terminal, whatever a name contains.
pub(super) fn plain(line: &str) -> String {
    let mut line = line.replace(char::is_control, "\u{fffd}");
    line.push('\n');
    line
}

fn width<'a>(texts: impl Iterator<Item = &'a str>) -> usize {
    texts.map(|t| t.chars().count()).max().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// 4 minutes and 10 seconds after the build in `snapshot` has started.
    fn now() -> SystemTime {
        humantime::parse_rfc3339("2026-01-01T17:40:00Z").unwrap()
    }

    fn snapshot() -> Snapshot {
        serde_json::from_value(json!({
            "api": 1, "seq": 811,
            "runners": [{"name": "mac", "online": true, "slots": 8, "used": 7, "blocked": null,
                "external": [{"name": "editor", "slots": 3, "block_from": 4}]}],
            "runs": [
                {"run": "r-91bc", "project": "shop", "dir": "/work/shop", "id": "ios",
                 "kind": "build", "state": "running", "runner": "mac", "weight": 4,
                 "started_at": "2026-01-01T17:35:50Z"},
                {"run": "r-91bd", "project": "game", "dir": "/work/game", "id": "build",
                 "kind": "build", "state": "queued", "weight": 4,
                 "waiting_for": "mac: waiting for editor to close"},
                {"run": "r-91bb", "project": "shop", "dir": "/work/shop", "id": "unit",
                 "kind": "test", "state": "finished", "runner": "mac", "weight": 1,
                 "started_at": "2026-01-01T17:35:00Z", "exit_code": 0}],
        }))
        .unwrap()
    }

    fn runner(name: &str, slots: u32) -> RunnerInfo {
        RunnerInfo {
            name: name.into(),
            online: true,
            version: None,
            remote: false,
            draining: false,
            slots,
            used: 0,
            blocked: None,
            capabilities: Default::default(),
            external: Vec::new(),
        }
    }

    #[test]
    fn render_status_shows_slots_external_runs_and_waiting_reason() {
        let expected = "\
mac  7/8   editor (outside diwork) 3 · shop ios (build, 4m 10s) 4
waiting    game build (build, 4) · mac: waiting for editor to close
";
        assert_eq!(render_status(&snapshot(), now()), expected);
    }

    #[test]
    fn waiting_runs_are_in_the_order_of_the_queue_with_their_priority() {
        let mut s = snapshot();
        let waiting = |id: &str, priority| RunInfo {
            id: id.into(),
            priority,
            waiting_for: None,
            ..snapshot().runs[1].clone()
        };
        s.runs = vec![
            waiting("a", -1),
            waiting("b", 0),
            waiting("c", 10),
            waiting("d", 0),
            waiting("e", 10),
        ];
        s.runs[2].waiting_for = Some("mac: 0 of 4 slots free".into());
        let text = render_status(&s, now());
        let expected = "\
waiting    game c (build, 4) · priority 10 · mac: 0 of 4 slots free
waiting    game e (build, 4) · priority 10
waiting    game b (build, 4)
waiting    game d (build, 4)
waiting    game a (build, 4) · priority -1
";
        assert_eq!(text.split_once('\n').unwrap().1, expected);
    }

    #[test]
    fn a_runner_says_what_is_wrong_with_it() {
        let mut s = snapshot();
        s.runners[0].blocked = Some("memory is low".into());
        s.runners.extend([
            RunnerInfo {
                online: false,
                ..runner("attic", 16)
            },
            runner("idle", 6),
            RunnerInfo {
                draining: true,
                blocked: Some("draining".into()),
                ..runner("old", 6)
            },
            RunnerInfo {
                online: false,
                draining: true,
                blocked: Some("runs diwork 0.0.9, which needs an update".into()),
                ..runner("older", 6)
            },
        ]);
        s.runs[0].runner = Some("attic".into());
        s.runs[0].started_at = None;
        let expected = "\
mac    7/8    memory is low · editor (outside diwork) 3
attic  0/16   offline · shop ios (build, starting) 4
idle   0/6    idle
old    0/6    draining
older  0/6    offline · draining · runs diwork 0.0.9, which needs an update
waiting       game build (build, 4) · mac: waiting for editor to close
";
        assert_eq!(render_status(&s, now()), expected);
        s.runners[0].capabilities = ["node".into(), "xcode".into()].into();
        s.runners.truncate(3);
        let expected = "\
mac    memory is low  7/8   node, xcode
attic  offline        0/16
idle   online         0/6
";
        assert_eq!(render_runners(&s), expected);
    }

    #[test]
    fn names_are_neither_cut_nor_able_to_move_the_cursor() {
        let mut s = snapshot();
        s.runs.remove(1);
        s.runs[0].project = "x".repeat(300);
        s.runs[0].id = "a\n\u{1b}[2J".into();
        let text = render_status(&s, now());
        assert!(text.contains(&format!("{} a\u{fffd}\u{fffd}[2J (", "x".repeat(300))));
        assert_eq!(text.lines().count(), 1);
    }

    #[test]
    fn nothing_is_said_too() {
        let s = Snapshot {
            api: 1,
            version: None,
            seq: 0,
            runners: Vec::new(),
            runs: Vec::new(),
        };
        assert_eq!(
            render_status(&s, now()),
            "no runner   none has ever connected\n"
        );
    }

    #[test]
    fn durations_have_two_units_at_most() {
        for (seconds, text) in [
            (0, "0s"),
            (59, "59s"),
            (60, "1m 0s"),
            (3599, "59m 59s"),
            (3660, "1h 1m"),
            (90_000, "25h 0m"),
        ] {
            assert_eq!(duration(Duration::from_secs(seconds)), text);
        }
    }
}

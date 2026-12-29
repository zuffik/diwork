//! Moments that a test from outside cannot hit.

use std::sync::mpsc as std_mpsc;

use super::exec::{Running, hold_starts};
use super::lifecycle::follow;
use super::procs::{Proc, start_time};
use super::*;
use crate::proto::{Pressure, Submit};

/// Ends a test that hangs.
const PATIENCE: Duration = Duration::from_secs(20);

struct Procs(Vec<Proc>);

impl ProcSource for Procs {
    fn snapshot(&mut self) -> Vec<Proc> {
        self.0.clone()
    }
}

fn machine(dir: &Path, procs: impl ProcSource + 'static) -> Arc<Machine> {
    machine_with(dir, "", procs, CalmHealth)
}

/// With more settings.
fn machine_with(
    dir: &Path,
    more: &str,
    procs: impl ProcSource + 'static,
    health: impl Health + 'static,
) -> Arc<Machine> {
    let external = "[[external]]\nname = \"build\"\nprocess = [\"make\"]\nslots = 4\n";
    let config = format!("name = \"box\"\nslots = 8\n{more}{external}");
    let path = dir.join("runner.toml");
    std::fs::write(&path, config).unwrap();
    let cfg = crate::config::load_runner(&path).unwrap();
    let file = RunsFile::new(dir.join("runs.json"));
    let (procs, health) = (Box::new(procs), Box::new(health));
    Arc::new(Machine::new(
        Arc::new(cfg),
        procs,
        health,
        file,
        PathBuf::new(),
    ))
}

fn submit(dir: &Path, command: &str) -> Box<Submit> {
    let submit = serde_json::json!({
        "origin": "box",
        "dir": dir,
        "project": "project",
        "command": command,
        "task": {"id": "t", "kind": "other", "weight": 1, "timeout_s": 60, "described": true},
        "env": {"PATH": "/usr/bin:/bin"},
    });
    serde_json::from_value(submit).unwrap()
}

/// Starts `sleep 60` as the run `r-1`.
async fn sleeping(dir: &Path, machine: &Arc<Machine>) -> (Running, watch::Receiver<u64>) {
    let (submit, log) = (submit(dir, "exec sleep 60"), dir.join("log"));
    let started = machine.start("r-1", submit, log, GRACE, Arc::default());
    started.await.unwrap().unwrap()
}

struct Busy;

impl Health for Busy {
    fn read(&mut self) -> (Pressure, f64) {
        (Pressure::Normal, 100_000.0)
    }
}

#[tokio::test]
async fn the_load_matters_only_with_a_limit() {
    let dir = tempfile::tempdir().unwrap();
    for (more, too_high) in [("", false), ("max_load_per_core = 3.0\n", true)] {
        let machine = machine_with(dir.path(), more, Procs(Vec::new()), Busy);
        assert_eq!(machine.look().await.load_high, too_high, "{more}");
    }
}

#[test]
fn old_logs_are_deleted_at_the_start_and_then_once_a_day() {
    let day = Duration::from_secs(24 * 60 * 60);
    let last = SystemTime::now();
    assert!(cleaning_due(None, last));
    assert!(!cleaning_due(Some(last), last));
    assert!(!cleaning_due(
        Some(last),
        last + day - Duration::from_secs(1)
    ));
    assert!(cleaning_due(Some(last), last + day));
    assert!(cleaning_due(Some(last), last - day));
}

#[tokio::test(start_paused = true)]
async fn an_end_is_repeated_for_ten_minutes_with_a_connection() {
    let minutes = |m: u64| Duration::from_secs(60 * m);
    let mut end = Finished::new(not_run("r-1".into(), "why".into()));
    let mut connected = Connected::default();
    let wait = async |connected: &mut Connected, is_on: bool, m| {
        connected.set(is_on);
        tokio::time::sleep(minutes(m)).await;
    };
    // Nobody has heard of it.
    wait(&mut connected, true, 60).await;
    assert!(!end.is_old(&connected));
    end.sent(&connected);
    wait(&mut connected, true, 6).await;
    wait(&mut connected, false, 600).await;
    assert!(!end.is_old(&connected));
    // Sent once more after connecting again.
    end.sent(&connected);
    wait(&mut connected, true, 3).await;
    assert!(!end.is_old(&connected));
    wait(&mut connected, true, 1).await;
    assert!(end.is_old(&connected));
}

// The runtime of these tests has one thread, which must never be blocked.

#[tokio::test]
async fn a_start_that_hangs_holds_up_nothing_else() {
    let dir = tempfile::tempdir().unwrap();
    let child = Proc {
        pid: 999_998,
        ppid: std::process::id() as i32,
        pgid: 999_998,
        start: 1,
        exe: "bash".into(),
        args: String::new(),
        cpu_cores: 0.0,
    };
    let grandchild = Proc {
        pid: 999_999,
        ppid: child.pid,
        exe: "make".into(),
        ..child.clone()
    };
    let machine = machine(dir.path(), Procs(vec![child, grandchild]));
    let (held, is_held) = std_mpsc::channel();
    let (release, released) = std_mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _starts = hold_starts();
        held.send(()).unwrap();
        // Also ends when the test fails.
        let _ = released.recv_timeout(Duration::from_secs(5));
    });
    is_held.recv().unwrap();
    let starting = tokio::spawn({
        let (dir, machine) = (dir.path().to_path_buf(), machine.clone());
        async move {
            let submit = submit(&dir, "true");
            let log = dir.join("log");
            machine
                .start("r-1", submit, log, GRACE, Arc::default())
                .await
        }
    });
    let log = dir.path().join("log");
    let begin = Instant::now();
    while !log.exists() {
        assert!(begin.elapsed() < PATIENCE);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let report = machine.look().await;
    let mut awake = Awake::default();
    awake.set(true);
    assert!(begin.elapsed() < Duration::from_secs(2));
    assert!(!starting.is_finished());
    // What is being started is not a program outside of runs.
    assert_eq!(report.external, []);
    let _ = release.send(());
    let (running, _) = starting.await.unwrap().unwrap().unwrap();
    assert_eq!(running.done.await.unwrap().code, Some(0));
    holder.join().unwrap();
    assert_eq!(machine.look().await.external.len(), 1);
}

#[tokio::test]
async fn processes_of_a_run_are_ended_when_the_task_that_does_it_panics() {
    let dir = tempfile::tempdir().unwrap();
    let machine = machine(dir.path(), SystemProcs::new(&[]));
    let (running, _log_len) = sleeping(dir.path(), &machine).await;
    let (events, mut happened) = mpsc::channel(8);
    // What is left of a task that panicked: closed channels.
    let log_len = watch::channel(0).1;
    let done = tokio::sync::oneshot::channel().1;
    let follow = follow(machine.clone(), "r-1".into(), log_len, done, events);
    let follow = tokio::spawn(follow);
    let event = tokio::time::timeout(PATIENCE, happened.recv()).await;
    assert!(matches!(event, Ok(Some(Event::Ended { exit: None, .. }))));
    let begin = Instant::now();
    while start_time(running.pid) == Some(running.start) {
        assert!(begin.elapsed() < Duration::from_secs(2), "it was not ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    follow.await.unwrap();
}

#[tokio::test]
async fn a_kill_between_the_start_and_the_news_of_it_ends_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let machine = machine(dir.path(), SystemProcs::new(&[]));
    let cfg = Arc::new(crate::config::load_runner(&dir.path().join("runner.toml")).unwrap());
    let (events, mut happened) = mpsc::channel(8);
    let (_stop, stopped) = watch::channel(false);
    let tasks = JoinSet::new();
    let mut service = Service::new(cfg, dir.path(), machine.clone(), tasks, events, stopped);
    service.starting = Some(Starting {
        run: "r-1".into(),
        slot: Active {
            run: "r-1".into(),
            runner: "box".into(),
            origin: "box".into(),
            dir: dir.path().into(),
            weight: 1,
            locks: Vec::new(),
        },
        cancelled: Arc::default(),
        kill: None,
    });
    let (running, log_len) = sleeping(dir.path(), &machine).await;
    service.kill("r-1", "cancelled".into()).await;
    let settled = Settled::Started {
        at: std::time::SystemTime::now(),
        running,
        log_len,
    };
    service.happened(Event::Settled(settled)).await;
    assert!(service.active.contains_key("r-1"));
    let event = tokio::time::timeout(PATIENCE, happened.recv()).await;
    service.happened(event.unwrap().unwrap()).await;
    assert!(service.active.is_empty());
    let ended = &service.finished[0].run;
    assert_eq!((&*ended.run, ended.exit_code), ("r-1", None));
    assert_eq!(ended.reason.as_deref(), Some("cancelled"));
}

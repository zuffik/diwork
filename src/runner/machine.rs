//! What is seen on this machine: its processes and health, by run and outside of
//! runs. A look at the processes never takes a run that is just being started for
//! a program outside of runs.

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, watch};

use crate::config::RunnerConfig;
use crate::proto::{Pressure, RunId, RunnerReport, Submit};
use crate::runner::RUN_VARIABLE;
use crate::runner::copies::in_copy;
use crate::runner::exec::{Known, Output, Owned, Running, Settings, spawn};
use crate::runner::external::Tracker;
use crate::runner::health::Health;
use crate::runner::leftovers::{RunsFile, SavedRun, end_processes};
use crate::runner::procs::{Proc, ProcSource};
use crate::runner::runlog::LogWriter;
use crate::runner::scope::Scope;

/// Between two looks when nothing else asks for one.
const LOOK_EVERY: Duration = Duration::from_secs(2);

pub struct Machine {
    cfg: Arc<RunnerConfig>,
    /// Not the lock of the standard library: this one stays usable after a panic.
    /// Held only for a moment, as the service waits for it.
    eyes: Mutex<Eyes>,
    report: watch::Sender<RunnerReport>,
    /// Directory of the scopes of all runs.
    scopes: PathBuf,
    /// Directory of the copies.
    work: PathBuf,
}

struct Eyes {
    procs: Box<dyn ProcSource>,
    health: Box<dyn Health>,
    tracker: Tracker,
    /// Main process of every tracked run: pid and start time.
    runs: BTreeMap<RunId, (i32, u64)>,
    /// A run is being started and its processes are not known yet.
    starting: bool,
    file: RunsFile,
    /// A load average above this is too high.
    max_load: Option<f64>,
}

impl Machine {
    pub fn new(
        cfg: Arc<RunnerConfig>,
        procs: Box<dyn ProcSource>,
        health: Box<dyn Health>,
        file: RunsFile,
        work: PathBuf,
    ) -> Machine {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        let scopes = file.scopes();
        let eyes = Eyes {
            procs,
            health,
            tracker: Tracker::new(cfg.external.clone()).with_shared(&cfg.shared),
            runs: BTreeMap::new(),
            starting: false,
            file,
            max_load: cfg.max_load_per_core.map(|max| max * cores as f64),
        };
        let nothing_seen = RunnerReport {
            external: Vec::new(),
            observed: BTreeMap::new(),
            run_locks: BTreeMap::new(),
            pressure: Pressure::Normal,
            load_high: false,
        };
        Machine {
            cfg,
            eyes: Mutex::new(eyes),
            report: watch::Sender::new(nothing_seen),
            scopes,
            work,
        }
    }

    /// Looks again and again. Never ends.
    pub async fn keep_looking(self: Arc<Machine>) {
        loop {
            self.look().await;
            tokio::time::sleep(LOOK_EVERY).await;
        }
    }

    /// Changes whenever a look shows something else than the one before.
    pub fn reports(&self) -> watch::Receiver<RunnerReport> {
        self.report.subscribe()
    }

    /// What is there right now.
    pub async fn look(self: &Arc<Machine>) -> RunnerReport {
        self.look_after(|_| {}).await
    }

    /// Stops tracking a run. What is left of it counts as external.
    pub async fn forget(self: &Arc<Machine>, run: &str) -> RunnerReport {
        let run = run.to_string();
        self.look_after(move |eyes| {
            eyes.runs.remove(&run);
            eyes.tracker.remove_run(&run);
        })
        .await
    }

    async fn look_after(
        self: &Arc<Machine>,
        change: impl FnOnce(&mut Eyes) + Send + 'static,
    ) -> RunnerReport {
        let machine = self.clone();
        let look = move || {
            let mut eyes = machine.eyes.blocking_lock();
            change(&mut eyes);
            machine.look_with(&mut eyes)
        };
        let looked = tokio::task::spawn_blocking(look).await;
        // After a panic, which has been printed, the last report has to do.
        looked.unwrap_or_else(|_| self.report.borrow().clone())
    }

    fn look_with(&self, eyes: &mut Eyes) -> RunnerReport {
        let mut procs = eyes.procs.snapshot();
        if eyes.starting {
            eyes.leave_out_new_children(&mut procs);
        }
        let observed = eyes.tracker.update(&procs, Instant::now());
        eyes.save();
        let (pressure, load) = eyes.health.read();
        let report = RunnerReport {
            external: observed.external,
            observed: observed.runs,
            run_locks: observed.run_locks,
            pressure,
            load_high: eyes.max_load.is_some_and(|max| load > max),
        };
        self.report.send_if_modified(|last| {
            let changed = *last != report;
            last.clone_from(&report);
            changed
        });
        report
    }

    /// Starts a run and tracks it. Returns None when it was cancelled before that.
    /// Only one may be starting at a time.
    pub async fn start(
        self: &Arc<Machine>,
        run: &str,
        submit: Box<Submit>,
        log: PathBuf,
        grace: Duration,
        cancelled: Arc<AtomicBool>,
    ) -> io::Result<Option<(Running, watch::Receiver<u64>)>> {
        self.eyes.lock().await.starting = true;
        let (machine, run) = (self.clone(), run.to_string());
        // Not on a thread that others need: a directory on a network may hang.
        let start = move || {
            if cancelled.load(Ordering::SeqCst) {
                return Ok(None);
            }
            machine.start_blocking(run, &submit, log, grace).map(Some)
        };
        let started = tokio::task::spawn_blocking(start).await;
        self.eyes.lock().await.starting = false;
        started.unwrap_or_else(|e| Err(e.into()))
    }

    fn start_blocking(
        self: &Arc<Machine>,
        run: RunId,
        submit: &Submit,
        log: PathBuf,
        grace: Duration,
    ) -> io::Result<(Running, watch::Receiver<u64>)> {
        let log = LogWriter::create(&log).map_err(|e| {
            let message = format!("cannot create {}: {e}", log.display());
            io::Error::new(e.kind(), message)
        })?;
        let (grew, len) = watch::channel(0);
        let cfg = &self.cfg;
        let log = log.with_max(cfg.max_log);
        let tracked = Arc::new(OnceLock::new());
        let owned = self.owned(run.clone(), tracked.clone());
        let mut here = None;
        let mut setup = cfg.setup.clone();
        if cfg.is_remote() {
            let (submit, before) = in_copy(submit, &self.work)?;
            here = Some(submit);
            setup = Some([setup.unwrap_or_default(), before].join("\n"));
        }
        let submit = here.as_ref().unwrap_or(submit);
        let mut env = cfg.env.clone();
        env.insert(RUN_VARIABLE.into(), run.clone());
        let settings = Settings {
            setup: setup.as_deref(),
            env: &env,
            nice: cfg.nice,
            shared: &cfg.shared,
            grace,
            scope: Some(Scope::of_run(&self.scopes, &run)),
        };
        let running = spawn(submit, &settings, Output::Log(log, grew), owned)?;
        let (pid, start) = (running.pid, running.start);
        let mut eyes = self.eyes.blocking_lock();
        eyes.tracker.add_run(run.clone(), pid, start);
        eyes.runs.insert(run, (pid, start));
        eyes.starting = false;
        eyes.save();
        let _ = tracked.set(());
        Ok((running, len))
    }

    /// Looks each time it is called, so that also what started a moment ago is
    /// found. Waits until the run is `tracked`: it may end before that.
    fn owned(self: &Arc<Machine>, run: RunId, tracked: Arc<OnceLock<()>>) -> Owned {
        let machine = self.clone();
        Arc::new(move || {
            tracked.wait();
            let mut eyes = machine.eyes.blocking_lock();
            machine.look_with(&mut eyes);
            Known {
                owned: eyes.tracker.owned(&run),
                shared: eyes.tracker.shared(&run),
            }
        })
    }

    /// Ends the processes of a run that nobody else takes care of. The run stays
    /// tracked.
    pub async fn end(self: &Arc<Machine>, run: &str, grace: Duration) {
        self.look().await;
        let saved = self.eyes.lock().await.saved();
        let mine = saved.into_iter().filter(|saved| saved.run == run).collect();
        end_processes(mine, &self.cfg.shared, &self.scopes, grace, |_| {}).await;
        Scope::of_run(&self.scopes, run).remove();
    }
}

impl Eyes {
    /// Leaves out what this process has just started and we do not know yet, along
    /// with its process group.
    fn leave_out_new_children(&self, procs: &mut Vec<Proc>) {
        let me = std::process::id() as i32;
        let known = |p: &Proc| self.runs.values().any(|&main| main == (p.pid, p.start));
        let new: Vec<i32> = procs
            .iter()
            .filter(|p| p.ppid == me && !known(p))
            .map(|p| p.pid)
            .collect();
        procs.retain(|p| !new.contains(&p.pid) && !new.contains(&p.pgid));
    }

    fn save(&mut self) {
        let runs = self.saved();
        self.file.save(runs);
    }

    fn saved(&self) -> Vec<SavedRun> {
        let saved = |(run, &(pid, start)): (&RunId, &(i32, u64))| SavedRun {
            run: run.clone(),
            pid,
            start,
            owned: self.tracker.owned(run),
            shared: self.tracker.shared(run),
        };
        self.runs.iter().map(saved).collect()
    }
}

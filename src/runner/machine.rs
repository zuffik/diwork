//! What is seen on this machine: its processes and health, by run and outside of
//! runs. Everything goes through one lock, so that no look at the processes can
//! find a run that is not known yet.

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, watch};

use crate::config::RunnerConfig;
use crate::proto::{Pressure, RunId, RunnerReport, Submit};
use crate::runner::exec::{Owned, Running, spawn};
use crate::runner::external::Tracker;
use crate::runner::health::Health;
use crate::runner::leftovers::{RunsFile, SavedRun};
use crate::runner::procs::ProcSource;
use crate::runner::runlog::LogWriter;

/// Between two looks when nothing else asks for one.
const LOOK_EVERY: Duration = Duration::from_secs(2);

pub struct Machine {
    cfg: Arc<RunnerConfig>,
    /// Not the lock of the standard library: this one stays usable after a panic
    /// and may be held while a run is started.
    eyes: Mutex<Eyes>,
    report: watch::Sender<RunnerReport>,
}

struct Eyes {
    procs: Box<dyn ProcSource>,
    health: Box<dyn Health>,
    tracker: Tracker,
    /// Main process of every tracked run: pid and start time.
    runs: BTreeMap<RunId, (i32, u64)>,
    file: RunsFile,
    /// A load average above this is too high.
    max_load: f64,
}

impl Machine {
    pub fn new(
        cfg: Arc<RunnerConfig>,
        procs: Box<dyn ProcSource>,
        health: Box<dyn Health>,
        file: RunsFile,
    ) -> Machine {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        let eyes = Eyes {
            procs,
            health,
            tracker: Tracker::new(cfg.external.clone()),
            runs: BTreeMap::new(),
            file,
            max_load: cfg.max_load_per_core * cores as f64,
        };
        let nothing_seen = RunnerReport {
            external: Vec::new(),
            observed: BTreeMap::new(),
            pressure: Pressure::Normal,
            load_high: false,
        };
        Machine {
            cfg,
            eyes: Mutex::new(eyes),
            report: watch::Sender::new(nothing_seen),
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
        let observed = eyes.tracker.update(&eyes.procs.snapshot(), Instant::now());
        eyes.save();
        let (pressure, load) = eyes.health.read();
        let report = RunnerReport {
            external: observed.external,
            observed: observed.runs,
            pressure,
            load_high: load > eyes.max_load,
        };
        self.report.send_if_modified(|last| {
            let changed = *last != report;
            last.clone_from(&report);
            changed
        });
        report
    }

    /// Starts a run and tracks it from its first moment on. Returns None when it
    /// was cancelled before that.
    pub async fn start(
        self: &Arc<Machine>,
        run: &str,
        submit: &Submit,
        log: PathBuf,
        grace: Duration,
        cancelled: &AtomicBool,
    ) -> io::Result<Option<(Running, watch::Receiver<u64>)>> {
        // No look can happen until the run is known.
        let mut eyes = self.eyes.lock().await;
        if cancelled.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let log = LogWriter::create(&log).map_err(|e| {
            let message = format!("cannot create {}: {e}", log.display());
            io::Error::new(e.kind(), message)
        })?;
        let (grew, len) = watch::channel(0);
        let cfg = &self.cfg;
        let owned = self.owned(run.to_string());
        let running = spawn(
            submit,
            cfg.setup.as_deref(),
            &cfg.env,
            cfg.nice,
            log,
            grew,
            owned,
            grace,
        )
        .await?;
        let (pid, start) = (running.pid, running.start);
        eyes.tracker.add_run(run.to_string(), pid, start);
        eyes.runs.insert(run.to_string(), (pid, start));
        eyes.save();
        Ok(Some((running, len)))
    }

    /// Looks each time it is called, so that also what started a moment ago is
    /// found.
    fn owned(self: &Arc<Machine>, run: RunId) -> Owned {
        let machine = self.clone();
        Arc::new(move || {
            let mut eyes = machine.eyes.blocking_lock();
            machine.look_with(&mut eyes);
            eyes.tracker.owned(&run)
        })
    }
}

impl Eyes {
    fn save(&mut self) {
        let saved = |(run, &(pid, start)): (&RunId, &(i32, u64))| SavedRun {
            run: run.clone(),
            pid,
            start,
            owned: self.tracker.owned(run),
        };
        let runs = self.runs.iter().map(saved).collect();
        self.file.save(runs);
    }
}

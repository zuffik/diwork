//! One run from the message to start it to its end, next to the service, which
//! hears of it by `Event`s.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, SystemTime};

use tokio::sync::{mpsc, oneshot, watch};

use crate::config::RunnerConfig;
use crate::proto::{Cleaned, FinishedRun, RunId, RunnerReport, Submit};
use crate::runner::GRACE;
use crate::runner::exec::{Exit, Running};
use crate::runner::machine::Machine;
use crate::scheduler::{Active, Outcome, Queued, RunnerView, decide};

/// The growth of a log is announced at most this often.
const GREW_EVERY: Duration = Duration::from_millis(50);

pub struct Start {
    pub run: RunId,
    pub submit: Box<Submit>,
    pub weight: u32,
}

pub enum Event {
    /// `Service::starting` is started or not.
    Settled(Settled),
    Grew {
        run: RunId,
        len: u64,
    },
    /// The answer to a request to clean up.
    Cleaned {
        req: u64,
        cleaned: Cleaned,
    },
    /// None when it is not known how, because of a bug.
    Ended {
        run: RunId,
        exit: Option<Exit>,
    },
}

pub enum Settled {
    Started {
        at: SystemTime,
        running: Running,
        log_len: watch::Receiver<u64>,
    },
    /// It does not fit any more.
    Refused(RunnerReport),
    Cancelled,
    Failed(String),
}

/// Looks at the machine once more and starts the run if it still fits.
pub async fn settle(
    cfg: &RunnerConfig,
    machine: &Arc<Machine>,
    start: Start,
    active: Vec<Active>,
    log: io::Result<PathBuf>,
    cancelled: Arc<AtomicBool>,
) -> Settled {
    // With force only a lock can keep it from starting.
    if !start.submit.force || !start.submit.task.locks.is_empty() {
        let report = machine.look().await;
        if !fits(cfg, &report, &start, active) {
            return Settled::Refused(report);
        }
    }
    let started = async {
        let (run, submit) = (&start.run, start.submit);
        machine.start(run, submit, log?, GRACE, cancelled).await
    };
    match started.await {
        Ok(Some((running, log_len))) => Settled::Started {
            at: SystemTime::now(),
            running,
            log_len,
        },
        Ok(None) => Settled::Cancelled,
        Err(e) => Settled::Failed(format!("could not be started: {e}")),
    }
}

/// Asks the scheduler, as if this were the only runner and the only run waiting.
fn fits(cfg: &RunnerConfig, report: &RunnerReport, start: &Start, mut active: Vec<Active>) -> bool {
    for a in &mut active {
        let observed = report.observed.get(&a.run).copied().unwrap_or(0);
        a.weight = a.weight.max(observed);
        let locks = report.run_locks.get(&a.run).into_iter().flatten();
        a.locks.extend(locks.cloned());
    }
    let runner = RunnerView {
        name: cfg.name.clone(),
        online: true,
        // It has decided about that when it gave us the run.
        draining: false,
        held: false,
        slots: cfg.slots,
        priority: cfg.priority,
        capabilities: cfg.capabilities.clone(),
        external: report.external.clone(),
        pressure: report.pressure,
        load_high: report.load_high,
        start_on_memory_warning: cfg.start_on_memory_warning,
        remote: cfg.is_remote(),
        last_assigned: 0,
    };
    let run = Queued {
        run: start.run.clone(),
        origin: start.submit.origin.clone(),
        dir: start.submit.dir.clone(),
        task: start.submit.task.clone(),
        force: start.submit.force,
        waited: Duration::ZERO,
        can_move: start.submit.copy.is_some(),
    };
    let decision = decide(&[run], &[runner], &active).pop();
    matches!(decision, Some((_, Outcome::Assign { .. })))
}

/// Passes on what happens to a run, in order.
pub async fn follow(
    machine: Arc<Machine>,
    run: RunId,
    mut log_len: watch::Receiver<u64>,
    done: oneshot::Receiver<Exit>,
    events: mpsc::Sender<Event>,
) {
    // Closed right before the run is done, but the last length still comes.
    while log_len.changed().await.is_ok() {
        let len = *log_len.borrow_and_update();
        let run = run.clone();
        if events.send(Event::Grew { run, len }).await.is_err() {
            return;
        }
        tokio::time::sleep(GREW_EVERY).await;
    }
    let exit = done.await.ok();
    if exit.is_none() {
        // Whoever took care of the run is gone, so its processes are left.
        machine.end(&run, GRACE).await;
    }
    // Fails only when the service has ended.
    let _ = events.send(Event::Ended { run, exit }).await;
}

pub fn not_run(run: RunId, reason: String) -> FinishedRun {
    FinishedRun {
        run,
        exit_code: None,
        reason: Some(reason),
        duration_s: 0.0,
        incomplete: false,
    }
}

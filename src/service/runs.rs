//! What the coordinator says during an installation, and what runs meanwhile.

use std::io::ErrorKind;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use tokio::time::{sleep, timeout};

use super::log::{Tail, log_of};
use super::record::Record;
use super::{LOOK_AGAIN, Mac, Service};
use crate::client::Conn;
use crate::proto::{Request, Response, Snapshot};
use crate::runner;
use crate::version::version;

const ANSWER_WITHIN: Duration = Duration::from_secs(5);

/// The runs that would end with the runner.
pub(super) enum Runs {
    Nothing,
    /// These.
    Some(String),
    /// This process is a part of the run, so it would be ended half way.
    Around(String),
    Unknown(anyhow::Error),
}

impl Mac<'_> {
    pub(super) fn what_runs_around(&self) -> Option<String> {
        let (us, session) = unsafe { (libc::getpid(), libc::getsid(0)) };
        let mut runs = runner::living_runs(&self.state).into_iter();
        let around = runs.find(|run| {
            run.pid == session || run.pid == us || run.owned.iter().any(|(pid, _)| *pid == us)
        });
        Some(around?.run)
    }

    /// Force does not help: we would be ended half way.
    pub(super) fn not_inside_a_run(&self) -> anyhow::Result<()> {
        match self.what_runs_around() {
            Some(run) => {
                bail!(
                    "this is running inside {run}, which would be ended: start it outside of diwork"
                )
            }
            None => Ok(()),
        }
    }

    pub(super) async fn what_runs(&self) -> anyhow::Result<Runs> {
        if let Some(run) = self.what_runs_around() {
            return Ok(Runs::Around(run));
        }
        let snapshot = self.snapshot().await;
        // Whatever it says then.
        self.interrupt.check()?;
        let runs = match snapshot {
            Ok(Some(snapshot)) => active_runs(&snapshot),
            // The runner goes on without it.
            Ok(None) => {
                let runs = runner::living_runs(&self.state).into_iter();
                runs.map(|r| r.run).collect::<Vec<_>>().join(", ")
            }
            Err(e) => return Ok(Runs::Unknown(e)),
        };
        Ok(match runs.is_empty() {
            true => Runs::Nothing,
            false => Runs::Some(runs),
        })
    }

    /// The runs that end when the runner does. Refuses if that is not wanted.
    pub(super) async fn may_end_runs(&self, force: bool) -> anyhow::Result<Option<String>> {
        match self.what_runs().await? {
            Runs::Nothing => Ok(None),
            Runs::Some(runs) => {
                ensure!(
                    force,
                    "this would end what runs now: {runs}. Wait until it is done, or use --force"
                );
                Ok(Some(runs))
            }
            Runs::Around(_) => self.not_inside_a_run().map(|()| None),
            Runs::Unknown(e) if force => {
                let e = format!("it is not known what runs now: {e:#}");
                self.ui.tell(&e);
                Ok(Some("whatever runs".into()))
            }
            Runs::Unknown(e) => Err(e.context(
                "it is not known whether something runs now, --force goes on and ends it",
            )),
        }
    }

    /// None when there is no coordinator.
    pub(super) async fn snapshot(&self) -> anyhow::Result<Option<Snapshot>> {
        self.interrupt.or(self.ask_snapshot()).await?
    }

    async fn ask_snapshot(&self) -> anyhow::Result<Option<Snapshot>> {
        match self.ask(Request::Status).await? {
            Some(Response::Snapshot(snapshot)) => Ok(Some(snapshot)),
            Some(Response::Error { message, .. }) => bail!(message),
            Some(_) => bail!("the coordinator gave an unexpected answer"),
            None => Ok(None),
        }
    }

    async fn ask(&self, request: Request) -> anyhow::Result<Option<Response>> {
        let ask = async {
            let socket = self.state.join("diwork.sock");
            let absent = [ErrorKind::NotFound, ErrorKind::ConnectionRefused];
            let mut conn = match Conn::open(&socket).await {
                Ok(conn) => conn,
                Err(e) if absent.contains(&e.kind()) => return Ok(None),
                Err(e) => {
                    return Err(e).with_context(|| format!("cannot use {}", socket.display()));
                }
            };
            Ok(Some(conn.ask(request).await?))
        };
        let answer = timeout(ANSWER_WITHIN, ask).await;
        answer.context("the coordinator does not answer")?
    }

    /// Keeps runs that wait from starting, until `resume`. `name` is the runner in
    /// `runner.toml`; the one that is connected may still have another.
    pub(super) async fn drain(
        &self,
        name: Option<&str>,
        record: &mut Record,
        force: bool,
    ) -> anyhow::Result<()> {
        let snapshot = match self.snapshot().await {
            Ok(Some(snapshot)) => snapshot,
            // Without a coordinator nothing starts.
            Ok(None) => return Ok(()),
            Err(e) => {
                self.interrupt.check()?;
                // Whoever uses force hears of it when asked what runs.
                return if force { Ok(()) } else { Err(e) };
            }
        };
        // Only the runner of this machine can be connected yet.
        let ours = snapshot
            .runners
            .iter()
            .filter(|r| r.online || Some(r.name.as_str()) == name);
        // One that the user drains stays like that. If it was an installation that was
        // killed, it is noted already.
        let names: Vec<_> = ours
            .filter(|r| !r.draining)
            .map(|r| r.name.clone())
            .collect();
        for name in names {
            if !record.drained.contains(&name) {
                record.drained.push(name.clone());
            }
            // Before it is true, so that it can never be forgotten.
            record.save()?;
            let on = Request::Drain {
                runner: name,
                on: true,
            };
            match self.ask(on).await {
                Ok(Some(Response::Ok) | None) => {}
                Err(_) if force => {}
                Err(e) => return Err(e),
                Ok(Some(_)) => bail!("the coordinator did not stop starting runs"),
            }
        }
        Ok(())
    }

    /// Ends what `drain` has begun, now or in an installation before this one.
    pub(super) async fn resume(&self, record: &mut Record) {
        for name in std::mem::take(&mut record.drained) {
            let off = Request::Drain {
                runner: name.clone(),
                on: false,
            };
            let done = match self.ask(off).await {
                Ok(Some(Response::Ok)) => true,
                Ok(Some(Response::Error { code, .. })) => code == "unknown_runner",
                _ => false,
            };
            if !done {
                self.ui.tell(&format!(
                    "{name} starts nothing new yet, as the coordinator does not answer. The next \
                     installation solves that, or once it answers: diwork runner resume {name}"
                ));
                record.drained.push(name);
            }
        }
        if let Err(e) = record.save() {
            self.ui.tell(&format!("{e:#}"));
        }
    }

    /// Waits until the coordinator that was just started answers.
    pub(super) async fn answers(&self, log: &Tail) -> anyhow::Result<()> {
        let begin = Instant::now();
        loop {
            let why = match self.snapshot().await {
                Ok(Some(snapshot)) if snapshot.version.as_deref() == Some(version()) => {
                    return Ok(());
                }
                Ok(Some(_)) => "the coordinator is of another version than this program".into(),
                Ok(None) => "the coordinator is not running".into(),
                Err(e) => format!("{e:#}"),
            };
            self.not_too_long(begin, &why, log)?;
            sleep(LOOK_AGAIN).await;
        }
    }

    /// Waits until the runner is connected and returns its slots.
    pub(super) async fn online(&self, name: &str, logs: [&Tail; 2]) -> anyhow::Result<u32> {
        let [coordinator, runner] = logs;
        let begin = Instant::now();
        loop {
            let (why, log) = match self.snapshot().await {
                Ok(Some(snapshot)) => {
                    let ours = snapshot.runners.into_iter().find(|r| r.name == name);
                    match ours {
                        Some(r) if r.online => return Ok(r.slots),
                        // As when it speaks another version. That it drains is our doing.
                        Some(r) if r.blocked.as_ref().is_some_and(|b| b != "draining") => {
                            (format!("{name}: {}", r.blocked.unwrap_or_default()), runner)
                        }
                        _ => (format!("the runner {name} has not connected"), runner),
                    }
                }
                Ok(None) => ("the coordinator is not running".into(), coordinator),
                Err(e) => (format!("{e:#}"), coordinator),
            };
            self.not_too_long(begin, &why, log)?;
            sleep(LOOK_AGAIN).await;
        }
    }

    fn not_too_long(&self, begin: Instant, why: &str, log: &Tail) -> anyhow::Result<()> {
        if begin.elapsed() < self.online_within {
            return Ok(());
        }
        match log.last_line() {
            Some(line) => bail!("{why}. Its log says: {line}"),
            None => bail!("{why}"),
        }
    }

    pub(super) fn tail(&self, service: Service) -> Tail {
        Tail::new(log_of(service, &self.state))
    }
}

pub(super) fn active_runs(snapshot: &Snapshot) -> String {
    let active = snapshot.runs.iter().filter(|r| r.state.is_active());
    active
        .map(|r| format!("{} ({} {})", r.run, r.project, r.id))
        .collect::<Vec<_>>()
        .join(", ")
}

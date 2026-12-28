//! What the coordinator says during an installation, and what runs meanwhile.

use std::io::ErrorKind;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use tokio::time::{sleep, timeout};

use super::log::{Tail, log_of};
use super::network;
use super::settings::load;
use super::{LOOK_AGAIN, Machine, Service};
use crate::client::Conn;
use crate::config::load_runner;
use crate::proto::{LOCAL, Request, Response, RunnerInfo, Snapshot};
use crate::runner;
use crate::scheduler::HELD;
use crate::version::version;

/// A runner tries it every second.
const CONNECTS_WITHIN: Duration = Duration::from_secs(5);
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

/// Nothing new starts on the runner as long as this is there, if there is a coordinator.
pub(super) struct Hold(#[allow(dead_code)] Option<Conn>);

impl Machine<'_> {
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

    /// Whether there is a runner on this machine that a restart would end.
    pub(super) fn has_runner(&self) -> anyhow::Result<bool> {
        Ok(self.is_loaded(Service::Runner)? || self.is_running(Service::Runner)?)
    }

    /// Every active run, wherever it is.
    pub(super) async fn what_runs(&self) -> anyhow::Result<Runs> {
        self.what_runs_if(true, true).await
    }

    /// The runs that end with the runner. Without one, the coordinator may still wait to
    /// hear how some have ended, which needs a runner.
    async fn what_would_end(&self) -> anyhow::Result<Runs> {
        self.what_runs_if(self.has_runner()?, false).await
    }

    /// `far`: also on other machines.
    async fn what_runs_if(&self, ask: bool, far: bool) -> anyhow::Result<Runs> {
        if let Some(run) = self.what_runs_around() {
            return Ok(Runs::Around(run));
        }
        let snapshot = match ask {
            true => self.snapshot().await,
            false => Ok(None),
        };
        // Whatever it says then.
        self.interrupt.check()?;
        let runs = match snapshot {
            Ok(Some(mut snapshot)) => {
                let others = snapshot.runners.iter().filter(|r| r.remote);
                let others: Vec<_> = others.map(|r| Some(r.name.clone())).collect();
                // The coordinator of the runner may be on another machine.
                let theirs = runner::living_runs(&self.state).into_iter().map(|r| r.run);
                let theirs =
                    theirs.filter(|run| !far && snapshot.runs.iter().all(|r| r.run != *run));
                let theirs = theirs.collect::<Vec<_>>();
                snapshot.runs.retain(|r| far || !others.contains(&r.runner));
                let ours = Some(active_runs(&snapshot)).filter(|runs| !runs.is_empty());
                ours.into_iter()
                    .chain(theirs)
                    .collect::<Vec<_>>()
                    .join(", ")
            }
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
        match self.what_would_end().await? {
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
        Ok(self
            .connect_and_ask(request)
            .await?
            .map(|(_, answer)| answer))
    }

    /// Also the connection, which some answers belong to.
    async fn connect_and_ask(&self, request: Request) -> anyhow::Result<Option<(Conn, Response)>> {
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
            let answer = conn.ask(request).await?;
            Ok(Some((conn, answer)))
        };
        let answer = timeout(ANSWER_WITHIN, ask).await;
        answer.ok().context("the coordinator does not answer")?
    }

    /// Keeps runs that wait from starting on the runner of this machine, until the
    /// result is dropped or this process ends.
    pub(super) async fn hold(&self) -> anyhow::Result<Hold> {
        self.interrupt.or(self.ask_to_hold()).await?
    }

    async fn ask_to_hold(&self) -> anyhow::Result<Hold> {
        // Without a coordinator nothing starts.
        let Some(snapshot) = self.ask_snapshot().await? else {
            return Ok(Hold(None));
        };
        // The runner of this machine may still have another name than the settings.
        let ours = |r: &RunnerInfo| r.online && !r.remote;
        let online = snapshot.runners.into_iter().filter(ours);
        let named = load(&self.runner_toml()).ok();
        let runners = online.map(|r| r.name).chain(named).collect();
        match self.connect_and_ask(Request::Hold { runners }).await? {
            Some((conn, Response::Ok)) => Ok(Hold(Some(conn))),
            Some((_, Response::Error { message, .. })) => {
                bail!("the coordinator cannot keep runs from starting: {message}")
            }
            Some(_) => bail!("the coordinator gave an unexpected answer"),
            None => Ok(Hold(None)),
        }
    }

    /// Decides whether the runner may end now, and holds it. Refuses if not. After
    /// this, nothing can start there any more. The runs that end are named.
    pub(super) async fn hold_and_end_runs(&self, force: bool) -> anyhow::Result<Hold> {
        let hold = match self.hold().await {
            Ok(hold) => hold,
            Err(e) => {
                self.interrupt.check()?;
                ensure!(
                    force,
                    "it is not certain that nothing starts meanwhile, --force goes on and ends \
                     what runs then: {e:#}"
                );
                Hold(None)
            }
        };
        if let Some(runs) = self.may_end_runs(force).await? {
            self.ui.tell(&format!("ending {runs}"));
        }
        Ok(hold)
    }

    /// The same for the runner beside a new coordinator, which can do without it: says
    /// why the runner has to stay as it is for now.
    pub(super) async fn hold_or_leave(&self, force: bool) -> anyhow::Result<Result<Hold, String>> {
        if let Err(e) = load(&self.runner_toml()) {
            return Ok(Err(format!("as it could not start: {e:#}")));
        }
        if force {
            return Ok(Ok(self.hold_and_end_runs(true).await?));
        }
        if !self.has_runner()? {
            // Nothing can start there, so a coordinator that hangs does not matter.
            return Ok(Ok(Hold(None)));
        }
        let hold = self.hold().await;
        self.interrupt.check()?;
        let unknown = |e| Ok(Err(format!("as it is not known what runs: {e:#}")));
        let hold = match hold {
            Ok(hold) => hold,
            Err(e) => return unknown(e),
        };
        match self.what_would_end().await? {
            Runs::Nothing => Ok(Ok(hold)),
            Runs::Some(runs) | Runs::Around(runs) => Ok(Err(format!("because of {runs}"))),
            Runs::Unknown(e) => unknown(e),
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

    /// The version of the runner of this machine, once it has tried to connect to a
    /// coordinator that has just started.
    pub(super) async fn version_of_runner(&self) -> Option<String> {
        let begin = Instant::now();
        while begin.elapsed() < CONNECTS_WITHIN.min(self.online_within) {
            if let Ok(Some(snapshot)) = self.ask_snapshot().await
                && let Some(version) = snapshot
                    .runners
                    .into_iter()
                    .find_map(|r| r.version.filter(|_| !r.remote))
            {
                return Some(version);
            }
            sleep(LOOK_AGAIN).await;
        }
        None
    }

    /// Waits until the runner is connected and returns its slots.
    pub(super) async fn online(&self, name: &str, logs: [&Tail; 2]) -> anyhow::Result<u32> {
        let [coordinator, runner] = logs;
        let begin = Instant::now();
        let address = load_runner(&self.runner_toml())?.coordinator;
        loop {
            let snapshot = match address == LOCAL {
                true => self.snapshot().await,
                false => {
                    let asked = self.interrupt.or(network::ask(&address)).await?;
                    asked.map(|(snapshot, _)| Some(snapshot))
                }
            };
            let (why, log) = match snapshot {
                Ok(Some(snapshot)) => {
                    let ours = snapshot.runners.into_iter().find(|r| r.name == name);
                    match ours {
                        Some(r) if r.online => return Ok(r.slots),
                        // As when it speaks another version. The others go on.
                        Some(r)
                            if r.blocked
                                .as_ref()
                                .is_some_and(|b| b != "draining" && b != HELD) =>
                        {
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

//! Which coordinator a new runner belongs to.

use std::time::{Duration, Instant};

use anyhow::{bail, ensure};
use tokio::time::sleep;

use super::interrupt::Cancelled;
use super::log::log_of;
use super::{LOOK_AGAIN, Mac, Service};
use crate::version::version;

/// The address of the coordinator on this machine, as `runner.toml` has it.
const LOCAL: &str = "unix";
/// How long one that launchd has just started may take to listen.
const LISTENS_WITHIN: Duration = Duration::from_secs(5);

/// A coordinator that has answered and that this program can work with.
pub(super) struct Candidate {
    pub name: String,
    /// For `coordinator` in `runner.toml`.
    pub address: String,
    /// Where it is, for people.
    pub place: String,
    pub version: Option<String>,
}

impl Mac<'_> {
    /// `given` comes from `--coordinator`, and `stored` from `runner.toml`.
    pub(super) async fn choose(
        &self,
        given: Option<&str>,
        stored: Option<&str>,
    ) -> anyhow::Result<Candidate> {
        const OTHERS: &str = "other machines are not supported yet";
        let wanted = match given {
            Some("local" | LOCAL) => Some(LOCAL),
            Some(address) => bail!(
                "cannot use the coordinator at {address}: {OTHERS}. \
                 For the one on this machine: --coordinator local"
            ),
            None => stored,
        };
        if let Some(address) = wanted.filter(|address| *address != LOCAL) {
            bail!(
                "`coordinator` in runner.toml is {address}, but {OTHERS}. \
                 To use the one on this machine: diwork runner install --coordinator local"
            );
        }
        ensure!(
            wanted.is_some() || self.ui.can_ask(),
            "there is no terminal to ask which coordinator to use, name it with: \
             diwork runner install --coordinator local"
        );

        self.ui.step("looking for coordinators");
        let (mut found, troubles) = self.candidates().await?;
        if let Some(address) = wanted {
            found.retain(|c| c.address == address);
        }
        if found.is_empty() {
            let why: String = troubles.iter().map(|t| format!(" ({t})")).collect();
            bail!(
                "no coordinator was found on this machine{why}, so nothing was installed. \
                 To have one here: diwork coordinator install. After that, try again"
            );
        }
        if wanted.is_some() {
            let one = found.remove(0);
            self.ui
                .done(&format!("the coordinator on {} answers", one.place));
            return Ok(one);
        }
        self.ui.done(&match found.len() {
            1 => "found 1 coordinator".into(),
            n => format!("found {n} coordinators"),
        });
        let options: Vec<_> = found
            .iter()
            .map(|c| (format!("{}, {}", c.name, c.place), c.address.clone()))
            .collect();
        let question = "Which coordinator does this runner belong to?";
        match self.ui.choose(question, &options)? {
            Some(i) => Ok(found.remove(i)),
            None => {
                self.interrupt.check()?;
                Err(Cancelled(128 + libc::SIGINT).into())
            }
        }
    }

    /// All that can be found, and why others were left out. Finding some in the network
    /// belongs here.
    async fn candidates(&self) -> anyhow::Result<(Vec<Candidate>, Vec<String>)> {
        let local = self.local().await;
        // Whatever it says then.
        self.interrupt.check()?;
        Ok(match local {
            Ok(local) => (local.into_iter().collect(), Vec::new()),
            Err(e) => (Vec::new(), vec![format!("{e:#}")]),
        })
    }

    /// Starts a coordinator that is installed, but was stopped, perhaps by an
    /// installation that did not get to its end. Says whether there is one.
    async fn wake(&self) -> anyhow::Result<bool> {
        let service = Service::Coordinator;
        let program = self.program_of(service)?;
        if !self.list_of(service).exists() || !program.is_some_and(|p| p.exists()) {
            return Ok(false);
        }
        self.not_by_hand(service)?;
        self.not_disabled(service)?;
        self.ui
            .step("starting the coordinator, which is installed but was stopped");
        self.start(service).await?;
        Ok(true)
    }

    async fn local(&self) -> anyhow::Result<Option<Candidate>> {
        let begin = Instant::now();
        let snapshot = loop {
            if let Some(snapshot) = self.snapshot().await? {
                break snapshot;
            }
            // Otherwise launchd is about to start it, or cannot.
            if !self.is_loaded(Service::Coordinator)? && !self.wake().await? {
                return Ok(None);
            }
            ensure!(
                begin.elapsed() < LISTENS_WITHIN.min(self.online_within),
                "it is installed, but does not answer, see {}",
                log_of(Service::Coordinator, &self.state).display()
            );
            sleep(LOOK_AGAIN).await;
        };
        // An installed one is restarted with this version.
        ensure!(
            snapshot.version.as_deref() == Some(version())
                || self.is_installed(Service::Coordinator)?,
            "the one that runs was started by hand and is {}, but this is diwork {}",
            snapshot.version.as_deref().unwrap_or("an older version"),
            version()
        );
        Ok(Some(Candidate {
            name: self.host.clone(),
            address: LOCAL.into(),
            place: "this machine".into(),
            version: snapshot.version,
        }))
    }
}

//! Which coordinator a new runner belongs to.

use std::net::IpAddr;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure};
use tokio::time::sleep;

use super::interrupt::Cancelled;
use super::log::log_of;
use super::network::{self, Peer};
use super::{LOOK_AGAIN, Machine, Service};
use crate::proto::{LOCAL, Snapshot};
use crate::version::version;
use crate::workdir::is_host;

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
    /// How it reaches this machine with ssh, if it is on another one.
    pub ssh: Option<String>,
    /// The runners of other machines that are connected to it.
    pub runners: Vec<String>,
}

impl Machine<'_> {
    /// `given` comes from `--coordinator`, and `stored` from `runner.toml`.
    pub(super) async fn choose(
        &self,
        given: Option<&str>,
        stored: Option<&str>,
    ) -> anyhow::Result<Candidate> {
        let wanted = match given.or(stored) {
            Some("local" | LOCAL) => Some(LOCAL.to_string()),
            Some(address) => Some(network::with_port(address)?),
            None => None,
        };
        if let Some(address) = wanted.as_ref().filter(|address| *address != LOCAL) {
            self.ui
                .step(&format!("looking for the coordinator at {address}"));
            let asked = self.interrupt.or(network::ask(address)).await?;
            let (snapshot, ours) = asked.map_err(|e| {
                e.context(format!(
                    "the coordinator at {address} cannot be used, so nothing was installed. It \
                     has to listen there: diwork coordinator install --listen <address>, on \
                     its own machine. To use the one on this machine: diwork runner install \
                     --coordinator local"
                ))
            })?;
            let peer = Peer {
                name: address.clone(),
                address: address.clone(),
            };
            let one = self.remote(peer, snapshot, ours.ip());
            self.ui
                .done(&format!("the coordinator at {address} answers"));
            return Ok(one);
        }
        ensure!(
            wanted.is_some() || self.ui.can_ask(),
            "there is no terminal to ask which coordinator to use, name it with: \
             diwork runner install --coordinator local, or with the address of another machine"
        );

        self.ui.step("looking for coordinators");
        let (mut found, troubles) = self.candidates(wanted.is_none()).await?;
        if let Some(address) = &wanted {
            found.retain(|c| c.address == *address);
        }
        if found.is_empty() {
            let why: String = troubles.iter().map(|t| format!(" ({t})")).collect();
            let places = match wanted {
                Some(_) => "on this machine",
                None => "on this machine or in its Tailscale network",
            };
            bail!(
                "no coordinator was found {places}{why}, so nothing was installed. \
                 To have one here: diwork coordinator install. For one on another machine: \
                 --coordinator <address>. After that, try again"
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

    fn remote(&self, peer: Peer, snapshot: Snapshot, ours: IpAddr) -> Candidate {
        let address = Some(ours.to_string()).filter(|a| is_host(a));
        // An IPv6 address is none that rsync takes as it is.
        let address = address.unwrap_or_else(|| self.host.clone());
        let online = snapshot.runners.into_iter().filter(|r| r.online);
        Candidate {
            name: peer.name,
            place: format!("at {}", peer.address),
            address: peer.address,
            version: snapshot.version,
            ssh: Some(format!("{}@{address}", self.user)),
            runners: online.map(|r| r.name).collect(),
        }
    }

    /// All that can be found, and why others were left out. `far`: also on others.
    async fn candidates(&self, far: bool) -> anyhow::Result<(Vec<Candidate>, Vec<String>)> {
        let local = self.local().await;
        // Whatever it says then.
        self.interrupt.check()?;
        let (mut found, troubles) = match local {
            Ok(local) => (local.into_iter().collect(), Vec::new()),
            Err(e) => (Vec::new(), vec![format!("{e:#}")]),
        };
        if far {
            let peers = (self.peers)();
            self.interrupt.check()?;
            let others = self.interrupt.or(network::find(peers)).await?;
            found.extend(
                others
                    .into_iter()
                    .map(|(peer, snapshot, ours)| self.remote(peer, snapshot, ours.ip())),
            );
        }
        Ok((found, troubles))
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
            ssh: None,
            runners: Vec::new(),
        }))
    }
}

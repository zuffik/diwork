//! Installing and updating one of the two services.
//!
//! Everything that can be found out is checked before anything is changed. New files
//! are written beside the old ones, so that only renaming is left to do.

use std::fs::File;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};

use super::log::{log_of, private_file};
use super::network;
use super::program::{Program, content, copied};
use super::record::Record;
use super::runs::{Hold, active_runs};
use super::settings::{Settings, load, name_in};
use super::staged::{Made, Staged, sweep, sweep_behind};
use super::{BINARY, LOOK_AGAIN, Machine, Service, path_hint};
use crate::config::coordinator::check_listen;
use crate::config::{load_coordinator, load_runner};
use crate::paths;
use crate::version::{is_older, version};
use crate::workdir::{is_host, is_plain};

const UNLOCKED_WITHIN: Duration = Duration::from_secs(1);
const LISTENS_WITHIN: Duration = Duration::from_secs(3);

fn coordinator_toml(address: SocketAddr) -> String {
    format!(
        "# The addresses of this machine where runners of other machines can connect. Nobody\n\
         # has to prove who they are there, so only trusted machines may reach them.\n\
         # After a change run: diwork coordinator install\n\
         listen = [\"{address}\"]\n"
    )
}

/// What an installation will do, as far as that is known from the checks.
struct Plan {
    service: Service,
    program: Program,
    /// Whether the copy is to be replaced or put there.
    copies: bool,
    /// Why the other service has to restart as well.
    other: Option<String>,
    settings: Option<NewSettings>,
    /// The `coordinator.toml` to write, if any.
    listen: Option<(SocketAddr, String)>,
    /// The version of the runner beside a new coordinator could not be found out.
    is_unknown: bool,
    /// Why that runner must not be restarted, if it turns out to be old.
    has_to_stay: Option<String>,
    force: bool,
}

impl Plan {
    /// Those that restart, in the order in which they start.
    fn services(&self) -> Vec<Service> {
        let mut services = vec![Service::Coordinator, Service::Runner];
        services.retain(|s| *s == self.service || self.other.is_some());
        services
    }
}

struct NewSettings {
    old: Settings,
    /// What to write, if anything.
    text: Option<String>,
}

impl Machine<'_> {
    /// `listen` is the address for other machines, if one is to be set.
    pub async fn install_coordinator(
        &self,
        listen: Option<SocketAddr>,
        force: bool,
    ) -> anyhow::Result<()> {
        let service = Service::Coordinator;
        self.ui.begin("diwork coordinator install");
        self.ui.step("checking this machine");
        self.has_session()?;
        self.not_disabled(service)?;
        let lock = self.lock()?;
        let record = Record::load(&self.state);
        self.not_by_hand(service)?;
        let (program, copies) = self.program(&record)?;
        // It must be valid, or the new one could not start.
        let known = load_coordinator(&self.coordinator_toml());
        let listen = match listen {
            Some(address) => {
                check_listen(&address)?;
                let known = known.map(|known| known.listen).unwrap_or_default();
                let gone = known.iter().filter(|a| **a != address);
                let gone: Vec<_> = gone.map(|a| a.to_string()).collect();
                if !gone.is_empty() {
                    self.ui.tell(&format!(
                        "it will no longer listen on {}. For several addresses, edit {}",
                        gone.join(", "),
                        self.coordinator_toml().display()
                    ));
                }
                (known != [address]).then(|| (address, coordinator_toml(address)))
            }
            None => known.map(|_| None)?,
        };
        // One that hangs is repaired by this.
        let snapshot = self.snapshot().await.ok().flatten();
        self.interrupt.check()?;
        let mut runner = None;
        if let Some(snapshot) = &snapshot {
            let ours = snapshot.runners.iter().filter(|r| !r.remote);
            let versions = ours.filter_map(|r| r.version.as_deref());
            runner = versions.max_by_key(|v| *v != version());
            let runs = active_runs(snapshot);
            if !runs.is_empty() {
                self.ui.tell(&format!(
                    "what runs now goes on, and each diwork that waits for it connects again: {runs}"
                ));
            }
        }
        let other = self.other(service, &program, copies, &record, runner)?;
        if other.is_some() && force {
            self.not_inside_a_run()?;
        }
        let is_unknown = runner.is_none() && other.is_none();
        let mut has_to_stay = None;
        if is_unknown && self.is_installed(Service::Runner)? {
            // Checked now, as it is too late once something is changed.
            let mut may_restart = self.not_disabled(Service::Runner);
            if force {
                may_restart = may_restart.and_then(|()| self.not_inside_a_run());
            }
            has_to_stay = may_restart.err().map(|e| format!("{e:#}"));
        }
        let plan = Plan {
            service,
            program,
            copies,
            other,
            settings: None,
            listen,
            is_unknown,
            has_to_stay,
            force,
        };
        self.carry_out(plan, record, lock).await
    }

    /// `coordinator` is what `--coordinator` says.
    pub async fn install_runner(
        &self,
        coordinator: Option<&str>,
        force: bool,
    ) -> anyhow::Result<()> {
        let service = Service::Runner;
        self.ui.begin("diwork runner install");
        self.ui.step("checking this machine");
        self.has_session()?;
        self.not_disabled(service)?;
        let old = Settings::load(self.runner_toml())?;
        let lock = self.lock()?;
        let record = Record::load(&self.state);
        self.not_by_hand(service)?;
        self.not_inside_a_run()?;
        let (program, copies) = self.program(&record)?;
        let chosen = self.choose(coordinator, old.chosen.as_deref()).await?;
        // Only an old one does not say which it is. One on another machine is not ours to
        // restart.
        let theirs = chosen.version.as_deref().unwrap_or("older");
        let theirs = chosen.ssh.is_none().then_some(theirs);
        let other = self.other(service, &program, copies, &record, theirs)?;
        if let Some(ssh) = &chosen.ssh {
            let work = self.state.join("work");
            ensure!(
                is_plain(&work.to_string_lossy()) && (!old.is_new() || is_host(ssh)),
                "neither the name of the user nor the path {} may have characters that a shell \
                 needs quotes for, as commands of another machine run there",
                work.display()
            );
        }
        // Before the question about Xcode, which takes a while.
        if self.is_installed(service)? {
            self.may_end_runs(force).await?;
        }
        let text = match old.is_new() {
            true => Some((self.default_config)(
                &chosen.address,
                chosen.ssh.as_deref(),
            )),
            false => old.with(&chosen.address)?,
        };
        let name = match &text {
            Some(text) => name_in(text)?,
            None => load(&self.runner_toml())?,
        };
        ensure!(
            !chosen.runners.contains(&name) || self.has_runner()?,
            "another machine with the name {name} is connected to that coordinator. Give this one \
             another `name` in {}, a new file needs `slots` as well",
            self.runner_toml().display()
        );
        let plan = Plan {
            service,
            program,
            copies,
            other,
            settings: Some(NewSettings { old, text }),
            listen: None,
            is_unknown: false,
            has_to_stay: None,
            force,
        };
        self.carry_out(plan, record, lock).await
    }

    pub(super) fn runner_toml(&self) -> PathBuf {
        self.config.join("runner.toml")
    }

    fn coordinator_toml(&self) -> PathBuf {
        self.config.join("coordinator.toml")
    }

    /// Where a copy of the program goes.
    pub(super) fn copy(&self) -> PathBuf {
        self.bin.join(BINARY)
    }

    /// None as long as there is no state directory, as nothing may be created yet.
    pub(super) fn lock(&self) -> anyhow::Result<Option<File>> {
        if !self.state.is_dir() {
            return Ok(None);
        }
        let begin = Instant::now();
        loop {
            if let Some(lock) = paths::lock(&self.install_lock())? {
                return Ok(Some(lock));
            }
            self.interrupt.check()?;
            // One that has just ended may still hold it for a moment.
            ensure!(
                begin.elapsed() < UNLOCKED_WITHIN,
                "another installation is going on"
            );
            std::thread::sleep(LOOK_AGAIN);
        }
    }

    fn install_lock(&self) -> PathBuf {
        self.state.join("install.lock")
    }

    /// The program for the services, and whether the copy has to be made or replaced.
    fn program(&self, record: &Record) -> anyhow::Result<(Program, bool)> {
        let copy = self.copy();
        let program = Program::find(&self.exe, &copy)?;
        if !program.is_copy {
            return Ok((program, false));
        }
        let there = copied(&copy);
        let is_ours = |it: &String| record.copies.contains(it);
        ensure!(
            copy.symlink_metadata().is_err() || there.as_ref().is_some_and(is_ours),
            "{} is there already and was not installed by diwork, or was changed since: move \
             it away first",
            copy.display()
        );
        let exe = self.exe.display();
        let wanted = content(&self.exe).with_context(|| format!("cannot read {exe}"))?;
        let same = there == Some(wanted);
        Ok((program, !same))
    }

    /// Why the other service has to restart as well, if so. `runs` is its version.
    fn other(
        &self,
        service: Service,
        program: &Program,
        copies: bool,
        record: &Record,
        runs: Option<&str>,
    ) -> anyhow::Result<Option<String>> {
        let other = service.other();
        if !self.is_installed(other)? {
            return Ok(None);
        }
        let name = other.name();
        let is_older_there = match runs.filter(|theirs| *theirs != version()) {
            Some(theirs) => {
                // It may have stored what this one cannot read.
                ensure!(
                    !is_older(version(), theirs),
                    "the {name} is diwork {theirs}, which is newer than this {}: use the newer \
                     program. To go back to this one, remove the {name} first: \
                     diwork {name} uninstall",
                    version()
                );
                Some(format!("it was diwork {theirs}"))
            }
            None => None,
        };
        let is_stopped = !self.is_loaded(other)? && !self.is_running(other)?;
        let shares = copies && self.program_of(other)?.as_ref() == Some(&program.path);
        let why = match is_older_there {
            Some(why) => why,
            None if shares => "its program was replaced".into(),
            None if record.is_behind(other) => "an installation before this one had to".into(),
            None if is_stopped => "it did not run".into(),
            None => return Ok(None),
        };
        self.not_disabled(other)?;
        self.not_by_hand(other)?;
        Ok(Some(why))
    }

    async fn carry_out(
        &self,
        plan: Plan,
        mut record: Record,
        lock: Option<File>,
    ) -> anyhow::Result<()> {
        self.interrupt.check()?;
        // Dropped last, when nothing is left in the directories.
        let mut made = Made::default();
        if !self.state.exists() {
            made.dir(&self.state)?;
        }
        paths::private_dir(&self.state)
            .with_context(|| format!("cannot use {}", self.state.display()))?;
        made.file(&self.install_lock());
        let _lock = match lock {
            Some(lock) => lock,
            None => self.lock()?.context("the state directory is gone")?,
        };
        let done = self.change(plan, &mut record, &mut made).await;
        self.ui.finish(&done?);
        Ok(())
    }

    /// Returns the last word.
    async fn change(
        &self,
        mut plan: Plan,
        record: &mut Record,
        made: &mut Made,
    ) -> anyhow::Result<String> {
        let service = plan.service;
        for dir in [&self.agents, &self.config, &self.bin] {
            let is_needed = match dir {
                _ if dir == &self.agents => true,
                _ if dir == &self.config => plan.settings.is_some() || plan.listen.is_some(),
                _ => plan.copies,
            };
            if is_needed {
                made.dir(dir)?;
            }
        }
        // launchd writes into them from the start of a service.
        for service in plan.services() {
            let log = log_of(service, &self.state);
            made.file(&log);
            private_file(&log).with_context(|| format!("cannot write {}", log.display()))?;
            sweep(&self.list_of(service));
        }
        let settings = self.stage_settings(plan.settings.as_ref())?;
        let program = &plan.program.path;
        let staged_list = |service: Service| {
            let text = self.manager.file(service, program, &self.state)?;
            Staged::new(self.list_of(service), 0o644, |file| {
                file.write_all(text.as_bytes())
            })
        };
        let list = staged_list(service)?;
        let mut other_list = None;
        if plan.other.is_some() && self.program_of(service.other())?.as_ref() != Some(program) {
            other_list = Some(staged_list(service.other())?);
        }
        let mut listen = None;
        if let Some((_, text)) = &plan.listen {
            // The file itself, if this is a link.
            let file = self.coordinator_toml();
            let file = file.canonicalize().unwrap_or(file);
            listen = Some(Staged::new(file, 0o600, |file| {
                file.write_all(text.as_bytes())
            })?);
        }
        let mut copy = None;
        if plan.copies {
            sweep(&self.copy());
            let exe = self.exe.display();
            let mut from = File::open(&self.exe).with_context(|| format!("cannot read {exe}"))?;
            copy = Some(Staged::new(self.copy(), 0o755, |file| {
                io::copy(&mut from, file).map(|_| ())
            })?);
        }

        // Something may have started meanwhile, and nothing may start from here on.
        let mut hold = None;
        let mut left = None;
        if service == Service::Runner {
            hold = Some(self.hold_and_end_runs(plan.force).await?);
        } else if plan.other.is_some() {
            match self.hold_or_leave(plan.force).await? {
                Ok(held) => hold = Some(held),
                Err(why) => {
                    left = Some(why);
                    plan.other = None;
                    other_list = None;
                }
            }
        }
        self.interrupt.close()?;

        // --- from here on something is changed ---
        made.keep();
        let mut services = plan.services();
        // Each one is taken off the list only when it runs, so that any installation
        // after this one can complete it.
        let behind = services.iter().copied();
        let behind = behind.chain(left.as_ref().map(|_| service.other()));
        record.behind = behind.map(|s| s.label().into()).collect();
        let new_copy = match &copy {
            Some(copy) => Some(content(&copy.temporary)?),
            None => None,
        };
        record.copies.extend(new_copy.clone());
        let replace = || {
            // Before the copy, or it would not count as ours if this ends half way.
            record.save()?;
            if let (Some((new, is_new)), Some(settings)) = (settings, &plan.settings) {
                match is_new {
                    true => new.add()?,
                    false => {
                        settings.old.is_as_before()?;
                        new.replace()?;
                    }
                }
            }
            let lists = [listen, Some(list), other_list, copy];
            lists.into_iter().flatten().try_for_each(Staged::replace)?;
            if let Some(new) = new_copy {
                record.copies = vec![new];
                record.save()?;
            }
            anyhow::Ok(())
        };
        let command = format!("diwork {}", service.name());
        replace().with_context(|| {
            format!(
                "some files may already be replaced, solve this and run {command} install again"
            )
        })?;
        self.ui.done("the files are in place");

        let started = async {
            let (coordinator, runner) = (Service::Coordinator, Service::Runner);
            for service in [runner, coordinator]
                .into_iter()
                .filter(|s| services.contains(s))
            {
                self.ui.step(&format!("stopping the {}", service.name()));
                self.stop(service).await?;
            }
            // Nothing is there that could start anything.
            drop(hold);
            let logs = [coordinator, runner].map(|service| self.tail(service));
            if services.contains(&coordinator) {
                self.ui.step("starting the coordinator");
                self.start(coordinator).await?;
                self.answers(&logs[0]).await?;
                record.runs(coordinator)?;
                self.ui.done("the coordinator is running");
                if let Some((address, _)) = &plan.listen {
                    self.listens(*address).await?;
                }
            }
            if services == [coordinator] && left.is_none() && plan.is_unknown {
                // It has been out of reach until now.
                match self.catch_up(plan.has_to_stay.take(), plan.force).await {
                    Some(Ok((hold, why))) => {
                        services.push(runner);
                        record.behind.push(runner.label().into());
                        record.save()?;
                        staged_list(runner)?.replace()?;
                        self.ui.step("stopping the runner");
                        self.stop(runner).await?;
                        drop(hold);
                        plan.other = Some(why);
                    }
                    Some(Err(why)) => {
                        record.behind.push(runner.label().into());
                        record.save()?;
                        left = Some(why);
                    }
                    None => {}
                }
            }
            if services.contains(&runner) {
                self.ui.step("starting the runner");
                self.start(runner).await?;
                let name = load(&self.runner_toml())?;
                let slots = self.online(&name, [&logs[0], &logs[1]]).await?;
                record.runs(runner)?;
                self.ui
                    .done(&format!("the runner {name} is online with {slots} slots"));
            }
            anyhow::Ok(())
        };
        started.await.with_context(|| {
            let logs = services.iter().map(|s| log_of(*s, &self.state));
            let logs: Vec<_> = logs.map(|log| log.display().to_string()).collect();
            format!(
                "the files are installed, but the {} does not run as it should, see {}. \
                 Try again, or undo it with: {command} uninstall",
                service.name(),
                logs.join(" and ")
            )
        })?;
        self.linger();
        let other = service.other().name();
        if let Some(why) = &plan.other {
            self.ui
                .tell(&format!("the {other} was restarted too, because {why}"));
        }
        if let Some(why) = left {
            self.ui.tell(&format!(
                "the {other} was not updated yet, {why}. When that is done: diwork {other} install"
            ));
        }
        if let Some(settings) = &plan.settings {
            let config = settings.old.path.display();
            self.ui
                .tell(&match (settings.old.is_new(), &settings.text) {
                    (true, _) => {
                        format!("the settings of this machine are new, have a look at {config}")
                    }
                    (_, Some(_)) => {
                        format!("the coordinator was set in {config}, the rest is as it was")
                    }
                    _ => format!("the settings of this machine are as they were in {config}"),
                });
        }
        self.ui
            .tell(&format!("the logs are in {}", self.state.display()));
        if let Some(hint) = plan
            .program
            .is_copy
            .then(|| path_hint(&self.bin, &self.path))
        {
            hint.iter().for_each(|hint| self.ui.tell(hint));
        }
        let no_runner = || self.is_installed(Service::Runner).is_ok_and(|is| !is);
        if service == Service::Coordinator && no_runner() {
            self.ui
                .tell("to run commands on this machine as well: diwork runner install");
        }
        Ok(format!(
            "the {} of diwork {} is installed",
            service.name(),
            version()
        ))
    }

    /// Says whether others can connect. The address may come later, with its network.
    async fn listens(&self, address: SocketAddr) -> anyhow::Result<()> {
        let begin = Instant::now();
        loop {
            let error = match self
                .interrupt
                .or(network::ask(&address.to_string()))
                .await?
            {
                Ok(_) => {
                    self.ui.done(&format!(
                        "runners of other machines can connect to {address}"
                    ));
                    return Ok(());
                }
                Err(e) => e,
            };
            if begin.elapsed() > LISTENS_WITHIN {
                let log = log_of(Service::Coordinator, &self.state);
                self.ui.tell(&format!(
                    "nobody can connect to {address} yet, it goes on trying: {error:#}. See {}",
                    log.display()
                ));
                return Ok(());
            }
            tokio::time::sleep(LOOK_AGAIN).await;
        }
    }

    /// For a runner that has just found the new coordinator: why it has to restart, or
    /// why it cannot. None if it can stay as it is. The coordinator is installed by now,
    /// so whatever is wrong here is about the runner and must not fail that.
    async fn catch_up(
        &self,
        has_to_stay: Option<String>,
        force: bool,
    ) -> Option<Result<(Hold, String), String>> {
        let runner = Service::Runner;
        if load_runner(&self.runner_toml()).is_ok_and(|config| config.is_remote()) {
            // It never connects to this one.
            return None;
        }
        let is_there = self.is_installed(runner);
        match is_there.and_then(|is_there| Ok(is_there && self.is_loaded(runner)?)) {
            Ok(true) => {}
            Ok(false) => return None,
            Err(e) => return Some(Err(format!("as it is not known whether it runs: {e:#}"))),
        }
        let Some(theirs) = self.version_of_runner().await else {
            self.ui.tell(
                "the runner has not connected yet. If diwork status does not show it soon: \
                 diwork runner install",
            );
            return None;
        };
        if theirs == version() {
            return None;
        }
        if is_older(version(), &theirs) {
            self.ui.tell(&format!(
                "the runner is diwork {theirs}, which is newer than this {}: use the newer \
                 program for both",
                version()
            ));
            return None;
        }
        if let Some(why) = has_to_stay {
            return Some(Err(why));
        }
        let held = self.hold_or_leave(force).await;
        let held = held.unwrap_or_else(|e| Err(format!("as it cannot be restarted: {e:#}")));
        Some(held.map(|hold| (hold, format!("it was diwork {theirs}"))))
    }

    /// The new `runner.toml`, if there has to be one, and whether there was none.
    fn stage_settings(
        &self,
        settings: Option<&NewSettings>,
    ) -> anyhow::Result<Option<(Staged, bool)>> {
        let Some(settings) = settings else {
            return Ok(None);
        };
        sweep_behind(&settings.old.path);
        let Some(text) = &settings.text else {
            return Ok(None);
        };
        let is_new = settings.old.is_new();
        // Its variables may be secret.
        let (file, mode) = match is_new {
            true => (settings.old.path.clone(), 0o600),
            false => settings.old.file()?,
        };
        let new = Staged::new(file, mode, |file| file.write_all(text.as_bytes()))?;
        load(&new.temporary)?;
        Ok(Some((new, is_new)))
    }
}

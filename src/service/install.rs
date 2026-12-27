//! Installing and updating one of the two services.
//!
//! Everything that can be found out is checked before anything is changed. New files
//! are written beside the old ones, so that only renaming is left to do.

use std::fs::File;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};

use super::launchd::plist;
use super::log::{log_of, private_file};
use super::program::{FileId, Program, same_content};
use super::record::Record;
use super::runs::{Runs, active_runs};
use super::settings::{Settings, load};
use super::staged::{Made, Staged, sweep};
use super::{BINARY, LOOK_AGAIN, Mac, Service, path_hint};
use crate::paths;
use crate::version::{is_older, version};

const UNLOCKED_WITHIN: Duration = Duration::from_secs(1);

/// What an installation will do, as far as that is known from the checks.
struct Plan {
    service: Service,
    program: Program,
    /// Whether the copy is to be replaced or put there.
    copies: bool,
    /// Why the other service has to restart as well.
    other: Option<String>,
    settings: Option<NewSettings>,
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

impl Mac<'_> {
    pub async fn install_coordinator(&self, force: bool) -> anyhow::Result<()> {
        let service = Service::Coordinator;
        self.ui.begin("diwork coordinator install");
        self.ui.step("checking this machine");
        self.has_session()?;
        self.not_disabled(service)?;
        let lock = self.lock()?;
        let record = Record::load(&self.state);
        self.not_by_hand(service)?;
        let (program, copies) = self.program(&record)?;
        // One that hangs is repaired by this.
        let snapshot = self.snapshot().await.ok().flatten();
        self.interrupt.check()?;
        let mut runner = None;
        if let Some(snapshot) = &snapshot {
            // Only the runner of this machine can be connected yet.
            let versions = snapshot.runners.iter().filter_map(|r| r.version.as_deref());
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
        let plan = Plan {
            service,
            program,
            copies,
            other,
            settings: None,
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
        // Only an old one does not say which it is.
        let theirs = chosen.version.as_deref().unwrap_or("older");
        let other = self.other(service, &program, copies, &record, Some(theirs))?;
        // Before the question about Xcode, which takes a while.
        if self.is_installed(service)? {
            self.may_end_runs(force).await?;
        }
        let text = match old.is_new() {
            true => Some((self.default_config)(&chosen.address)),
            false => old.with(&chosen.address)?,
        };
        let plan = Plan {
            service,
            program,
            copies,
            other,
            settings: Some(NewSettings { old, text }),
            force,
        };
        self.carry_out(plan, record, lock).await
    }

    pub(super) fn runner_toml(&self) -> PathBuf {
        self.config.join("runner.toml")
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
        let there = FileId::of(&copy)?;
        let is_ours = |id: &FileId| copy.is_file() && record.copies.contains(id);
        ensure!(
            there.as_ref().is_none_or(is_ours),
            "{} is there already and was not installed by diwork: move it away first",
            copy.display()
        );
        let same = there.is_some() && same_content(&self.exe, &copy).unwrap_or(false);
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
        if let Some(theirs) = runs.filter(|theirs| *theirs != version()) {
            // It may have stored what this one cannot read.
            ensure!(
                !is_older(version(), theirs),
                "the {name} is diwork {theirs}, which is newer than this {}: use the newer \
                 program. To go back to this one, remove the {name} first: diwork {name} uninstall",
                version()
            );
            self.not_disabled(other)?;
            return Ok(Some(format!("it was diwork {theirs}")));
        }
        let shares = copies && self.program_of(other)?.as_ref() == Some(&program.path);
        if shares || record.behind.iter().any(|label| label == other.label()) {
            self.not_disabled(other)?;
            return Ok(Some("its program was replaced".into()));
        }
        Ok(None)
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
        self.resume(&mut record).await;
        let closing = done?;
        self.ui.finish(&closing);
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
                _ if dir == &self.config => plan.settings.is_some(),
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
            let args = ["daemon", service.name()];
            let text = plist(service, program, &args, &self.state);
            Staged::new(self.list_of(service), 0o644, |file| {
                file.write_all(text.as_bytes())
            })
        };
        let list = staged_list(service)?;
        let mut other_list = None;
        if plan.other.is_some() && self.program_of(service.other())?.as_ref() != Some(program) {
            other_list = Some(staged_list(service.other())?);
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
        let mut left = None;
        if service == Service::Runner || plan.other.is_some() {
            let name = load(&self.runner_toml()).ok();
            self.drain(name.as_deref(), record, plan.force).await?;
            if service == Service::Runner || plan.force {
                if let Some(runs) = self.may_end_runs(plan.force).await? {
                    self.ui.tell(&format!("ending {runs}"));
                }
            } else {
                left = match self.what_runs().await? {
                    Runs::Nothing => None,
                    Runs::Some(runs) => Some(format!("because of {runs}")),
                    Runs::Around(run) => Some(format!("because of {run}")),
                    Runs::Unknown(e) => Some(format!("as it is not known what runs: {e:#}")),
                };
            }
        }
        if left.is_some() {
            plan.other = None;
            other_list = None;
            self.resume(record).await;
        }
        self.interrupt.close()?;

        // --- from here on something is changed ---
        made.keep();
        let services = plan.services();
        let restarts = |service: Service| services.contains(&service);
        record.behind = match plan.other.is_some() || left.is_some() {
            true => vec![service.other().label().into()],
            false => Vec::new(),
        };
        if let Some(copy) = &copy {
            record.copies.extend(FileId::of(&copy.temporary)?);
        }
        let replace = || {
            // Before the copy, or it would not count as ours if this ends half way.
            record.save()?;
            if let Some((settings, is_new)) = settings {
                match is_new {
                    true => settings.add()?,
                    false => settings.replace()?,
                }
            }
            let copied = copy.is_some();
            let lists = [Some(list), other_list, copy];
            lists.into_iter().flatten().try_for_each(Staged::replace)?;
            if copied {
                let now = FileId::of(&self.copy())?;
                record.copies.retain(|id| Some(id) == now.as_ref());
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
            for service in [runner, coordinator].into_iter().filter(|s| restarts(*s)) {
                self.ui.step(&format!("stopping the {}", service.name()));
                self.stop(service).await?;
            }
            let logs = [coordinator, runner].map(|service| self.tail(service));
            if restarts(coordinator) {
                self.ui.step("starting the coordinator");
                self.start(coordinator).await?;
                self.answers(&logs[0]).await?;
                self.ui.done("the coordinator is running");
            }
            let mut online = None;
            if restarts(runner) {
                self.ui.step("starting the runner");
                self.start(runner).await?;
                let name = load(&self.runner_toml())?;
                let slots = self.online(&name, [&logs[0], &logs[1]]).await?;
                self.ui
                    .done(&format!("the runner {name} is online with {slots} slots"));
                online = Some(name);
            }
            anyhow::Ok(online)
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
        if left.is_none() {
            record.behind.clear();
        }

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
        if service == Service::Coordinator && !self.is_installed(Service::Runner)? {
            self.ui
                .tell("to run commands on this machine as well: diwork runner install");
        }
        Ok(format!(
            "the {} of diwork {} is installed",
            service.name(),
            version()
        ))
    }

    /// The new `runner.toml`, if there has to be one, and whether there was none.
    fn stage_settings(
        &self,
        settings: Option<&NewSettings>,
    ) -> anyhow::Result<Option<(Staged, bool)>> {
        let Some(settings) = settings else {
            return Ok(None);
        };
        sweep(&settings.old.path);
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
        if !is_new {
            settings.old.is_as_before()?;
        }
        Ok(Some((new, is_new)))
    }
}

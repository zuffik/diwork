//! Removing one of the two services.

use std::path::Path;

use anyhow::{Context, bail, ensure};

use super::program::copied;
use super::record::Record;
use super::runs::Runs;
use super::staged::{sweep, sweep_behind};
use super::{Machine, Service};

impl Machine<'_> {
    /// Removes one service and leaves the configuration and the state where they are.
    pub async fn uninstall(&self, service: Service, force: bool) -> anyhow::Result<()> {
        let name = service.name();
        self.ui.begin(&format!("diwork {name} uninstall"));
        self.ui.step("checking this machine");
        let _lock = self.lock()?;
        let mut record = Record::load(&self.state);
        let is_installed = self.is_installed(service)?;
        if is_installed {
            self.take_down(service, force).await?;
        }
        self.interrupt.close()?;

        let program = self.program_of(service)?;
        let is_last = !self.is_installed(service.other())?;
        let copy = self.copy();
        let mut removed = is_installed;
        sweep(&self.list_of(service));
        if service == Service::Runner {
            sweep_behind(&self.runner_toml());
        }
        // The list last, so that a removal that has failed can be repeated.
        if is_last {
            sweep(&copy);
            if copied(&copy).is_some_and(|it| record.copies.contains(&it)) {
                self.remove(&copy)?;
                removed = true;
            } else if copy.symlink_metadata().is_ok() {
                self.ui.tell(&format!(
                    "{} stays, it was not installed by diwork, or was changed since",
                    copy.display()
                ));
            }
            record.copies.clear();
        }
        let list = self.list_of(service);
        if list.symlink_metadata().is_ok() {
            self.remove(&list)?;
        }
        if self.state.is_dir() {
            record.runs(service)?;
        }
        if let Some(program) = program.filter(|p| is_last && *p != copy) {
            self.ui.tell(&format!(
                "the program {} stays, remove it the way you have installed it",
                program.display()
            ));
        }
        if !is_last {
            let other = service.other().name();
            self.ui.tell(&format!(
                "the {other} is still installed, to remove it: diwork {other} uninstall"
            ));
        }
        for (what, dir) in [
            ("the configuration", &self.config),
            (
                "the state, with runs that still wait, and the logs",
                &self.state,
            ),
        ] {
            if dir.exists() {
                self.ui.tell(&format!("{what} stays in {}", dir.display()));
            }
        }
        self.ui.finish(&match removed {
            true => format!("the {name} is removed"),
            false => format!("the {name} was not installed"),
        });
        Ok(())
    }

    fn remove(&self, file: &Path) -> anyhow::Result<()> {
        std::fs::remove_file(file).with_context(|| format!("cannot remove {}", file.display()))?;
        self.ui.done(&format!("removed {}", file.display()));
        Ok(())
    }

    /// Stops a service for good, if nothing speaks against it.
    async fn take_down(&self, service: Service, force: bool) -> anyhow::Result<()> {
        let mut _hold = None;
        match service {
            Service::Runner => {
                self.may_end_runs(force).await?;
                // Looks once more, as something may have started meanwhile.
                _hold = Some(self.hold_and_end_runs(force).await?);
            }
            Service::Coordinator => match self.what_runs().await? {
                Runs::Nothing => {}
                Runs::Some(runs) | Runs::Around(runs) => {
                    ensure!(
                        force,
                        "without a coordinator, nobody would hear how these end: {runs}. \
                         Wait until that is done, or use --force"
                    );
                    self.ui.tell(&format!(
                        "goes on, but nobody will hear how it ends: {runs}"
                    ));
                }
                Runs::Unknown(e) => {
                    if !force {
                        bail!(e.context(
                            "it is not known whether something runs now, --force goes on",
                        ));
                    }
                }
            },
        }
        self.interrupt.close()?;
        self.ui.step(&format!("stopping the {}", service.name()));
        self.stop(service).await?;
        self.disable(service)?;
        self.ui.done(&format!("the {} is stopped", service.name()));
        Ok(())
    }
}

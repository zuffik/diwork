//! Talking to systemd, which has the services of the user on Linux.

use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, ensure};

use super::interrupt::Interrupt;
use super::launchd::{Reply, run_within};
use super::log::log_of;
use super::{Machine, Manager, Service};

/// Where systemd looks for the units of a user, in the home directory.
pub(super) const UNITS: &str = ".config/systemd/user";
/// How long systemd waits after SIGTERM. The runner needs up to 15 s for its runs.
const STOP_TIMEOUT_S: u32 = 20;
/// It waits until a service has ended.
const SYSTEMCTL_WITHIN: Duration = Duration::from_secs(40);

/// The real one. What is about the session of the user belongs to `loginctl`.
pub(super) fn systemctl(args: &[&str], interrupt: &Interrupt) -> io::Result<Reply> {
    let mut command = match args.first() {
        Some(&"enable-linger") => Command::new("loginctl"),
        _ => {
            let mut command = Command::new("systemctl");
            command.arg("--user");
            command
        }
    };
    command.args(args);
    run_within(command, SYSTEMCTL_WITHIN, interrupt)
}

impl Machine<'_> {
    pub(super) fn systemd_has_session(&self) -> anyhow::Result<()> {
        let reply = self.control(&["show", "--property=Version"])?;
        ensure!(
            reply.code == 0,
            "systemd has no services for this user now: log in as the same user, and do not use \
             sudo or su ({})",
            reply.text
        );
        Ok(())
    }

    fn property(&self, service: Service, name: &str) -> anyhow::Result<String> {
        let unit = unit(service);
        let reply = self.control(&["show", "--property", name, "--value", &unit])?;
        // Not to be taken for a service that is gone.
        ensure!(
            reply.code == 0,
            "systemctl show {unit} failed with {}: {}",
            reply.code,
            reply.text
        );
        Ok(reply.text)
    }

    pub(super) fn systemd_not_disabled(&self, service: Service) -> anyhow::Result<()> {
        let unit = unit(service);
        ensure!(
            self.property(service, "LoadState")? != "masked",
            "{unit} is masked in systemd. To allow it again: systemctl --user unmask {unit}"
        );
        Ok(())
    }

    /// Whether systemd keeps it running.
    pub(super) fn systemd_has(&self, service: Service) -> anyhow::Result<bool> {
        let state = self.property(service, "ActiveState")?;
        Ok(!["inactive", "failed"].contains(&state.as_str()))
    }

    pub(super) fn systemd_stop(&self, service: Service) -> anyhow::Result<Reply> {
        let unit = unit(service);
        self.control(&["stop", &unit])
    }

    /// Nothing starts it at the next login.
    pub(super) fn disable(&self, service: Service) -> anyhow::Result<()> {
        if self.manager == Manager::Systemd {
            self.control(&["disable", &unit(service)])?;
        }
        Ok(())
    }

    pub(super) fn systemd_start(&self, service: Service) -> anyhow::Result<()> {
        let unit = unit(service);
        for args in [
            &["daemon-reload"][..],
            &["enable", &unit],
            &["restart", &unit],
        ] {
            let reply = self.control(args)?;
            ensure!(
                reply.code == 0,
                "systemctl --user {} failed: {}",
                args.join(" "),
                reply.text
            );
        }
        Ok(())
    }

    /// Lets the services run while the user is not logged in, as most of these machines
    /// have nobody in front of them.
    pub(super) fn linger(&self) {
        if self.manager != Manager::Systemd {
            return;
        }
        let reply = self.control(&["enable-linger"]);
        if !reply.is_ok_and(|reply| reply.code == 0) {
            self.ui.tell(
                "it runs only while you are logged in. To have it run always: \
                 sudo loginctl enable-linger \"$USER\"",
            );
        }
    }
}

pub(super) fn unit(service: Service) -> String {
    format!("diwork-{}.service", service.name())
}

/// The program in a unit that `unit_file` has made.
pub(super) fn program_in(unit: &str) -> Option<PathBuf> {
    let start = unit.lines().find_map(|l| l.strip_prefix("ExecStart=\""))?;
    let (program, _) = start.split_once("\" daemon ")?;
    let program = program.replace("%%", "%").replace("$$", "$");
    // The other way round than in `quoted`.
    Some(program.replace("\\\"", "\"").replace("\\\\", "\\").into())
}

fn quoted(path: &Path) -> String {
    let path = path.to_string_lossy();
    let path = path.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{}\"", path.replace('%', "%%").replace('$', "$$"))
}

/// The unit of a service that runs `exe`. Only the runner knows which processes belong to
/// a run and ends them itself, also those that a crash has left. One that takes too much memory must not end the others.
pub fn unit_file(service: Service, exe: &Path, state: &Path) -> anyhow::Result<String> {
    let name = service.name();
    let log = log_of(service, state);
    let log = log.to_str().context("a path is not valid UTF-8")?;
    let log = log.replace('%', "%%");
    let exe = quoted(exe);
    Ok(format!(
        "# Made by diwork. It is replaced by: diwork {name} install\n\
         [Unit]\n\
         Description=diwork {name}\n\
         StartLimitIntervalSec=0\n\
         \n\
         [Service]\n\
         Type=exec\n\
         ExecStart={exe} daemon {name}\n\
         Restart=always\n\
         RestartSec=1\n\
         KillMode=process\n\
         TimeoutStopSec={STOP_TIMEOUT_S}\n\
         OOMPolicy=continue\n\
         LimitNOFILE=65536\n\
         StandardOutput=append:{log}\n\
         StandardError=append:{log}\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unit_has_the_program_that_is_read_from_it() {
        for path in ["/home/u/.local/bin/diwork", "/o dd/100%/$x/\"q\"/b\\s"] {
            let unit = unit_file(Service::Runner, Path::new(path), Path::new("/s")).unwrap();
            assert_eq!(program_in(&unit), Some(path.into()), "{unit}");
            assert!(
                unit.contains("StandardOutput=append:/s/runner.log\n"),
                "{unit}"
            );
        }
        assert_eq!(program_in("[Service]\nExecStart=/bin/true\n"), None);
    }
}

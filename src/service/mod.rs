//! The two services of diwork on this machine, which launchd or systemd starts at login
//! and keeps running. Each one is installed, updated and removed on its own.
//!
//! `Machine` has every place that is written to and the way to talk to them, so
//! tests never touch the real ones.

mod choice;
mod default_config;
mod install;
mod interrupt;
mod launchd;
mod log;
mod network;
mod program;
mod record;
mod runs;
mod settings;
mod staged;
mod systemd;
mod ui;
mod uninstall;

use std::ffi::{CStr, OsStr, OsString};
use std::io;
use std::net::SocketAddr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, ensure};

use crate::cli::FAILED;
use crate::paths;
pub use default_config::default_config;
pub use interrupt::{Cancelled, Interrupt, listen};
pub use launchd::{Reply, plist};
pub use log::tidy_log;
pub use network::Peer;
pub use systemd::unit_file;
pub use ui::{Plain, Terminal, Ui};

const BINARY: &str = "diwork";
/// Where launchd looks for property lists, in the home directory.
const AGENTS: &str = "Library/LaunchAgents";
const ONLINE_WITHIN: Duration = Duration::from_secs(10);
/// The first call after an update of Xcode is slow.
const XCODEBUILD_WITHIN: Duration = Duration::from_secs(20);
const LOOK_AGAIN: Duration = Duration::from_millis(100);

/// What launchd keeps running.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Service {
    Coordinator,
    Runner,
}

impl Service {
    pub fn label(self) -> &'static str {
        match self {
            Service::Coordinator => "dev.diwork.coordinator",
            Service::Runner => "dev.diwork.runner",
        }
    }

    /// As in the commands and in the names of its files.
    pub fn name(self) -> &'static str {
        match self {
            Service::Coordinator => "coordinator",
            Service::Runner => "runner",
        }
    }

    fn other(self) -> Service {
        match self {
            Service::Coordinator => Service::Runner,
            Service::Runner => Service::Coordinator,
        }
    }
}

/// Who starts the services and keeps them running.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Manager {
    Launchd,
    Systemd,
}

impl Manager {
    fn ours() -> Manager {
        match cfg!(target_os = "macos") {
            true => Manager::Launchd,
            false => Manager::Systemd,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Manager::Launchd => "launchd",
            Manager::Systemd => "systemd",
        }
    }

    /// Where it looks for the files of services, in the home directory.
    fn directory(self) -> &'static str {
        match self {
            Manager::Launchd => AGENTS,
            Manager::Systemd => systemd::UNITS,
        }
    }

    fn file_of(self, service: Service) -> String {
        match self {
            Manager::Launchd => format!("{}.plist", service.label()),
            Manager::Systemd => systemd::unit(service),
        }
    }

    fn program_in(self, file: &str) -> Option<PathBuf> {
        match self {
            Manager::Launchd => launchd::program_in(file),
            Manager::Systemd => systemd::program_in(file),
        }
    }

    /// The file for a service that runs `exe`.
    fn file(self, service: Service, exe: &Path, state: &Path) -> anyhow::Result<String> {
        match self {
            Manager::Launchd => Ok(plist(service, exe, &["daemon", service.name()], state)),
            Manager::Systemd => unit_file(service, exe, state),
        }
    }
}

/// Where the services live and how to reach whoever keeps them running.
pub struct Machine<'a> {
    /// This program, as it was started.
    pub exe: PathBuf,
    /// The directory for a copy of it, if one is needed.
    pub bin: PathBuf,
    pub manager: Manager,
    /// The directory of the property lists or units.
    pub agents: PathBuf,
    pub config: PathBuf,
    pub state: PathBuf,
    /// The login session for launchd, `gui/<uid>`.
    pub domain: String,
    /// The name of this machine.
    pub host: String,
    /// The PATH of the user.
    pub path: OsString,
    /// The name of the user, for others to log in with.
    pub user: String,
    /// Makes the `runner.toml` for a machine that has none, with this coordinator and how
    /// it is reached with ssh, if that is on another machine.
    pub default_config: &'a dyn Fn(&str, Option<&str>) -> String,
    /// Other machines that may have a coordinator.
    pub peers: &'a dyn Fn() -> Vec<Peer>,
    pub online_within: Duration,
    /// Runs `launchctl` or `systemctl --user` with these arguments.
    pub control: &'a dyn Fn(&[&str]) -> io::Result<Reply>,
    pub ui: &'a dyn Ui,
    pub interrupt: &'a Interrupt,
}

/// Installs or updates the coordinator on this machine. `listen` is for other machines.
pub async fn install_coordinator(listen: Option<SocketAddr>, force: bool) -> anyhow::Result<i32> {
    here(async |mac| mac.install_coordinator(listen, force).await).await
}

/// The same for the runner. `coordinator` is what `--coordinator` says.
pub async fn install_runner(coordinator: Option<String>, force: bool) -> anyhow::Result<i32> {
    here(async |mac| mac.install_runner(coordinator.as_deref(), force).await).await
}

/// Removes a service from this machine.
pub async fn uninstall(service: Service, force: bool) -> anyhow::Result<i32> {
    here(async |mac| mac.uninstall(service, force).await).await
}

/// Returns the exit code. What went wrong is said as the rest was.
async fn here(act: impl AsyncFnOnce(&Machine<'_>) -> anyhow::Result<()>) -> anyhow::Result<i32> {
    ensure!(
        cfg!(any(target_os = "macos", target_os = "linux")),
        "the services can be installed only on macOS and Linux"
    );
    let (home, user) = account()?;
    let manager = Manager::ours();
    let interrupt = listen();
    let ui = ui::ui(interrupt);
    let host = host();
    let mac = Machine {
        exe: std::env::current_exe().context("cannot find this program")?,
        bin: home.join(".local/bin"),
        manager,
        agents: home.join(manager.directory()),
        config: paths::config_dir()?,
        state: paths::state_dir()?,
        domain: format!("gui/{}", unsafe { libc::getuid() }),
        host: default_config::machine_name(&host),
        path: std::env::var_os("PATH").unwrap_or_default(),
        user,
        default_config: &|coordinator, ssh| {
            let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
            default_config(coordinator, ssh, &host, cores, &capabilities(interrupt))
        },
        online_within: ONLINE_WITHIN,
        peers: &|| network::tailnet(interrupt),
        control: &|args| match manager {
            Manager::Launchd => launchd::launchctl(args, interrupt),
            Manager::Systemd => systemd::systemctl(args, interrupt),
        },
        ui: ui.as_ref(),
        interrupt,
    };
    Ok(match act(&mac).await {
        Ok(()) => 0,
        Err(e) => {
            ui.fail(&format!("{e:#}"));
            e.downcast_ref::<Cancelled>().map_or(FAILED, |c| c.0)
        }
    })
}

/// The file of a service that is installed on this machine, also if launchd or systemd
/// does not know it for now.
pub fn list_if_installed(service: Service) -> Option<PathBuf> {
    let manager = Manager::ours();
    let home = account().ok()?.0;
    let list = home
        .join(manager.directory())
        .join(manager.file_of(service));
    list.exists().then_some(list)
}

/// What to do when the shell would not find a program in `bin`.
fn path_hint(bin: &Path, path: &OsStr) -> Option<String> {
    let found = std::env::split_paths(path).any(|dir| dir == bin);
    (!found).then(|| {
        format!(
            "{} is not on your PATH. Add this line to the file that your shell reads at its \
             start, for zsh ~/.zshrc: export PATH=\"$HOME/.local/bin:$PATH\"",
            bin.display()
        )
    })
}

/// The home directory that the services get, if this process means the same directories
/// as they will. And the name of the user.
fn account() -> anyhow::Result<(PathBuf, String)> {
    let entry = unsafe { libc::getpwuid(libc::getuid()) };
    ensure!(!entry.is_null(), "there is no account for this user");
    let user = unsafe { CStr::from_ptr((*entry).pw_name) };
    let user = user.to_string_lossy().into_owned();
    let home = unsafe { CStr::from_ptr((*entry).pw_dir) };
    let home = PathBuf::from(OsStr::from_bytes(home.to_bytes()));
    same_places(&home, |name| std::env::var_os(name))?;
    Ok((home, user))
}

fn same_places(home: &Path, var: impl Fn(&str) -> Option<OsString>) -> anyhow::Result<()> {
    for name in ["DIWORK_STATE_DIR", "DIWORK_CONFIG_DIR"] {
        ensure!(
            var(name).is_none_or(|v| v.is_empty()),
            "{name} is set, but the services always use the default directories: unset it first"
        );
    }
    let ours = var("HOME").unwrap_or_default();
    ensure!(
        Path::new(&ours) == home,
        "HOME is {}, but the home directory of this user is {}",
        ours.display(),
        home.display()
    );
    let text = home.to_str().unwrap_or("\0");
    ensure!(
        !text.contains(char::is_control),
        "the path of the home directory cannot be written to the file of a service"
    );
    Ok(())
}

fn host() -> String {
    let mut name = [0u8; 256];
    let size = name.len() - 1;
    // Stays empty if it fails.
    unsafe { libc::gethostname(name.as_mut_ptr().cast(), size) };
    let name = CStr::from_bytes_until_nul(&name).unwrap_or_default();
    name.to_string_lossy().into_owned()
}

/// What this machine can be seen to have.
fn capabilities(interrupt: &Interrupt) -> Vec<&'static str> {
    match cfg!(target_os = "macos") {
        true if has_xcode(interrupt) => vec!["macos", "xcode"],
        true => vec!["macos"],
        false => vec!["linux"],
    }
}

fn has_xcode(interrupt: &Interrupt) -> bool {
    // `xcode-select -p` is content with the command line tools.
    let mut command = Command::new("xcodebuild");
    command.arg("-version");
    launchd::run_within(command, XCODEBUILD_WITHIN, interrupt).is_ok_and(|reply| reply.code == 0)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use serde_json::json;

    use super::*;
    use crate::runner::procs::start_time;

    #[test]
    fn the_directories_must_be_those_of_the_services() {
        let check = |vars: &[(&str, &str)]| {
            let var = |name: &str| vars.iter().find(|v| v.0 == name).map(|v| v.1.into());
            same_places(Path::new("/u"), var)
        };
        assert!(check(&[("HOME", "/u"), ("DIWORK_STATE_DIR", "")]).is_ok());
        assert!(check(&[]).is_err());
        assert!(check(&[("HOME", "/tmp/other")]).is_err());
        for name in ["DIWORK_STATE_DIR", "DIWORK_CONFIG_DIR"] {
            let error = check(&[("HOME", "/u"), (name, "/x")]).unwrap_err();
            assert!(error.to_string().starts_with(name));
        }
    }

    #[test]
    fn the_line_for_path_is_shown_only_when_it_is_needed() {
        let bin = Path::new("/u/.local/bin");
        assert_eq!(path_hint(bin, "/bin:/u/.local/bin/".as_ref()), None);
        let hint = path_hint(bin, "/bin:/u/.local/bin2".as_ref()).unwrap();
        assert!(hint.ends_with("export PATH=\"$HOME/.local/bin:$PATH\""));
    }

    /// Runs the installer where a crashed or silent coordinator has left only the
    /// file of the runner, with this process as the only one of the run.
    #[tokio::test]
    async fn an_update_from_inside_a_run_is_refused_even_by_force() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        std::fs::create_dir(path("state")).unwrap();
        let pid = std::process::id() as i32;
        let start = start_time(pid).unwrap();
        let runs = json!([{"run": "r-1", "pid": pid, "start": start, "owned": []}]);
        std::fs::write(path("state/runs.json"), runs.to_string()).unwrap();
        let calls = RefCell::new(Vec::new());
        let launchctl = |args: &[&str]| {
            calls.borrow_mut().push(args.join(" "));
            // Only the runner is there.
            let code = if args[1].contains("dev.diwork.c") {
                113
            } else {
                0
            };
            Ok(Reply {
                code,
                text: String::new(),
            })
        };
        let interrupt = Interrupt::new();
        let mac = Machine {
            exe: std::env::current_exe().unwrap(),
            bin: path("bin"),
            manager: Manager::Launchd,
            agents: path("agents"),
            config: path("config"),
            state: path("state"),
            domain: "gui/1".into(),
            host: "box".into(),
            path: OsString::new(),
            user: "u".into(),
            default_config: &|c, ssh| default_config(c, ssh, "box", 8, &[]),
            peers: &Vec::new,
            online_within: Duration::from_secs(1),
            control: &launchctl,
            ui: &Plain,
            interrupt: &interrupt,
        };
        for force in [false, true] {
            for error in [
                mac.install_runner(Some("local"), force).await,
                mac.uninstall(Service::Runner, force).await,
            ] {
                let error = format!("{:#}", error.unwrap_err());
                assert!(error.contains("inside r-1"), "{error}");
            }
        }
        assert!(calls.borrow().iter().all(|c| c.starts_with("print")));
        assert!(!path("bin").exists());
    }
}

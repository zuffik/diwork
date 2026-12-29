//! The arguments, and what each command starts.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::exit;
use std::time::Duration;

use anyhow::{Context, bail, ensure};

use crate::client::{self, say};
use crate::config::coordinator::parse_listen;
use crate::config::{Kind, Overrides, load_coordinator, load_runner, parse_duration};
use crate::service::Service;
use crate::version::{say_if_chosen, version};
use crate::{coordinator, paths, runner, service};

/// The exit code for errors of diwork itself.
pub const FAILED: i32 = 125;

const USAGE: &str = "\
Runs a command in a directory as soon as there is room for it.

usage: diwork [options] <dir> \"command\"

  --id NAME          the task of that name in diwork.toml, or just a label
  --kind KIND        test, e2e, build, check or other
  --weight N         how many slots it takes
  --needs A,B        what the runner must have
  --on RUNNER        run only there
  --lock NAME        never at the same time as others with this lock
  --priority N       its place in the queue, higher ones start first (0)
  --timeout TIME     end it after this long, like 90s, 30m or 2h (60m)
  --max-wait TIME    give up when it has not started within this time
  --output PATH      copied back when it has run on another machine
  --env NAME         a variable of yours that another machine gets as well
  --detach           print the id of the run and do not wait for it
  --force            do not wait for slots, load or memory, only for locks
  --why              only show where it would start, or why it would not

diwork status [--json]       what runs where, and why something waits
diwork events [--json]       what happens, as it happens
diwork logs [-f] <run>       the output of a run, with -f up to its end
diwork wait <run>            wait for the end of a run and take its exit code
diwork cancel <run>          end a run
diwork priority <run> <N>    move a waiting run in the queue, higher ones start first
diwork cleanup [<days>]      delete the output of runs that is older than that (7)
  --dry-run                  only show how much that would be
diwork runner list           the machines that run commands
diwork runner drain <name>   start nothing new there, until: runner resume <name>
diwork runner forget <name>  remove a machine that is gone or has another name now

diwork coordinator install   install or update the coordinator on this machine, and start it
  --listen ADDRESS           where runners of other machines can connect. Nobody has to
                             prove who they are there: only for a network that you trust
diwork runner install        the same for the runner, which makes this machine run commands
  --coordinator ADDRESS      which one it belongs to, instead of asking. For the one on this
                             machine: local
diwork coordinator uninstall remove it, but keep the configuration and the state
diwork runner uninstall      the same for the runner
  --force                    also when that ends what runs now

diwork --version             the version of this program, also -V
diwork --help                this text, also -h
";

/// One command to run, as given.
#[derive(Debug, Default, PartialEq)]
pub struct RunArgs {
    pub dir: PathBuf,
    pub command: String,
    pub overrides: Overrides,
    pub max_wait: Option<Duration>,
    /// Names of variables that go to another machine.
    pub env: Vec<String>,
    pub detach: bool,
    pub force: bool,
    pub why: bool,
}

#[derive(Debug, PartialEq)]
enum Action {
    Help,
    Version,
    Coordinator,
    Runner,
    Run(Box<RunArgs>),
    Status {
        json: bool,
    },
    Events {
        json: bool,
    },
    Logs {
        run: String,
        follow: bool,
    },
    Cancel {
        run: String,
    },
    Prioritise {
        run: String,
        priority: i32,
    },
    Wait {
        run: String,
    },
    Cleanup {
        days: u32,
        dry_run: bool,
    },
    Runners,
    Drain {
        runner: String,
        on: bool,
    },
    Forget {
        runner: String,
    },
    InstallCoordinator {
        listen: Option<String>,
        force: bool,
    },
    InstallRunner {
        coordinator: Option<String>,
        force: bool,
    },
    Uninstall {
        service: Service,
        force: bool,
    },
}

/// Never returns: a runtime that is dropped would wait for threads that hang.
pub fn main() -> ! {
    let action = parse(std::env::args_os().skip(1).collect());
    let code = action.and_then(|action| match action {
        Action::Help => {
            // Nobody is left to tell when this fails.
            let _ = std::io::Write::write_all(&mut std::io::stdout(), USAGE.as_bytes());
            Ok(0)
        }
        Action::Version => {
            let line = format!("diwork {}\n", version());
            let _ = std::io::Write::write_all(&mut std::io::stdout(), line.as_bytes());
            Ok(0)
        }
        Action::Coordinator => {
            let state = paths::state_dir()?;
            service::tidy_log(Service::Coordinator, &state);
            say_if_chosen();
            let file = paths::config_dir()?.join("coordinator.toml");
            let listen = load_coordinator(&file)?.listen;
            until_done(async { coordinator::serve(&state, listen).await.map(|()| 0) })
        }
        Action::Runner => {
            let state = paths::state_dir()?;
            service::tidy_log(Service::Runner, &state);
            say_if_chosen();
            let cfg = load_runner(&paths::config_dir()?.join("runner.toml"))?;
            until_done(async {
                let (procs, health) = runner::sources(&cfg);
                runner::serve(cfg, &state, procs, health).await.map(|()| 0)
            })
        }
        Action::Run(args) => {
            let prepared = client::prepare(*args)?;
            until_done(client::run::run(prepared))
        }
        Action::Status { json } => until_done(client::status::status(json, &client::socket()?)),
        Action::Events { json } => until_done(client::events::events(json, &client::socket()?)),
        Action::Logs { run, follow } => {
            until_done(client::existing::logs(run, follow, client::socket()?))
        }
        Action::Cancel { run } => until_done(client::existing::cancel(run, client::socket()?)),
        Action::Prioritise { run, priority } => until_done(client::existing::prioritise(
            run,
            priority,
            client::socket()?,
        )),
        Action::Wait { run } => until_done(client::existing::wait(run, client::socket()?)),
        Action::Cleanup { days, dry_run } => {
            until_done(client::cleanup::cleanup(days, dry_run, &client::socket()?))
        }
        Action::Runners => until_done(client::status::runners(&client::socket()?)),
        Action::Drain { runner, on } => {
            until_done(client::status::drain(runner, on, &client::socket()?))
        }
        Action::Forget { runner } => until_done(client::status::forget(runner, &client::socket()?)),
        Action::InstallCoordinator { listen, force } => {
            let listen = listen.map(|address| parse_listen(&address)).transpose()?;
            until_done(service::install_coordinator(listen, force))
        }
        Action::InstallRunner { coordinator, force } => {
            until_done(service::install_runner(coordinator, force))
        }
        Action::Uninstall { service, force } => until_done(service::uninstall(service, force)),
    });
    exit(code.unwrap_or_else(|e| {
        if e.is::<client::Closed>() {
            // That is how a command ends then.
            return 128 + libc::SIGPIPE;
        }
        say(&format!("{e:#}"));
        FAILED
    }))
}

/// Ends the process with the exit code, or returns the error.
fn until_done(work: impl Future<Output = anyhow::Result<i32>>) -> anyhow::Result<i32> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let done = runtime.block_on(work);
    // Not dropped, see `main`.
    runtime.shutdown_background();
    done
}

fn parse(args: Vec<OsString>) -> anyhow::Result<Action> {
    let mut args = args.into_iter();
    let Some(first) = args.next() else {
        bail!("expected <dir> \"command\", see diwork --help");
    };
    // A subcommand wins over a directory of the same name.
    let usage = match first.to_str() {
        Some("daemon") => "coordinator or runner after daemon",
        Some("status") => "diwork status [--json]",
        Some("events") => "diwork events [--json]",
        Some("logs") => "diwork logs [-f] <run>",
        Some("cancel") => "diwork cancel <run>",
        Some("priority") => "diwork priority <run> <N>, with a whole number",
        Some("wait") => "diwork wait <run>",
        Some("cleanup") => "diwork cleanup [--dry-run] [<days>], with a whole number",
        Some("coordinator") => {
            "diwork coordinator install [--listen <address>] [--force] or uninstall [--force]"
        }
        Some("runner") => {
            "diwork runner list, drain <name>, resume <name>, forget <name>, \
             install [--coordinator <address>] [--force] or uninstall [--force]"
        }
        _ => return parse_run(std::iter::once(first).chain(args)),
    };
    let args: Vec<String> = std::iter::once(first)
        .chain(args)
        .map(text)
        .collect::<anyhow::Result<_>>()?;
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if args.iter().any(|a| ["--help", "-h"].contains(a)) {
        return Ok(Action::Help);
    }
    let action = parse_command(&args).with_context(|| format!("expected {usage}"))?;
    if let Action::InstallCoordinator {
        listen: Some(address),
        ..
    } = &action
    {
        parse_listen(address)?;
    }
    Ok(action)
}

fn parse_command(args: &[&str]) -> Option<Action> {
    // More likely a wrong option than a name.
    let name = |name: &str| (!name.starts_with('-')).then(|| name.to_string());
    Some(match *args {
        ["daemon", "coordinator"] => Action::Coordinator,
        ["daemon", "runner"] => Action::Runner,
        ["status"] => Action::Status { json: false },
        ["status", "--json"] => Action::Status { json: true },
        ["events"] => Action::Events { json: false },
        ["events", "--json"] => Action::Events { json: true },
        ["logs", "-f", run] | ["logs", run, "-f"] => Action::Logs {
            run: name(run)?,
            follow: true,
        },
        ["logs", run] => Action::Logs {
            run: name(run)?,
            follow: false,
        },
        ["cancel", run] => Action::Cancel { run: name(run)? },
        ["priority", run, priority] => Action::Prioritise {
            run: name(run)?,
            priority: priority.parse().ok()?,
        },
        ["wait", run] => Action::Wait { run: name(run)? },
        ["cleanup", ref rest @ ..] => {
            let (days, dry_run) = match rest {
                ["--dry-run", rest @ ..] | [rest @ .., "--dry-run"] => (rest, true),
                rest => (rest, false),
            };
            Action::Cleanup {
                days: match days {
                    [] => 7,
                    [days] => days.parse().ok()?,
                    _ => return None,
                },
                dry_run,
            }
        }
        ["runner", "list"] => Action::Runners,
        ["runner", "drain", runner] => Action::Drain {
            runner: name(runner)?,
            on: true,
        },
        ["runner", "resume", runner] => Action::Drain {
            runner: name(runner)?,
            on: false,
        },
        ["runner", "forget", runner] => Action::Forget {
            runner: name(runner)?,
        },
        ["runner", "install", ref options @ ..] => {
            let (coordinator, force) = install_options(options, "--coordinator")?;
            Action::InstallRunner { coordinator, force }
        }
        ["coordinator", "install", ref options @ ..] => {
            let (listen, force) = install_options(options, "--listen")?;
            Action::InstallCoordinator { listen, force }
        }
        ["coordinator", "uninstall", ref options @ ..] => Action::Uninstall {
            service: Service::Coordinator,
            force: only_force(options)?,
        },
        ["runner", "uninstall", ref options @ ..] => Action::Uninstall {
            service: Service::Runner,
            force: only_force(options)?,
        },
        _ => return None,
    })
}

fn only_force(options: &[&str]) -> Option<bool> {
    match options {
        [] => Some(false),
        ["--force"] => Some(true),
        _ => None,
    }
}

/// The value of the one option that has one, and `--force`.
fn install_options(mut options: &[&str], with_value: &str) -> Option<(Option<String>, bool)> {
    let (mut value, mut force) = (None, false);
    while let [option, rest @ ..] = options {
        options = rest;
        let address = match option.strip_prefix(with_value) {
            None if *option == "--force" && !force => {
                force = true;
                continue;
            }
            Some("") => {
                let (address, rest) = options.split_first()?;
                options = rest;
                address
            }
            Some(joined) => joined.strip_prefix('=')?,
            None => return None,
        };
        // More likely a forgotten value than an address.
        if address.is_empty() || address.starts_with('-') || value.is_some() {
            return None;
        }
        value = Some(address.to_string());
    }
    Some((value, force))
}

fn parse_run(mut args: impl Iterator<Item = OsString>) -> anyhow::Result<Action> {
    let mut run = RunArgs::default();
    let dir = loop {
        let Some(arg) = args.next() else {
            bail!("expected <dir> \"command\", see diwork --help");
        };
        let option = arg.to_str().filter(|a| a.starts_with('-'));
        let Some(option) = option else { break arg };
        let (name, given) = match option.split_once('=') {
            Some((name, value)) => (name, Some(value.to_string())),
            None => (option, None),
        };
        let has_value = given.is_some();
        let mut value = || {
            let value = match given.clone() {
                Some(value) => value,
                None => {
                    let next = args.next();
                    let value = text(next.with_context(|| format!("{name} needs a value"))?)?;
                    // More likely a forgotten value than one that looks like this.
                    ensure!(
                        !value.starts_with("--"),
                        "{name} needs a value, not {value}"
                    );
                    value
                }
            };
            ensure!(!value.is_empty(), "{name} needs a value");
            anyhow::Ok(value)
        };
        let o = &mut run.overrides;
        match name {
            "--id" => o.id = Some(value()?),
            "--kind" => o.kind = Some(kind(&value()?)?),
            "--weight" => {
                let weight = value()?.parse().ok().filter(|w| *w > 0);
                o.weight = Some(weight.context("--weight must be a number, at least 1")?);
            }
            "--needs" => {
                let value = value()?;
                let names = value.split(',').map(str::trim).filter(|n| !n.is_empty());
                o.needs.extend(names.map(String::from));
                ensure!(!o.needs.is_empty(), "--needs needs a value");
            }
            "--on" => o.on = Some(value()?),
            "--lock" => o.locks.push(value()?),
            "--priority" => {
                let priority = value()?.parse().ok();
                o.priority = Some(priority.context("--priority must be a whole number")?);
            }
            "--timeout" => o.timeout = Some(duration(name, &value()?)?),
            "--max-wait" => run.max_wait = Some(duration(name, &value()?)?),
            "--output" => o.outputs.push(value()?.into()),
            "--env" => run.env.push(value()?),
            "--help" | "-h" => return Ok(Action::Help),
            "--detach" | "--force" | "--why" | "--version" | "-V" => {
                ensure!(!has_value, "{name} takes no value");
                match name {
                    "--version" | "-V" => return Ok(Action::Version),
                    "--detach" => run.detach = true,
                    "--force" => run.force = true,
                    _ => run.why = true,
                }
            }
            _ => bail!("unknown option {name}, see diwork --help"),
        }
    };
    run.dir = dir.into();
    let command = args.next();
    run.command = text(command.context("expected <dir> \"command\", see diwork --help")?)?;
    ensure!(!run.command.trim().is_empty(), "the command is empty");
    ensure!(
        !run.command.starts_with('-'),
        "options go before the directory, not after it: {}",
        run.command
    );
    ensure!(
        args.next().is_none(),
        "the command must be a single argument, in quotes"
    );
    Ok(Action::Run(Box::new(run)))
}

fn text(arg: OsString) -> anyhow::Result<String> {
    arg.into_string()
        .map_err(|arg| anyhow::anyhow!("not valid UTF-8: {}", arg.display()))
}

fn duration(option: &str, value: &str) -> anyhow::Result<Duration> {
    let duration = parse_duration(value).with_context(|| option.to_string())?;
    ensure!(!duration.is_zero(), "{option} must be above 0");
    Ok(duration)
}

fn kind(name: &str) -> anyhow::Result<Kind> {
    Ok(match name {
        "test" => Kind::Test,
        "e2e" => Kind::E2e,
        "build" => Kind::Build,
        "check" => Kind::Check,
        "other" => Kind::Other,
        _ => bail!("--kind must be test, e2e, build, check or other, not {name}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> anyhow::Result<Action> {
        parse(args.iter().map(OsString::from).collect())
    }

    fn refused(args: &[&str]) -> String {
        format!("{:#}", parsed(args).unwrap_err())
    }

    #[test]
    fn every_option_is_understood() {
        let args = [
            "--id",
            "unit",
            "--kind=e2e",
            "--weight",
            "3",
            "--needs",
            "a,b",
            "--needs",
            "c",
            "--on",
            "box",
            "--lock",
            "x",
            "--lock=y",
            "--priority",
            "-5",
            "--timeout",
            "30m",
            "--max-wait",
            "2h",
            "--detach",
            "--force",
            "--why",
            "dir",
            "make -j",
        ];
        let expected = RunArgs {
            dir: "dir".into(),
            command: "make -j".into(),
            overrides: Overrides {
                id: Some("unit".into()),
                kind: Some(Kind::E2e),
                weight: Some(3),
                needs: vec!["a".into(), "b".into(), "c".into()],
                on: Some("box".into()),
                locks: vec!["x".into(), "y".into()],
                priority: Some(-5),
                timeout: Some(Duration::from_secs(30 * 60)),
                outputs: Vec::new(),
            },
            max_wait: Some(Duration::from_secs(2 * 60 * 60)),
            env: Vec::new(),
            detach: true,
            force: true,
            why: true,
        };
        assert_eq!(parsed(&args).unwrap(), Action::Run(Box::new(expected)));
    }

    #[test]
    fn a_wrong_value_names_its_option() {
        for (args, message) in [
            (vec!["--kind", "x"], "--kind must be"),
            (vec!["--weight", "many"], "--weight must be"),
            (vec!["--priority", "high"], "--priority must be"),
            (vec!["--priority=1.5"], "--priority must be"),
            (vec!["--timeout", "5"], "--timeout: `5` is not a duration"),
            (vec!["--lock"], "--lock needs a value"),
            (vec!["--id", "--detach"], "--id needs a value, not --detach"),
            (vec!["--timeout", "--"], "--timeout needs a value, not --"),
            (vec!["--id="], "--id needs a value"),
            (vec!["--needs", ","], "--needs needs a value"),
            (vec!["--why=x"], "--why takes no value"),
        ] {
            let error = refused(&args);
            assert!(error.starts_with(message), "{error}");
        }
    }

    #[test]
    fn an_option_after_the_directory_is_not_taken_for_the_command() {
        assert!(refused(&["dir", "--detach", "true"]).contains("before the directory"));
        assert!(refused(&["dir", "--version"]).contains("before the directory"));
    }

    #[test]
    fn a_value_may_start_with_dashes_when_it_is_joined() {
        let Action::Run(run) = parsed(&["--id=--x", "dir", "true"]).unwrap() else {
            panic!()
        };
        assert_eq!(run.overrides.id.as_deref(), Some("--x"));
    }

    #[test]
    fn each_service_is_installed_and_removed_on_its_own() {
        let coordinator = |force| Action::InstallCoordinator {
            listen: None,
            force,
        };
        let runner = |address: Option<&str>, force| Action::InstallRunner {
            coordinator: address.map(Into::into),
            force,
        };
        let uninstall = |service, force| Action::Uninstall { service, force };
        for (args, action) in [
            ("coordinator install", coordinator(false)),
            ("coordinator install --force", coordinator(true)),
            (
                "coordinator install --listen 192.0.2.1",
                Action::InstallCoordinator {
                    listen: Some("192.0.2.1".into()),
                    force: false,
                },
            ),
            (
                "coordinator uninstall",
                uninstall(Service::Coordinator, false),
            ),
            (
                "coordinator uninstall --force",
                uninstall(Service::Coordinator, true),
            ),
            ("runner install", runner(None, false)),
            (
                "runner install --force --coordinator local",
                runner(Some("local"), true),
            ),
            (
                "runner install --coordinator=a:1 --force",
                runner(Some("a:1"), true),
            ),
            ("runner uninstall", uninstall(Service::Runner, false)),
            ("runner uninstall --force", uninstall(Service::Runner, true)),
        ] {
            let args: Vec<_> = args.split(' ').collect();
            assert_eq!(parsed(&args).unwrap(), action);
        }
        for args in [
            "runner install box",
            "runner install --coordinator",
            "runner install --coordinator=",
            "runner install --coordinator --force",
            "runner install --coordinators local",
            "runner uninstall --coordinator local",
        ] {
            let args: Vec<_> = args.split(' ').collect();
            let error = refused(&args);
            assert!(
                error.contains("install [--coordinator <address>]"),
                "{error}"
            );
        }
        let error = refused(&["coordinator", "install", "--coordinator", "local"]);
        assert!(error.contains("diwork coordinator install [--listen <address>]"));
        let error = refused(&["coordinator", "install", "--listen", "0.0.0.0"]);
        assert!(error.contains("one address of this machine"), "{error}");
    }

    #[test]
    fn help_is_there() {
        assert_eq!(parsed(&["--help"]).unwrap(), Action::Help);
        assert_eq!(parsed(&["-h"]).unwrap(), Action::Help);
    }
}

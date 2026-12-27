//! Installing the services, with the real binary but without launchd: a fake
//! starts and ends what the property lists say. Nothing here may ever reach the
//! real launchctl or the real directories.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::net::Shutdown;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use diwork::config::load_runner;
use diwork::service::{COORDINATOR, Mac, RUNNER, Reply, default_config};
use libc::SIGTERM;
use serde_json::Value;

use super::WAIT_FOR_GO;
use super::harness::{Client, Place, binary, eventually, send_signal, wait};

/// What the fake takes at least to end a service after `bootout` has returned.
const LINGERS: Duration = Duration::from_millis(300);

struct Job {
    child: Child,
    leaving: Option<Instant>,
}

/// Stands in for launchd.
struct Launchd<'a> {
    place: &'a Place,
    calls: RefCell<Vec<String>>,
    jobs: RefCell<BTreeMap<String, Job>>,
    told: RefCell<String>,
    /// How many times a default configuration was made.
    defaults: Cell<u32>,
    /// Puts something in the way of a file when it is too late to check.
    blocks_runner_list: Cell<bool>,
    session: Cell<bool>,
    /// How many times `bootstrap` fails from now on.
    refuses: Cell<u32>,
    /// The service that somebody has disabled.
    disabled: Cell<Option<&'static str>>,
    /// Runs this instead of the runner.
    instead: Cell<Option<&'static str>>,
}

impl<'a> Launchd<'a> {
    fn new(place: &'a Place) -> Launchd<'a> {
        Launchd {
            place,
            calls: RefCell::default(),
            jobs: RefCell::default(),
            told: RefCell::default(),
            defaults: Cell::default(),
            blocks_runner_list: Cell::default(),
            session: Cell::new(true),
            refuses: Cell::new(0),
            disabled: Cell::new(None),
            instead: Cell::new(None),
        }
    }

    fn launchctl(&self, args: &[&str]) -> io::Result<Reply> {
        let reply = |code, text: &str| {
            Ok(Reply {
                code,
                text: text.into(),
            })
        };
        self.calls.borrow_mut().push(args.join(" "));
        let mut jobs = self.jobs.borrow_mut();
        jobs.retain(|_, job| {
            let lingers = job.leaving.is_none_or(|since| since.elapsed() < LINGERS);
            lingers || job.child.try_wait().unwrap().is_none()
        });
        match args {
            ["print", "gui/1"] if self.session.get() => reply(0, ""),
            ["print", "gui/1"] => reply(112, "Could not find domain"),
            ["print", target] => match jobs.contains_key(target.strip_prefix("gui/1/").unwrap()) {
                true => reply(0, ""),
                false => reply(113, "Could not find service"),
            },
            ["print-disabled", "gui/1"] => {
                let disabled = |label| match self.disabled.get() == Some(label) {
                    true => "disabled",
                    false => "enabled",
                };
                let (a, b) = (disabled(COORDINATOR), disabled(RUNNER));
                let list = format!(
                    "\tdisabled services = {{\n\t\t\"x.dev.diwork.runner\" => disabled\n\
                     \t\t\"{COORDINATOR}\" => {a}\n\t\t\"{RUNNER}\" => {b}\n\t}}"
                );
                reply(0, &list)
            }
            ["bootout", target] => {
                let job = jobs.get_mut(target.strip_prefix("gui/1/").unwrap());
                let job = job.expect("it is not loaded");
                // Otherwise its number may belong to somebody else.
                if job.child.try_wait().unwrap().is_none() {
                    send_signal(&job.child, SIGTERM);
                }
                job.leaving = Some(Instant::now());
                reply(0, "")
            }
            ["bootstrap", "gui/1", _] if self.refuses.get() > 0 => {
                self.refuses.set(self.refuses.get() - 1);
                reply(5, "Bootstrap failed: 5: Input/output error")
            }
            ["bootstrap", "gui/1", path] => {
                let list = property_list(Path::new(path));
                let text = |key: &str| list[key].as_str().unwrap().to_string();
                assert!(!jobs.contains_key(&text("Label")), "it is still there");
                let args = list["ProgramArguments"].as_array().unwrap();
                let mut args = args.iter().map(|a| a.as_str().unwrap());
                let mut command = self.place.command(args.next().unwrap());
                command.args(args);
                if let Some(script) = self.instead.get().filter(|_| text("Label") == RUNNER) {
                    command = self.place.command("sh");
                    command.args(["-c", script]);
                }
                let open = |path| File::options().append(true).open(path).unwrap();
                command
                    .env("DIWORK_TEST_PROCS", self.place.path("procs.json"))
                    .stdout(open(text("StandardOutPath")))
                    .stderr(open(text("StandardErrorPath")));
                let mut child = command.spawn().unwrap();
                if self.instead.get().is_some() {
                    // A test of a failure does not depend on how long this takes.
                    match text("Label") == RUNNER {
                        true => drop(wait(&mut child)),
                        false => eventually("a coordinator", || {
                            UnixStream::connect(self.place.path("state/diwork.sock")).ok()
                        })
                        .shutdown(Shutdown::Both)
                        .unwrap(),
                    }
                }
                let job = Job {
                    child,
                    leaving: None,
                };
                jobs.insert(text("Label"), job);
                reply(0, "")
            }
            _ => panic!("launchctl {args:?}"),
        }
    }

    fn act(&self, install: bool, force: bool) -> Result<(), String> {
        let place = self.place;
        let mac = Mac {
            exe: binary().into(),
            bin: place.path("home/.local/bin"),
            agents: place.path("home/Library/LaunchAgents"),
            config: place.path("config"),
            state: place.path("state"),
            domain: "gui/1".into(),
            default_config: &|| {
                // At this moment everything else is written, but not in place yet.
                if self.blocks_runner_list.get() {
                    let list = place.path("home/Library/LaunchAgents/dev.diwork.runner.plist");
                    std::fs::create_dir(list).unwrap();
                }
                self.defaults.set(self.defaults.get() + 1);
                default_config("New-Box.example", 12, false)
            },
            online_within: match self.instead.get() {
                // It has already ended.
                Some(_) => Duration::ZERO,
                None => Duration::from_secs(30),
            },
            launchctl: &|args| self.launchctl(args),
            tell: &|text| *self.told.borrow_mut() += &format!("{text}\n"),
        };
        self.calls.borrow_mut().clear();
        self.told.borrow_mut().clear();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let done = runtime.block_on(async {
            match install {
                true => mac.install(force).await,
                false => mac.uninstall(force).await,
            }
        });
        done.map_err(|e| format!("{e:#}"))
    }

    fn install(&self) -> Result<(), String> {
        self.act(true, false)
    }

    fn uninstall(&self) -> Result<(), String> {
        self.act(false, false)
    }

    /// The calls that change something.
    fn changes(&self) -> Vec<String> {
        let calls = self.calls.borrow();
        let changes = calls.iter().filter(|c| !c.starts_with("print"));
        let first_two = |c: &String| {
            let words: Vec<_> = c.split(['/', ' ']).collect();
            format!("{} {}", words[0], words.last().unwrap())
        };
        changes.map(first_two).collect()
    }
}

impl Drop for Launchd<'_> {
    fn drop(&mut self) {
        for job in self.jobs.get_mut().values_mut() {
            let _ = job.child.kill();
            let _ = job.child.wait();
        }
    }
}

fn property_list(path: &Path) -> Value {
    let mut plutil = Command::new("plutil");
    plutil.args(["-convert", "json", "-o", "-"]).arg(path);
    let output = plutil.stderr(Stdio::inherit()).output().unwrap();
    serde_json::from_slice(&output.stdout).unwrap()
}

fn mode(path: impl AsRef<Path>) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// Every file below `dir` but those of the services themselves.
fn files(dir: PathBuf) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten() {
        let entry = entry.unwrap();
        match entry.file_type().unwrap().is_dir() {
            true => found.extend(files(entry.path())),
            false => found.push(entry.file_name().into_string().unwrap()),
        }
    }
    found.sort();
    found
}

const INSTALLED: [&str; 3] = [
    "dev.diwork.coordinator.plist",
    "dev.diwork.runner.plist",
    "diwork",
];
const START: [&str; 2] = [
    "bootstrap dev.diwork.coordinator.plist",
    "bootstrap dev.diwork.runner.plist",
];

#[test]
fn a_new_installation_is_complete_and_works() {
    let place = Place::new();
    let config = place.path("config/runner.toml");
    std::fs::remove_file(&config).unwrap();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    assert_eq!(launchd.changes(), START);
    assert_eq!(files(place.path("home")), INSTALLED);
    assert_eq!(files(place.path("config")), ["runner.toml"]);
    assert_eq!(mode(place.path("home/.local/bin/diwork")), 0o755);
    assert_eq!(mode(&config), 0o600);
    assert_eq!(mode(place.path("state")), 0o700);
    for log in ["coordinator.log", "runner.log"] {
        assert_eq!(mode(place.path("state").join(log)), 0o600);
    }
    let loaded = load_runner(&config).unwrap();
    assert_eq!((loaded.name.as_str(), loaded.slots), ("new-box", 6));
    let told = launchd.told.borrow().clone();
    assert!(told.contains("new-box is online with 6 slots"), "{told}");
    assert!(told.contains(config.to_str().unwrap()), "{told}");
    let ended = place.run("echo works").end();
    assert_eq!((ended.code, ended.out()), (Some(0), "works\n"));
}

#[test]
fn install_never_overwrites_an_existing_runner_toml() {
    let place = Place::new();
    let config = place.path("config/runner.toml");
    let before = std::fs::read(&config).unwrap();
    let modified = || std::fs::metadata(&config).unwrap().modified().unwrap();
    let time = modified();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    launchd.install().unwrap();
    assert_eq!(std::fs::read(&config).unwrap(), before);
    assert_eq!(modified(), time);
    // Looking for Xcode takes a while.
    assert_eq!(launchd.defaults.get(), 0);
}

#[test]
fn an_update_replaces_the_binary_and_waits_for_the_old_services_to_go() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    let binary = place.path("home/.local/bin/diwork");
    let old = File::open(&binary).unwrap();
    launchd.install().unwrap();
    let expected = [
        "bootout dev.diwork.runner",
        "bootout dev.diwork.coordinator",
        START[0],
        START[1],
    ];
    assert_eq!(launchd.changes(), expected);
    // Writing into the file of a running program would kill it.
    let inode = std::fs::metadata(&binary).unwrap().ino();
    assert_ne!(old.metadata().unwrap().ino(), inode);
    assert_eq!(files(place.path("home")), INSTALLED);
}

#[test]
fn active_runs_are_named_and_only_ended_by_force() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    let mut client = place.run(WAIT_FOR_GO);
    let run = place.until_state("running")["run"].clone();
    let run = run.as_str().unwrap();
    let list = place.path("home/Library/LaunchAgents/dev.diwork.runner.plist");
    std::fs::write(&list, "as it was").unwrap();

    for refused in [launchd.install(), launchd.uninstall()] {
        let refused = refused.unwrap_err();
        assert!(
            refused.contains(run) && refused.contains("--force"),
            "{refused}"
        );
        assert_eq!(launchd.changes(), Vec::<String>::new());
    }
    assert!(client.is_running());
    assert_eq!(std::fs::read(&list).unwrap(), b"as it was");
    assert_eq!(files(place.path("home")), INSTALLED);

    launchd.act(true, true).unwrap();
    assert!(launchd.told.borrow().contains(run));
    client.end().failed_with("the runner was stopped");
}

#[test]
fn nothing_is_changed_when_something_is_wrong_from_the_start() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    let refused = |what: &str| {
        let error = launchd.install().unwrap_err();
        assert!(error.contains(what), "{error}");
        assert_eq!(launchd.changes(), Vec::<String>::new());
        assert_eq!(files(place.path("home")), Vec::<String>::new());
    };
    launchd.session.set(false);
    refused("login session");
    launchd.session.set(true);

    let config = place.path("config/runner.toml");
    let good = std::fs::read(&config).unwrap();
    std::fs::write(&config, "name = \"box\"\nslotz = 8\n").unwrap();
    refused("slotz");
    assert_eq!(
        std::fs::read(&config).unwrap(),
        b"name = \"box\"\nslotz = 8\n"
    );
    std::fs::write(
        &config,
        "name = \"box\"\nslots = 8\ncoordinator = \"x:1\"\n",
    )
    .unwrap();
    refused("not supported yet");
    // A link to a file that is not there is somebody's configuration as well.
    std::fs::remove_file(&config).unwrap();
    std::os::unix::fs::symlink("elsewhere", &config).unwrap();
    refused("runner.toml");
    std::fs::remove_file(&config).unwrap();
    std::fs::write(&config, good).unwrap();

    launchd.disabled.set(Some(RUNNER));
    refused("launchctl enable gui/1/dev.diwork.runner");
    launchd.disabled.set(None);

    let agents = place.path("home/Library/LaunchAgents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::set_permissions(&agents, PermissionsExt::from_mode(0o500)).unwrap();
    refused("LaunchAgents");
    std::fs::set_permissions(&agents, PermissionsExt::from_mode(0o700)).unwrap();

    place.start("coordinator");
    refused("not started by launchd");
}

#[test]
fn a_program_of_somebody_else_is_neither_replaced_nor_removed() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    let binary = place.path("home/.local/bin/diwork");
    std::fs::create_dir_all(binary.parent().unwrap()).unwrap();
    let untouched = |launchd: &Launchd, installed: bool| {
        let error = launchd.install().unwrap_err();
        assert!(error.contains(binary.to_str().unwrap()), "{error}");
        assert_eq!(launchd.changes(), Vec::<String>::new());
        launchd.uninstall().unwrap();
        let told = launchd.told.borrow().clone();
        assert!(
            told.contains(&format!("{} stays", binary.display())),
            "{told}"
        );
        assert_eq!(launchd.changes().is_empty(), !installed);
        assert_eq!(std::fs::read(&binary).unwrap(), b"another program");
    };
    std::fs::write(&binary, "another program").unwrap();
    untouched(&launchd, false);

    // We never make a link, so it is not ours even beside our services.
    std::fs::remove_file(&binary).unwrap();
    launchd.install().unwrap();
    std::fs::remove_file(&binary).unwrap();
    std::fs::write(place.path("other"), "another program").unwrap();
    std::os::unix::fs::symlink(place.path("other"), &binary).unwrap();
    untouched(&launchd, true);
    assert!(binary.is_symlink());
}

#[test]
fn an_uninstall_that_failed_half_way_can_be_repeated() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    let bin = place.path("home/.local/bin");
    std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o500)).unwrap();
    assert!(launchd.uninstall().is_err());
    assert_eq!(files(place.path("home")), INSTALLED);
    std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o700)).unwrap();
    launchd.uninstall().unwrap();
    assert_eq!(files(place.path("home")), Vec::<String>::new());
}

#[test]
fn it_is_said_when_only_some_files_were_replaced() {
    let place = Place::new();
    std::fs::remove_file(place.path("config/runner.toml")).unwrap();
    let launchd = Launchd::new(&place);
    launchd.blocks_runner_list.set(true);
    let error = launchd.install().unwrap_err();
    assert!(
        error.contains("some files may already be replaced"),
        "{error}"
    );
    assert!(error.contains("dev.diwork.runner.plist"), "{error}");
    assert_eq!(launchd.changes(), Vec::<String>::new());
    let list = place.path("home/Library/LaunchAgents/dev.diwork.runner.plist");
    std::fs::remove_dir(list).unwrap();
    launchd.install().unwrap();
    assert_eq!(files(place.path("home")), INSTALLED);
}

#[test]
fn what_a_killed_installation_left_is_removed() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    let mut ended = Command::new("true").spawn().unwrap();
    ended.wait().unwrap();
    let left = place.path(&format!("home/.local/bin/.diwork.{}.new", ended.id()));
    std::fs::write(&left, "").unwrap();
    launchd.install().unwrap();
    assert!(!left.exists());
    std::fs::write(&left, "").unwrap();
    launchd.uninstall().unwrap();
    assert!(!left.exists());
}

#[test]
fn bootstrap_is_tried_again_for_a_while() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.refuses.set(3);
    launchd.install().unwrap();
    assert_eq!(launchd.uninstall(), Ok(()));
    launchd.refuses.set(u32::MAX);
    let error = launchd.install().unwrap_err();
    assert!(error.contains("Input/output error"), "{error}");
    assert!(error.contains("diwork runner uninstall"), "{error}");
}

#[test]
fn a_service_that_does_not_work_is_reported_with_its_log() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    std::fs::write(place.path("state/runner.log"), "diwork: long ago\n").unwrap();
    launchd.instead.set(Some("exit 1"));
    let error = launchd.install().unwrap_err();
    assert!(error.contains("box has not connected"), "{error}");
    assert!(!error.contains("long ago"), "{error}");
    launchd
        .instead
        .set(Some("echo 'diwork: no luck' >&2; exit 1"));
    let error = launchd.install().unwrap_err();
    let log = place.path("state/runner.log");
    for part in ["diwork: no luck", log.to_str().unwrap()] {
        assert!(error.contains(part), "{error}");
    }
}

#[test]
fn uninstall_leaves_configuration_and_state() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install().unwrap();
    launchd.uninstall().unwrap();
    let expected = [
        "bootout dev.diwork.runner",
        "bootout dev.diwork.coordinator",
    ];
    assert_eq!(launchd.changes(), expected);
    assert_eq!(files(place.path("home")), Vec::<String>::new());
    assert!(place.path("config/runner.toml").exists());
    assert!(place.path("state/diwork.db").exists());
    let told = launchd.told.borrow().clone();
    for dir in ["config", "state"] {
        assert!(told.contains(place.path(dir).to_str().unwrap()), "{told}");
    }
    launchd.uninstall().unwrap();
    assert_eq!(launchd.changes(), Vec::<String>::new());
}

#[test]
fn a_service_starts_a_new_log_when_the_old_one_is_large() {
    let place = Place::new();
    let log = place.path("state/runner.log");
    let mut file = File::options()
        .create(true)
        .append(true)
        .open(&log)
        .unwrap();
    file.write_all(&vec![b'x'; 10 * 1024 * 1024 + 1]).unwrap();
    let mut runner = place.diwork();
    runner.args(["daemon", "runner"]);
    runner.env("DIWORK_TEST_PROCS", place.path("procs.json"));
    // Without a coordinator it has something to say.
    runner.stderr(file.try_clone().unwrap());
    let runner = Client::start_with_stderr(runner, file.into());
    eventually("a new log", || {
        let text = std::fs::read_to_string(&log).ok()?;
        (text.starts_with("diwork: ") && text.len() < 10_000).then_some(())
    });
    assert_eq!(mode(&log), 0o600);
    let old = std::fs::metadata(place.path("state/runner.log.1")).unwrap();
    assert_eq!(old.len(), 10 * 1024 * 1024 + 1);
    drop(runner);
}

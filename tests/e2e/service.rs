//! Installing the services, with the real binary but without launchd: a fake
//! starts and ends what the property lists say. Nothing here may ever reach the
//! real launchctl or the real directories.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::time::{Duration, Instant};

use diwork::config::load_runner;
use diwork::service::Service::{Coordinator, Runner};
use diwork::service::{
    Cancelled, Interrupt, Machine, Manager, Peer, Reply, Service, Terminal, Ui, default_config,
    listen,
};
use libc::{SIGINT, SIGKILL, SIGTERM};
use serde_json::{Value, json};

use super::WAIT_FOR_GO;
use super::harness::{Client, Place, binary, eventually, runner_toml, send_signal, wait};

/// What the fake takes at least to end a service after `bootout` has returned.
const LINGERS: Duration = Duration::from_millis(300);

struct Job {
    child: Child,
    program: String,
    started: std::time::SystemTime,
    leaving: Option<Instant>,
}

/// What happens when the installer says this for the first time.
type Hook<'a> = (&'static str, Box<dyn Fn() + 'a>);

/// Stands in for launchd and for the user.
struct Launchd<'a> {
    place: &'a Place,
    /// The program that is started to install something.
    exe: RefCell<PathBuf>,
    /// Calls of launchctl and what the user sees, in their order.
    trace: RefCell<Vec<String>>,
    jobs: RefCell<BTreeMap<String, Job>>,
    /// How many times a default configuration was made.
    defaults: Cell<u32>,
    /// What the user chooses, if there is a terminal.
    answer: Cell<Option<Option<usize>>>,
    hook: RefCell<Option<Hook<'a>>>,
    interrupt: Cell<&'static Interrupt>,
    session: Cell<bool>,
    /// How many times `bootstrap` fails from now on.
    refuses: Cell<u32>,
    /// `bootout` fails and ends nothing.
    keeps: Cell<bool>,
    /// `bootout` has to kill what no longer answers, as launchd does in the end.
    kills: Cell<bool>,
    /// `print` fails for this service, and says neither that it is there nor that it
    /// is not.
    unclear: Rc<Cell<Option<Service>>>,
    /// The service that somebody has disabled.
    disabled: Cell<Option<Service>>,
    /// Runs this instead of the runner.
    instead: Cell<Option<&'static str>>,
    /// Services that start from now on claim to be of this version.
    version: Cell<Option<&'static str>>,
    /// Other machines in the network.
    peers: RefCell<Vec<Peer>>,
}

impl Ui for Launchd<'_> {
    fn begin(&self, title: &str) {
        self.note(format!("begin {title}"));
    }

    fn step(&self, doing: &str) {
        self.note(format!("step {doing}"));
        self.run_hook(doing);
    }

    fn done(&self, what: &str) {
        self.note(format!("done {what}"));
    }

    fn tell(&self, text: &str) {
        self.note(format!("tell {text}"));
        self.run_hook(text);
    }

    fn can_ask(&self) -> bool {
        self.answer.get().is_some()
    }

    fn choose(
        &self,
        question: &str,
        options: &[(String, String)],
    ) -> anyhow::Result<Option<usize>> {
        self.note(format!("choose {question} {options:?}"));
        Ok(self.answer.get().unwrap())
    }

    fn finish(&self, text: &str) {
        self.note(format!("finish {text}"));
    }

    fn fail(&self, _: &str) {
        panic!("this is up to whoever has called");
    }
}

impl<'a> Launchd<'a> {
    fn new(place: &'a Place) -> Launchd<'a> {
        Launchd {
            place,
            exe: RefCell::new(binary().into()),
            trace: RefCell::default(),
            jobs: RefCell::default(),
            defaults: Cell::default(),
            answer: Cell::new(None),
            hook: RefCell::default(),
            interrupt: Cell::new(uninterrupted()),
            session: Cell::new(true),
            refuses: Cell::new(0),
            keeps: Cell::new(false),
            kills: Cell::new(false),
            unclear: Rc::default(),
            disabled: Cell::new(None),
            instead: Cell::new(None),
            version: Cell::new(None),
            peers: RefCell::default(),
        }
    }

    /// With both services installed.
    fn installed(place: &'a Place) -> Launchd<'a> {
        let launchd = Launchd::new(place);
        launchd.install(Coordinator).unwrap();
        launchd.install(Runner).unwrap();
        launchd
    }

    /// Waiting asks the same again and again, so that is noted once.
    fn note(&self, what: String) {
        let mut trace = self.trace.borrow_mut();
        if trace.last() != Some(&what) {
            trace.push(what);
        }
    }

    fn run_hook(&self, text: &str) {
        let is_it = |hook: &mut Hook| text.starts_with(hook.0);
        let hook = self.hook.borrow_mut().take_if(is_it);
        if let Some((_, hook)) = hook {
            hook();
        }
    }

    fn told(&self) -> String {
        self.trace.borrow().join("\n")
    }

    fn launchctl(&self, args: &[&str]) -> io::Result<Reply> {
        let reply = |code, text: &str| {
            Ok(Reply {
                code,
                text: text.into(),
            })
        };
        let list_dir = format!("{}/", self.agents().display());
        self.note(format!(
            "launchctl {}",
            args.join(" ").replace(&list_dir, "")
        ));
        let mut jobs = self.jobs.borrow_mut();
        jobs.retain(|_, job| {
            let lingers = job.leaving.is_none_or(|since| since.elapsed() < LINGERS);
            lingers || job.child.try_wait().unwrap().is_none()
        });
        match args {
            ["print", "gui/1"] if self.session.get() => reply(0, ""),
            ["print", "gui/1"] => reply(112, "Could not find domain"),
            ["print", target]
                if self
                    .unclear
                    .get()
                    .is_some_and(|s| target.ends_with(s.label())) =>
            {
                reply(1, "no luck")
            }
            ["print", target] => match jobs.get(target.strip_prefix("gui/1/").unwrap()) {
                Some(job) => reply(0, &format!("x = {{\n\tprogram = {}\n}}", job.program)),
                None => reply(113, "Could not find service"),
            },
            ["print-disabled", "gui/1"] => {
                let line = |service: Service| {
                    let is_disabled = self.disabled.get() == Some(service);
                    let state = if is_disabled { "disabled" } else { "enabled" };
                    format!("\t\t\"{}\" => {state}\n", service.label())
                };
                let list = format!(
                    "\tdisabled services = {{\n\t\t\"x.dev.diwork.runner\" => disabled\n{}{}\t}}",
                    line(Coordinator),
                    line(Runner)
                );
                reply(0, &list)
            }
            ["bootout", _] if self.keeps.get() => {
                // As when the call itself does not work, which ends sooner than waiting.
                Err(io::Error::other("no luck"))
            }
            ["bootout", target] => {
                let job = jobs.get_mut(target.strip_prefix("gui/1/").unwrap());
                let job = job.expect("it is not loaded");
                // Otherwise its number may belong to somebody else.
                if job.child.try_wait().unwrap().is_none() {
                    let kills = self.kills.get();
                    send_signal(&job.child, if kills { SIGKILL } else { SIGTERM });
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
                let label = text("Label");
                assert!(!jobs.contains_key(&label), "it is still there");
                let args = list["ProgramArguments"].as_array().unwrap();
                let mut args = args.iter().map(|a| a.as_str().unwrap());
                let program = args.next().unwrap();
                let mut command = self.place.command(program);
                command.args(args);
                let instead = self.instead.get().filter(|_| label == Runner.label());
                if let Some(script) = instead {
                    command = self.place.command("sh");
                    command.args(["-c", script]);
                }
                let open = |path| File::options().append(true).open(path).unwrap();
                command
                    .env("DIWORK_TEST_PROCS", self.place.path("procs.json"))
                    .stdout(open(text("StandardOutPath")))
                    .stderr(open(text("StandardErrorPath")));
                if let Some(version) = self.version.get() {
                    command.env("DIWORK_TEST_VERSION", version);
                }
                let mut child = command.spawn().unwrap();
                if self.instead.get().is_some() {
                    // A test of a failure does not depend on how long this takes.
                    match instead {
                        Some(_) => drop(wait(&mut child)),
                        None => eventually("a coordinator", || {
                            UnixStream::connect(self.place.path("state/diwork.sock")).ok()
                        })
                        .shutdown(Shutdown::Both)
                        .unwrap(),
                    }
                }
                let job = Job {
                    child,
                    program: program.into(),
                    started: std::time::SystemTime::now(),
                    leaving: None,
                };
                jobs.insert(label, job);
                reply(0, "")
            }
            _ => panic!("launchctl {args:?}"),
        }
    }

    fn agents(&self) -> PathBuf {
        self.place.path("home/Library/LaunchAgents")
    }

    /// Where a copy of the program goes.
    fn copy(&self) -> PathBuf {
        self.place.path("home/.local/bin/diwork")
    }

    fn list(&self, service: Service) -> PathBuf {
        self.agents().join(format!("{}.plist", service.label()))
    }

    /// The program in a property list.
    fn program(&self, service: Service) -> PathBuf {
        let list = property_list(&self.list(service));
        list["ProgramArguments"][0].as_str().unwrap().into()
    }

    fn act(&self, act: impl AsyncFnOnce(&Machine<'_>) -> anyhow::Result<()>) -> anyhow::Result<()> {
        self.act_with(self, self.interrupt.get(), act)
    }

    fn act_with(
        &self,
        ui: &dyn Ui,
        interrupt: &Interrupt,
        act: impl AsyncFnOnce(&Machine<'_>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let place = self.place;
        let mac = Machine {
            exe: self.exe.borrow().clone(),
            bin: place.path("home/.local/bin"),
            manager: Manager::Launchd,
            agents: self.agents(),
            config: place.path("config"),
            state: place.path("state"),
            domain: "gui/1".into(),
            host: "new-box".into(),
            path: "/bin".into(),
            user: "me".into(),
            peers: &|| self.peers.borrow().clone(),
            default_config: &|coordinator, ssh| {
                self.defaults.set(self.defaults.get() + 1);
                default_config(coordinator, ssh, "New-Box.example", 12, &["macos"])
            },
            online_within: match self.instead.get() {
                // It has already ended.
                Some(_) => Duration::ZERO,
                None => Duration::from_secs(30),
            },
            control: &|args| self.launchctl(args),
            ui,
            interrupt,
        };
        self.trace.borrow_mut().clear();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(act(&mac))
    }

    fn install(&self, service: Service) -> Result<(), String> {
        self.install_with(service, false)
    }

    fn install_with(&self, service: Service, force: bool) -> Result<(), String> {
        match service {
            Coordinator => said(self.act(async |mac| mac.install_coordinator(None, force).await)),
            Runner => self.install_runner(Some("local"), force),
        }
    }

    fn install_runner(&self, coordinator: Option<&str>, force: bool) -> Result<(), String> {
        said(self.act(async |mac| mac.install_runner(coordinator, force).await))
    }

    /// An installation that is killed when it says this for the first time.
    fn install_killed_at(&self, service: Service, moment: &'static str) {
        self.hook
            .replace(Some((moment, Box::new(|| panic!("killed on purpose")))));
        let install = std::panic::AssertUnwindSafe(|| self.install(service));
        assert!(std::panic::catch_unwind(install).is_err(), "{moment}");
    }

    /// What is written down in the state directory.
    fn record(&self) -> Value {
        let text = std::fs::read(self.place.path("state/install.json")).unwrap();
        serde_json::from_slice(&text).unwrap()
    }

    fn uninstall(&self, service: Service) -> Result<(), String> {
        self.uninstall_with(service, false)
    }

    fn uninstall_with(&self, service: Service, force: bool) -> Result<(), String> {
        said(self.act(async |mac| mac.uninstall(service, force).await))
    }

    /// The calls that change something.
    fn changes(&self) -> Vec<String> {
        let trace = self.trace.borrow();
        let calls = trace.iter().filter_map(|c| c.strip_prefix("launchctl "));
        let changes = calls.filter(|c| !c.starts_with("print"));
        let first_two = |c: &str| {
            let words: Vec<_> = c.split(['/', ' ']).collect();
            format!("{} {}", words[0], words.last().unwrap())
        };
        changes.map(first_two).collect()
    }

    /// Whether it is the same process as before.
    fn pid(&self, service: Service) -> u32 {
        self.jobs.borrow()[service.label()].child.id()
    }

    fn stop_coordinator(&self) {
        let target = format!("gui/1/{}", Coordinator.label());
        self.launchctl(&["bootout", &target]).unwrap();
        eventually("the end of the coordinator", || {
            let gone = self.launchctl(&["print", &target]).unwrap().code == 113;
            gone.then_some(())
        });
    }

    /// Starts a service again, which then claims to be of this version.
    fn relaunch(&self, service: Service, version: &'static str) {
        let target = format!("gui/1/{}", service.label());
        self.launchctl(&["bootout", &target]).unwrap();
        eventually("the end of a service", || {
            let gone = self.launchctl(&["print", &target]).unwrap().code == 113;
            gone.then_some(())
        });
        self.version.set(Some(version));
        let list = self.list(service);
        self.launchctl(&["bootstrap", "gui/1", list.to_str().unwrap()])
            .unwrap();
        self.version.set(None);
        eventually("that version", || {
            if UnixStream::connect(self.place.path("state/diwork.sock")).is_err() {
                return None;
            }
            let status = self.place.ask(json!({"type": "status"}));
            let runner = &status["runners"][0];
            let seen = match service {
                Coordinator => &status["version"],
                Runner => &runner["version"],
            };
            (*seen == version && runner["online"] == true).then_some(())
        });
    }

    fn is_draining(&self) -> bool {
        self.place.ask(json!({"type": "status"}))["runners"][0]["draining"] == true
    }

    fn drain(&self, on: bool) {
        let drain = json!({"type": "drain", "runner": "box", "on": on});
        assert_eq!(self.place.ask(drain)["type"], "ok");
    }
}

fn uninterrupted() -> &'static Interrupt {
    Box::leak(Box::new(Interrupt::new()))
}

fn said(done: anyhow::Result<()>) -> Result<(), String> {
    done.map_err(|e| format!("{e:#}"))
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
const NOTHING: [&str; 0] = [];
const OUT_RUNNER: &str = "bootout dev.diwork.runner";
const OUT_COORDINATOR: &str = "bootout dev.diwork.coordinator";
const UP_RUNNER: &str = "bootstrap dev.diwork.runner.plist";
const UP_COORDINATOR: &str = "bootstrap dev.diwork.coordinator.plist";
const RESTART: [&str; 4] = [OUT_RUNNER, OUT_COORDINATOR, UP_COORDINATOR, UP_RUNNER];

#[test]
fn a_new_installation_is_complete_and_works() {
    let place = Place::new();
    let config = place.path("config/runner.toml");
    std::fs::remove_file(&config).unwrap();
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [UP_COORDINATOR]);
    assert_eq!(files(place.path("home")), [INSTALLED[0], INSTALLED[2]]);
    // It does without a runner and its configuration.
    assert_eq!(files(place.path("config")), NOTHING);
    assert!(launchd.told().contains("diwork runner install"));
    let ended = place.client(["status"]).end();
    assert_eq!((ended.code, ended.err()), (Some(0), ""));

    launchd.install(Runner).unwrap();
    assert_eq!(launchd.changes(), [UP_RUNNER]);
    assert_eq!(files(place.path("home")), INSTALLED);
    assert_eq!(files(place.path("config")), ["runner.toml"]);
    assert_eq!(mode(launchd.copy()), 0o755);
    assert_eq!(mode(&config), 0o600);
    assert_eq!(mode(place.path("state")), 0o700);
    for file in ["coordinator.log", "runner.log", "install.json"] {
        assert_eq!(mode(place.path("state").join(file)), 0o600);
    }
    let loaded = load_runner(&config).unwrap();
    assert_eq!((loaded.name.as_str(), loaded.slots), ("new-box", 6));
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(text.contains("\ncoordinator = \"unix\"\n"), "{text}");
    let told = launchd.told();
    assert!(told.contains("new-box is online with 6 slots"), "{told}");
    assert!(told.contains(config.to_str().unwrap()), "{told}");
    assert!(told.contains("is not on your PATH"), "{told}");
    let ended = place.run("echo works").end();
    assert_eq!((ended.code, ended.out()), (Some(0), "works\n"));
}

/// The real installation can be checked against this. `launchctl print` alone changes
/// nothing.
#[test]
fn the_steps_of_an_installation_have_this_order() {
    let place = Place::new();
    std::fs::remove_file(place.path("config/runner.toml")).unwrap();
    let launchd = Launchd::new(&place);
    let trace = |launchd: &Launchd| {
        let dir = place.path("").display().to_string();
        let version = env!("CARGO_PKG_VERSION");
        let told = launchd.told().replace(&dir, "~/").replace(version, "X");
        told.lines().map(String::from).collect::<Vec<_>>()
    };
    let path_hint = "tell ~/home/.local/bin is not on your PATH. Add this line to the file that \
                     your shell reads at its start, for zsh ~/.zshrc: \
                     export PATH=\"$HOME/.local/bin:$PATH\"";
    launchd.install(Coordinator).unwrap();
    let expected = [
        "begin diwork coordinator install",
        "step checking this machine",
        "launchctl print gui/1",
        "launchctl print-disabled gui/1",
        "launchctl print gui/1/dev.diwork.coordinator",
        "launchctl print gui/1/dev.diwork.runner",
        "done the files are in place",
        "step stopping the coordinator",
        "launchctl print gui/1/dev.diwork.coordinator",
        "step starting the coordinator",
        "launchctl bootstrap gui/1 dev.diwork.coordinator.plist",
        "done the coordinator is running",
        "launchctl print gui/1/dev.diwork.runner",
        "tell the logs are in ~/state",
        path_hint,
        "launchctl print gui/1/dev.diwork.runner",
        "tell to run commands on this machine as well: diwork runner install",
        "finish the coordinator of diwork X is installed",
    ];
    assert_eq!(trace(&launchd), expected);

    launchd.answer.set(Some(Some(0)));
    launchd.install_runner(None, false).unwrap();
    let expected = [
        "begin diwork runner install",
        "step checking this machine",
        "launchctl print gui/1",
        "launchctl print-disabled gui/1",
        "launchctl print gui/1/dev.diwork.runner",
        "step looking for coordinators",
        "done found 1 coordinator",
        "choose Which coordinator does this runner belong to? \
         [(\"new-box, this machine\", \"unix\")]",
        "launchctl print gui/1/dev.diwork.coordinator",
        "launchctl print gui/1/dev.diwork.runner",
        "done the files are in place",
        "step stopping the runner",
        "launchctl print gui/1/dev.diwork.runner",
        "step starting the runner",
        "launchctl bootstrap gui/1 dev.diwork.runner.plist",
        "done the runner new-box is online with 6 slots",
        "tell the settings of this machine are new, have a look at ~/config/runner.toml",
        "tell the logs are in ~/state",
        path_hint,
        "finish the runner of diwork X is installed",
    ];
    assert_eq!(trace(&launchd), expected);

    // An update by another program, which both of them use.
    another_program(&launchd);
    launchd.install_runner(None, false).unwrap();
    let expected = [
        "begin diwork runner install",
        "step checking this machine",
        "launchctl print gui/1",
        "launchctl print-disabled gui/1",
        "launchctl print gui/1/dev.diwork.runner",
        "step looking for coordinators",
        "done the coordinator on this machine answers",
        "launchctl print gui/1/dev.diwork.coordinator",
        "launchctl print-disabled gui/1",
        "launchctl print gui/1/dev.diwork.coordinator",
        "launchctl print gui/1/dev.diwork.runner",
        "done the files are in place",
        "step stopping the runner",
        "launchctl print gui/1/dev.diwork.runner",
        "launchctl bootout gui/1/dev.diwork.runner",
        "launchctl print gui/1/dev.diwork.runner",
        "step stopping the coordinator",
        "launchctl print gui/1/dev.diwork.coordinator",
        "launchctl bootout gui/1/dev.diwork.coordinator",
        "launchctl print gui/1/dev.diwork.coordinator",
        "step starting the coordinator",
        "launchctl bootstrap gui/1 dev.diwork.coordinator.plist",
        "done the coordinator is running",
        "step starting the runner",
        "launchctl bootstrap gui/1 dev.diwork.runner.plist",
        "done the runner new-box is online with 6 slots",
        "tell the coordinator was restarted too, because its program was replaced",
        "tell the settings of this machine are as they were in ~/config/runner.toml",
        "tell the logs are in ~/state",
        path_hint,
        "finish the runner of diwork X is installed",
    ];
    assert_eq!(trace(&launchd), expected);
}

/// The next installation is started from a program with other content, which works as
/// well.
fn another_program(launchd: &Launchd) {
    let dir = launchd.place.path("target");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("CACHEDIR.TAG"), "# created by cargo\n").unwrap();
    let exe = dir.join("diwork");
    let mut program = std::fs::read(binary()).unwrap();
    // Behind the end, where nobody looks.
    program.push(0);
    std::fs::write(&exe, program).unwrap();
    std::fs::set_permissions(&exe, PermissionsExt::from_mode(0o755)).unwrap();
    launchd.exe.replace(exe);
}

#[test]
fn install_never_overwrites_an_existing_runner_toml() {
    let place = Place::new();
    let config = place.path("config/runner.toml");
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.insert_str(0, "# mine\ncoordinator = 'unix' # here\n");
    std::fs::write(&config, &text).unwrap();
    let state = || {
        let file = std::fs::metadata(&config).unwrap();
        (file.ino(), file.modified().unwrap())
    };
    let before = state();
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    launchd.install(Runner).unwrap();
    // The stored choice is enough, with a terminal and without.
    launchd.install_runner(None, false).unwrap();
    launchd.answer.set(Some(None));
    launchd.install_runner(None, false).unwrap();
    assert_eq!(std::fs::read_to_string(&config).unwrap(), text);
    assert_eq!(state(), before);
    // Looking for Xcode takes a while.
    assert_eq!(launchd.defaults.get(), 0);
}

#[test]
fn only_the_coordinator_is_set_in_an_existing_runner_toml() {
    let place = Place::new();
    let config = place.path("config/runner.toml");
    // It may belong to a repository of settings.
    let real = place.path("dotfile");
    let before = std::fs::read_to_string(&config).unwrap();
    let before = format!("# mine\ncoordinator = \"x:1\"\n{before}");
    std::fs::write(&real, &before).unwrap();
    std::fs::set_permissions(&real, PermissionsExt::from_mode(0o640)).unwrap();
    std::fs::remove_file(&config).unwrap();
    symlink(&real, &config).unwrap();
    // One that was killed has written beside the real file.
    let mut killed = Command::new("true").spawn().unwrap();
    killed.wait().unwrap();
    let left = place.path(&format!(".dotfile.{}.new", killed.id()));
    std::fs::write(&left, "secret").unwrap();
    let launchd = Launchd::installed(&place);
    assert!(!left.exists());
    assert_eq!(
        std::fs::read_to_string(&real).unwrap(),
        before.replace("x:1", "unix")
    );
    assert!(config.is_symlink());
    assert_eq!(mode(&real), 0o640);
    assert!(launchd.told().contains("the coordinator was set in"));
    std::fs::write(&left, "secret").unwrap();
    launchd.uninstall(Runner).unwrap();
    assert!(!left.exists());
}

#[test]
fn a_runner_toml_without_a_coordinator_means_the_one_on_this_machine() {
    let place = Place::new();
    let config = place.path("config/runner.toml");
    let before = std::fs::read_to_string(&config).unwrap();
    assert!(!before.contains("coordinator"));
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    // As in a script, where nobody can be asked.
    launchd.install_runner(None, false).unwrap();
    assert!(!launchd.told().contains("choose"));
    launchd.install(Runner).unwrap();
    assert_eq!(std::fs::read_to_string(&config).unwrap(), before);
}

#[test]
fn an_edit_of_runner_toml_during_an_installation_is_not_lost() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let mut client = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let config = place.path("config/runner.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("coordinator = \"x:1\"\n{text}")).unwrap();
    let edited = format!("coordinator = \"x:1\"\n# just now\n{text}");
    let edit = {
        let (config, edited) = (config.clone(), edited.clone());
        move || std::fs::write(&config, &edited).unwrap()
    };
    // The last word before the first change.
    launchd.hook.replace(Some(("ending", Box::new(edit))));
    let error = launchd.install_with(Runner, true).unwrap_err();
    assert!(error.contains("was changed just now"), "{error}");
    assert!(launchd.hook.borrow().is_none());
    assert_eq!(launchd.changes(), NOTHING);
    assert_eq!(std::fs::read_to_string(&config).unwrap(), edited);
    assert!(client.is_running());
}

#[test]
fn status_says_why_nothing_starts_during_an_installation() {
    let place = Place::new();
    let seen = std::cell::RefCell::new(String::new());
    let launchd = Launchd::installed(&place);
    let look = || {
        seen.replace(place.client(["status"]).end().out().into());
    };
    launchd
        .hook
        .replace(Some(("stopping the runner", Box::new(look))));
    launchd.install(Runner).unwrap();
    let reason = "diwork is being updated or removed there";
    assert!(seen.borrow().contains(reason), "{}", seen.borrow());
    let after = place.client(["status"]).end();
    assert!(!after.out().contains(reason), "{after:?}");
}

#[test]
fn a_runner_that_was_out_of_sight_is_compared_when_it_is_back() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    launchd.relaunch(Runner, "0.0.9");
    launchd.stop_coordinator();
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [UP_COORDINATOR, OUT_RUNNER, UP_RUNNER]);
    let why = "the runner was restarted too, because it was diwork 0.0.9";
    assert!(launchd.told().contains(why));
    assert_eq!(place.client(["status"]).end().err(), "");

    launchd.relaunch(Runner, "99.0.0");
    launchd.stop_coordinator();
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [UP_COORDINATOR]);
    assert!(
        launchd
            .told()
            .contains("the runner is diwork 99.0.0, which is newer")
    );

    launchd.relaunch(Runner, "0.0.9");
    let client = place.run(&format!("{WAIT_FOR_GO}; exit 7"));
    place.until_state("running");
    launchd.stop_coordinator();
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [UP_COORDINATOR]);
    assert!(launchd.told().contains("the runner was not updated yet"));
    assert_eq!(launchd.record()["behind"], json!([Runner.label()]));
    place.go();
    assert_eq!(client.end().code, Some(7));
}

/// Makes this process look like a part of a run. The next runner would end it, and so
/// would the end of the test, so the file must never stay.
struct InsideARun(PathBuf);

impl InsideARun {
    fn new(place: &Place) -> InsideARun {
        let pid = std::process::id() as i32;
        let start = diwork::runner::procs::start_time(pid).unwrap();
        let runs = json!([{"run": "r-around", "pid": pid, "start": start, "owned": []}]);
        let file = place.path("state/runs.json");
        std::fs::write(&file, runs.to_string()).unwrap();
        InsideARun(file)
    }
}

impl Drop for InsideARun {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn an_old_runner_that_cannot_be_restarted_goes_on() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let is_left = |why: &str| {
        assert_eq!(launchd.changes(), [UP_COORDINATOR]);
        let told = launchd.told();
        for part in ["was not updated yet", why, "diwork runner install"] {
            assert!(told.contains(part), "{part}: {told}");
        }
        assert_eq!(launchd.record()["behind"], json!([Runner.label()]));
        assert_eq!(place.run("echo works").end().out(), "works\n");
    };
    launchd.relaunch(Runner, "0.0.9");
    launchd.stop_coordinator();
    // launchd would not start it again.
    launchd.disabled.set(Some(Runner));
    launchd.install(Coordinator).unwrap();
    is_left("launchctl enable gui/1/dev.diwork.runner");
    launchd.disabled.set(None);
    launchd.install(Runner).unwrap();
    both_run_this_version(&launchd);

    launchd.relaunch(Runner, "0.0.9");
    launchd.stop_coordinator();
    let inside = InsideARun::new(&place);
    let file = inside.0.clone();
    let never = Box::new(move || std::fs::remove_file(&file).unwrap());
    launchd.hook.replace(Some(("stopping the runner", never)));
    let done = launchd.install_with(Coordinator, true);
    drop(inside);
    done.unwrap();
    assert!(launchd.hook.take().is_some());
    is_left("inside r-around");

    launchd.install(Runner).unwrap();
    both_run_this_version(&launchd);

    // From the first moment at which a failure would come too late.
    let unclear = || {
        let state = launchd.unclear.clone();
        let fail = Box::new(move || state.set(Some(Runner)));
        launchd
            .hook
            .replace(Some(("starting the coordinator", fail)));
    };
    launchd.relaunch(Runner, "0.0.9");
    launchd.stop_coordinator();
    unclear();
    launchd.install(Coordinator).unwrap();
    is_left("launchctl print gui/1/dev.diwork.runner failed with 1: no luck");
    launchd.unclear.set(None);
    launchd.install(Runner).unwrap();
    both_run_this_version(&launchd);
    // Not even its list says that there is one.
    launchd.relaunch(Runner, "0.0.9");
    std::fs::remove_file(launchd.list(Runner)).unwrap();
    launchd.stop_coordinator();
    unclear();
    launchd.install(Coordinator).unwrap();
    is_left("launchctl print gui/1/dev.diwork.runner failed with 1: no luck");
    launchd.unclear.set(None);
    launchd.install(Runner).unwrap();
    both_run_this_version(&launchd);
}

fn both_run_this_version(launchd: &Launchd) {
    assert_eq!(launchd.record()["behind"], json!([]));
    assert_eq!(launchd.place.client(["status"]).end().err(), "");
}

#[test]
fn a_runner_needs_a_coordinator_that_answers() {
    let place = Place::new();
    std::fs::remove_file(place.path("config/runner.toml")).unwrap();
    let launchd = Launchd::new(&place);
    let refused = |given: Option<&str>, what: &str| {
        let error = launchd.install_runner(given, false).unwrap_err();
        assert!(error.contains(what), "{error}");
        assert_eq!(launchd.changes(), NOTHING);
        assert_eq!(files(place.path("home")), NOTHING);
        assert_eq!(files(place.path("config")), NOTHING);
    };
    let how = "To have one here: diwork coordinator install";
    refused(Some("local"), how);
    refused(Some("unix"), how);
    refused(None, "--coordinator local");
    refused(Some("a b"), "is not an address");
    refused(Some("127.0.0.1:1"), "diwork coordinator install --listen");
    launchd.answer.set(Some(Some(0)));
    refused(None, how);
    // Nobody listens on a socket that a killed one has left.
    drop(std::os::unix::net::UnixListener::bind(place.path("state/diwork.sock")).unwrap());
    refused(None, how);
    std::fs::remove_file(place.path("state/diwork.sock")).unwrap();

    place.start_with("coordinator", &[("DIWORK_TEST_VERSION", "0.0.9")]);
    refused(Some("local"), "started by hand and is 0.0.9");
    place.end("coordinator", SIGTERM);
    // One of the same version is good enough.
    place.start("coordinator");
    launchd.install_runner(None, false).unwrap();
    assert_eq!(files(place.path("home")), INSTALLED[1..]);
    assert!(launchd.told().contains("choose Which coordinator"));
}

#[test]
fn cancelling_before_the_first_change_leaves_everything_as_it_was() {
    let place = Place::new();
    std::fs::remove_file(place.path("config/runner.toml")).unwrap();
    place.start("coordinator");
    let state = files(place.path("state"));
    let launchd = Launchd::new(&place);
    let cancelled = |launchd: &Launchd| {
        let done = launchd.act(async |mac| mac.install_runner(None, false).await);
        let error = done.unwrap_err();
        assert_eq!(error.downcast_ref::<Cancelled>().unwrap().0, 128 + SIGINT);
        assert_eq!(launchd.changes(), NOTHING);
        assert_eq!(files(place.path("home")), NOTHING);
        assert!(!place.path("home/Library").exists());
        assert_eq!(files(place.path("config")), NOTHING);
        let mut now = files(place.path("state"));
        now.retain(|file| file != "install.lock");
        assert_eq!(now, state);
    };
    // Esc.
    launchd.answer.set(Some(None));
    cancelled(&launchd);
    launchd.answer.set(Some(Some(0)));
    launchd.interrupt.get().tell(SIGINT);
    cancelled(&launchd);

    // Too late.
    let interrupt = uninterrupted();
    launchd.interrupt.set(interrupt);
    let too_late = Box::new(|| interrupt.tell(SIGINT));
    launchd
        .hook
        .replace(Some(("stopping the runner", too_late)));
    launchd.install_runner(None, false).unwrap();
    assert!(launchd.hook.borrow().is_none());
}

/// Waits until nothing runs any more.
fn is_over(place: &Place) {
    eventually("the end of the runs", || {
        // A short command may be over before the coordinator hears that it runs.
        let is_over = |run: &Value| run["state"] == "finished";
        place.runs().iter().all(is_over).then_some(())
    });
}

#[test]
fn a_run_that_waits_does_not_start_during_an_installation() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let queue = || {
        let ended = place.client(["--detach", "work", "touch ran"]).end();
        assert_eq!(ended.code, Some(0), "{ended:?}");
        std::thread::sleep(super::harness::MOMENT);
        assert_eq!(place.runs().last().unwrap()["state"], "queued");
        assert!(!place.work("ran").exists());
    };
    let while_stopping = |act: &dyn Fn() -> Result<(), String>| {
        launchd
            .hook
            .replace(Some(("stopping the runner", Box::new(queue))));
        let done = act();
        assert!(launchd.hook.borrow().is_none());
        done
    };
    while_stopping(&|| launchd.install(Runner)).unwrap();
    eventually("the run", || place.work("ran").exists().then_some(()));
    assert!(!launchd.is_draining());
    std::fs::remove_file(place.work("ran")).unwrap();
    is_over(&place);

    // The user does not want anything to start there, before and after.
    launchd.drain(true);
    launchd.install(Runner).unwrap();
    assert!(launchd.is_draining());
    launchd.drain(false);

    // Neither does a failure leave it like that.
    launchd.keeps.set(true);
    let error = while_stopping(&|| launchd.install(Runner)).unwrap_err();
    assert!(error.contains("no luck"), "{error}");
    assert!(!launchd.is_draining());
    eventually("the run", || place.work("ran").exists().then_some(()));
    launchd.keeps.set(false);
    is_over(&place);

    launchd.uninstall(Runner).unwrap();
    assert!(!launchd.is_draining());
}

#[test]
fn what_the_user_drains_is_left_to_the_user() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    // A note of an earlier version about something that is long over.
    let mut record = launchd.record();
    record["drained"] = json!(["box"]);
    std::fs::write(place.path("state/install.json"), record.to_string()).unwrap();
    launchd.drain(true);
    for service in [Runner, Coordinator] {
        launchd.install(service).unwrap();
        assert!(launchd.is_draining());
    }
    launchd.uninstall(Runner).unwrap();
    assert!(launchd.is_draining());
}

/// The program is the one that `another_program` has made.
fn both_run_the_new_program(launchd: &Launchd) {
    let copy = launchd.copy();
    let new = std::fs::read(&*launchd.exe.borrow()).unwrap();
    assert!(std::fs::read(&copy).unwrap() == new);
    let since = std::fs::metadata(&copy).unwrap().modified().unwrap();
    for service in [Coordinator, Runner] {
        assert_eq!(launchd.program(service), copy);
        let started = launchd.jobs.borrow()[service.label()].started;
        assert!(started >= since, "{service:?} still runs the old one");
    }
    assert_eq!(launchd.record()["behind"], json!([]));
    let ended = launchd.place.run("echo works").end();
    assert_eq!((ended.code, ended.out()), (Some(0), "works\n"));
}

#[test]
fn any_installation_completes_one_that_was_killed() {
    for killed in [Coordinator, Runner] {
        for moment in [
            "stopping the runner",
            "stopping the coordinator",
            "starting the coordinator",
            "starting the runner",
        ] {
            for next in [Coordinator, Runner] {
                let place = Place::new();
                let launchd = Launchd::installed(&place);
                another_program(&launchd);
                launchd.install_killed_at(killed, moment);
                eprintln!("{killed:?} killed at {moment}, then {next:?}");
                launchd.install(next).unwrap();
                both_run_the_new_program(&launchd);
            }
        }
    }
}

#[test]
fn a_service_that_was_stopped_is_started_by_the_installation_of_the_other() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let stop = |service: Service| {
        let target = format!("gui/1/{}", service.label());
        launchd.launchctl(&["bootout", &target]).unwrap();
        eventually("the end of a service", || {
            let gone = launchd.launchctl(&["print", &target]).unwrap().code == 113;
            gone.then_some(())
        });
    };
    stop(Coordinator);
    launchd.install(Runner).unwrap();
    assert!(launchd.told().contains("starting the coordinator"));
    stop(Runner);
    launchd.install(Coordinator).unwrap();
    assert_eq!(
        launchd.changes(),
        [OUT_COORDINATOR, UP_COORDINATOR, UP_RUNNER]
    );
    stop(Coordinator);
    launchd.disabled.set(Some(Coordinator));
    let error = launchd.install(Runner).unwrap_err();
    assert!(error.contains("launchctl enable"), "{error}");
}

#[test]
fn a_coordinator_that_hangs_is_replaced_and_the_runner_left_for_later() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let mut client = place.run(&format!("{WAIT_FOR_GO}; exit 7"));
    place.until_state("running");
    another_program(&launchd);
    let hang = || {
        send_signal(
            &launchd.jobs.borrow()[Coordinator.label()].child,
            libc::SIGSTOP,
        )
    };
    launchd.kills.set(true);
    hang();
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [OUT_COORDINATOR, UP_COORDINATOR]);
    assert!(launchd.told().contains("the runner was not updated yet"));
    assert!(client.is_running());
    place.go();
    assert_eq!(client.end().code, Some(7));

    for act in [
        &|| launchd.install(Runner) as Result<(), String>,
        &|| launchd.uninstall(Runner),
        &|| launchd.uninstall(Coordinator),
    ] as [&dyn Fn() -> Result<(), String>; 3]
    {
        hang();
        let error = act().unwrap_err();
        assert!(
            error.contains("--force") || error.contains("diwork coordinator install"),
            "{error}"
        );
        send_signal(
            &launchd.jobs.borrow()[Coordinator.label()].child,
            libc::SIGCONT,
        );
    }
    hang();
    launchd.install_with(Coordinator, true).unwrap();
    assert_eq!(launchd.changes(), RESTART);
}

#[test]
fn an_installation_sees_a_run_with_nested_commands_as_active() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    std::fs::create_dir(place.path("other")).unwrap();
    let start = || {
        let nested = "touch started; until [ -e ../work/go ]; do sleep 0.05; done; echo in";
        let mut command = place.diwork();
        command.args(["work", &format!("\"$diwork\" ../other '{nested}'; echo $?")]);
        command.env("diwork", binary());
        let client = Client::start(command);
        let started = place.path("other/started");
        eventually("the nested command", || started.exists().then_some(()));
        std::fs::remove_file(started).unwrap();
        let run = place.until_state("running")["run"].clone();
        (client, run.as_str().unwrap().to_string())
    };
    let queue = || {
        let ended = place.client(["--detach", "other", "true"]).end();
        assert_eq!(ended.code, Some(0), "{ended:?}");
    };
    let waits = |outer: &str| {
        let reason = format!("directory in use by {outer} on box");
        eventually(&reason, || {
            let runs = place.runs();
            let run = runs.last().unwrap();
            assert_eq!(run["state"], "queued", "{run}");
            (run["waiting_for"] == *reason).then_some(())
        });
    };

    let (client, run) = start();
    for act in [
        &|| launchd.install(Runner) as Result<(), String>,
        &|| launchd.uninstall(Runner),
        &|| launchd.uninstall(Coordinator),
    ] as [&dyn Fn() -> Result<(), String>; 3]
    {
        let error = act().unwrap_err();
        assert!(error.contains(&run), "{error}");
        assert_eq!(launchd.changes(), NOTHING);
    }
    queue();
    waits(&run);
    // The program is another one now, so the runner is left for later. The nested
    // command goes on, and the new coordinator still knows its directory.
    another_program(&launchd);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [OUT_COORDINATOR, UP_COORDINATOR]);
    assert!(launchd.told().contains(&run));
    waits(&run);
    place.go();
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "in\n0\n"), "{ended:?}");
    is_over(&place);

    // Force ends it as a whole, which frees the directory.
    std::fs::remove_file(place.work("go")).unwrap();
    let (client, run) = start();
    queue();
    waits(&run);
    launchd.install_with(Runner, true).unwrap();
    assert!(launchd.told().contains(&format!("ending {run}")));
    assert_ne!(client.end().code, Some(0));
    eventually("the run that waited", || {
        (place.runs().last().unwrap()["state"] == "finished").then_some(())
    });
}

#[test]
fn the_copy_is_known_by_its_content() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let copy = launchd.copy();
    // As after a restore: another inode and time, and perhaps another device.
    let restore = |from: &Path| {
        let new = copy.with_extension("restored");
        std::fs::copy(from, &new).unwrap();
        std::fs::rename(&new, &copy).unwrap();
    };
    let old = launchd.record()["copies"].clone();
    let before = place.path("before");
    std::fs::copy(&copy, &before).unwrap();
    restore(&before);
    launchd.install(Coordinator).unwrap();
    another_program(&launchd);
    launchd.install(Coordinator).unwrap();

    // Killed after the new one was announced, before or after it was put in place.
    let mut record = launchd.record();
    let copies = record["copies"].as_array_mut().unwrap();
    copies.extend(old.as_array().unwrap().iter().cloned());
    assert_eq!(copies.len(), 2);
    let after = place.path("after");
    std::fs::copy(&copy, &after).unwrap();
    for program in [&before, &after] {
        restore(program);
        std::fs::write(place.path("state/install.json"), record.to_string()).unwrap();
        launchd.install(Coordinator).unwrap();
        launchd.install(Runner).unwrap();
    }
    restore(&after);
    launchd.uninstall(Runner).unwrap();
    launchd.uninstall(Coordinator).unwrap();
    assert_eq!(files(place.path("home")), NOTHING);
}

#[test]
fn an_update_replaces_the_copy_and_restarts_the_other_service_too() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let old = File::open(launchd.copy()).unwrap();
    // With the same program there is no reason for it.
    let runner = launchd.pid(Runner);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [OUT_COORDINATOR, UP_COORDINATOR]);
    assert_eq!(launchd.pid(Runner), runner);

    another_program(&launchd);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), RESTART);
    let told = launchd.told();
    assert!(told.contains("the runner was restarted too"), "{told}");
    // Writing into the file of a running program would kill it.
    let inode = std::fs::metadata(launchd.copy()).unwrap().ino();
    assert_ne!(old.metadata().unwrap().ino(), inode);
    assert_eq!(files(place.path("home")), INSTALLED);
}

#[test]
fn another_service_is_restarted_when_it_is_older_and_refused_when_it_is_newer() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    for (service, other, name) in [
        (Coordinator, Runner, "the runner"),
        (Runner, Coordinator, "the coordinator"),
    ] {
        launchd.relaunch(other, "99.0.0");
        let error = launchd.install(service).unwrap_err();
        for part in [name, "99.0.0", "uninstall"] {
            assert!(error.contains(part), "{error}");
        }
        assert_eq!(launchd.changes(), NOTHING);

        launchd.relaunch(other, "0.0.9");
        launchd.install(service).unwrap();
        assert_eq!(launchd.changes(), RESTART);
        let told = launchd.told();
        let why = format!("{name} was restarted too, because it was diwork 0.0.9");
        assert!(told.contains(&why), "{told}");
        assert_eq!(place.client(["status"]).end().err(), "");
    }
}

#[test]
fn active_runs_are_named_and_only_ended_by_force() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let mut client = place.run(WAIT_FOR_GO);
    let run = place.until_state("running")["run"].clone();
    let run = run.as_str().unwrap();
    let list = launchd.list(Runner);
    std::fs::write(&list, "as it was").unwrap();

    let refusals: [&dyn Fn() -> Result<(), String>; 3] = [
        &|| launchd.install(Runner),
        &|| launchd.uninstall(Runner),
        &|| launchd.uninstall(Coordinator),
    ];
    for refused in refusals {
        let refused = refused().unwrap_err();
        assert!(
            refused.contains(run) && refused.contains("--force"),
            "{refused}"
        );
        assert_eq!(launchd.changes(), NOTHING);
        assert!(!launchd.is_draining());
    }
    assert!(client.is_running());
    assert_eq!(std::fs::read(&list).unwrap(), b"as it was");
    assert_eq!(files(place.path("home")), INSTALLED);

    launchd.install_with(Runner, true).unwrap();
    assert!(launchd.told().contains(run));
    client.end().failed_with("the runner was stopped");
}

#[test]
fn a_new_coordinator_leaves_runs_alone() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let mut client = place.run(&format!("{WAIT_FOR_GO}; exit 7"));
    let run = place.until_state("running")["run"].clone();
    let run = run.as_str().unwrap();
    launchd.install(Coordinator).unwrap();
    let told = launchd.told();
    assert!(told.contains("connects again") && told.contains(run));
    assert!(client.is_running());

    // The runner would need a restart as well, but that has to wait.
    another_program(&launchd);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [OUT_COORDINATOR, UP_COORDINATOR]);
    let told = launchd.told();
    let later = told.lines().find(|line| line.contains("not updated yet"));
    let later = later.expect(&told);
    assert!(later.contains(run) && later.contains("diwork runner install"));
    assert!(client.is_running() && !launchd.is_draining());
    place.go();
    assert_eq!(client.end().code, Some(7));

    // It is not forgotten.
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), RESTART);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [OUT_COORDINATOR, UP_COORDINATOR]);
}

#[test]
fn nothing_is_changed_when_something_is_wrong_from_the_start() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    let refused = |service: Service, what: &str| {
        let error = launchd.install(service).unwrap_err();
        assert!(error.contains(what), "{error}");
        assert_eq!(launchd.changes(), NOTHING);
        assert_eq!(files(place.path("home")), NOTHING);
    };
    launchd.session.set(false);
    refused(Coordinator, "login session");
    refused(Runner, "login session");
    launchd.session.set(true);

    launchd.disabled.set(Some(Coordinator));
    refused(Coordinator, "launchctl enable gui/1/dev.diwork.coordinator");
    launchd.disabled.set(None);

    std::fs::create_dir_all(launchd.agents()).unwrap();
    std::fs::set_permissions(launchd.agents(), PermissionsExt::from_mode(0o500)).unwrap();
    refused(Coordinator, "LaunchAgents");
    std::fs::set_permissions(launchd.agents(), PermissionsExt::from_mode(0o700)).unwrap();

    place.start("coordinator");
    refused(Coordinator, "not started by launchd");

    launchd.disabled.set(Some(Runner));
    refused(Runner, "launchctl enable gui/1/dev.diwork.runner");
    launchd.disabled.set(None);
    let config = place.path("config/runner.toml");
    let good = std::fs::read(&config).unwrap();
    let wrong = "name = \"box\"\nslotz = 8\n";
    std::fs::write(&config, wrong).unwrap();
    refused(Runner, "slotz");
    assert_eq!(std::fs::read(&config).unwrap(), wrong.as_bytes());
    // A link to a file that is not there is somebody's configuration as well.
    std::fs::remove_file(&config).unwrap();
    symlink("elsewhere", &config).unwrap();
    refused(Runner, "runner.toml");
    std::fs::remove_file(&config).unwrap();
    std::fs::write(&config, good).unwrap();

    place.start("runner");
    refused(Runner, "not started by launchd");
}

#[test]
fn directories_made_for_an_installation_that_was_refused_are_removed() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    std::fs::remove_dir(place.path("state")).unwrap();
    // The last directory cannot be made in it.
    let local = place.path("home/.local");
    std::fs::create_dir(&local).unwrap();
    std::fs::set_permissions(&local, PermissionsExt::from_mode(0o500)).unwrap();
    let error = launchd.install(Coordinator).unwrap_err();
    std::fs::set_permissions(&local, PermissionsExt::from_mode(0o700)).unwrap();
    assert!(error.contains("cannot create"), "{error}");
    assert_eq!(launchd.changes(), NOTHING);
    assert!(!place.path("home/Library").exists());
    assert!(!place.path("state").exists());
}

#[test]
fn another_coordinator_in_runner_toml_is_replaced_only_when_asked() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    let config = place.path("config/runner.toml");
    let text = runner_toml("coordinator = \"x:1\" # mine\n");
    std::fs::write(&config, &text).unwrap();
    let error = launchd.install_runner(None, false).unwrap_err();
    assert!(error.contains("x:1") && error.contains("--coordinator local"));
    assert_eq!(launchd.changes(), NOTHING);
    assert_eq!(std::fs::read_to_string(&config).unwrap(), text);
    launchd.install(Runner).unwrap();
    let now = std::fs::read_to_string(&config).unwrap();
    assert_eq!(now, text.replace("x:1", "unix"));
}

#[test]
fn a_program_of_somebody_else_is_neither_replaced_nor_removed() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    let copy = launchd.copy();
    std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
    let untouched = |installed: bool| {
        let error = launchd.install(Coordinator).unwrap_err();
        assert!(error.contains(copy.to_str().unwrap()), "{error}");
        assert!(error.contains("or was changed since"), "{error}");
        assert_eq!(launchd.changes(), NOTHING);
        launchd.uninstall(Coordinator).unwrap();
        let told = launchd.told();
        assert!(
            told.contains(&format!("{} stays", copy.display())),
            "{told}"
        );
        assert_eq!(launchd.changes().is_empty(), !installed);
        assert_eq!(std::fs::read(&copy).unwrap(), b"another program");
    };
    std::fs::write(&copy, "another program").unwrap();
    untouched(false);

    // Neither a link nor another file is ours, even beside our services.
    for is_link in [true, false] {
        std::fs::remove_file(&copy).unwrap();
        launchd.install(Coordinator).unwrap();
        std::fs::remove_file(&copy).unwrap();
        std::fs::write(place.path("other"), "another program").unwrap();
        match is_link {
            true => symlink(place.path("other"), &copy).unwrap(),
            false => std::fs::rename(place.path("other"), &copy).unwrap(),
        }
        untouched(true);
        assert_eq!(copy.is_symlink(), is_link);
    }
}

#[test]
fn an_installed_program_is_used_where_it_is() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    let cargo = place.path("home/.cargo/bin/diwork");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    std::fs::copy(binary(), &cargo).unwrap();
    // It has nothing to do with this one.
    std::fs::create_dir_all(launchd.copy().parent().unwrap()).unwrap();
    std::fs::write(launchd.copy(), "another program").unwrap();
    launchd.exe.replace(cargo.clone());
    launchd.install(Coordinator).unwrap();
    launchd.install(Runner).unwrap();
    for service in [Coordinator, Runner] {
        assert_eq!(launchd.program(service), cargo);
    }
    assert!(!launchd.told().contains("PATH"));
    launchd.uninstall(Runner).unwrap();
    launchd.uninstall(Coordinator).unwrap();
    let told = launchd.told();
    assert!(told.contains(&format!("the program {} stays", cargo.display())));
    assert!(cargo.exists());
    assert_eq!(std::fs::read(launchd.copy()).unwrap(), b"another program");
}

#[test]
fn a_program_of_homebrew_is_used_through_its_link() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    let prefix = place.path("").canonicalize().unwrap().join("brew");
    let link = prefix.join("bin/diwork");
    std::fs::create_dir_all(link.parent().unwrap()).unwrap();
    let pour = |version: &str| {
        let real = prefix.join(format!("Cellar/diwork/{version}/bin/diwork"));
        std::fs::create_dir_all(real.parent().unwrap()).unwrap();
        std::fs::copy(binary(), &real).unwrap();
        let _ = std::fs::remove_file(&link);
        symlink(&real, &link).unwrap();
        real
    };
    for exe in [pour("0.1.0"), pour("0.2.0"), link.clone()] {
        // The program of an older version, which a clean-up has not removed yet.
        let is_old = exe.canonicalize().unwrap() != link.canonicalize().unwrap();
        launchd.exe.replace(exe);
        let done = launchd.install(Coordinator);
        assert_eq!(done.is_err(), is_old, "{done:?}");
        if !is_old {
            assert_eq!(launchd.program(Coordinator), link);
        }
    }
    assert!(!launchd.copy().exists());
}

#[test]
fn the_copy_goes_only_with_the_last_service() {
    for order in [[Runner, Coordinator], [Coordinator, Runner]] {
        let place = Place::new();
        let launchd = Launchd::installed(&place);
        launchd.uninstall(order[0]).unwrap();
        let bootout = |s: Service| format!("bootout {}", s.label());
        assert_eq!(launchd.changes(), [bootout(order[0])]);
        let left = [format!("{}.plist", order[1].label()), "diwork".into()];
        assert_eq!(files(place.path("home")), left);
        assert!(launchd.told().contains("is still installed"));
        launchd.uninstall(order[1]).unwrap();
        assert_eq!(launchd.changes(), [bootout(order[1])]);
        assert_eq!(files(place.path("home")), NOTHING);
        assert!(place.path("config/runner.toml").exists());
        assert!(place.path("state/diwork.db").exists());
        let told = launchd.told();
        for dir in ["config", "state"] {
            assert!(told.contains(place.path(dir).to_str().unwrap()), "{told}");
        }
        launchd.uninstall(order[1]).unwrap();
        assert_eq!(launchd.changes(), NOTHING);
        assert!(launchd.told().contains("was not installed"));
    }
}

#[test]
fn an_uninstall_that_failed_half_way_can_be_repeated() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    let bin = place.path("home/.local/bin");
    std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o500)).unwrap();
    assert!(launchd.uninstall(Coordinator).is_err());
    assert_eq!(files(place.path("home")), [INSTALLED[0], INSTALLED[2]]);
    std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o700)).unwrap();
    launchd.uninstall(Coordinator).unwrap();
    assert_eq!(files(place.path("home")), NOTHING);

    // Somebody has removed the list, but the service still runs.
    launchd.install(Coordinator).unwrap();
    std::fs::remove_file(launchd.list(Coordinator)).unwrap();
    launchd.keeps.set(true);
    assert!(launchd.uninstall(Coordinator).is_err());
    assert_eq!(files(place.path("home")), [INSTALLED[2]]);
    launchd.keeps.set(false);
    launchd.uninstall(Coordinator).unwrap();
    assert_eq!(launchd.changes(), [OUT_COORDINATOR]);
    assert_eq!(files(place.path("home")), NOTHING);
}

#[test]
fn it_is_said_when_only_some_files_were_replaced() {
    let place = Place::new();
    let list = place.path("home/Library/LaunchAgents/dev.diwork.runner.plist");
    let launchd = Launchd::installed(&place);
    let client = place.run(WAIT_FOR_GO);
    place.until_state("running");
    // It comes in the way when everything else is written, but not in place yet.
    let block = || {
        std::fs::remove_file(&list).unwrap();
        std::fs::create_dir(&list).unwrap();
    };
    launchd.hook.replace(Some(("ending ", Box::new(block))));
    let error = launchd.install_with(Runner, true).unwrap_err();
    assert!(
        error.contains("some files may already be replaced"),
        "{error}"
    );
    assert!(error.contains("dev.diwork.runner.plist"), "{error}");
    assert_eq!(launchd.changes(), NOTHING);
    assert!(!launchd.is_draining());
    std::fs::remove_dir(&list).unwrap();
    place.go();
    assert_eq!(client.end().code, Some(0));
    launchd.install(Runner).unwrap();
    assert_eq!(files(place.path("home")), INSTALLED);
}

#[test]
fn what_a_killed_installation_left_is_removed() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let mut ended = Command::new("true").spawn().unwrap();
    ended.wait().unwrap();
    let left = |place: &Place| {
        [
            "home/.local/bin/.diwork",
            "home/Library/LaunchAgents/.dev.diwork.runner.plist",
            "config/.runner.toml",
            "state/.install.json",
        ]
        .map(|name| place.path(&format!("{name}.{}.new", ended.id())))
    };
    let left = left(&place);
    let leave = || {
        left.iter()
            .for_each(|file| std::fs::write(file, "").unwrap())
    };
    let is_clean = || !left.iter().any(|file| file.exists());
    leave();
    another_program(&launchd);
    launchd.install(Runner).unwrap();
    assert!(is_clean());
    launchd.uninstall(Coordinator).unwrap();
    leave();
    launchd.uninstall(Runner).unwrap();
    assert!(is_clean());
}

#[test]
fn bootstrap_is_tried_again_for_a_while() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.refuses.set(3);
    launchd.install(Coordinator).unwrap();
    assert_eq!(launchd.uninstall(Coordinator), Ok(()));
    launchd.refuses.set(u32::MAX);
    let error = launchd.install(Coordinator).unwrap_err();
    assert!(error.contains("Input/output error"), "{error}");
    assert!(error.contains("diwork coordinator uninstall"), "{error}");
}

#[test]
fn a_service_that_does_not_work_is_reported_with_its_log() {
    let place = Place::new();
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    std::fs::write(place.path("state/runner.log"), "diwork: long ago\n").unwrap();
    launchd.instead.set(Some("exit 1"));
    let error = launchd.install(Runner).unwrap_err();
    assert!(error.contains("box has not connected"), "{error}");
    assert!(!error.contains("long ago"), "{error}");
    launchd
        .instead
        .set(Some("echo 'diwork: no luck' >&2; exit 1"));
    let error = launchd.install(Runner).unwrap_err();
    let log = place.path("state/runner.log");
    for part in ["diwork: no luck", log.to_str().unwrap()] {
        assert!(error.contains(part), "{error}");
    }
}

/// Has the choice, and the rest of an installation, on the terminal of this process.
/// Only for `on_a_terminal`, which starts it in a process of its own.
#[test]
#[ignore]
fn helper_with_a_terminal() {
    let place = Place::new();
    std::fs::remove_file(place.path("config/runner.toml")).unwrap();
    let launchd = Launchd::new(&place);
    launchd.install(Coordinator).unwrap();
    let interrupt = listen();
    let ui = Terminal::new(interrupt);
    let done = launchd.act_with(&ui, interrupt, async |mac| {
        mac.install_runner(None, false).await
    });
    let code = match &done {
        Ok(()) => 0,
        Err(e) => {
            ui.fail(&format!("{e:#}"));
            e.downcast_ref::<Cancelled>().map_or(125, |c| c.0)
        }
    };
    let is_there = launchd.list(Runner).exists();
    drop(launchd);
    drop(place);
    std::process::exit(if is_there == (code == 0) { code } else { 99 });
}

/// What was on the terminal and the exit code, after these keys or this signal.
fn on_a_terminal(keys: &[u8], signal: Option<i32>, env: &[(&str, &str)]) -> (String, Option<i32>) {
    let (mut ours, mut theirs) = (0, 0);
    let mut size = libc::winsize {
        ws_row: 40,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let null = std::ptr::null_mut();
    let opened = unsafe { libc::openpty(&mut ours, &mut theirs, null, null.cast(), &raw mut size) };
    assert_eq!(opened, 0);
    let (ours, theirs) = unsafe { (OwnedFd::from_raw_fd(ours), OwnedFd::from_raw_fd(theirs)) };
    // The other side is gone together with the session.
    let asked = ours.try_clone().unwrap();
    let mode = || unsafe {
        let mut mode: libc::termios = std::mem::zeroed();
        assert_eq!(libc::tcgetattr(asked.as_raw_fd(), &mut mode), 0);
        (mode.c_iflag, mode.c_oflag, mode.c_lflag)
    };
    let before = mode();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "service::helper_with_a_terminal"])
        .args(["--ignored", "--nocapture"])
        .env_remove("NO_COLOR")
        .env_remove("CLICOLOR")
        .env("TERM", "xterm-256color")
        .envs(env.iter().copied())
        .stdin(theirs.try_clone().unwrap())
        .stdout(Stdio::null())
        .stderr(theirs.try_clone().unwrap());
    let session = || unsafe {
        for signal in [SIGINT, SIGTERM] {
            libc::signal(signal, libc::SIG_DFL);
        }
        libc::setsid();
        // Makes it the terminal that Ctrl+C belongs to.
        match libc::ioctl(0, libc::TIOCSCTTY as _, 0) {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    };
    unsafe { command.pre_exec(session) };
    let mut child = command.spawn().unwrap();
    let mut ours = File::from(ours);
    let mut reader = ours.try_clone().unwrap();
    let (sender, pieces) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut piece = [0; 4096];
        while let Ok(n @ 1..) = reader.read(&mut piece) {
            if sender.send(piece[..n].to_vec()).is_err() {
                return;
            }
        }
    });
    let mut screen = Vec::new();
    eventually("the choice", || {
        screen.extend(pieces.try_iter().flatten());
        let text = String::from_utf8_lossy(&screen);
        let raw = mode().2 & libc::ICANON == 0;
        (raw && text.contains("this machine")).then_some(())
    });
    ours.write_all(keys).unwrap();
    if let Some(signal) = signal {
        send_signal(&child, signal);
    }
    let code = eventually("its end", || {
        screen.extend(pieces.try_iter().flatten());
        child.try_wait().unwrap()
    })
    .code();
    std::thread::sleep(Duration::from_millis(100));
    screen.extend(pieces.try_iter().flatten());
    assert_eq!(mode(), before, "the terminal is not as it was");
    (String::from_utf8_lossy(&screen).into_owned(), code)
}

#[test]
fn on_a_terminal_enter_is_enough_and_everything_else_cancels() {
    let (screen, code) = on_a_terminal(b"\r", None, &[]);
    assert_eq!(code, Some(0), "{screen}");
    for part in [
        "Which coordinator does this runner belong to?",
        "new-box, this machine",
        "is online with 6 slots",
        "is installed",
        // Colours, although stdout is not a terminal.
        "\u{1b}[3",
    ] {
        assert!(screen.contains(part), "{part}: {screen}");
    }
    assert!(screen.rfind("\u{1b}[?25h") > screen.rfind("\u{1b}[?25l"));

    for (keys, signal, expected) in [
        (&b"\x1b"[..], None, 130),
        (b"\x03", None, 130),
        (b"", Some(SIGINT), 130),
        (b"", Some(SIGTERM), 143),
    ] {
        let (screen, code) = on_a_terminal(keys, signal, &[]);
        assert_eq!(code, Some(expected), "{screen}");
        assert!(
            screen.contains("cancelled, nothing was installed or removed"),
            "{screen}"
        );
        assert!(!screen.contains("Operation"), "{screen}");
        assert!(screen.rfind("\u{1b}[?25h") > screen.rfind("\u{1b}[?25l"));
    }

    let (screen, code) = on_a_terminal(b"\r", None, &[("NO_COLOR", "1")]);
    assert_eq!(code, Some(0), "{screen}");
    let coloured = screen.split("\u{1b}[").skip(1).any(|rest| {
        rest.trim_start_matches(|c: char| c.is_ascii_digit() || c == ';')
            .starts_with('m')
    });
    assert!(!coloured, "{screen:?}");
}

/// The real program must never get as far as the real directories in a test.
#[test]
fn the_real_program_refuses_other_directories() {
    let place = Place::new();
    for args in [
        "coordinator install",
        "coordinator uninstall",
        "runner install --coordinator local",
        "runner uninstall",
    ] {
        let ended = place.client(args.split(' ')).end();
        ended.failed_with("DIWORK_STATE_DIR is set");
    }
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

#[test]
fn only_one_installation_at_a_time() {
    let place = Place::new();
    let launchd = Launchd::installed(&place);
    let lock = File::open(place.path("state/install.lock")).unwrap();
    lock.lock().unwrap();
    for refused in [launchd.install(Coordinator), launchd.uninstall(Runner)] {
        assert_eq!(refused.unwrap_err(), "another installation is going on");
        assert_eq!(launchd.changes(), NOTHING);
    }
}

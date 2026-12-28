//! The installer with systemd, and with a coordinator on another machine. systemd is a
//! fake that starts what the units say. The runner has its own directories, as it would
//! on a machine of its own.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::process::Child;

use diwork::service::{
    Interrupt, Machine, Manager, Peer, Plain, Reply, Service, Ui, default_config,
};

use super::harness::send_signal;
use super::*;

struct Systemd<'a> {
    place: &'a Place,
    /// The name of the machine, and the start of its directories.
    name: &'static str,
    jobs: RefCell<BTreeMap<String, Child>>,
    calls: RefCell<Vec<String>>,
    peers: Vec<Peer>,
    /// As if there were a terminal, where the first option is chosen.
    asks: bool,
}

impl Ui for Systemd<'_> {
    fn begin(&self, _: &str) {}
    fn step(&self, _: &str) {}
    fn done(&self, what: &str) {
        Plain.done(what);
    }
    fn tell(&self, text: &str) {
        self.calls.borrow_mut().push(text.into());
    }
    fn can_ask(&self) -> bool {
        self.asks
    }
    fn choose(&self, _: &str, options: &[(String, String)]) -> anyhow::Result<Option<usize>> {
        self.calls.borrow_mut().push(format!("{options:?}"));
        Ok(Some(0))
    }
    fn finish(&self, _: &str) {}
    fn fail(&self, _: &str) {}
}

impl Systemd<'_> {
    fn new<'a>(place: &'a Place, name: &'static str, peers: &[Peer]) -> Systemd<'a> {
        Systemd {
            place,
            name,
            jobs: RefCell::default(),
            calls: RefCell::default(),
            peers: peers.to_vec(),
            asks: !peers.is_empty(),
        }
    }

    fn path(&self, what: &str) -> PathBuf {
        self.place.path(&format!("{}-{what}", self.name))
    }

    fn unit(&self, name: &str) -> PathBuf {
        self.path("units").join(name)
    }

    fn systemctl(&self, args: &[&str]) -> io::Result<Reply> {
        let reply = |text: &str| {
            Ok(Reply {
                code: 0,
                text: text.into(),
            })
        };
        if args[0] != "show" {
            self.calls.borrow_mut().push(args.join(" "));
        }
        let mut jobs = self.jobs.borrow_mut();
        let end = |child: Option<Child>| {
            if let Some(mut child) = child {
                send_signal(&child, SIGTERM);
                child.wait().unwrap();
            }
        };
        match args {
            ["show", "--property=Version"] => reply("Version=257"),
            ["show", "--property", "LoadState", ..] => reply("loaded"),
            ["show", "--property", "ActiveState", "--value", unit] => {
                reply(match jobs.contains_key(*unit) {
                    true => "active",
                    false => "inactive",
                })
            }
            ["daemon-reload" | "enable-linger"] | ["enable" | "disable", _] => reply(""),
            ["stop", unit] => {
                end(jobs.remove(*unit));
                reply("")
            }
            ["restart", unit] => {
                end(jobs.remove(*unit));
                let text = std::fs::read_to_string(self.unit(unit)).unwrap();
                let line = text.lines().find_map(|l| l.strip_prefix("ExecStart="));
                let mut command = self.place.command("sh");
                command.args(["-c", &format!("exec {}", line.unwrap())]);
                command
                    .env("DIWORK_TEST_PROCS", self.place.path("procs.json"))
                    .env("DIWORK_STATE_DIR", self.path("state"))
                    .env("DIWORK_CONFIG_DIR", self.path("config"));
                jobs.insert(unit.to_string(), command.spawn().unwrap());
                reply("")
            }
            _ => panic!("systemctl {args:?}"),
        }
    }

    fn act(&self, act: impl AsyncFnOnce(&Machine<'_>) -> anyhow::Result<()>) -> anyhow::Result<()> {
        let interrupt = Interrupt::new();
        let machine = Machine {
            exe: binary().into(),
            bin: self.path("bin"),
            manager: Manager::Systemd,
            agents: self.path("units"),
            config: self.path("config"),
            state: self.path("state"),
            domain: String::new(),
            host: self.name.into(),
            user: "me".into(),
            path: "/bin".into(),
            default_config: &|coordinator, ssh| {
                let more = "\nmax_load_per_core = 1000.0\n";
                default_config(coordinator, ssh, self.name, 8, &["linux"])
                    .replace("\n#max_load_per_core = 1.5\n", more)
            },
            peers: &|| self.peers.clone(),
            online_within: Duration::from_secs(30),
            control: &|args| self.systemctl(args),
            ui: self,
            interrupt: &interrupt,
        };
        self.calls.borrow_mut().clear();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(act(&machine))
    }
}

impl Drop for Systemd<'_> {
    fn drop(&mut self) {
        for child in self.jobs.get_mut().values_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn a_runner_is_installed_for_a_coordinator_of_another_machine() {
    let place = Place::new();
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let peer = Peer {
        name: "desk".into(),
        address: address.to_string(),
    };
    let desk = Systemd::new(&place, "desk", &[]);
    let attic = Systemd::new(&place, "attic", &[peer]);
    let nothing = |what: &str| {
        for dir in ["units", "bin", "config"] {
            assert!(!attic.path(dir).exists(), "{what}: {dir}");
        }
    };

    // Nobody listens yet.
    let error = attic.act(async |m| m.install_runner(None, false).await);
    let error = format!("{:#}", error.unwrap_err());
    assert!(error.contains("so nothing was installed"), "{error}");
    nothing("in the network");
    let given = address.to_string();
    let error = attic.act(async |m| m.install_runner(Some(&given), false).await);
    let error = format!("{:#}", error.unwrap_err());
    assert!(error.contains("coordinator install --listen"), "{error}");
    nothing("by address");

    desk.act(async |m| m.install_coordinator(Some(address), false).await)
        .unwrap();
    let config = desk.path("config").join("coordinator.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(text.ends_with(&format!("listen = [\"{address}\"]\n")));
    let expected = [
        "stop diwork-coordinator.service",
        "daemon-reload",
        "enable diwork-coordinator.service",
        "restart diwork-coordinator.service",
        "enable-linger",
    ];
    let calls = desk.calls.take();
    let calls = calls.iter().filter(|c| expected.contains(&c.as_str()));
    assert_eq!(
        calls.collect::<Vec<_>>(),
        expected[1..].iter().collect::<Vec<_>>()
    );

    // Found in the network, and chosen.
    attic
        .act(async |m| m.install_runner(None, false).await)
        .unwrap();
    let choice = format!("[(\"desk, at {address}\", \"{address}\")]");
    assert!(attic.calls.borrow().contains(&choice), "{:?}", attic.calls);
    let config = attic.path("config").join("runner.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(text.contains(&format!("\ncoordinator = \"{address}\"\n")));
    assert!(text.contains("\nssh = \"me@127.0.0.1\"\n"), "{text}");

    // Again, now without a question, as the address is known.
    attic
        .act(async |m| m.install_runner(None, false).await)
        .unwrap();
    assert!(!attic.calls.borrow().contains(&choice));
    // The other machine goes on without an address given again.
    desk.act(async |m| m.install_coordinator(None, false).await)
        .unwrap();
    eventually("the runner", || {
        let out = Client::start({
            let mut status = place.diwork();
            status.env("DIWORK_STATE_DIR", desk.path("state"));
            status.args(["runner", "list"]);
            status
        });
        out.end().out().contains("attic  online").then_some(())
    });

    // A run of that coordinator, which the one of this machine does not know.
    attic
        .act(async |m| m.install_coordinator(None, false).await)
        .unwrap();
    let mut client = place.diwork();
    client.env("DIWORK_STATE_DIR", desk.path("state"));
    client.env(
        "PATH",
        format!("{}:/usr/bin:/bin", place.path("ssh-bin").display()),
    );
    std::fs::create_dir(place.path("ssh-bin")).unwrap();
    let ssh = place.path("ssh-bin/ssh");
    let code = "#!/bin/sh\nwhile :; do case \"$1\" in -o|-l) shift 2 ;; -*) shift ;; *) break ;; esac; done\nshift; exec sh -c \"$*\"\n";
    std::fs::write(&ssh, code).unwrap();
    std::fs::set_permissions(&ssh, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    client.args(["--on", "attic", "work", "echo go; sleep 60"]);
    let client = Client::start(client);
    eventually("the run", || (client.read("out") == b"go\n").then_some(()));
    let error = attic.act(async |m| m.install_runner(None, false).await);
    let error = format!("{:#}", error.unwrap_err());
    assert!(
        error.contains("this would end what runs now: r-"),
        "{error}"
    );
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));

    // Asked on the wrong machine, it says which one is right.
    let mut wrong = place.diwork();
    wrong
        .env("DIWORK_CONFIG_DIR", attic.path("config"))
        .arg("status");
    let wrong = Client::start(wrong).end();
    assert!(wrong.err().contains(&format!("at {address}")), "{wrong:?}");

    attic
        .act(async |m| m.uninstall(Service::Runner, false).await)
        .unwrap();
    let calls = attic.calls.borrow();
    assert!(calls.contains(&"disable diwork-runner.service".into()));
    assert!(!attic.unit("diwork-runner.service").exists());
    assert!(config.exists());
}

//! Runs on another machine. It is this one, with a runner of its own, and `ssh` runs its
//! command here.

use std::os::unix::fs::PermissionsExt;

use super::*;

/// Takes the options that rsync and we give to ssh, and the host.
const SSH: &str = r#"#!/bin/sh
while :; do case "$1" in -o|-l) shift 2 ;; -*) shift ;; *) break ;; esac; done
echo "$1" >> HERE/hosts
shift
[ -e HERE/no-ssh ] && { echo "no route to host" >&2; exit 255; }
until [ ! -e HERE/slow-ssh ]; do sleep 0.05; done
exec sh -c "$*"
"#;

struct Far {
    place: Place,
    path: String,
}

impl Far {
    /// A coordinator and only the other runner, so everything that may goes there.
    fn new(tasks: &str) -> Far {
        let place = Place::new();
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free.local_addr().unwrap();
        drop(free);
        let listen = format!("listen = [\"{address}\"]\n");
        std::fs::write(place.path("config/coordinator.toml"), listen).unwrap();
        std::fs::write(place.path("config/config.toml"), tasks).unwrap();
        for dir in ["bin", "far-config", "far-state"] {
            std::fs::create_dir(place.path(dir)).unwrap();
        }
        let here = place.path("bin").parent().unwrap().display().to_string();
        let ssh = place.path("bin/ssh");
        std::fs::write(&ssh, SSH.replace("HERE", &here)).unwrap();
        std::fs::set_permissions(&ssh, PermissionsExt::from_mode(0o755)).unwrap();
        let runner = format!(
            "name = \"far\"\ncoordinator = \"{address}\"\nssh = \"me@far.example\"\n\
             max_load_per_core = 1000.0\nslots = 8\n[env]\nDIWORK_CONFIG_DIR = \"{here}/far-config\"\n"
        );
        std::fs::write(place.path("far-config/runner.toml"), runner).unwrap();
        let path = format!("{here}/bin:/usr/bin:/bin:/usr/sbin:/sbin");
        place.start("coordinator");
        let far = Far { place, path };
        far.start_runner();
        far
    }

    fn start_runner(&self) {
        let (config, state) = (self.place.path("far-config"), self.place.path("far-state"));
        let env = [
            ("DIWORK_CONFIG_DIR", config.to_str().unwrap()),
            ("DIWORK_STATE_DIR", state.to_str().unwrap()),
            ("SECRET", "of the runner"),
        ];
        self.place.spawn("far", "runner", &env);
        eventually("the other runner", || {
            let status = self.place.ask(json!({"type": "status"}));
            let runners = status["runners"].as_array().unwrap().clone();
            let is_there = |r: &Value| r["name"] == "far" && r["online"] == true;
            runners.iter().any(is_there).then_some(())
        });
    }

    fn client(&self, args: &[&str]) -> Client {
        let mut command = self.place.diwork();
        command.env("PATH", &self.path).env("SECRET", "mine");
        command.env("SHOWN", "yes").args(args);
        Client::start(command)
    }

    /// The only copy there.
    fn copy(&self) -> std::path::PathBuf {
        let entries = std::fs::read_dir(self.place.path("far-state/work")).unwrap();
        let mut dirs = entries.map(|e| e.unwrap().path()).filter(|p| p.is_dir());
        let copy = dirs.next().unwrap();
        assert!(dirs.next().is_none());
        copy
    }
}

const TASKS: &str = "[copy]\nexclude = [\"skipped\"]\nprepare = \"echo ready > prepared\"\n\
                     [tasks.t]\nmatch = \"*\"\noutputs = [\"out dir/report\", \"made\"]\n";

#[test]
fn a_run_elsewhere_is_like_one_here() {
    let far = Far::new(TASKS);
    let work = |name: &str| far.place.work(name);
    let git = |args: &[&str]| {
        let mut git = far.place.command("git");
        git.args(args).current_dir(far.place.path("work"));
        assert!(git.output().unwrap().status.success());
    };
    git(&["init", "-q"]);
    std::fs::create_dir_all(work("it's $HOME/app/out dir")).unwrap();
    std::fs::write(work("it's $HOME/app/input"), "not committed").unwrap();
    std::fs::write(work("skipped"), "").unwrap();
    std::fs::create_dir(work("node_modules")).unwrap();
    let command = "cat input; echo \" ${SECRET-none} $SHOWN $(cat ../../prepared)\"; \
                   ls ../..; git status --porcelain | wc -l | tr -d ' '; \
                   mkdir -p made; echo 1 > made/a; echo 2 > 'out dir/report'; \
                   echo 3 > 'out dir/other'; echo bad >&2; exit 7";
    let run = far.client(&["--env", "SHOWN", "work/it's $HOME/app", command]);
    let ended = run.end();
    assert_eq!(ended.code, Some(7), "{ended:?}");
    // Only what `prepare` has made is new to git.
    let expected = "not committed none yes ready\nit's $HOME\nprepared\n1\n";
    assert_eq!(ended.out(), expected, "{ended:?}");
    assert!(ended.err().contains("bad\n"), "{ended:?}");
    let read = |name: &str| std::fs::read_to_string(work("it's $HOME/app").join(name));
    assert_eq!(read("made/a").unwrap(), "1\n");
    assert_eq!(read("out dir/report").unwrap(), "2\n");
    assert!(read("out dir/other").is_err());
    let hosts = std::fs::read_to_string(far.place.path("hosts")).unwrap();
    assert!(hosts.lines().all(|h| h.ends_with("far.example")), "{hosts}");

    // Deleted here, so it must not be there.
    std::fs::remove_file(work("it's $HOME/app/input")).unwrap();
    let run = far.client(&["work/it's $HOME/app", "ls input; ls 'out dir'"]);
    let ended = run.end();
    assert_eq!(ended.out(), "report\n", "{ended:?}");
}

#[test]
fn a_problem_with_the_copy_is_no_result_of_the_command() {
    let far = Far::new(TASKS);
    std::fs::write(far.place.path("no-ssh"), "").unwrap();
    let ended = far.client(&["work", "touch started"]).end();
    assert_eq!(ended.code, Some(125), "{ended:?}");
    assert!(ended.err().contains("no route to host"), "{ended:?}");
    std::fs::remove_file(far.place.path("no-ssh")).unwrap();

    // The way back is gone in the middle.
    let no_ssh = far.place.path("no-ssh");
    let command = format!("echo done; touch '{}'", no_ssh.display());
    let ended = far.client(&["work", &command]).end();
    assert_eq!(
        (ended.code, ended.out()),
        (Some(125), "done\n"),
        "{ended:?}"
    );
    assert!(ended.err().contains("not copied back"), "{ended:?}");
    std::fs::remove_file(no_ssh).unwrap();

    // One output that the command has not made is worth a word only.
    let ended = far
        .client(&["work", "mkdir -p made; echo x > made/b"])
        .end();
    assert_eq!(ended.code, Some(0), "{ended:?}");
    // The rsync of macOS, which `far` has here as well, does not say it.
    if cfg!(not(target_os = "macos")) {
        assert!(ended.err().contains("some are missing"), "{ended:?}");
    }
    assert!(far.place.work("made/b").exists());

    let broken = TASKS.replace("echo ready > prepared", "echo broken; false");
    std::fs::write(far.place.path("config/config.toml"), broken).unwrap();
    let ended = far.client(&["work", "touch started"]).end();
    assert_eq!(ended.code, Some(125), "{ended:?}");
    assert!(ended.err().contains("broken"), "{ended:?}");
    assert!(!far.copy().join("started").exists());
}

#[test]
fn ctrl_c_ends_a_copy_and_a_run_elsewhere() {
    let far = Far::new(TASKS);
    std::fs::write(far.place.path("slow-ssh"), "").unwrap();
    let mut client = far.client(&["work", "touch started"]);
    client.until_err("copying");
    far.place.until_state("syncing");
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));
    let runs = far.place.runs();
    assert!(runs.iter().all(|r| r["state"] == "cancelled"), "{runs:?}");
    std::fs::remove_file(far.place.path("slow-ssh")).unwrap();

    client = far.client(&["work", "echo $$ > pid; exec sleep 60"]);
    let pid = eventually("the command", || {
        let work = std::fs::read_dir(far.place.path("far-state/work")).ok()?;
        let mut pids =
            work.filter_map(|e| std::fs::read_to_string(e.ok()?.path().join("pid")).ok());
        pids.next()?.trim().parse::<i32>().ok()
    });
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "it still runs");
}

#[test]
fn a_run_goes_on_when_the_connection_is_lost() {
    let far = Far::new(TASKS);
    let go = far.place.path("go");
    let command = format!(
        "echo one; until [ -e '{}' ]; do sleep 0.05; done; echo two",
        go.display()
    );
    let client = far.client(&["work", &command]);
    eventually("output", || (client.read("out") == b"one\n").then_some(()));
    // The coordinator is what goes, as nobody can cut a connection to this machine.
    far.place.end("coordinator", SIGKILL);
    std::fs::write(go, "").unwrap();
    far.place.start("coordinator");
    let ended = client.end();
    assert_eq!(
        (ended.code, ended.out()),
        (Some(0), "one\ntwo\n"),
        "{ended:?}"
    );
}

#[test]
fn a_detached_run_and_an_undescribed_one_stay_here() {
    let far = Far::new("");
    for args in [&["work", "true"][..], &["--needs", "", "work", "true"]] {
        let why = [&["--why"], args].concat();
        let ended = far.client(&why).end();
        assert!(!ended.out().contains("runs on far"), "{ended:?}");
    }
    let ended = far
        .client(&["--detach", "--on", "far", "work", "true"])
        .end();
    assert!(ended.code != Some(0) || far.place.runs()[0]["state"] == "queued");
}

#[test]
fn a_command_there_can_call_diwork() {
    let far = Far::new(TASKS);
    let command = format!("'{}' . 'echo inner; exit 5'", binary().display());
    let ended = far.client(&["work", &command]).end();
    assert_eq!((ended.code, ended.out()), (Some(5), "inner\n"), "{ended:?}");
}

#[test]
fn cleanup_deletes_the_copies() {
    let far = Far::new(TASKS);
    std::fs::write(far.place.work("file"), "12345").unwrap();
    assert_eq!(far.client(&["work", "true"]).end().code, Some(0));
    let copy = far.copy();
    let ended = far.client(&["cleanup", "0"]).end();
    assert!(ended.out().contains("1 copy of a directory"), "{ended:?}");
    assert!(!copy.exists());
}

#[test]
fn a_client_that_is_killed_takes_its_copy_with_it() {
    let far = Far::new("");
    let slow = far.place.path("slow-ssh");
    std::fs::write(&slow, "").unwrap();
    let client = far.client(&["--on", "far", "work", "true"]);
    client.until_err("copying");
    let hosts = far.place.path("hosts");
    eventually("ssh", || hosts.exists().then_some(()));
    let here = far.place.path("work").display().to_string();
    let copies = || {
        let ps = std::process::Command::new("ps")
            .args(["-axww", "-o", "args"])
            .output();
        let ps = String::from_utf8_lossy(&ps.unwrap().stdout).into_owned();
        ps.lines()
            .filter(|l| l.contains(&here) && l.contains("rsync"))
            .count()
    };
    assert!(copies() > 0);
    client.signal(SIGKILL);
    eventually("the end of rsync", || (copies() == 0).then_some(()));
}

#[test]
fn an_output_of_an_earlier_run_does_not_come_back() {
    let far = Far::new("[copy]\nexclude = [\"made\"]\n");
    let made = far.place.work("made/app");
    let args = |command: &'static str| ["--on", "far", "--output", "made/app", "work", command];
    let first = far
        .client(&args("mkdir -p made; echo old > made/app"))
        .end();
    assert_eq!(first.code, Some(0), "{first:?}");
    std::fs::write(&made, "newer").unwrap();
    assert_eq!(far.client(&args("exit 3")).end().code, Some(3));
    assert_eq!(std::fs::read_to_string(&made).unwrap(), "newer");
}

#[test]
fn an_output_that_cannot_be_written_here_is_a_failure() {
    if unsafe { libc::getuid() } == 0 {
        return; // root can write anywhere
    }
    let far = Far::new("");
    let dir = far.place.work("made");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, PermissionsExt::from_mode(0o555)).unwrap();
    let command = "chmod u+w made; echo x > made/app";
    let args = ["--on", "far", "--output", "made/app", "work", command];
    let ended = far.client(&args).end();
    std::fs::set_permissions(&dir, PermissionsExt::from_mode(0o755)).unwrap();
    assert_eq!(ended.code, Some(125), "{ended:?}");
}

#[test]
fn a_name_is_never_a_part_of_the_code() {
    let far = Far::new("[copy]\nprepare = \"echo ROOT CODE > prepared\"\n");
    std::fs::create_dir(far.place.path("QRCODE-ROOT")).unwrap();
    let ended = far
        .client(&["--on", "far", "QRCODE-ROOT", "cat prepared"])
        .end();
    assert_eq!(
        (ended.code, ended.out()),
        (Some(0), "ROOT CODE\n"),
        "{ended:?}"
    );
}

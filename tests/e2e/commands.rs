//! The commands that look at what is there, and the example for other programs.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::process::Command;

use libc::{SIGINT, SIGKILL, SIGPIPE, SIGTERM};
use serde_json::{Value, json};

use super::WAIT_FOR_GO;
use super::harness::{Client, Ended, MOMENT, Place, binary, eventually, wait};

/// Starts a detached run and returns its id.
fn detached(place: &Place, command: &str) -> String {
    let ended = place.client(["--detach", "work", command]).end();
    assert_eq!(ended.code, Some(0), "{ended:?}");
    ended.out().trim_end().to_string()
}

fn state(place: &Place, run: &str) -> Value {
    let runs = place.runs();
    let run = runs.iter().find(|r| r["run"] == run).unwrap();
    run["state"].clone()
}

#[track_caller]
fn quiet(ended: &Ended) {
    assert_eq!((ended.code, ended.out(), ended.err()), (Some(0), "", ""));
}

// --- status and runners --------------------------------------------------

#[test]
fn status_is_plain_text_or_the_snapshot_as_it_came() {
    let place = Place::running();
    let status = |args: &[&str]| {
        let ended = place.client(["status"].iter().chain(args)).end();
        assert_eq!((ended.code, ended.err()), (Some(0), ""));
        ended.out().to_string()
    };
    assert_eq!(status(&[]), "box  0/8   idle\n");
    detached(&place, WAIT_FOR_GO);
    place.until_state("running");
    let waiting = detached(&place, "true");
    let text = status(&[]);
    assert!(text.starts_with("box  1/8   work until (other, "), "{text}");
    let reason = "\nwaiting    work true (other, 1) · directory in use by r-";
    assert!(text.contains(reason), "{text}");

    let line = status(&["--json"]);
    assert_eq!(line.matches('\n').count(), 1);
    let snapshot: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["runs"][1]["run"], waiting);
    place.go();
}

#[test]
fn the_command_and_its_agent_are_told_and_stay_in_the_history() {
    let place = Place::running();
    // Whoever runs these tests, this one is nearer.
    let mut agent = place.command("/bin/bash");
    let script = r#"cp /bin/bash codex; ./codex -c '"$DIWORK" work "exit 3"; exit $?'"#;
    agent.args(["-c", script]).env("DIWORK", binary());
    agent.env("CLAUDE_CODE_SESSION_ID", "outer");
    agent.env("CODEX_THREAD_ID", "inner");
    let ended = Client::start(agent).end();
    assert_eq!(ended.code, Some(3), "{ended:?}");
    let run = &place.runs()[0];
    let told = ["command", "agent", "agent_session"].map(|field| &run[field]);
    assert_eq!(told, ["exit 3", "codex", "inner"]);
    let history = place.ask(json!({"api": 1, "type": "history", "limit": 1}));
    assert_eq!(history["runs"][0], *run);
    assert!(history.get("next").is_none(), "{history}");
}

#[test]
fn status_json_keeps_what_this_version_does_not_know() {
    let place = Place::new();
    let listener = UnixListener::bind(place.path("state/diwork.sock")).unwrap();
    let line = r#"{"new":[1, 2],"type":"snapshot","api":1,"seq":1,"runs":[],"runners":[]}"#;
    let mut client = place.client(["status", "--json"]);
    let mut stream = accept(&listener);
    writeln!(stream, "{line}").unwrap();
    assert!(wait(&mut client.child).success());
    assert_eq!(client.read("out"), format!("{line}\n").as_bytes());
}

/// Answers every request of one client with this line, and keeps its connections.
fn answered(place: &Place, args: &[&str], line: &str) -> Ended {
    let socket = place.path("state/diwork.sock");
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(socket).unwrap();
    let mut client = place.client(args);
    listener.set_nonblocking(true).unwrap();
    std::thread::scope(|scope| {
        eventually("the end of a client", || {
            if let Ok((stream, _)) = listener.accept() {
                stream.set_nonblocking(false).unwrap();
                // Ends with the connection, so with the client at the latest.
                scope.spawn(move || {
                    for _ in BufReader::new(&stream).lines().map_while(Result::ok) {
                        let _ = writeln!(&stream, "{line}");
                    }
                });
            }
            (!client.is_running()).then_some(())
        });
    });
    client.end()
}

#[test]
fn what_a_later_version_adds_is_shown_as_it_is() {
    let place = Place::new();
    let snapshot = json!({
        "type": "snapshot", "api": 1, "seq": 1, "new": [],
        "runners": [{"name": "box", "online": true, "slots": 8, "used": 4, "blocked": null,
                     "external": [], "new": 1}],
        "runs": [
            {"run": "r-aaaaaaaa", "project": "shop", "dir": "/work/shop", "id": "web",
             "kind": "deploy", "state": "paused", "runner": "box", "weight": 4, "new": {}},
            {"run": "r-bbbbbbbb", "project": "game", "dir": "/work/game", "id": "all",
             "kind": "build", "state": "held", "weight": 2, "waiting_for": "somebody"}],
    });
    let snapshot = snapshot.to_string();
    let status = answered(&place, &["status"], &snapshot);
    let expected = "box  4/8   shop web (deploy, paused) 4\n\
                    held       game all (build, 2) · somebody\n";
    assert_eq!((status.code, status.out()), (Some(0), expected));
    let list = answered(&place, &["runner", "list"], &snapshot);
    assert_eq!((list.code, list.out()), (Some(0), "box  online  4/8\n"));
    // It has looked for it, so the snapshot was understood.
    let prefix = answered(&place, &["cancel", "r-c"], &snapshot);
    prefix.failed_with("r-c is not the beginning");
}

#[test]
fn an_answer_that_cannot_be_read_is_125() {
    let place = Place::new();
    for args in [
        &["status"][..],
        &["status", "--json"],
        &["runner", "list"],
        &["runner", "drain", "box"],
        &["cancel", "r-00000000"],
        &["cancel", "r-0"],
        &["logs", "r-00000000"],
    ] {
        for line in [r#"{"type":"snapshot","runs":7}"#, "{nonsense", "7"] {
            let ended = answered(&place, args, line);
            // --json passes on what it does not understand.
            if args.contains(&"--json") && line.contains("snapshot") {
                assert_eq!(ended.code, Some(0));
            } else {
                ended.failed_with("diwork: ");
            }
        }
    }
}

#[test]
fn a_drained_runner_starts_nothing_until_it_is_resumed() {
    let place = Place::running();
    // What follows is what this machine can do.
    let list = || place.client(["runner", "list"]).end().out().to_string();
    assert!(list().starts_with("box  online  0/8  "), "{}", list());
    quiet(&place.client(["runner", "drain", "box"]).end());
    assert!(list().starts_with("box  draining  0/8  "), "{}", list());
    let status = place.client(["status"]).end();
    assert_eq!(status.out(), "box  0/8   draining\n");
    let run = detached(&place, "true");
    std::thread::sleep(MOMENT);
    assert_eq!(state(&place, &run), "queued");
    quiet(&place.client(["runner", "resume", "box"]).end());
    assert_eq!(place.client(["wait", &run]).end().code, Some(0));
    let ended = place.client(["runner", "forget", "box"]).end();
    assert_eq!(ended.code, Some(125));
    assert_eq!(ended.err(), "diwork: box is connected\n");
    for command in ["drain", "resume", "forget"] {
        let ended = place.client(["runner", command, "attic"]).end();
        ended.failed_with("there is no runner attic");
    }
}

// --- one run -------------------------------------------------------------

#[test]
fn wait_returns_the_run_exit_code() {
    let place = Place::running();
    let run = detached(&place, &format!("echo output; {WAIT_FOR_GO}; exit 7"));
    let mut waiting = place.client(["wait", &run]);
    place.until_state("running");
    std::thread::sleep(MOMENT);
    assert!(waiting.is_running());
    place.go();
    // Also for a run that has already ended.
    for ended in [waiting.end(), place.client(["wait", &run]).end()] {
        assert_eq!((ended.code, ended.out(), ended.err()), (Some(7), "", ""));
    }

    let run = detached(&place, "exec sleep 100");
    let waiting = place.client(["wait", &run]);
    place.until_state("running");
    quiet(&place.client(["cancel", &run]).end());
    waiting
        .end()
        .failed_with(&format!("{run} was ended: cancelled"));
    let unknown = place.client(["wait", "r-00000000"]).end();
    unknown.failed_with("there is no run r-00000000");
}

#[test]
fn the_result_is_known_also_when_the_runner_is_away() {
    let place = Place::running();
    let run = detached(&place, "exit 7");
    place.until_state("finished");
    place.end("runner", SIGTERM);
    assert_eq!(place.client(["wait", &run]).end().code, Some(7));
    let ended = place.client(["logs", &run]).end();
    ended.failed_with("box, which has the output, is not connected");
}

#[test]
fn logs_follow_ends_with_the_run() {
    let place = Place::running();
    let command = format!("printf 'a\\377'; echo b >&2; {WAIT_FOR_GO}; printf end; exit 3");
    let run = detached(&place, &command);
    let mut following = place.client(["logs", "-f", &run]);
    eventually("the first output", || {
        (following.read("out") == b"a\xff").then_some(())
    });
    // Without -f it ends although the run goes on.
    let now = place.client(["logs", &run]).end();
    let expected = |out: &[u8]| Ended {
        code: Some(0),
        out: out.into(),
        err: b"b\n".into(),
    };
    assert_eq!(now, expected(b"a\xff"));
    assert!(following.is_running());
    place.go();
    assert_eq!(following.end(), expected(b"a\xffend"));
    assert_eq!(place.client(["logs", &run]).end(), expected(b"a\xffend"));
}

#[test]
fn logs_that_are_not_there_are_125() {
    let place = Place::running();
    let run = detached(&place, "echo x; rm \"$DIWORK_STATE_DIR\"/logs/*");
    place.until_state("finished");
    for args in [&["logs", &run][..], &["logs", "-f", &run]] {
        let ended = place.client(args).end();
        ended.failed_with("some output is missing: ");
    }
}

#[test]
fn cancel_of_an_unknown_run_is_125() {
    let place = Place::running();
    let ended = place.client(["cancel", "r-00000000"]).end();
    ended.failed_with("there is no run r-00000000");
    let run = detached(&place, "true");
    place.until_state("finished");
    let ended = place.client(["cancel", &run]).end();
    ended.failed_with(&format!("{run} has already ended"));
}

#[test]
fn priority_moves_a_waiting_run_and_refuses_any_other() {
    let place = Place::running();
    let priority = |run: &str, n: &str| place.client(["priority", run, n]).end();
    let active = detached(&place, WAIT_FOR_GO);
    place.until_state("running");
    let first = detached(&place, "echo first >>order");
    let second = detached(&place, "echo second >>order");
    quiet(&priority(&second[..6], "10"));
    quiet(&priority(&first, "-1"));
    let status = place.client(["status"]).end();
    let waiting: Vec<_> = status.out().lines().skip(1).collect();
    assert_eq!(waiting.len(), 2);
    assert!(waiting[0].contains(" · priority 10 · directory in use"));
    assert!(waiting[1].contains(" · priority -1 · directory in use"));
    priority(&active, "1").failed_with("no longer waits");
    place.go();
    for run in [&active, &first, &second] {
        assert_eq!(place.client(["wait", run]).end().code, Some(0));
    }
    let order = std::fs::read_to_string(place.work("order")).unwrap();
    assert_eq!(order, "second\nfirst\n");
    priority(&active, "1").failed_with("has already ended");
    priority("r-00000000", "1").failed_with("there is no run r-00000000");
    let old = r#"{"type":"error","code":"bad_request","message":"not a request"}"#;
    let ended = answered(&place, &["priority", "r-00000000", "1"], old);
    ended.failed_with("the coordinator is older than this diwork");
}

#[test]
fn cleanup_deletes_old_output_and_nothing_else() {
    let place = Place::running();
    let run = detached(&place, "echo new");
    assert_eq!(place.client(["wait", &run]).end().code, Some(0));
    let log = |name: &str| place.path("state/logs").join(name);
    let day = std::time::Duration::from_secs(24 * 60 * 60);
    for (name, days) in [
        ("r-00000001.log", 9),
        ("r-00000002.log", 5),
        ("notes.log", 9),
    ] {
        std::fs::write(log(name), "12345").unwrap();
        let file = std::fs::File::options().write(true).open(log(name));
        let modified = std::time::SystemTime::now() - days * day;
        file.unwrap().set_modified(modified).unwrap();
    }
    let cleanup = |args: &[&str]| {
        let ended = place.client(["cleanup"].iter().chain(args)).end();
        assert_eq!((ended.code, ended.err()), (Some(0), ""));
        ended.out().to_string()
    };
    let dry = "box: would delete the output of 1 run, 5 B\n";
    assert_eq!(cleanup(&["--dry-run"]), dry);
    assert_eq!(cleanup(&["7", "--dry-run"]), dry);
    assert!(log("r-00000001.log").exists());
    assert_eq!(cleanup(&[]), "box: deleted the output of 1 run, 5 B\n");
    assert!(!log("r-00000001.log").exists() && log("r-00000002.log").exists());
    // The end of the new one may still have to be told, so its output stays.
    assert_eq!(cleanup(&["0"]), "box: deleted the output of 1 run, 5 B\n");
    assert!(!log("r-00000002.log").exists() && log("notes.log").exists());
    assert_eq!(place.client(["logs", &run]).end().out(), "new\n");
    let old = r#"{"type":"error","code":"bad_request","message":"not a request"}"#;
    answered(&place, &["cleanup"], old).failed_with("the coordinator is older than this diwork");
}

#[test]
fn the_beginning_of_an_id_is_enough_when_only_one_run_has_it() {
    let place = Place::running();
    let run = detached(&place, "exec sleep 100");
    // Too little to mean one run, even if there is only one.
    for short in ["", "r", "r-"] {
        let ended = place.client(["cancel", short]).end();
        ended.failed_with("is not the id of a run");
    }
    let other = if run.starts_with("r-0") { "r-1" } else { "r-0" };
    let ended = place.client(["cancel", other]).end();
    ended.failed_with(&format!("{other} is not the beginning"));
    quiet(&place.client(["cancel", &run[..6]]).end());
    assert_eq!(place.until_state("cancelled")["run"], run);
}

#[test]
fn whoever_only_looks_at_a_run_never_ends_it() {
    let place = Place::running();
    // Not detached, so it has an owner.
    let owner = place.run(&format!("echo begin; {WAIT_FOR_GO}; exit 4"));
    let run = place.until_state("running")["run"].clone();
    let run = run.as_str().unwrap();
    for signal in [SIGINT, SIGTERM, SIGKILL] {
        let following = place.client(["logs", "-f", run]);
        following.until_out("begin");
        let waiting = place.client(["wait", run]);
        std::thread::sleep(MOMENT);
        following.signal(signal);
        waiting.signal(signal);
        following.end();
        waiting.end();
    }
    std::thread::sleep(MOMENT);
    assert_eq!(state(&place, run), "running");
    place.go();
    assert_eq!(owner.end().code, Some(4));
}

#[test]
fn followers_survive_a_restart_of_the_coordinator() {
    let place = Place::running();
    let first = detached(&place, &format!("echo begin; {WAIT_FOR_GO}; echo end"));
    let second = detached(&place, "exit 6");
    let following = place.client(["logs", "-f", &first]);
    let waiting = place.client(["wait", &second]);
    // By this both have shown that they are connected.
    following.until_out("begin\n");
    waiting.until_err("diwork: waiting: directory in use by r-");
    place.end("coordinator", SIGKILL);
    // It is away for a while, so that they also fail to connect.
    std::thread::sleep(MOMENT);
    place.start("coordinator");
    place.go();
    assert_eq!(waiting.end().code, Some(6));
    let ended = following.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "begin\nend\n"));
}

// --- events --------------------------------------------------------------

#[test]
fn events_are_lines_with_the_local_time_or_what_came() {
    let place = Place::running();
    let raw = place.client(["events", "--json"]);
    raw.until_out("\"snapshot\"");
    let mut command = place.diwork();
    command.arg("events").env("TZ", "XXX-3");
    let lines = Client::start(command);
    // It prints nothing until something happens.
    eventually("both", || {
        place.client(["runner", "drain", "box"]).end();
        place.client(["runner", "resume", "box"]).end();
        let out = lines.read("out");
        out.ends_with(b"runner.free       box\n").then_some(())
    });
    let run = detached(&place, "exit 3");
    let finished = format!("  run.finished      {run}  work exit (other, 1) · box · exit code 3");
    lines.until_out(&finished);
    raw.until_out("run.finished");

    let out = String::from_utf8(raw.read("out")).unwrap();
    let last: Value = serde_json::from_str(out.lines().last().unwrap()).unwrap();
    assert_eq!((&last["run"], &last["exit_code"]), (&json!(run), &json!(3)));
    let ts = last["ts"].as_str().unwrap();
    let hour = (ts[11..13].parse::<u32>().unwrap() + 3) % 24;
    let out = String::from_utf8(lines.read("out")).unwrap();
    let line = out.lines().last().unwrap();
    assert!(line.starts_with(&format!("{hour:02}{}  ", &ts[13..19])));
    assert_eq!(String::from_utf8(lines.read("err")).unwrap(), "");
}

/// Waits for a client and reads its request.
pub fn accept(listener: &UnixListener) -> UnixStream {
    listener.set_nonblocking(true).unwrap();
    let (stream, _) = eventually("a client", || listener.accept().ok());
    stream.set_nonblocking(false).unwrap();
    stream
}

pub fn request(stream: &UnixStream) -> Value {
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

#[test]
fn events_go_on_from_the_last_one_and_skip_what_they_cannot_read() {
    let place = Place::new();
    let listener = UnixListener::bind(place.path("state/diwork.sock")).unwrap();
    let raw = place.client(["events", "--json"]);
    let mut stream = accept(&listener);
    assert_eq!(request(&stream), json!({"api": 1, "type": "subscribe"}));
    let news = r#"{"seq":8,"ts":"x","type":"news.arrived", "x":[]}"#;
    let snapshot = r#"{"type":"snapshot","api":1,"seq":7,"runners":[],"runs":[]}"#;
    write!(stream, "{snapshot}\n{{nonsense\n{news}\n{{\"half").unwrap();
    drop(stream);
    let stream = accept(&listener);
    assert_eq!(request(&stream)["since"], 8);
    raw.until_err("diwork: connected to the coordinator again\n");
    assert_eq!(raw.read("out"), format!("{snapshot}\n{news}\n").as_bytes());
    drop((raw, stream));

    let lines = place.client(["events"]);
    let mut stream = accept(&listener);
    request(&stream);
    let known = r#"{"seq":9,"ts":"x","type":"runner.offline","runner":"box","new":1}"#;
    write!(stream, "{snapshot}\n{{nonsense\n{news}\n{known}\n").unwrap();
    lines.until_out("box\n");
    assert_eq!(lines.read("out"), b"x  runner.offline    box\n");
}

#[test]
fn events_reconnect_after_a_restart_and_say_so() {
    let place = Place::running();
    let events = place.client(["events", "--json"]);
    events.until_out("snapshot");
    place.end("coordinator", SIGTERM);
    std::thread::sleep(MOMENT);
    place.start("coordinator");
    events.until_err("diwork: connected to the coordinator again\n");
    events.until_err("diwork: some events in between may be missing\n");
    let run = detached(&place, "true");
    events.until_out(&run);
}

#[test]
fn an_error_instead_of_events_is_125() {
    let place = Place::new();
    let listener = UnixListener::bind(place.path("state/diwork.sock")).unwrap();
    let events = place.client(["events"]);
    let mut stream = accept(&listener);
    writeln!(
        stream,
        r#"{{"type":"error","code":"x","message":"no more"}}"#
    )
    .unwrap();
    events.end().failed_with("diwork: no more\n");
}

// --- a closed stdout -----------------------------------------------------

#[test]
fn a_closed_stdout_ends_every_command_quietly() {
    let place = Place::running();
    let run = detached(&place, "echo begin; exec sleep 100");
    place.until_state("running");
    for args in [
        &["status"][..],
        &["status", "--json"],
        &["runner", "list"],
        &["logs", &run],
        // These have nothing more to write, and notice it all the same.
        &["logs", "-f", &run],
        &["events"],
        &["events", "--json"],
    ] {
        let mut command = place.diwork();
        command.args(args);
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let ended = Client::start_with_stdout(command, writer.into()).end();
        assert_eq!(ended.code, Some(128 + SIGPIPE), "{args:?}");
        assert_eq!(ended.err(), "", "{args:?}");
    }
    assert_eq!(state(&place, &run), "running");
}

#[test]
fn a_reader_that_leaves_later_is_noticed_without_an_event() {
    let place = Place::running();
    let mut command = place.diwork();
    command.args(["events", "--json"]);
    let (mut reader, writer) = std::io::pipe().unwrap();
    let events = Client::start_with_stdout(command, writer.into());
    reader.read_exact(&mut [0]).unwrap();
    drop(reader);
    let ended = events.end();
    assert_eq!((ended.code, ended.err()), (Some(128 + SIGPIPE), ""));
}

// --- arguments -----------------------------------------------------------

#[test]
fn wrong_arguments_of_a_command_show_how_it_is_used() {
    let place = Place::new();
    for (args, message) in [
        (&["status", "-x"][..], "status [--json]"),
        (&["events", "x"], "events [--json]"),
        (&["logs"], "logs [-f] <run>"),
        (&["logs", "-x"], "logs [-f] <run>"),
        (&["cancel"], "cancel <run>"),
        (&["priority", "r-0"], "priority <run> <N>"),
        (&["priority", "r-0", "high"], "priority <run> <N>"),
        (&["wait", "a", "b"], "wait <run>"),
        (&["runner"], "runner list"),
        (&["runner", "drain"], "drain <name>"),
        (&["runner", "install", "-x"], "install [--force]"),
    ] {
        place.client(args).end().failed_with(message);
    }
    place
        .client(["status"])
        .end()
        .failed_with("the coordinator is not running");
}

// --- the example ---------------------------------------------------------

/// Builds the example next to the binary, unless it is up to date.
fn watch() -> std::path::PathBuf {
    // <target>/<profile>/diwork
    let binary = Path::new(env!("CARGO_BIN_EXE_diwork"));
    let profile = binary.parent().unwrap();
    let mut cargo = Command::new(env!("CARGO"));
    cargo.current_dir(env!("CARGO_MANIFEST_DIR"));
    cargo.args(["build", "--quiet", "--offline", "--example", "watch"]);
    if profile.ends_with("release") {
        cargo.arg("--release");
    }
    cargo.arg("--target-dir").arg(profile.parent().unwrap());
    assert!(cargo.status().unwrap().success());
    profile.join("examples/watch")
}

#[test]
fn watch_example_reconnects_after_a_restart() {
    let example = watch();
    let place = Place::running();
    let first = detached(&place, WAIT_FOR_GO);
    place.until_state("running");
    let watching = Client::start(place.command(&example));
    watching.until_out("box: 1 of 8 slots");
    watching.until_out(&first);
    let count = |text: &str| {
        let out = String::from_utf8(watching.read("out")).unwrap();
        out.matches(text).count()
    };
    let snapshots = count("box: 1 of 8 slots");
    place.end("coordinator", SIGKILL);
    std::thread::sleep(MOMENT);
    place.start("coordinator");
    eventually("the state again", || {
        (count("box: ") > snapshots).then_some(())
    });
    place.go();
    watching.until_out(&format!("run.finished {first}"));
}

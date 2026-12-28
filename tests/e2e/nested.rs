//! diwork called by a command that diwork runs. Each of these would wait for its own
//! outer run if it were queued: they share a directory.

use std::os::unix::net::UnixStream;
use std::path::PathBuf;

use super::commands::{accept, request};
use super::*;

/// Runs `script` as the outer command. In it, `$diwork` is the program.
fn outer(place: &Place, options: &[&str], script: &str) -> Client {
    outer_for("20s", place, options, script)
}

/// With another time limit.
fn outer_for(limit: &str, place: &Place, options: &[&str], script: &str) -> Client {
    let mut command = place.diwork();
    command.args(["--timeout", limit]).args(options);
    command.args(["work", script]).env("diwork", binary());
    Client::start(command)
}

fn note(ended_err: &str) -> &str {
    let line = ended_err.lines().find(|l| l.contains("running inside r-"));
    line.unwrap_or_else(|| panic!("no note: {ended_err}"))
}

#[test]
fn a_nested_call_runs_inside_the_outer_run() {
    let place = Place::running();
    let script = "echo $DIWORK_RUN; \"$diwork\" . 'echo in; echo err >&2; echo $DIWORK_RUN; exit 7'; \
                  echo \"code $?\"; exit 3";
    let ended = outer(&place, &["--weight", "8"], script).end();
    assert_eq!(ended.code, Some(3), "{ended:?}");
    let runs = place.runs();
    assert_eq!(runs.len(), 1);
    let run = runs[0]["run"].as_str().unwrap();
    assert_eq!(ended.out(), format!("{run}\nin\n{run}\ncode 7\n"));
    let note = format!("diwork: running inside {run}, no slots of its own\n");
    assert_eq!(ended.err(), format!("{note}err\n"));
}

#[test]
fn a_nested_call_takes_part_in_no_queue_whatever_its_priority() {
    let place = Place::running();
    let script = "until [ -e go ]; do sleep 0.05; done; \"$diwork\" --priority -5 . 'echo in'";
    let outer = outer(&place, &["--weight", "8"], script);
    place.until_state("running");
    let urgent = place.client(["--priority", "10", "config", "echo urgent"]);
    urgent.until_err("diwork: waiting: ");
    place.go();
    assert_eq!(outer.end().out(), "in\n");
    assert_eq!(urgent.end().out(), "urgent\n");
}

#[test]
fn several_levels_work_and_pass_every_byte() {
    let place = Place::running();
    let bytes: Vec<u8> = (0..3_000_001u32).map(|i| (i * 7 + i / 251) as u8).collect();
    std::fs::write(place.work("out.bin"), &bytes).unwrap();
    let script = r#""$diwork" . '"$diwork" . "\"\$diwork\" . \"cat out.bin; exit 5\""'"#;
    let ended = outer(&place, &[], script).end();
    assert_eq!(ended.code, Some(5), "{}", ended.err());
    assert!(ended.out == bytes, "{}", ended.out.len());
    assert_eq!(ended.err().matches("running inside r-").count(), 3);
    assert_eq!(place.runs().len(), 1);
}

#[test]
fn the_settings_of_the_task_and_the_machine_apply() {
    let place = Place::new();
    let config = "setup = 'level=$((${level:-0} + 1)); export level'\n\
                  [env]\nBOTH = \"runner\"\n";
    std::fs::write(place.path("config/runner.toml"), runner_toml(config)).unwrap();
    let project = "[tasks.slow]\nmatch = \"*sleep 100\"\ntimeout = \"1s\"\n";
    std::fs::write(place.work("diwork.toml"), project).unwrap();
    place.start("coordinator");
    place.start("runner");
    let script = "BOTH=mine \"$diwork\" . 'echo $level $BOTH'; \
                  \"$diwork\" . 'echo $$ >pid; exec sleep 100'; echo $?; \
                  \"$diwork\" missing true; echo $?; \
                  \"$diwork\" . 'kill -9 $$'; echo $?";
    let client = outer(&place, &["--id", "outer"], script);
    let slow = place.process("pid");
    let ended = client.end();
    assert_eq!(ended.out(), "2 runner\n125\n125\n137\n", "{ended:?}");
    let err = ended.err();
    assert!(
        err.contains("diwork: the command was ended: timeout\n"),
        "{err}"
    );
    assert!(err.contains("diwork: missing: "), "{err}");
    assert!(!alive(slow));
}

#[test]
fn a_lock_that_the_outer_run_does_not_hold_is_refused() {
    let place = Place::running();
    let script = "\"$diwork\" --lock port . 'echo port'; \
                  \"$diwork\" --lock port --lock phone . 'touch ran'; echo $?; \
                  \"$diwork\" --why --lock phone . 'touch ran'; echo $?";
    let ended = outer(&place, &["--lock", "port"], script).end();
    let run = place.runs()[0]["run"].as_str().unwrap().to_string();
    let refusal = format!("this runs inside {run}, which does not hold the lock phone");
    let out = format!("port\n125\nwould be refused\n{refusal}\n0\n");
    assert_eq!(ended.out(), out, "{ended:?}");
    let said = format!("diwork: {refusal}\n");
    assert_eq!(ended.err().matches(&said).count(), 1, "{ended:?}");
    assert!(!place.work("ran").exists());
}

#[test]
fn what_this_machine_cannot_do_is_refused() {
    let place = Place::running();
    let script = "\"$diwork\" --needs gpu . 'touch ran'; echo $?; \
                  \"$diwork\" --on attic . 'touch ran'; echo $?";
    let ended = outer(&place, &[], script).end();
    assert_eq!(ended.out(), "125\n125\n", "{ended:?}");
    assert!(ended.err().contains("box has no gpu"), "{ended:?}");
    assert!(ended.err().contains("not on attic"), "{ended:?}");
    assert!(!place.work("ran").exists());
}

#[test]
fn a_larger_weight_is_said() {
    let place = Place::running();
    let script = "\"$diwork\" --kind build . true; \"$diwork\" --weight 2 . true; \
                  \"$diwork\" --why --kind build . true";
    let ended = outer(&place, &["--weight", "2"], script).end();
    assert_eq!(ended.code, Some(0));
    let run = place.runs()[0]["run"].as_str().unwrap().to_string();
    let small = format!("running inside {run}, no slots of its own");
    let larger = format!("{small}; it would take 4 slots, but that run has 2");
    let expected = format!("diwork: {larger}\ndiwork: {small}\n");
    assert_eq!(ended.err(), expected);
    assert_eq!(
        ended.out(),
        "would start now\n".to_string() + &larger + "\n"
    );
}

#[test]
fn a_detached_call_is_queued_as_usual() {
    let place = Place::running();
    let script = "\"$diwork\" --detach . 'echo $DIWORK_RUN >inner'; \
                  \"$diwork\" --why --detach . true; echo $DIWORK_RUN";
    let ended = outer(&place, &[], script).end();
    assert_eq!(ended.code, Some(0), "{ended:?}");
    assert!(
        ended
            .out()
            .contains("would not start now\ndirectory in use by r-")
    );
    let lines: Vec<&str> = ended.out().lines().collect();
    let (inner, outer) = (lines[0], lines[lines.len() - 1]);
    assert_ne!(inner, outer);
    let seen = eventually("the detached run", || {
        std::fs::read_to_string(place.work("inner"))
            .ok()
            .filter(|s| s.ends_with('\n'))
    });
    assert_eq!(seen.trim(), inner);
    assert!(!ended.err().contains("running inside"), "{ended:?}");
}

#[test]
fn a_run_that_is_over_is_ignored() {
    let place = Place::running();
    let ended = place.run("echo $DIWORK_RUN").end();
    let over = ended.out().trim().to_string();
    for run in [&*over, "r-00000000", ""] {
        let mut late = place.diwork();
        late.args(["work", "echo $DIWORK_RUN"])
            .env("DIWORK_RUN", run);
        let ended = Client::start(late).end();
        assert_eq!((ended.code, ended.err()), (Some(0), ""), "{run}");
        assert_ne!(ended.out().trim(), run);
    }
}

#[test]
fn without_a_coordinator_a_nested_call_fails_after_a_while() {
    let place = Place::running();
    let script = format!("{WAIT_FOR_GO}; \"$diwork\" . 'touch ran' 2>err; echo $? >code");
    let _client = outer_for("60s", &place, &[], &script);
    place.until_state("running");
    place.end("coordinator", SIGKILL);
    let begin = Instant::now();
    place.go();
    let code = eventually("the code", || {
        std::fs::read_to_string(place.work("code"))
            .ok()
            .filter(|s| s.ends_with('\n'))
    });
    assert_eq!(code, "125\n");
    assert!(begin.elapsed() > Duration::from_secs(20));
    let err = std::fs::read_to_string(place.work("err")).unwrap();
    assert!(err.contains("waiting for the coordinator"), "{err}");
    assert!(err.contains("the coordinator is not running"), "{err}");
    assert!(!place.work("ran").exists());
}

#[test]
fn a_nested_call_waits_for_a_coordinator_that_is_being_restarted() {
    let place = Place::running();
    let script = format!(
        "{WAIT_FOR_GO}; touch calls; \"$diwork\" . 'echo here'; echo $?; \
         \"$diwork\" ../other 'echo there'; echo $?"
    );
    let client = with_other(&place, &script);
    place.until_state("running");
    place.end("coordinator", SIGTERM);
    place.go();
    appears(place.work("calls"));
    std::thread::sleep(Duration::from_secs(1));
    place.start("coordinator");
    let ended = client.end();
    assert_eq!(ended.out(), "here\n0\nthere\n0\n", "{ended:?}");
}

/// A coordinator to play, which has an active run in `work`.
struct Played {
    place: Place,
    listener: UnixListener,
    status: Value,
    run: String,
}

impl Played {
    fn new() -> Played {
        let place = Place::running();
        std::fs::create_dir(place.path("other")).unwrap();
        let outer = outer(&place, &[], WAIT_FOR_GO);
        let run = place.until_state("running")["run"].as_str().unwrap().into();
        let status = place.ask(json!({"type": "status"}));
        // Nobody else may connect.
        for service in ["runner", "coordinator"] {
            place.end(service, SIGKILL);
        }
        drop(outer);
        let socket = place.path("state/diwork.sock");
        std::fs::remove_file(&socket).unwrap();
        let listener = UnixListener::bind(socket).unwrap();
        Played {
            place,
            listener,
            status,
            run,
        }
    }

    fn nested(&self, dir: &str) -> Client {
        let mut command = self.place.diwork();
        command.args([dir, "echo ran"]).env("DIWORK_RUN", &self.run);
        Client::start(command)
    }

    /// The next connection, once it has asked for this.
    fn asked(&self, kind: &str) -> UnixStream {
        let stream = accept(&self.listener);
        assert_eq!(request(&stream)["type"], kind);
        stream
    }

    fn tell_status(&self, mut stream: &UnixStream) {
        writeln!(stream, "{}", self.status).unwrap();
    }

    /// A nested client that has asked for `other` when the coordinator goes away.
    fn left_alone(self) -> (Place, Client) {
        let client = self.nested("other");
        let stream = self.asked("status");
        self.tell_status(&stream);
        assert_eq!(request(&stream)["type"], "nest");
        std::fs::remove_file(self.place.path("state/diwork.sock")).unwrap();
        drop(self.listener);
        drop(stream);
        // It has to notice that.
        std::thread::sleep(MOMENT);
        (self.place, client)
    }
}

#[test]
fn a_nested_client_whose_command_never_started_says_goodbye_only_for_a_moment() {
    let (_place, client) = Played::new().left_alone();
    let begin = Instant::now();
    client.signal(SIGTERM);
    let ended = client.end();
    assert!(begin.elapsed() < Duration::from_secs(5), "{ended:?}");
    assert_eq!((ended.code, ended.out()), (Some(143), ""));
    assert!(ended.err().contains("cannot reach the coordinator"));
}

#[test]
fn a_second_signal_ends_the_goodbye_of_a_nested_client() {
    let (_place, client) = Played::new().left_alone();
    client.signal(SIGTERM);
    // Two at once would count as one.
    std::thread::sleep(MOMENT / 2);
    client.signal(SIGINT);
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(143), ""));
    // It did not come to that.
    assert!(!ended.err().contains("cannot reach"), "{ended:?}");
}

#[test]
fn a_coordinator_that_never_answers_fails_a_nested_call_after_a_while() {
    let played = Played::new();
    let first = played.nested("work");
    let _no_status = played.asked("status");
    let second = played.nested("other");
    let no_nest = played.asked("status");
    played.tell_status(&no_nest);
    assert_eq!(request(&no_nest)["type"], "nest");
    for client in [first, second] {
        let ended = client.end();
        ended.failed_with("the coordinator has not answered within 30 s");
    }
}

#[test]
fn the_time_for_a_restart_begins_when_the_coordinator_is_gone() {
    let played = Played::new();
    let client = played.nested("work");
    for pause in [28, 4] {
        let stream = played.asked("status");
        std::thread::sleep(Duration::from_secs(pause));
        drop(stream);
    }
    played.tell_status(&played.asked("status"));
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "ran\n"), "{ended:?}");
}

#[test]
fn restarts_of_the_coordinator_fail_no_nested_call() {
    let place = Place::running();
    std::fs::create_dir(place.path("other")).unwrap();
    let script = "touch calls; i=0; until [ -e go ]; do i=$((i + 1)); \
                  \"$diwork\" . true || echo \"here $i\"; \
                  \"$diwork\" ../other true || echo \"there $i\"; done; echo done";
    let client = outer_for("60s", &place, &[], script);
    appears(place.work("calls"));
    for _ in 0..5 {
        std::thread::sleep(MOMENT);
        place.end("coordinator", SIGTERM);
        std::thread::sleep(Duration::from_millis(100));
        place.start("coordinator");
    }
    std::thread::sleep(MOMENT);
    place.go();
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "done\n"), "{ended:?}");
}

#[test]
fn a_nested_client_that_waits_for_the_coordinator_can_be_ended() {
    let place = Place::running();
    let script =
        format!("{WAIT_FOR_GO}; \"$diwork\" . 'touch ran' & echo $! >client; wait $!; echo $?");
    let client = outer(&place, &[], &script);
    place.until_state("running");
    place.end("coordinator", SIGKILL);
    place.go();
    let nested = place.process("client");
    std::thread::sleep(MOMENT);
    unsafe { libc::kill(nested.0, SIGTERM) };
    ends(nested);
    place.start("coordinator");
    assert_eq!(client.end().out(), "143\n");
    assert!(!place.work("ran").exists());
}

#[test]
fn a_signal_to_the_nested_client_ends_only_its_command() {
    let place = Place::running();
    let script = "\"$diwork\" . 'trap \"echo cleaned; exit 3\" TERM; sleep 100 & echo $! >child; \
                  echo $$ >pid; while :; do sleep 0.05; done' & echo $! >client; \
                  wait $!; echo $?; touch after; until [ -e go ]; do sleep 0.05; done";
    let client = outer(&place, &[], script);
    let (command, child) = (place.process("pid"), place.process("child"));
    let nested = place.process("client");
    unsafe { libc::kill(nested.0, SIGTERM) };
    eventually("what comes after it", || {
        place.work("after").exists().then_some(())
    });
    assert!(!alive(command) && !alive(child));
    place.go();
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "cleaned\n143\n"));
    note(ended.err());
}

#[test]
fn what_a_nested_command_leaves_behind_ends_with_it_or_with_the_outer_run() {
    let place = Place::running();
    // Nobody can have seen whose child the first one is.
    let script = "\"$diwork\" . 'sleep 100 & echo $! >quick'; \
                  \"$diwork\" . 'sleep 100 & echo $! >child; sleep 3'; touch after; \
                  until [ -e go ]; do sleep 0.05; done";
    let client = outer(&place, &[], script);
    let (quick, child) = (place.process("quick"), place.process("child"));
    eventually("what comes after it", || {
        place.work("after").exists().then_some(())
    });
    assert!(!alive(child));
    place.go();
    let ended = client.end();
    assert_eq!(ended.code, Some(0), "{ended:?}");
    assert!(!alive(quick));
}

#[test]
fn the_end_of_the_outer_run_ends_nested_commands() {
    let place = Place::running();
    let nested = "trap \"\" TERM; echo $$ >pid; while :; do sleep 0.05; done";
    let client = outer(&place, &[], &format!("\"$diwork\" . '{nested}'"));
    let command = place.process("pid");
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));
    ends(command);
}

#[test]
fn a_shared_program_survives_the_nested_command_that_started_it() {
    let place = Place::new();
    let config = "shared = [\"server\"]\n";
    std::fs::write(place.path("config/runner.toml"), runner_toml(config)).unwrap();
    place.start("coordinator");
    place.start("runner");
    let script = "cp /bin/bash server; \
                  \"$diwork\" . './server -c \"echo \\$\\$ >server.pid; sleep 100 & \
                  echo \\$! >worker.pid; wait\" >/dev/null 2>&1 & \
                  sleep 100 & echo $! >other; until [ -e worker.pid ]; do sleep 0.05; done; \
                  sleep 3'";
    let client = outer(&place, &[], script);
    let server = [place.process("server.pid"), place.process("worker.pid")];
    let other = place.process("other");
    let ended = client.end();
    assert_eq!(ended.code, Some(0), "{ended:?}");
    ends(other);
    std::thread::sleep(MOMENT);
    let left = server.map(alive);
    // Nobody else ends them.
    for (pid, _) in server.into_iter().filter(|p| alive(*p)) {
        unsafe { libc::kill(pid, SIGKILL) };
    }
    assert_eq!(left, [true; 2]);
}

const UNTIL_GO: &str = "until [ -e ../work/go ]; do sleep 0.05; done";

/// Runs `script` as in `outer`, with a directory `other` beside its own.
fn with_other(place: &Place, script: &str) -> Client {
    let _ = std::fs::create_dir(place.path("other"));
    outer(place, &[], script)
}

fn run_in(place: &Place, dir: &str) -> Value {
    let dir = canonical(&place.path(dir));
    eventually(&dir, || place.runs().into_iter().find(|r| r["dir"] == *dir))
}

/// A run in `other` that waits, with the reason.
fn waits_for_other(place: &Place, reason: &str) {
    eventually(reason, || {
        let run = run_in(place, "other");
        assert_eq!(run["state"], "queued", "{run}");
        (run["waiting_for"] == *reason).then_some(())
    });
}

fn appears(path: PathBuf) {
    eventually(&path.display().to_string(), || path.exists().then_some(()));
}

#[test]
fn a_nested_call_does_not_enter_the_directory_of_another_run() {
    let place = Place::running();
    std::fs::create_dir(place.path("other")).unwrap();
    let there = place.client(["other", &format!("touch started; {UNTIL_GO}")]);
    appears(place.path("other/started"));
    let script = "\"$diwork\" ../other 'touch ran'; echo $?; \
                  \"$diwork\" --why ../other 'touch ran'; echo $?; echo $DIWORK_RUN";
    let ended = with_other(&place, script).end();
    let run = run_in(&place, "other")["run"].as_str().unwrap().to_string();
    let inside = ended.out().lines().last().unwrap();
    let refusal = format!("this runs inside {inside}: directory in use by {run} on box");
    let out = format!("125\nwould be refused\n{refusal}\n0\n{inside}\n");
    assert_eq!(ended.out(), out, "{ended:?}");
    assert_eq!(ended.err(), format!("diwork: {refusal}\n"));
    assert!(!place.path("other/ran").exists());
    place.go();
    assert_eq!(there.end().code, Some(0));
}

#[test]
fn a_run_waits_for_the_nested_calls_in_its_directory() {
    let place = Place::running();
    // Both at once, and a second level that uses it as well.
    let script = "\"$diwork\" ../other 'touch one; until [ -e go1 ]; do sleep 0.05; done' & \
                  \"$diwork\" ../other '\"$diwork\" . \"touch two; \
                  until [ -e go2 ]; do sleep 0.05; done\"' & \
                  wait; touch after; until [ -e go ]; do sleep 0.05; done";
    let client = with_other(&place, script);
    for started in ["other/one", "other/two"] {
        appears(place.path(started));
    }
    let inside = run_in(&place, "work")["run"].as_str().unwrap().to_string();
    let next = place.client(["other", "touch ran"]);
    let reason = format!("directory in use by {inside} on box");
    waits_for_other(&place, &reason);
    std::fs::write(place.path("other/go1"), "").unwrap();
    std::thread::sleep(MOMENT);
    waits_for_other(&place, &reason);
    std::fs::write(place.path("other/go2"), "").unwrap();
    // While the outer run goes on.
    assert_eq!(next.end().code, Some(0));
    assert!(place.path("other/ran").exists());
    appears(place.work("after"));
    place.go();
    let ended = client.end();
    assert_eq!(ended.code, Some(0), "{ended:?}");
}

#[test]
fn a_nested_call_works_while_an_installation_holds_the_runner() {
    let place = Place::running();
    let script = format!(
        "touch started; {UNTIL_GO}; \"$diwork\" --why ../other true | head -1; \
         \"$diwork\" ../other 'echo in'; echo $?"
    );
    let client = with_other(&place, &script);
    appears(place.path("work/started"));
    // As the installer does it: until the connection closes.
    let mut hold =
        std::os::unix::net::UnixStream::connect(place.path("state/diwork.sock")).unwrap();
    writeln!(hold, "{}", json!({"type": "hold", "runners": ["box"]})).unwrap();
    let mut answer = String::new();
    BufReader::new(&hold).read_line(&mut answer).unwrap();
    assert!(answer.contains("ok"), "{answer}");
    let queued = place.client(["--detach", "other", "true"]).end();
    assert_eq!(queued.code, Some(0));
    let reason = "diwork is being updated or removed there";
    waits_for_other(&place, &format!("box: {reason}"));
    place.go();
    let ended = client.end();
    assert_eq!(ended.out(), "would start now\nin\n0\n", "{ended:?}");
    assert_eq!(run_in(&place, "other")["state"], "queued");
    drop(hold);
    eventually("the run that waited", || {
        (run_in(&place, "other")["state"] == "finished").then_some(())
    });
}

/// Kills a nested client whose command goes on in `other`, with `around` told to do so.
/// The directory is not free before the outer run has ended.
fn a_killed_client_frees_nothing(around: impl Fn(&Place, &dyn Fn())) {
    let place = Place::running();
    let script = "\"$diwork\" ../other 'echo $$ >../work/pid; until [ -e ../work/end ]; do \
                  sleep 0.05; done' & echo $! >client; wait $!; \
                  until [ -e go ]; do sleep 0.05; done";
    let client = with_other(&place, script);
    let (command, nested) = (place.process("pid"), place.process("client"));
    let inside = run_in(&place, "work")["run"].as_str().unwrap().to_string();
    around(&place, &|| {
        unsafe { libc::kill(nested.0, SIGKILL) };
        ends(nested);
    });
    let next = place.client(["other", "echo ran"]);
    let reason = format!("directory in use by {inside} on box");
    waits_for_other(&place, &reason);
    // Longer than anybody has to come back after a restart.
    std::thread::sleep(Duration::from_secs(2));
    waits_for_other(&place, &reason);
    assert!(alive(command));
    // Nobody is left to say that it has ended.
    std::fs::write(place.work("end"), "").unwrap();
    ends(command);
    std::thread::sleep(MOMENT);
    waits_for_other(&place, &reason);
    place.go();
    assert_eq!(client.end().code, Some(0));
    assert_eq!(next.end().out(), "ran\n");
}

#[test]
fn a_killed_nested_client_does_not_free_the_directory() {
    a_killed_client_frees_nothing(|_, kill| kill());
}

#[test]
fn a_nested_client_killed_around_a_restart_does_not_free_the_directory() {
    let grace = [("DIWORK_TEST_GRACE_S", "1")];
    a_killed_client_frees_nothing(|place, kill| {
        kill();
        place.end("coordinator", SIGKILL);
        place.start_with("coordinator", &grace);
    });
    a_killed_client_frees_nothing(|place, kill| {
        place.end("coordinator", SIGTERM);
        kill();
        place.start_with("coordinator", &grace);
    });
}

#[test]
fn a_nested_command_that_ends_without_a_coordinator_frees_the_directory_later() {
    let place = Place::running();
    let script = "\"$diwork\" ../other 'touch started; until [ -e go ]; do sleep 0.05; done; \
                  echo $$ >../work/pid'; echo $?; until [ -e go ]; do sleep 0.05; done";
    let client = with_other(&place, script);
    appears(place.path("other/started"));
    place.end("coordinator", SIGKILL);
    std::fs::write(place.path("other/go"), "").unwrap();
    appears(place.work("pid"));
    std::thread::sleep(MOMENT);
    place.start("coordinator");
    // While the outer run goes on.
    assert_eq!(place.client(["other", "true"]).end().code, Some(0));
    place.go();
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "0\n"), "{ended:?}");
}

#[test]
fn processes_that_a_nested_command_keeps_keep_the_directory_too() {
    let place = Place::running();
    std::fs::create_dir(place.path("other")).unwrap();
    let project = "[tasks.kept]\nmatch = \"*\"\nkeep_children = true\n";
    std::fs::write(place.path("other/diwork.toml"), project).unwrap();
    let script = "\"$diwork\" ../other 'sleep 100 >/dev/null 2>&1 & echo $! >../work/pid; \
                  sleep 1'; touch after; until [ -e go ]; do sleep 0.05; done";
    let client = with_other(&place, script);
    let kept = place.process("pid");
    let inside = run_in(&place, "work")["run"].as_str().unwrap().to_string();
    appears(place.work("after"));
    let next = place.client(["other", "true"]);
    waits_for_other(&place, &format!("directory in use by {inside} on box"));
    assert!(alive(kept));
    place.go();
    assert_eq!(client.end().code, Some(0));
    assert_eq!(next.end().code, Some(0));
    assert!(!alive(kept));
}

#[test]
fn a_nested_call_keeps_its_directory_over_a_restart_of_the_coordinator() {
    let place = Place::running();
    let script = "\"$diwork\" ../other 'touch started; until [ -e go ]; do sleep 0.05; done; \
                  touch done'; echo $?";
    let client = with_other(&place, script);
    appears(place.path("other/started"));
    let inside = run_in(&place, "work")["run"].as_str().unwrap().to_string();
    place.end("coordinator", SIGKILL);
    place.start_with("coordinator", &[("DIWORK_TEST_GRACE_S", "2")]);
    let next = place.client(["other", "ls done"]);
    let reason = format!("directory in use by {inside} on box");
    waits_for_other(&place, &reason);
    // Longer than anybody has to come back.
    std::thread::sleep(Duration::from_secs(3));
    waits_for_other(&place, &reason);
    std::fs::write(place.path("other/go"), "").unwrap();
    let next = next.end();
    assert_eq!((next.code, next.out()), (Some(0), "done\n"), "{next:?}");
    let ended = client.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "0\n"), "{ended:?}");
}

/// Writes a line for each SIGTERM and then cleans up for a second. What bash says about
/// it would end it when the runner has crashed.
const COUNTER: &str = "exec 2>/dev/null; trap 'echo got >>count' TERM; touch ready; \
                       until [ -e count ]; do sleep 0.05; done; \
                       for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do \
                       sleep 0.05; done; touch cleaned; exit 3";

/// Runs COUNTER so many levels deep, lets `end` end it and counts the signals. Once
/// as the command itself, and once as a child that outlives it.
fn each_signal_comes_once(timeout: &str, end: impl Fn(&Place)) {
    for levels in 0..=2 {
        for inner in ["exec bash counter", "bash counter & wait"] {
            let place = Place::running();
            std::fs::write(place.work("counter"), COUNTER).unwrap();
            std::fs::write(place.work("level0"), inner).unwrap();
            for level in 1..=levels {
                // The last client that started is in `client`, the first in `client1`.
                let script = format!(
                    "\"$diwork\" . '. ./level{}' & echo $! >client{level}; wait $!; wait",
                    level - 1
                );
                std::fs::write(place.work(&format!("level{level}")), script).unwrap();
            }
            let mut command = place.diwork();
            command.args(["--timeout", timeout, "work"]);
            command.arg(format!(". ./level{levels}"));
            let client = Client::start(command_with_binary(command));
            appears(place.work("ready"));
            end(&place);
            appears(place.work("cleaned"));
            let count = std::fs::read_to_string(place.work("count")).unwrap();
            assert_eq!(count, "got\n", "{levels} levels, {inner}");
            drop(client);
        }
    }
}

fn command_with_binary(mut command: std::process::Command) -> std::process::Command {
    command.env("diwork", binary());
    command
}

#[test]
fn a_cancel_signals_each_process_once() {
    each_signal_comes_once("20s", |place| {
        let run = place.until_state("running")["run"].clone();
        let ended = place.client(["cancel", run.as_str().unwrap()]).end();
        assert_eq!(ended.code, Some(0), "{ended:?}");
    });
}

#[test]
fn the_time_limit_of_the_outer_run_signals_each_process_once() {
    each_signal_comes_once("2s", |_| {});
}

#[test]
fn the_end_of_the_runner_signals_each_process_once() {
    each_signal_comes_once("20s", |place| {
        place.end("runner", SIGTERM);
    });
}

#[test]
fn the_runner_after_a_crash_signals_each_process_once() {
    each_signal_comes_once("20s", |place| {
        // It has to have noted the processes.
        std::thread::sleep(Duration::from_secs(3));
        place.end("runner", SIGKILL);
        place.start("runner");
        assert!(!place.path("state/scopes").exists());
    });
}

#[test]
fn a_signal_to_one_nested_client_reaches_each_process_below_it_once() {
    // The outermost one, and the innermost one.
    for level in ["client1", "client2"] {
        each_signal_comes_once("20s", |place| {
            let deepest = ["client2", "client1"].map(|c| place.work(c).exists());
            match deepest {
                [false, false] => {
                    place.until_state("running");
                    let run = place.runs()[0]["run"].as_str().unwrap().to_string();
                    place.client(["cancel", &run]).end();
                }
                [false, true] => {
                    unsafe { libc::kill(place.process("client1").0, SIGTERM) };
                }
                _ => {
                    unsafe { libc::kill(place.process(level).0, SIGTERM) };
                }
            }
        });
    }
}

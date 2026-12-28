//! The binary as it is used: a coordinator, a runner and clients, each a process
//! of its own. Every test has its own directories. The processes that the runner
//! sees outside of runs come from a file.

mod commands;
mod harness;
mod nested;
mod remote;
#[cfg(target_os = "macos")] // with property lists, as launchd has them
mod service;
mod systemd;
mod versions;

use std::ffi::OsString;
use std::hash::{DefaultHasher, Hasher};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net::UnixListener;
use std::os::unix::process::CommandExt;
use std::time::{Duration, Instant};

use harness::{Client, MOMENT, Place, alive, binary, canonical, ends, eventually, runner_toml};
use libc::{SIGHUP, SIGINT, SIGKILL, SIGTERM};
use serde_json::{Value, json};

const WAIT_FOR_GO: &str = "until [ -e go ]; do sleep 0.05; done";

// --- like a direct run ---------------------------------------------------

#[test]
fn output_streams_and_exit_code_match_a_direct_run() {
    let place = Place::running();
    // No newline for megabytes, every byte, and nothing at the end.
    let bytes: Vec<u8> = (0..3_000_001u32).map(|i| (i * 7 + i / 251) as u8).collect();
    let out: Vec<u8> = bytes.iter().copied().filter(|b| *b != b'\n').collect();
    std::fs::write(place.work("out.bin"), &out).unwrap();
    std::fs::write(place.work("err.bin"), &bytes).unwrap();
    let command = "cat out.bin; cat err.bin >&2; printf '\\0last'; exit 7";
    let mut direct = place.command("bash");
    direct.args(["-c", command]).current_dir(place.path("work"));
    let direct = Client::start(direct).end();
    let ours = place.run(command).end();
    assert_eq!(direct.code, Some(7));
    // Not assert_eq, which would print megabytes.
    assert!(ours == direct, "{:?}", ours.code);
}

#[test]
fn a_command_ended_by_a_signal_gives_128_and_its_number() {
    let place = Place::running();
    let ended = place.run("kill -9 $$").end();
    assert_eq!((ended.code, ended.err()), (Some(137), ""));
}

#[test]
fn the_command_gets_the_environment_of_the_client_and_nothing_of_ours() {
    let place = Place::running();
    let command = "env | sort; ls /dev/fd | wc -l; ulimit -n >&2";
    let mut direct = place.command("bash");
    direct.args(["-c", command]).current_dir(place.path("work"));
    direct.env("PLAIN", "a b\nc");
    let direct = Client::start(direct).end();
    let mut ours = place.diwork();
    ours.args(["work", command]).env("PLAIN", "a b\nc");
    ours.env("NOT_TEXT", OsString::from_vec(b"s3cr3t\xff".to_vec()));
    let ours = Client::start(ours).end();
    assert_eq!(ours.code, Some(0));
    // The services have DIWORK_TEST_PROCS, sockets and locks.
    let run = place.runs()[0]["run"].as_str().unwrap().to_string();
    let scope = place.path("state/scopes").join(&run);
    let added = format!("DIWORK_RUN={run}\nDIWORK_SCOPE={}\n", scope.display());
    assert_eq!(ours.out().replacen(&added, "", 1), direct.out());
    assert!(ours.out().contains(&added));
    let err = ours.err();
    assert_eq!(err.matches("diwork: ").count(), 1, "{err}");
    assert!(err.contains("NOT_TEXT") && !err.contains("s3cr3t"), "{err}");
}

#[test]
fn a_closed_stdout_ends_the_client_quietly_and_the_command_too() {
    let place = Place::running();
    let mut command = place.diwork();
    command.args(["work", "echo $$ >pid; exec yes"]);
    let (mut reader, writer) = std::io::pipe().unwrap();
    let client = Client::start_with_stdout(command, writer.into());
    let command = place.process("pid");
    // Like `head -1`.
    let mut line = [0; 2];
    reader.read_exact(&mut line).unwrap();
    drop(reader);
    let ended = client.end();
    assert_eq!((&line, ended.err()), (b"y\n", ""));
    assert_eq!(ended.code, Some(128 + libc::SIGPIPE));
    ends(command);
}

#[test]
fn a_slow_reader_of_a_large_output_gets_all_of_it() {
    let place = Place::running();
    let bytes: Vec<u8> = (0..20_000_000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    std::fs::write(place.work("out.bin"), &bytes).unwrap();
    let mut command = place.diwork();
    command.args(["work", "cat out.bin; exit 3"]);
    let (mut reader, writer) = std::io::pipe().unwrap();
    let client = Client::start_with_stdout(command, writer.into());
    let mut read = Vec::new();
    let mut piece = vec![0; 64 * 1024];
    loop {
        let n = reader.read(&mut piece).unwrap();
        if n == 0 {
            break;
        }
        read.extend_from_slice(&piece[..n]);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(client.end().code, Some(3));
    let hash = |data: &[u8]| {
        let mut hasher = DefaultHasher::new();
        hasher.write(data);
        (data.len(), hasher.finish())
    };
    assert_eq!(hash(&read), hash(&bytes));
}

#[test]
fn a_closed_stderr_concerns_only_a_command_that_writes_to_it() {
    let place = Place::running();
    let with_closed_stderr = |command: &str| {
        let mut diwork = place.diwork();
        diwork.args(["work", command]);
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        Client::start_with_stderr(diwork, writer.into())
    };
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    // It has to say what it waits for, and nobody hears it.
    let waiting = with_closed_stderr("echo out; exit 4");
    eventually("the second run", || (place.runs().len() == 2).then_some(()));
    std::thread::sleep(MOMENT);
    place.go();
    assert_eq!(first.end().code, Some(0));
    let ended = waiting.end();
    assert_eq!((ended.code, ended.out()), (Some(4), "out\n"));
    // It writes only when its process is known: that ends it at once.
    let writing = with_closed_stderr(
        "echo $$ >pid; until [ -e write ]; do sleep 0.05; done; \
         while :; do echo x >&2; sleep 0.05; done",
    );
    let command = place.process("pid");
    std::fs::write(place.work("write"), "").unwrap();
    assert_eq!(writing.end().code, Some(128 + libc::SIGPIPE));
    ends(command);
}

// --- waiting -------------------------------------------------------------

#[test]
fn build_waits_for_the_editor_and_starts_when_it_closes() {
    let place = Place::running();
    place.processes(json!([{
        "pid": 999_999, "ppid": 1, "pgid": 999_999, "start": 1,
        "exe": "Editor", "args": "", "cpu_cores": 0.0,
    }]));
    let mut build = place.client(["--kind", "build", "work", "echo built"]);
    build.until_err("diwork: waiting: box: waiting for editor to close\n");
    // A smaller one does not wait. It is in another directory.
    let small = place.client(["config", "echo small"]).end();
    assert_eq!((small.code, small.out()), (Some(0), "small\n"));
    assert!(build.is_running());
    place.processes(json!([]));
    let ended = build.end();
    assert_eq!((ended.code, ended.out()), (Some(0), "built\n"));
    let reason = "waiting for editor to close";
    assert_eq!(ended.err().matches(reason).count(), 1, "{}", ended.err());
}

#[test]
fn the_lock_of_a_program_keeps_out_who_needs_it_even_with_force() {
    let place = Place::new();
    let editor = "[[external]]\nname = \"editor\"\nprocess = [\"Editor\"]\n\
                  slots = 1\nlocks = [\"studio\"]\n";
    std::fs::write(place.path("config/runner.toml"), runner_toml(editor)).unwrap();
    place.processes(json!([{
        "pid": 999_999, "ppid": 1, "pgid": 999_999, "start": 1,
        "exe": "Editor", "args": "", "cpu_cores": 0.0,
    }]));
    place.start("coordinator");
    place.start("runner");
    let waits = "diwork: waiting: box: lock studio held by editor\n";
    let mut plain = place.client(["--lock", "studio", "work", "echo plain"]);
    plain.until_err(waits);
    let mut forced = place.client(["--force", "--lock", "studio", "config", "echo forced"]);
    forced.until_err(waits);
    // Who does not need it does not wait.
    let other = place.client(["home", "echo other"]).end();
    assert_eq!((other.code, other.out()), (Some(0), "other\n"));
    assert!(plain.is_running() && forced.is_running());
    place.processes(json!([]));
    assert_eq!(plain.end().out(), "plain\n");
    assert_eq!(forced.end().out(), "forced\n");
}

#[test]
fn small_runs_do_not_overtake_one_with_a_higher_priority() {
    let place = Place::running();
    let first = place.client(["--weight", "6", "work", WAIT_FOR_GO]);
    place.until_state("running");
    let urgent = ["--priority", "10", "--weight", "4"];
    let big = place.client(urgent.iter().chain(&["config", "echo big"]));
    big.until_err("diwork: waiting: box: 2 of 4 slots free\n");
    let mut small = place.client(["home", "echo small"]);
    small.until_err("diwork: waiting: box: free slots are held for r-");
    let why = |priority: &str| {
        let args = ["--why", "--priority", priority, "state", "true"];
        place.client(args).end().out().to_string()
    };
    assert!(why("9").starts_with("would not start now\n"));
    assert!(why("10").starts_with("would start on box\n"));
    // An equal one may.
    let equal = place.client(["--priority=10", "state", "echo equal"]).end();
    assert_eq!((equal.code, equal.out()), (Some(0), "equal\n"));
    assert!(small.is_running());
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert_eq!(big.end().out(), "big\n");
    assert_eq!(small.end().out(), "small\n");
}

#[test]
fn symlinked_directory_shares_the_lock_with_the_real_one() {
    let place = Place::running();
    std::os::unix::fs::symlink(place.path("work"), place.path("link")).unwrap();
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let second = place.client(["link", "echo second"]);
    second.until_err("diwork: waiting: directory in use by r-");
    let dirs: Vec<Value> = place.runs().iter().map(|r| r["dir"].clone()).collect();
    assert_eq!(dirs, vec![json!(canonical(&place.path("work"))); 2]);
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert_eq!(second.end().out(), "second\n");
}

#[test]
fn a_run_that_does_not_start_within_max_wait_is_cancelled() {
    let place = Place::running();
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let late = place.client(["--max-wait", "1s", "work", "touch late"]);
    late.end().failed_with("did not start within 1 s");
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert!(!place.work("late").exists());
}

#[test]
fn why_prints_the_decision_and_queues_nothing() {
    let place = Place::running();
    let why = |args: &[&str]| {
        let args = ["--why"].iter().chain(args).chain(&["work", "touch ran"]);
        let ended = place.client(args).end();
        assert_eq!((ended.code, ended.err()), (Some(0), ""));
        ended.out().to_string()
    };
    assert_eq!(
        why(&[]),
        "would start on box\nbox: can start now with 1 slots\n"
    );
    assert_eq!(
        why(&["--needs", "gpu"]),
        "would not start now\nno known runner can take it: box: has no gpu\n"
    );
    assert_eq!(place.runs(), Vec::<Value>::new());
    assert!(!place.work("ran").exists());
}

// --- how a run ends ------------------------------------------------------

#[test]
fn ctrl_c_kills_the_command_and_exits_130() {
    let place = Place::running();
    let client =
        place.run("trap 'echo cleaned; exit 3' TERM; echo $$ >pid; while :; do sleep 0.05; done");
    let command = place.process("pid");
    client.signal(SIGINT);
    let ended = client.end();
    // What it writes on its way out still arrives.
    assert_eq!((ended.code, ended.out()), (Some(130), "cleaned\n"));
    ends(command);
}

#[test]
fn a_second_ctrl_c_leaves_at_once() {
    let place = Place::running();
    let mut client = place.run("trap '' TERM; echo $$ >pid; while :; do sleep 0.05; done");
    place.process("pid");
    client.signal(SIGINT);
    std::thread::sleep(MOMENT);
    assert!(client.is_running());
    let begin = Instant::now();
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));
    assert!(begin.elapsed() < Duration::from_secs(5));
}

/// A client whose command has written more than anybody reads.
fn stuck(place: &Place) -> (Client, std::io::PipeReader, (i32, u64)) {
    let mut command = place.diwork();
    command.args(["work", "echo $$ >pid; exec yes"]);
    let (reader, writer) = std::io::pipe().unwrap();
    let client = Client::start_with_stdout(command, writer.into());
    let process = place.process("pid");
    std::thread::sleep(MOMENT);
    (client, reader, process)
}

#[test]
fn ctrl_c_works_while_nobody_reads_the_output() {
    let place = Place::running();
    let (mut client, _reader, command) = stuck(&place);
    client.signal(SIGINT);
    client.until_err("diwork: ending the command, Ctrl+C again leaves at once\n");
    ends(command);
    assert!(client.is_running());
    let begin = Instant::now();
    client.signal(SIGINT);
    assert_eq!(client.end().code, Some(130));
    assert!(begin.elapsed() < Duration::from_secs(5));
}

#[test]
fn one_sigterm_is_enough_while_nobody_reads_the_output() {
    let place = Place::running();
    let (client, _reader, command) = stuck(&place);
    let begin = Instant::now();
    client.signal(SIGTERM);
    ends(command);
    assert_eq!(client.end().code, Some(128 + SIGTERM));
    assert!(begin.elapsed() < Duration::from_secs(30));
}

#[test]
fn the_first_ctrl_c_after_the_end_keeps_printing() {
    let place = Place::running();
    // Fits in what the client holds, so it knows of the end before it is read.
    let bytes = vec![b'x'; 400_000];
    std::fs::write(place.work("out.bin"), &bytes).unwrap();
    let mut command = place.diwork();
    command.args(["work", "cat out.bin"]);
    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut client = Client::start_with_stdout(command, writer.into());
    place.until_state("finished");
    std::thread::sleep(MOMENT);
    client.signal(SIGINT);
    client.until_err("diwork: printing the rest of the output, Ctrl+C again leaves at once\n");
    assert!(client.is_running());
    let mut read = Vec::new();
    reader.read_to_end(&mut read).unwrap();
    assert!(read == bytes, "{}", read.len());
    assert_eq!(client.end().code, Some(130));
}

/// Waits for a client, answers its question about the versions, and reads what it wants
/// to run.
fn submitted(listener: &UnixListener) -> std::os::unix::net::UnixStream {
    let (stream, _) = eventually("a client", || listener.accept().ok());
    stream.set_nonblocking(false).unwrap();
    let mut requests = BufReader::new(&stream).lines();
    let mut next =
        || -> Value { serde_json::from_str(&requests.next().unwrap().unwrap()).unwrap() };
    assert_eq!(next()["type"], "status");
    let version = env!("CARGO_PKG_VERSION");
    let snapshot = format!(
        r#"{{"type":"snapshot","api":1,"version":"{version}","seq":1,"runners":[],"runs":[]}}"#
    );
    writeln!(&stream, "{snapshot}").unwrap();
    assert_eq!(next()["type"], "submit");
    stream
}

#[test]
fn a_signal_before_the_answer_ends_the_client() {
    for (args, message) in [
        (vec!["work", "true"], ""),
        (
            vec!["--detach", "work", "true"],
            "diwork: it is not known whether the command was queued\n",
        ),
    ] {
        let place = Place::new();
        let listener = UnixListener::bind(place.path("state/diwork.sock")).unwrap();
        listener.set_nonblocking(true).unwrap();
        let client = place.client(args);
        let _stream = submitted(&listener);
        client.signal(SIGTERM);
        let ended = client.end();
        assert_eq!((ended.code, ended.err()), (Some(128 + SIGTERM), message));
    }
}

#[test]
fn ctrl_c_while_waiting_leaves_nothing_in_the_queue() {
    let place = Place::running();
    let first = place.run(WAIT_FOR_GO);
    place.until_state("running");
    let second = place.run("touch second");
    second.until_err("diwork: waiting: ");
    second.signal(SIGINT);
    assert_eq!(second.end().code, Some(130));
    place.go();
    assert_eq!(first.end().code, Some(0));
    assert!(!place.work("second").exists());
}

#[test]
fn sigterm_and_sighup_end_the_command_with_128_and_their_number() {
    let place = Place::running();
    for signal in [SIGTERM, SIGHUP] {
        let client = place.run("echo $$ >pid; exec sleep 100");
        let command = place.process("pid");
        client.signal(signal);
        assert_eq!(client.end().code, Some(128 + signal));
        ends(command);
        std::fs::remove_file(place.work("pid")).unwrap();
    }
}

#[test]
fn a_signal_ends_the_client_also_when_the_coordinator_is_away() {
    let place = Place::running();
    let client = place.run("echo $$ >pid; exec sleep 100");
    place.process("pid");
    place.until_state("running");
    place.end("coordinator", SIGKILL);
    let begin = Instant::now();
    client.signal(SIGTERM);
    let ended = client.end();
    assert_eq!(ended.code, Some(128 + SIGTERM));
    assert!(ended.err().contains("may still be going"), "{ended:?}");
    assert!(begin.elapsed() < Duration::from_secs(20));
}

#[test]
fn a_signal_ignored_when_the_client_starts_stays_ignored() {
    let place = Place::running();
    let mut nohup = place.diwork();
    nohup.args(["work", WAIT_FOR_GO]);
    let ignore = || {
        unsafe { libc::signal(SIGHUP, libc::SIG_IGN) };
        Ok(())
    };
    unsafe { nohup.pre_exec(ignore) };
    let mut client = Client::start(nohup);
    place.until_state("running");
    client.signal(SIGHUP);
    std::thread::sleep(MOMENT);
    assert!(client.is_running());
    place.go();
    assert_eq!(client.end().code, Some(0));
}

#[test]
fn sigkill_of_the_client_kills_the_command() {
    let place = Place::running();
    let client = place.run("sleep 100 & echo $! >child; echo $$ >pid; wait");
    let (command, child) = (place.process("pid"), place.process("child"));
    client.signal(SIGKILL);
    ends(command);
    ends(child);
    let run = place.until_state("cancelled");
    assert_eq!(run["reason"], "the client is gone");
}

#[test]
fn detach_prints_the_run_id_and_survives_the_client() {
    let place = Place::running();
    let command = format!("{WAIT_FOR_GO}; echo done >result");
    let ended = place.client(["--detach", "work", &command]).end();
    assert_eq!((ended.code, ended.err()), (Some(0), ""));
    let id = ended.out().strip_suffix('\n').unwrap();
    std::thread::sleep(MOMENT);
    assert_eq!(place.until_state("running")["run"], id);
    place.go();
    assert_eq!(place.until_state("finished")["exit_code"], 0);
    assert!(place.work("result").exists());
}

#[test]
fn a_run_without_a_code_is_125_and_says_why() {
    let place = Place::running();
    let limited = place.client(["--timeout", "1s", "work", "echo $$ >pid; exec sleep 100"]);
    let command = place.process("pid");
    limited.end().failed_with("timeout");
    ends(command);

    let cancelled = place.client(["config", "exec sleep 100"]);
    let run = place.until_state("running")["run"].clone();
    let answer = place.ask(json!({"type": "cancel", "run": run}));
    assert_eq!(answer["type"], "ok");
    cancelled.end().failed_with("cancelled");
}

#[test]
fn missing_output_never_looks_like_success() {
    let place = Place::running();
    for (code, expected) in [(0, 125), (3, 3)] {
        let command = format!("echo x; rm \"$DIWORK_STATE_DIR\"/logs/*; exit {code}");
        let ended = place.run(&command).end();
        assert_eq!(ended.code, Some(expected), "{ended:?}");
        let message = "diwork: some output is missing: ";
        assert!(ended.err().contains(message), "{ended:?}");
        let explained = ended.err().contains("ended with 0, but");
        assert_eq!(explained, code == 0, "{ended:?}");
    }
}

#[test]
fn a_full_log_is_said_and_never_looks_like_success() {
    let place = Place::new();
    let config = "max_log = \"1MB\"\n";
    std::fs::write(place.path("config/runner.toml"), runner_toml(config)).unwrap();
    place.start("coordinator");
    place.start("runner");
    for (code, expected) in [(0, 125), (3, 3)] {
        let command = format!("head -c 5000000 /dev/zero; echo x >after; exit {code}");
        let ended = place.run(&command).end();
        assert_eq!(ended.code, Some(expected), "{}", ended.err());
        let message = "it has reached the limit of 1MB, which is `max_log` in runner.toml";
        assert!(ended.err().contains(message), "{}", ended.err());
        assert!((600_000..1_000_000).contains(&ended.out.len()));
        std::fs::remove_file(place.work("after")).unwrap();
    }
}

// --- services that end ---------------------------------------------------

#[test]
fn client_survives_a_coordinator_restart_without_losing_output() {
    let place = Place::running();
    let count = |to: u32| (0..to).map(|i| format!("{i}\n")).collect::<String>();
    // Output from before, during and after both restarts.
    let client = place.run(
        "i=0; while [ ! -e go ]; do echo $i; echo $i >&2; i=$((i+1)); sleep 0.01; done; \
         echo $i >count; exit 5",
    );
    client.until_out("\n10\n");
    for signal in [SIGKILL, SIGTERM] {
        place.end("coordinator", signal);
        std::thread::sleep(MOMENT);
        place.start("coordinator");
        let so_far = client.read("out").len();
        eventually("more output", || {
            (client.read("out").len() > so_far + 100).then_some(())
        });
    }
    place.go();
    let ended = client.end();
    let n = std::fs::read_to_string(place.work("count")).unwrap();
    let expected = count(n.trim().parse().unwrap());
    assert_eq!(ended.code, Some(5));
    assert!(ended.out() == expected, "{}", ended.out());
    assert!(ended.err() == expected, "{}", ended.err());
}

#[test]
fn a_running_and_a_queued_run_survive_kill_9_of_the_coordinator() {
    let place = Place::running();
    let first = place.run(&format!("echo one >>ran; {WAIT_FOR_GO}; echo first"));
    place.until_state("running");
    let second = place.run("echo two >>ran; echo second; exit 4");
    second.until_err("diwork: waiting: directory in use");
    place.end("coordinator", SIGKILL);
    // One ends while nobody can hear of it.
    place.go();
    std::thread::sleep(MOMENT);
    place.start("coordinator");
    let (first, second) = (first.end(), second.end());
    assert_eq!((first.code, first.out()), (Some(0), "first\n"));
    assert_eq!((second.code, second.out()), (Some(4), "second\n"));
    let ran = std::fs::read_to_string(place.work("ran")).unwrap();
    assert_eq!(ran, "one\ntwo\n");
}

#[test]
fn sigterm_of_the_runner_ends_its_run_and_the_runner() {
    let place = Place::running();
    // It does not end by itself, so this takes the longest way.
    let client = place.run("trap '' TERM; echo $$ >pid; while :; do sleep 0.05; done");
    let command = place.process("pid");
    let begin = Instant::now();
    let status = place.end("runner", SIGTERM);
    assert!(begin.elapsed() < Duration::from_secs(15));
    assert_eq!(status.code(), Some(0));
    assert!(!alive(command));
    client.end().failed_with("the runner was stopped");
    assert!(begin.elapsed() < Duration::from_secs(20));
}

#[test]
fn after_kill_9_of_the_runner_its_run_is_lost_and_nothing_is_left() {
    let place = Place::running();
    let client = place.run("sleep 100 & echo $! >child; echo $$ >pid; wait");
    let (command, child) = (place.process("pid"), place.process("child"));
    place.until_state("running");
    place.end("runner", SIGKILL);
    assert!(alive(command) && alive(child));
    place.start("runner");
    client
        .end()
        .failed_with("was lost: box came back without it");
    assert!(!alive(command) && !alive(child));
}

#[test]
fn a_runner_that_stays_away_is_named_and_a_signal_ends_the_client() {
    let place = Place::running();
    let client = place.run("echo $$ >pid; exec sleep 100");
    place.process("pid");
    place.until_state("running");
    place.end("runner", SIGKILL);
    client.until_err("diwork: lost the runner box, waiting for it to come back\n");
    let begin = Instant::now();
    client.signal(SIGTERM);
    let ended = client.end();
    assert_eq!(ended.code, Some(128 + SIGTERM));
    assert!(ended.err().contains("may still be going"), "{ended:?}");
    let took = begin.elapsed();
    // Longer than ending a command may take.
    assert!(took > Duration::from_secs(15) && took < Duration::from_secs(30));
}

#[test]
fn a_stalled_reader_does_not_cost_the_run_when_the_coordinator_restarts() {
    let place = Place::running();
    let bytes: Vec<u8> = (0..4_000_000u32).map(|i| (i * 7 + i / 251) as u8).collect();
    std::fs::write(place.work("out.bin"), &bytes).unwrap();
    let mut command = place.diwork();
    let script = format!("cat out.bin; touch written; {WAIT_FOR_GO}; printf end; exit 5");
    command.args(["work", &script]);
    let (mut reader, writer) = std::io::pipe().unwrap();
    let client = Client::start_with_stdout(command, writer.into());
    eventually("the output", || {
        place.work("written").exists().then_some(())
    });
    // By now the client has filled everything between it and its reader.
    std::thread::sleep(MOMENT);
    place.end("coordinator", SIGKILL);
    std::thread::sleep(MOMENT);
    place.start_with("coordinator", &[("DIWORK_TEST_GRACE_S", "3")]);
    // Long after the time that the client has to come back.
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!(place.runs()[0]["state"], "running");
    place.go();
    let mut read = Vec::new();
    reader.read_to_end(&mut read).unwrap();
    let ended = client.end();
    assert_eq!((ended.code, ended.err()), (Some(5), ""));
    assert!(read == [&bytes[..], b"end"].concat(), "{}", read.len());
}

#[test]
fn no_coordinator_means_125_and_the_command_does_not_run() {
    let place = Place::new();
    let ended = place.run("touch ran").end();
    ended.failed_with("the coordinator is not running");
    // What a crashed one leaves behind is no coordinator either.
    drop(UnixListener::bind(place.path("state/diwork.sock")).unwrap());
    let ended = place.run("touch ran").end();
    ended.failed_with("the coordinator is not running");
    assert!(!place.work("ran").exists());
}

#[test]
fn a_connection_lost_before_the_answer_is_not_tried_again() {
    let place = Place::new();
    let listener = UnixListener::bind(place.path("state/diwork.sock")).unwrap();
    let client = place.run("touch ran");
    listener.set_nonblocking(true).unwrap();
    drop(submitted(&listener));
    client
        .end()
        .failed_with("it is not known whether the command was queued");
    assert!(listener.accept().is_err());
}

// --- arguments -----------------------------------------------------------

#[test]
fn wrong_arguments_are_125_with_a_message() {
    let place = Place::new();
    std::fs::write(place.path("file"), "").unwrap();
    for (args, message) in [
        (vec![], "expected"),
        (vec!["work"], "expected"),
        (vec!["work", "echo", "a"], "in quotes"),
        (vec!["work", " "], "the command is empty"),
        (vec!["--id", "x", "work", ""], "the command is empty"),
        (vec!["missing", "true"], "missing"),
        (vec!["file", "true"], "not a directory"),
        (vec!["--timeout", "0s", "work", "true"], "--timeout"),
        (vec!["--max-wait", "0s", "work", "true"], "--max-wait"),
        (vec!["--weight", "0", "work", "true"], "--weight"),
        (vec!["--output", "../x", "work", "true"], "--output"),
        (vec!["--env", "X", "work", "true"], "--env X: it is not set"),
        (vec!["--nonsense", "work", "true"], "--nonsense"),
        (vec!["daemon"], "coordinator or runner"),
    ] {
        eprintln!("{args:?}");
        place.client(args).end().failed_with(message);
    }
    let not_text = OsString::from_vec(b"dir\xff".to_vec());
    place
        .client([not_text, "true".into()])
        .end()
        .failed_with("dir");
}

#[test]
fn a_subcommand_wins_over_a_directory_of_that_name() {
    let place = Place::running();
    std::fs::create_dir(place.path("daemon")).unwrap();
    let ended = place.client(["daemon", "echo x"]).end();
    ended.failed_with("coordinator or runner");
    assert_eq!(place.client(["./daemon", "echo x"]).end().out(), "x\n");
}

#[test]
fn a_relative_state_directory_is_an_error() {
    let place = Place::new();
    let mut command = place.diwork();
    command
        .args(["work", "true"])
        .env("DIWORK_STATE_DIR", "state");
    Client::start(command)
        .end()
        .failed_with("DIWORK_STATE_DIR must be an absolute path");
}

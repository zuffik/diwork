//! What a command says when a service is of another version.

use super::harness::Place;

#[test]
fn the_version_needs_no_coordinator_and_no_notice() {
    let place = Place::new();
    let expected = format!("diwork {}\n", env!("CARGO_PKG_VERSION"));
    let says_it = || {
        for option in ["--version", "-V"] {
            let ended = place.client([option]).end();
            assert_eq!((ended.code, ended.err()), (Some(0), ""));
            assert_eq!(ended.out(), expected);
        }
    };
    says_it();
    place.start_with("coordinator", &[("DIWORK_TEST_VERSION", "0.0.9")]);
    says_it();
    let help = place.client(["--help"]).end();
    assert!(help.out().contains("diwork --version"), "{}", help.out());
}

#[test]
fn events_say_it_too_and_only_once() {
    let place = of_version("0.0.9", "0.0.9");
    let client = place.client(["events", "--json"]);
    client.until_err("the coordinator is 0.0.9");
    client.until_out("\"snapshot\"");
    place.end("coordinator", libc::SIGTERM);
    place.start_with("coordinator", &[("DIWORK_TEST_VERSION", "0.0.9")]);
    client.until_err("connected to the coordinator again");
    std::thread::sleep(super::harness::MOMENT);
    let err = String::from_utf8(client.read("err")).unwrap();
    assert_eq!(err.matches("this is diwork").count(), 1, "{err}");
    let out = String::from_utf8(client.read("out")).unwrap();
    assert!(!out.contains("this is diwork"), "{out}");
}

/// A coordinator and a runner that claim to be of this version.
fn of_version(coordinator: &str, runner: &str) -> Place {
    let place = Place::new();
    place.start_with("coordinator", &[("DIWORK_TEST_VERSION", coordinator)]);
    place.start_with("runner", &[("DIWORK_TEST_VERSION", runner)]);
    place
}

#[test]
fn another_version_is_named_once_and_only_on_stderr() {
    let place = of_version("0.0.9", "0.0.9");
    for args in [
        vec!["status"],
        vec!["status", "--json"],
        vec!["runner", "list"],
        vec!["work", "echo works"],
        vec!["--why", "work", "echo works"],
    ] {
        let ended = place.client(&args).end();
        assert_eq!(ended.code, Some(0), "{ended:?}");
        assert_eq!(ended.err().matches("0.0.9").count(), 2, "{ended:?}");
        assert_eq!(ended.err().lines().count(), 1, "{ended:?}");
        for part in ["the coordinator is 0.0.9", "the runner box is 0.0.9"] {
            assert!(ended.err().contains(part), "{ended:?}");
        }
        assert!(!ended.out().contains("this is diwork"), "{ended:?}");
        if args.contains(&"--json") {
            let line: serde_json::Value = serde_json::from_str(ended.out()).unwrap();
            assert_eq!(line["version"], "0.0.9");
        }
    }
}

#[test]
fn nothing_is_said_when_all_are_the_same() {
    let place = Place::running();
    let ended = place.client(["status"]).end();
    assert_eq!((ended.code, ended.err()), (Some(0), ""));
}

#[test]
fn a_program_that_is_behind_is_told_to_update_itself() {
    let place = of_version("99.0.0", env!("CARGO_PKG_VERSION"));
    let ended = place.run("true").end();
    assert_eq!(ended.code, Some(0));
    assert!(ended.err().contains("which -a diwork"), "{ended:?}");
    assert!(!ended.err().contains("runner box"), "{ended:?}");
}

#[test]
fn a_call_inside_of_a_run_does_not_say_it_again() {
    let place = of_version("0.0.9", "0.0.9");
    let script = "\"$diwork\" . 'echo in'; \"$diwork\" status >/dev/null; \
                  \"$diwork\" --detach . true >/dev/null";
    let mut command = place.diwork();
    command.args(["work", script]);
    command.env("diwork", super::harness::binary());
    let ended = super::harness::Client::start(command).end();
    assert_eq!((ended.code, ended.out()), (Some(0), "in\n"), "{ended:?}");
    assert_eq!(
        ended.err().matches("this is diwork").count(),
        1,
        "{ended:?}"
    );
}

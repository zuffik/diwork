//! Prints what diwork is doing now, and then everything that happens.
//!
//!     cargo run --example watch
//!
//! A model for other programs: it needs a socket and JSON, nothing of diwork.
//! The messages are described in docs/api.md.

use std::env;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::thread::sleep;
use std::time::Duration;

use serde_json::{Value, json};

fn main() {
    let socket = socket();
    // The last change that is known. The coordinator goes on after it.
    let mut since = None;
    loop {
        if let Err(e) = watch(&socket, &mut since) {
            eprintln!("{}: {e}", socket.display());
        }
        // It restarts, or it has dropped us because we were too slow.
        sleep(Duration::from_secs(1));
    }
}

fn socket() -> PathBuf {
    let state = env::var_os("DIWORK_STATE_DIR").filter(|dir| !dir.is_empty());
    let state = state.map(PathBuf::from).unwrap_or_else(|| {
        let home = env::var_os("HOME").expect("HOME is not set");
        Path::new(&home).join(".local/state/diwork")
    });
    state.join("diwork.sock")
}

/// Returns when the connection has ended.
fn watch(socket: &Path, since: &mut Option<u64>) -> io::Result<()> {
    let mut stream = UnixStream::connect(socket)?;
    let mut request = json!({"api": 1, "type": "subscribe"});
    if let Some(seq) = *since {
        request["since"] = json!(seq);
    }
    writeln!(stream, "{request}")?;

    for line in BufReader::new(stream).split(b'\n') {
        // Skips what is cut off or damaged.
        let Ok(message) = serde_json::from_slice::<Value>(&line?) else {
            continue;
        };
        match message["type"].as_str() {
            // Replaces everything known before.
            Some("snapshot") => print_state(&message),
            Some("error") => {
                eprintln!("{}", text(&message["message"]));
                exit(1);
            }
            Some(event) => print_event(event, &message),
            None => continue,
        }
        *since = message["seq"].as_u64().or(*since);
    }
    Ok(())
}

fn print_state(snapshot: &Value) {
    for r in list(&snapshot["runners"]) {
        let (used, slots) = (&r["used"], &r["slots"]);
        let state = match (&r["online"], r["blocked"].as_str()) {
            (Value::Bool(false), _) => "offline",
            (_, Some(reason)) => reason,
            _ => "ready",
        };
        print(&format!(
            "{}: {used} of {slots} slots, {state}",
            text(&r["name"])
        ));
    }
    for run in list(&snapshot["runs"]) {
        let why = text(&run["waiting_for"]);
        print(&format!("{} {} {why}", text(&run["state"]), name(run)));
    }
}

/// Also prints events that are newer than this program.
fn print_event(event: &str, e: &Value) {
    let code = e["exit_code"].as_i64();
    let exit_code = code.map(|c| format!("exit code {c}")).unwrap_or_default();
    let details = match event.split('.').next() {
        Some("run") => format!("{} {} {}", name(e), text(&e["waiting_for"]), exit_code),
        _ => format!("{} {}", text(&e["runner"]), text(&e["name"])),
    };
    print(&format!("{} {event} {details}", text(&e["ts"])));
}

fn name(run: &Value) -> String {
    let [run, project, id] = ["run", "project", "id"].map(|key| text(&run[key]));
    format!("{run} {project} {id}")
}

/// Empty for a field that is not there.
fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn list(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn print(line: &str) {
    // Nobody reads it any more, as with `| head`.
    if writeln!(io::stdout(), "{}", line.trim_end()).is_err() {
        exit(0);
    }
}

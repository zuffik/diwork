//! Remembers on disk which processes belong to runs, to end them after a crash.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use libc::{SIGKILL, SIGTERM, c_int};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};

use crate::proto::RunId;
use crate::runner::exec::{KILL_PATIENCE, is_same, is_shared, look_again, may_signal};
use crate::runner::external::Tracker;
use crate::runner::procs;
use crate::runner::scope::{self, Scope};
use crate::runner::trouble::Trouble;

/// A run and its processes: nothing of its command or environment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SavedRun {
    pub run: RunId,
    /// The main process.
    pub pid: i32,
    pub start: u64,
    /// Pid and start time of every process known to belong to it.
    pub owned: Vec<(i32, u64)>,
    /// Those in its process group that belong to a shared program, or did when its
    /// parent was still there to show it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared: Vec<(i32, u64)>,
}

/// The file `runs.json`.
pub struct RunsFile {
    path: PathBuf,
    /// What is in it, when known.
    written: Option<Vec<SavedRun>>,
    trouble: Trouble,
}

impl RunsFile {
    pub fn new(path: PathBuf) -> RunsFile {
        RunsFile {
            path,
            written: None,
            trouble: Trouble::default(),
        }
    }

    /// The directory for the scopes of the runs.
    pub fn scopes(&self) -> PathBuf {
        self.path.with_file_name("scopes")
    }

    /// The runs of a runner that crashed. A damaged file must not keep the next
    /// one from starting.
    pub fn load(&self) -> Vec<SavedRun> {
        let runs = match std::fs::read(&self.path) {
            Ok(json) => serde_json::from_slice(&json).map_err(|e| e.to_string()),
            Err(e) if e.kind() == ErrorKind::NotFound => return Vec::new(),
            Err(e) => Err(e.to_string()),
        };
        runs.unwrap_or_else(|e| {
            let path = self.path.display();
            eprintln!("diwork: processes of earlier runs may be left, cannot read {path}: {e}");
            Vec::new()
        })
    }

    /// Writes the runs if they are not what the file has.
    pub fn save(&mut self, runs: Vec<SavedRun>) {
        if self.written.as_ref() == Some(&runs) {
            return;
        }
        match write(&self.path, &runs) {
            Ok(()) => {
                self.written = Some(runs);
                self.trouble.over();
            }
            Err(e) => {
                self.written = None;
                let path = self.path.display();
                self.trouble.say(format!("cannot write {path}: {e}"));
            }
        }
    }
}

/// Readers and crashes see either the old file or the new one.
fn write(path: &Path, runs: &[SavedRun]) -> std::io::Result<()> {
    let temporary = path.with_extension("json.tmp");
    match std::fs::remove_file(&temporary) {
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(&serde_json::to_vec(runs)?)?;
    std::fs::rename(&temporary, path)
}

/// Ends what is left of the runs in the file, whose runner crashed. `shared` are the
/// executables that never belong to a run.
pub async fn end_leftovers(file: &mut RunsFile, shared: &[String], grace: Duration) {
    let runs = file.load();
    // Kept up to date meanwhile: once a process has ended, its children could no
    // longer be told from others, should this be interrupted.
    let scopes = file.scopes();
    end_processes(runs, shared, &scopes, grace, |runs| file.save(runs)).await;
    scope::remove(&scopes);
}

/// Ends the known processes of `runs` and all that they started. Processes that
/// were not seen to belong to one of the runs get no signal. `found` hears what
/// belongs to them before each signal. `scopes` is the directory of their scopes.
pub async fn end_processes(
    mut runs: Vec<SavedRun>,
    shared: &[String],
    scopes: &Path,
    grace: Duration,
    mut found: impl FnMut(Vec<SavedRun>),
) {
    let mut tracker = Tracker::new(Vec::new()).with_shared(shared);
    for run in &mut runs {
        run.owned.push((run.pid, run.start));
        // The children of this process or of the first one are not all ours.
        run.owned.retain(|(pid, _)| may_signal(*pid));
        let id = run.run.clone();
        tracker.resume_run(id, run.pid, run.start, &run.owned, &run.shared);
    }
    // Before the look that finds who gets the signal, as in `exec`.
    for run in &runs {
        // Without it, some processes get the signal more than once.
        if let Err(e) = Scope::of_run(scopes, &run.run).mark() {
            eprintln!("diwork: cannot tell nested commands about their end: {e}");
        }
    }
    let begin = Instant::now();
    let mut termed = false;
    let mut looked = true;
    while !runs.is_empty() {
        let procs = tokio::task::spawn_blocking(procs::all).await;
        let procs = procs.ok().flatten();
        looked = procs.is_some();
        if let Some(procs) = &procs {
            tracker.update(procs, std::time::Instant::now());
        }
        for run in &mut runs {
            run.owned = tracker.owned(&run.run);
            run.owned.retain(|&(pid, start)| is_same(pid, start));
            run.shared = tracker.shared(&run.run);
        }
        let left = runs.iter().any(|run| !run.owned.is_empty());
        if procs.is_some() && !left {
            return;
        }
        if begin.elapsed() >= grace + KILL_PATIENCE {
            break;
        }
        found(runs.clone());
        if begin.elapsed() >= grace {
            signal(&runs, shared, SIGKILL);
        } else if procs.is_some() && !termed {
            // Only now that all are known: those that lose their parent could not
            // be found any more. What starts later may be cleaning up, so it gets
            // no SIGTERM.
            termed = true;
            signal(&runs, shared, SIGTERM);
        }
        sleep(look_again(begin)).await;
    }
    for run in &runs {
        if let Some(problem) = not_ended(run, looked) {
            eprintln!("diwork: {}: {problem}", run.run);
        }
    }
}

/// What to say about a run given up on. `looked`: the last look succeeded.
fn not_ended(run: &SavedRun, looked: bool) -> Option<String> {
    match run.owned.len() {
        0 if looked => None,
        0 => Some("it is not known whether all its processes ended".into()),
        n => Some(format!("{n} of its processes could not be ended")),
    }
}

fn signal(runs: &[SavedRun], shared: &[String], signal: c_int) {
    for &(pid, start) in runs.iter().flat_map(|run| &run.owned) {
        // The last look is right before the signal.
        if may_signal(pid) && !is_shared(pid, shared) && is_same(pid, start) {
            unsafe { libc::kill(pid, signal) };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn saved() -> Vec<SavedRun> {
        vec![SavedRun {
            run: "r-00000001".into(),
            pid: 100,
            start: 7,
            owned: vec![(100, 7), (101, 8)],
            shared: vec![(102, 9)],
        }]
    }

    #[test]
    fn runs_are_read_back_from_a_private_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runs.json");
        let mut file = RunsFile::new(path.clone());
        assert_eq!(file.load(), []);
        file.save(saved());
        assert_eq!(RunsFile::new(path.clone()).load(), saved());
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_run_with_nothing_left_is_only_a_problem_when_the_last_look_failed() {
        let mut run = saved().remove(0);
        let some = "2 of its processes could not be ended";
        assert_eq!(not_ended(&run, true).as_deref(), Some(some));
        assert_eq!(not_ended(&run, false).as_deref(), Some(some));
        run.owned.clear();
        assert_eq!(not_ended(&run, true), None);
        let unsure = "it is not known whether all its processes ended";
        assert_eq!(not_ended(&run, false).as_deref(), Some(unsure));
    }

    #[test]
    fn a_damaged_file_is_ignored_and_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runs.json");
        std::fs::write(&path, "[{").unwrap();
        let mut file = RunsFile::new(path);
        assert_eq!(file.load(), []);
        file.save(saved());
        assert_eq!(file.load(), saved());
    }

    #[test]
    fn what_could_not_be_written_is_written_later() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("later").join("runs.json");
        let mut file = RunsFile::new(path);
        file.save(saved());
        std::fs::create_dir(dir.path().join("later")).unwrap();
        file.save(saved());
        assert_eq!(file.load(), saved());
    }
}

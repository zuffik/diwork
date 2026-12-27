//! Remembers on disk which processes belong to runs, to end them after a crash.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use libc::{SIGKILL, SIGTERM, c_int};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};

use crate::proto::{FinishedRun, RunId};
use crate::runner::exec::{KILL_PATIENCE, LOOK_EVERY, is_same, may_signal};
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

/// Ends what is left of runs whose runner crashed and says how they ended. Only
/// a process that has both the pid and the start time of a known one gets a
/// signal.
pub async fn end_leftovers(runs: &[SavedRun], grace: Duration) -> Vec<FinishedRun> {
    let begin = Instant::now();
    signal(runs, SIGTERM);
    while runs.iter().any(|run| count(run) > 0) {
        if begin.elapsed() >= grace + KILL_PATIENCE {
            break;
        }
        if begin.elapsed() >= grace {
            signal(runs, SIGKILL);
        }
        sleep(LOOK_EVERY).await;
    }
    let ended = |run: &SavedRun| {
        let mut reason = "runner restarted".to_string();
        let left = count(run);
        if left > 0 {
            reason += &format!("; {left} of its processes could not be ended");
        }
        FinishedRun {
            run: run.run.clone(),
            exit_code: None,
            reason: Some(reason),
            // Nobody saw when it ended.
            duration_s: 0.0,
        }
    };
    runs.iter().map(ended).collect()
}

/// The processes of a run that are still there.
fn left(run: &SavedRun) -> impl Iterator<Item = i32> {
    let main = (run.pid, run.start);
    let others = run.owned.iter().copied().filter(move |p| *p != main);
    let all = std::iter::once(main).chain(others);
    all.filter(|&(pid, start)| may_signal(pid) && is_same(pid, start))
        .map(|(pid, _)| pid)
}

fn count(run: &SavedRun) -> usize {
    left(run).count()
}

fn signal(runs: &[SavedRun], signal: c_int) {
    for pid in runs.iter().flat_map(left) {
        unsafe { libc::kill(pid, signal) };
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

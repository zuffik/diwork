//! Tells the diwork clients inside of a run that all processes around them get a
//! signal, so that they do not pass it on: each process has to get it only once.
//!
//! Whoever ends a command, the runner or a nested client, first makes a mark in the
//! directory of that command. A nested client that then ends its own looks for the
//! marks of those around it. As the mark is there before the signal is sent, a client
//! that has got the signal finds it.
//!
//! The sender of the signal would not do. On macOS the kernel keeps one `si_pid` for
//! a whole process and not one for each signal: the SIGCHLD of a command that the same
//! signal has ended overwrites it, and it may be 0. On Linux it is 0 for a sender in
//! another pid namespace, and nowhere does it say whether others got the signal too.

use std::ffi::OsStr;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

/// Where the scope of the innermost command is.
pub const SCOPE_VARIABLE: &str = "DIWORK_SCOPE";
const MARK: &str = "ends";

/// A command that diwork runs with all that is inside of it. Its directory is in the
/// one of the command around it, and exists only when there is a mark.
#[derive(Debug, Clone)]
pub struct Scope {
    dir: PathBuf,
    /// Marks around it when its command had started. The command may have missed their
    /// signals.
    before: usize,
}

impl Scope {
    /// The scope of a run, in the directory for all of them.
    pub fn of_run(all: &Path, run: &str) -> Scope {
        Scope {
            dir: all.join(run),
            before: 0,
        }
    }

    /// A new scope inside of the one that `variable` names. None if that is not from
    /// diwork.
    pub fn inside(variable: Option<&str>) -> Option<Scope> {
        let outer = Path::new(variable?);
        let pid = std::process::id();
        let start = super::procs::start_time(pid as i32)?;
        let dir = outer.join(format!("{pid}-{start}"));
        outer.is_absolute().then_some(Scope { dir, before: 0 })
    }

    /// To be called once the command has replaced the copy of this process that it
    /// starts as. A signal to that copy is lost, so the marks made by now do not count.
    /// If a signal comes after that but its mark was made before, the command gets it
    /// here once more. That is a moment, and better than none before the SIGKILL.
    pub fn begin(&mut self) {
        self.before = marks_around(&self.dir);
    }

    pub fn variable(&self) -> &OsStr {
        self.dir.as_os_str()
    }

    /// Whether everything in this scope gets its SIGTERM from outside.
    pub fn is_ended_from_outside(&self) -> bool {
        marks_around(&self.dir) > self.before
    }

    /// To be called before the processes get a signal.
    pub fn mark(&self) -> io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        std::fs::write(self.dir.join(MARK), "")
    }

    /// Once its processes have ended. A shared program may still have the variable.
    pub fn remove(&self) {
        remove(&self.dir);
    }
}

fn marks_around(dir: &Path) -> usize {
    let around = dir.ancestors().skip(1);
    around.filter(|a| a.join(MARK).is_file()).count()
}

/// Removes a scope, or all of them, with everything inside.
pub(super) fn remove(dir: &Path) {
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            eprintln!("diwork: cannot remove {}: {e}", dir.display());
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_marks_around_a_scope_made_since_it_began_count() {
        let all = tempfile::tempdir().unwrap();
        let run = Scope::of_run(all.path(), "r-1");
        let inside = |s: &Scope| {
            let mut inside = Scope::inside(s.variable().to_str()).unwrap();
            inside.begin();
            inside
        };
        let first = inside(&run);
        let second = inside(&first);
        assert!(std::fs::read_dir(all.path()).unwrap().next().is_none());

        first.mark().unwrap();
        assert!(second.is_ended_from_outside());
        assert!(!first.is_ended_from_outside() && !run.is_ended_from_outside());
        // The signal may have been sent before it was there.
        let late = inside(&first);
        assert!(!late.is_ended_from_outside());
        run.mark().unwrap();
        assert!(late.is_ended_from_outside() && first.is_ended_from_outside());

        first.remove();
        first.remove();
        assert!(second.is_ended_from_outside());
        run.remove();
        assert!(!second.is_ended_from_outside());
    }

    #[test]
    fn a_variable_that_is_not_from_us_gives_no_scope() {
        for variable in [None, Some(""), Some("here")] {
            assert!(Scope::inside(variable).is_none());
        }
    }
}

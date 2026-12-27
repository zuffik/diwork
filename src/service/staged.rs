//! New files that are written completely before they replace old ones.

use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};

/// A new file next to the one it will replace. Removed when it does not.
pub(super) struct Staged {
    pub(super) temporary: PathBuf,
    target: PathBuf,
}

impl Staged {
    pub(super) fn new(
        target: PathBuf,
        mode: u32,
        write: impl FnOnce(&mut File) -> io::Result<()>,
    ) -> anyhow::Result<Staged> {
        let context = format!("cannot write {}", target.display());
        let dir = target.parent().context("no directory")?;
        std::fs::create_dir_all(dir).with_context(|| context.clone())?;
        ensure!(!target.is_dir(), "{context}: it is a directory");
        let name = target.file_name().unwrap_or_default().display();
        // launchd takes only files that end with `.plist`.
        let temporary = dir.join(format!(".{name}.{}.new", std::process::id()));
        let mut options = OpenOptions::new();
        let options = options.write(true).create_new(true).mode(mode);
        let mut file = options.open(&temporary).with_context(|| context.clone())?;
        // Only from here on it is ours to remove.
        let staged = Staged { temporary, target };
        let written = || {
            // Whatever the umask is.
            file.set_permissions(Permissions::from_mode(mode))?;
            write(&mut file)?;
            file.sync_all()
        };
        written().context(context)?;
        Ok(staged)
    }

    pub(super) fn replace(self) -> anyhow::Result<()> {
        std::fs::rename(&self.temporary, &self.target)
            .with_context(|| format!("cannot write {}", self.target.display()))
    }

    /// Fails if there is such a file by now.
    pub(super) fn add(self) -> anyhow::Result<()> {
        std::fs::hard_link(&self.temporary, &self.target)
            .with_context(|| format!("cannot create {}", self.target.display()))
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.temporary);
    }
}

/// Removes what an installation that was killed has left beside `target`.
/// Fails silently: such a file does no harm.
pub(super) fn sweep(target: &Path) {
    let name = target.file_name().unwrap_or_default().to_string_lossy();
    let entries = target.parent().and_then(|dir| dir.read_dir().ok());
    for entry in entries.into_iter().flatten().flatten() {
        let file = entry.file_name();
        let pid = file.to_str().and_then(|file| {
            let pid = file.strip_prefix('.')?.strip_prefix(&*name)?;
            let pid = pid.strip_prefix('.')?.strip_suffix(".new")?;
            pid.parse::<i32>().ok().filter(|pid| *pid > 0)
        });
        // One with our number is of an earlier process, as we have not begun yet.
        let is_left = |pid| pid == std::process::id() as i32 || !is_alive(pid);
        let is_file = entry.file_type().is_ok_and(|t| t.is_file());
        if is_file && pid.is_some_and(is_left) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn is_alive(pid: i32) -> bool {
    let there = unsafe { libc::kill(pid, 0) } == 0;
    there || io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn a_file_that_was_not_created_here_is_not_removed() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("diwork");
        let name = format!(".diwork.{}.new", std::process::id());
        let other = dir.path().join(name);
        std::os::unix::fs::symlink("somewhere", &other).unwrap();
        assert!(Staged::new(target.clone(), 0o600, |_| Ok(())).is_err());
        assert!(other.is_symlink());

        std::fs::remove_file(&other).unwrap();
        let write = |file: &mut File| file.write_all(b"new");
        drop(Staged::new(target.clone(), 0o600, write).unwrap());
        assert!(!other.exists() && !target.exists());
    }

    #[test]
    fn only_what_a_killed_installation_left_is_swept_away() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("diwork");
        let mut ended = std::process::Command::new("true").spawn().unwrap();
        ended.wait().unwrap();
        let ended = ended.id();
        let left = format!(".diwork.{ended}.new");
        let others = [
            // Its installation still runs.
            format!(".diwork.{}.new", unsafe { libc::getppid() }),
            format!(".other.{ended}.new"),
            format!(".diwork.{ended}.new.txt"),
            format!("diwork.{ended}.new"),
            ".diwork.x.new".into(),
            ".diwork..new".into(),
            ".diwork.-1.new".into(),
            "diwork".into(),
        ];
        for name in others.iter().chain([&left]) {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        let link = dir.path().join(format!(".diwork.0{ended}.new"));
        std::os::unix::fs::symlink("somewhere", &link).unwrap();
        sweep(&target);
        assert!(!dir.path().join(left).exists());
        assert!(link.is_symlink());
        for name in others {
            assert!(dir.path().join(&name).exists(), "{name}");
        }
        sweep(&dir.path().join("nowhere/diwork"));
    }
}

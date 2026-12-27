//! The logs that the services themselves write, `coordinator.log` and `runner.log`.

use std::fs::{File, OpenOptions, Permissions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use super::Service;

/// A log that is larger when its service starts is put aside.
const MAX_LOG: u64 = 10 * 1024 * 1024;

pub(super) fn log_of(service: Service, state: &Path) -> PathBuf {
    state.join(format!("{}.log", service.name()))
}

/// Creates a file that only this user can read, or makes it one.
pub(super) fn private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    let file = options.create(true).append(true).mode(0o600).open(path)?;
    file.set_permissions(Permissions::from_mode(0o600))?;
    Ok(file)
}

/// What is added to a log from now on.
pub(super) struct Tail {
    log: PathBuf,
    from: u64,
}

impl Tail {
    pub(super) fn new(log: PathBuf) -> Tail {
        let from = log.metadata().map_or(0, |m| m.len());
        Tail { log, from }
    }

    pub(super) fn last_line(&self) -> Option<String> {
        let mut file = File::open(&self.log).ok()?;
        let length = file.metadata().ok()?.len();
        // Shorter when the service has started a new one.
        let from = if length < self.from { 0 } else { self.from };
        file.seek(SeekFrom::Start(from.max(length.saturating_sub(4096))))
            .ok()?;
        let mut end = Vec::new();
        file.read_to_end(&mut end).ok()?;
        let end = String::from_utf8_lossy(&end);
        let line = end.lines().rfind(|line| !line.trim().is_empty())?;
        Some(line.replace(char::is_control, "\u{fffd}"))
    }
}

/// For a service at its start: a log that has become too large is put aside, and
/// what this process writes goes to a new one. Only one old log is kept.
pub fn tidy_log(service: Service, state: &Path) {
    let log = log_of(service, state);
    let fds = [libc::STDOUT_FILENO, libc::STDERR_FILENO];
    if let Err(e) = tend_log(&log, &fds, MAX_LOG) {
        eprintln!("diwork: cannot start a new log {}: {e}", log.display());
    }
}

fn tend_log(log: &Path, fds: &[RawFd], max: u64) -> io::Result<()> {
    let file = match log.metadata() {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let leads_there = |fd: &RawFd| {
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        let known = unsafe { libc::fstat(*fd, &mut stat) } == 0;
        known && (stat.st_dev as u64, stat.st_ino) == (file.dev(), file.ino())
    };
    let ours: Vec<RawFd> = fds.iter().copied().filter(leads_there).collect();
    if ours.is_empty() {
        // Started by hand, with its output elsewhere.
        return Ok(());
    }
    std::fs::set_permissions(log, Permissions::from_mode(0o600))?;
    if file.len() <= max {
        return Ok(());
    }
    let mut old = log.as_os_str().to_owned();
    old.push(".1");
    std::fs::rename(log, old)?;
    let new = private_file(log)?;
    for fd in ours {
        if unsafe { libc::dup2(new.as_raw_fd(), fd) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn a_large_log_is_put_aside_and_the_service_goes_on_in_a_new_one() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("runner.log");
        let old = dir.path().join("runner.log.1");
        std::fs::write(&old, "older").unwrap();
        std::fs::write(&log, "0123456789").unwrap();
        let append = || File::options().append(true).open(&log).unwrap();
        let (mut out, mut err) = (append(), append());
        let terminal = File::create(dir.path().join("terminal")).unwrap();
        let fds = [out.as_raw_fd(), err.as_raw_fd(), terminal.as_raw_fd()];

        // Not over the limit, but others could read it.
        tend_log(&log, &fds, 10).unwrap();
        assert_eq!(std::fs::read_to_string(&old).unwrap(), "older");
        let mode = |path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&log), 0o600);

        tend_log(&log, &fds, 9).unwrap();
        out.write_all(b"a").unwrap();
        err.write_all(b"b").unwrap();
        { &terminal }.write_all(b"c").unwrap();
        assert_eq!(std::fs::read_to_string(&log).unwrap(), "ab");
        assert_eq!(std::fs::read_to_string(&old).unwrap(), "0123456789");
        assert_eq!(mode(&log), 0o600);
    }

    #[test]
    fn the_log_of_the_service_is_left_alone_by_one_started_by_hand() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("runner.log");
        let terminal = File::create(dir.path().join("terminal")).unwrap();
        tend_log(&log, &[terminal.as_raw_fd()], 0).unwrap();
        std::fs::write(&log, "0123456789").unwrap();
        tend_log(&log, &[terminal.as_raw_fd()], 0).unwrap();
        assert_eq!(std::fs::read_to_string(&log).unwrap(), "0123456789");
    }
}

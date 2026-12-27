//! Where diwork keeps its state and configuration.

use std::ffi::OsString;
use std::fs::{DirBuilder, File, OpenOptions, Permissions, TryLockError};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};

/// `DIWORK_STATE_DIR`, or `~/.local/state/diwork`.
pub fn state_dir() -> anyhow::Result<PathBuf> {
    dir(
        "DIWORK_STATE_DIR",
        std::env::var_os("DIWORK_STATE_DIR"),
        std::env::var_os("HOME"),
        ".local/state/diwork",
    )
}

/// `DIWORK_CONFIG_DIR`, or `~/.config/diwork`.
pub fn config_dir() -> anyhow::Result<PathBuf> {
    dir(
        "DIWORK_CONFIG_DIR",
        std::env::var_os("DIWORK_CONFIG_DIR"),
        std::env::var_os("HOME"),
        ".config/diwork",
    )
}

/// An empty variable counts as unset.
fn dir(
    variable: &str,
    chosen: Option<OsString>,
    home: Option<OsString>,
    under_home: &str,
) -> anyhow::Result<PathBuf> {
    if let Some(chosen) = chosen.filter(|v| !v.is_empty()) {
        let chosen = PathBuf::from(chosen);
        // It would mean another place for every process.
        ensure!(chosen.is_absolute(), "{variable} must be an absolute path");
        return Ok(chosen);
    }
    let home = home
        .filter(|v| !v.is_empty())
        .context("HOME is not set, so there is no default directory")?;
    Ok(PathBuf::from(home).join(under_home))
}

/// Makes sure that `dir` exists and that only this user can look into it.
pub(crate) fn private_dir(dir: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    std::fs::set_permissions(dir, Permissions::from_mode(0o700))
}

/// Locks a file, which is created, until the result is dropped. None when
/// another process holds it.
pub(crate) fn lock(path: &Path) -> anyhow::Result<Option<File>> {
    let context = || format!("cannot lock {}", path.display());
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .with_context(context)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(e).with_context(context),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(s: &str) -> Option<OsString> {
        Some(OsString::from(s))
    }

    #[test]
    fn variable_wins_over_home() {
        let path = dir("X", os("/tmp/x"), os("/home/u"), ".config/diwork").unwrap();
        assert_eq!(path, PathBuf::from("/tmp/x"));
    }

    #[test]
    fn home_is_used_when_the_variable_is_unset_or_empty() {
        for chosen in [None, os("")] {
            let path = dir("X", chosen, os("/home/u"), ".config/diwork").unwrap();
            assert_eq!(path, PathBuf::from("/home/u/.config/diwork"));
        }
    }

    #[test]
    fn a_relative_directory_is_an_error_naming_the_variable() {
        let error = dir("X", os("state"), os("/home/u"), ".config/diwork").unwrap_err();
        assert_eq!(error.to_string(), "X must be an absolute path");
    }

    #[test]
    fn no_home_and_no_variable_is_an_error() {
        assert!(dir("X", None, None, ".config/diwork").is_err());
    }
}

//! Where diwork keeps its state and configuration.

use std::ffi::OsString;
use std::path::PathBuf;

use anyhow::Context;

/// `DIWORK_STATE_DIR`, or `~/.local/state/diwork`.
pub fn state_dir() -> anyhow::Result<PathBuf> {
    dir(
        std::env::var_os("DIWORK_STATE_DIR"),
        std::env::var_os("HOME"),
        ".local/state/diwork",
    )
}

/// `DIWORK_CONFIG_DIR`, or `~/.config/diwork`.
pub fn config_dir() -> anyhow::Result<PathBuf> {
    dir(
        std::env::var_os("DIWORK_CONFIG_DIR"),
        std::env::var_os("HOME"),
        ".config/diwork",
    )
}

/// An empty variable counts as unset.
fn dir(
    chosen: Option<OsString>,
    home: Option<OsString>,
    under_home: &str,
) -> anyhow::Result<PathBuf> {
    if let Some(chosen) = chosen.filter(|v| !v.is_empty()) {
        return Ok(chosen.into());
    }
    let home = home
        .filter(|v| !v.is_empty())
        .context("HOME is not set, so there is no default directory")?;
    Ok(PathBuf::from(home).join(under_home))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(s: &str) -> Option<OsString> {
        Some(OsString::from(s))
    }

    #[test]
    fn variable_wins_over_home() {
        let path = dir(os("/tmp/x"), os("/home/u"), ".config/diwork").unwrap();
        assert_eq!(path, PathBuf::from("/tmp/x"));
    }

    #[test]
    fn home_is_used_when_the_variable_is_unset_or_empty() {
        for chosen in [None, os("")] {
            let path = dir(chosen, os("/home/u"), ".config/diwork").unwrap();
            assert_eq!(path, PathBuf::from("/home/u/.config/diwork"));
        }
    }

    #[test]
    fn no_home_and_no_variable_is_an_error() {
        assert!(dir(None, None, ".config/diwork").is_err());
    }
}

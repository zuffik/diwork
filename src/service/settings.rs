//! The coordinator in `runner.toml`: reading what was chosen, and changing nothing
//! else when it is set.

use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use serde::Deserialize;
use toml::Spanned;

use crate::config::load_runner;
use crate::runner;

/// What is in `runner.toml` before an installation.
pub(super) struct Settings {
    pub path: PathBuf,
    /// None when there is no such file.
    text: Option<String>,
    /// The coordinator that it names, or that it means by naming none.
    pub chosen: Option<String>,
}

/// Only what has to be found in the text.
#[derive(Deserialize)]
struct Places {
    name: Spanned<String>,
    coordinator: Option<Spanned<String>>,
}

impl Settings {
    /// Fails when there is a file, but not a valid one.
    pub fn load(path: PathBuf) -> anyhow::Result<Settings> {
        // A link that leads nowhere is somebody's configuration as well.
        if let Err(e) = path.symlink_metadata() {
            return match e.kind() {
                ErrorKind::NotFound => Ok(Settings {
                    path,
                    text: None,
                    chosen: None,
                }),
                _ => Err(e).with_context(|| path.display().to_string()),
            };
        }
        let coordinator = load_runner(&path)?.coordinator;
        let text = read(&path)?;
        Ok(Settings {
            path,
            text: Some(text),
            chosen: Some(coordinator),
        })
    }

    pub fn is_new(&self) -> bool {
        self.text.is_none()
    }

    /// The text with this coordinator, or None when nothing has to change.
    pub fn with(&self, address: &str) -> anyhow::Result<Option<String>> {
        match &self.text {
            Some(text) if self.chosen.as_deref() != Some(address) => {
                Ok(Some(with_coordinator(text, address)?))
            }
            _ => Ok(None),
        }
    }

    /// The file itself and its mode, if `path` is a link to it.
    pub fn file(&self) -> anyhow::Result<(PathBuf, u32)> {
        let context = || self.path.display().to_string();
        let file = self.path.canonicalize().with_context(context)?;
        let mode = file.metadata().with_context(context)?.permissions().mode();
        Ok((file, mode & 0o7777))
    }

    /// Fails when somebody has changed the file since it was read.
    pub fn is_as_before(&self) -> anyhow::Result<()> {
        ensure!(
            self.text.as_ref() == Some(&read(&self.path)?),
            "{} was changed just now, try again",
            self.path.display()
        );
        Ok(())
    }
}

fn read(path: &Path) -> anyhow::Result<String> {
    std::fs::read_to_string(path).with_context(|| path.display().to_string())
}

/// Checks a `runner.toml` and returns the name in it.
pub(super) fn load(runner_toml: &Path) -> anyhow::Result<String> {
    let config = load_runner(runner_toml)?;
    runner::check(&config).with_context(|| runner_toml.display().to_string())?;
    Ok(config.name)
}

/// The `name` in the text of a `runner.toml`.
pub(super) fn name_in(text: &str) -> anyhow::Result<String> {
    let places: Places = toml::from_str(text)?;
    Ok(places.name.into_inner())
}

/// Sets `coordinator` and leaves every other character as it is.
fn with_coordinator(text: &str, address: &str) -> anyhow::Result<String> {
    let places: Places = toml::from_str(text)?;
    let value = toml::Value::from(address).to_string();
    let mut new = text.to_string();
    if let Some(old) = places.coordinator {
        new.replace_range(old.span(), &value);
        return Ok(new);
    }
    // Below the name, which is always there and never inside of a table.
    let end = places.name.span().end;
    let line = text[end..].find('\n').map(|i| end + i + 1);
    let newline = match line {
        Some(line) if text[..line].ends_with("\r\n") => "\r\n",
        _ => "\n",
    };
    match line {
        Some(line) => new.insert_str(line, &format!("coordinator = {value}{newline}")),
        None => new += &format!("{newline}coordinator = {value}{newline}"),
    }
    Ok(new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_coordinator_changes_in_the_text() {
        for (before, after) in [
            (
                "# mine\nname = 'x' # me\nslots=1\n\n[env]\nA = \"1\" # a\n",
                "# mine\nname = 'x' # me\ncoordinator = \"unix\"\nslots=1\n\n[env]\nA = \"1\" # a\n",
            ),
            (
                "slots = 1\r\nname = \"x\"\r\n[env]\r\nname = \"y\"\r\ncoordinator = \"z\"\r\n",
                "slots = 1\r\nname = \"x\"\r\ncoordinator = \"unix\"\r\n[env]\r\nname = \"y\"\r\n\
                 coordinator = \"z\"\r\n",
            ),
            (
                "slots = 1\nname = \"\"\"\nx\"\"\"",
                "slots = 1\nname = \"\"\"\nx\"\"\"\ncoordinator = \"unix\"\n",
            ),
            (
                "\u{feff}# ž\ncoordinator   =   'a:1'   # why\nname = \"x\"\nslots = 1",
                "\u{feff}# ž\ncoordinator   =   \"unix\"   # why\nname = \"x\"\nslots = 1",
            ),
        ] {
            assert_eq!(with_coordinator(before, "unix").unwrap(), after);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("runner.toml");
            std::fs::write(&path, after).unwrap();
            assert_eq!(load_runner(&path).unwrap().coordinator, "unix");
            let settings = Settings::load(path).unwrap();
            assert_eq!(settings.with("unix").unwrap(), None);
        }
    }
}

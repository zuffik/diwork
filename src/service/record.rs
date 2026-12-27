//! What the installer has to remember, also when it is killed in the middle: which
//! file is its own, and what is still to be done. `install.json` in the state directory.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};

use super::Service;
use super::staged::{Staged, sweep};

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Record {
    /// The content of the program that was copied. Two while one replaces the other.
    /// Nothing else shows that a file is ours to replace or remove.
    pub copies: Vec<String>,
    /// The labels of services that have to restart, and do not run with the new files
    /// yet, or not at all.
    pub behind: Vec<String>,
    #[serde(skip)]
    path: PathBuf,
}

impl Record {
    pub fn load(state: &Path) -> Record {
        let path = state.join("install.json");
        let text = std::fs::read(&path).unwrap_or_default();
        // One that cannot be read proves nothing, so nothing is taken for ours.
        let record: Record = serde_json::from_slice(&text).unwrap_or_default();
        Record { path, ..record }
    }

    pub fn is_behind(&self, service: Service) -> bool {
        self.behind.iter().any(|label| label == service.label())
    }

    /// The service runs as it should, or is gone.
    pub fn runs(&mut self, service: Service) -> anyhow::Result<()> {
        self.behind.retain(|label| label != service.label());
        self.save()
    }

    /// Without anything to remember, there is no file.
    pub fn save(&self) -> anyhow::Result<()> {
        sweep(&self.path);
        let nothing = Record {
            path: self.path.clone(),
            ..Record::default()
        };
        if *self == nothing {
            return match std::fs::remove_file(&self.path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    Err(e).with_context(|| format!("cannot remove {}", self.path.display()))
                }
                _ => Ok(()),
            };
        }
        let text = serde_json::to_vec(self)?;
        Staged::new(self.path.clone(), 0o600, |file| file.write_all(&text))?.replace()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_is_kept_as_long_as_there_is_something_to_remember() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("install.json");
        let mut record = Record::load(dir.path());
        record.save().unwrap();
        assert!(!file.exists());
        record.behind.push(Service::Runner.label().into());
        record.copies.push("abc".into());
        record.save().unwrap();
        assert_eq!(Record::load(dir.path()), record);
        std::fs::write(&file, "{").unwrap();
        assert!(Record::load(dir.path()).copies.is_empty());
        record.copies.clear();
        record.runs(Service::Runner).unwrap();
        assert!(!file.exists());
    }
}

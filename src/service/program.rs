//! Which file the services run. It is the program where it is, as `brew` or
//! `cargo install` have put it. Only one from the build directory of cargo is copied:
//! the next build would replace it, and `cargo clean` would remove it.

use std::fs::File;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, bail, ensure};
use sha2::{Digest, Sha256};

#[derive(Debug, PartialEq)]
pub(super) struct Program {
    /// Stays the same over updates.
    pub path: PathBuf,
    /// It has to be copied there.
    pub is_copy: bool,
}

impl Program {
    /// `exe` is the program as it was started, and `copy` where a copy goes.
    pub fn find(exe: &Path, copy: &Path) -> anyhow::Result<Program> {
        let shown = exe.display();
        let real = exe
            .canonicalize()
            .with_context(|| format!("cannot find {shown}"))?;
        let is_copy = is_build(&real);
        let path = match cellar(&real) {
            _ if is_copy => copy.to_path_buf(),
            Some(prefix) => {
                let link = prefix.join("bin/diwork");
                ensure!(
                    link.canonicalize().is_ok_and(|to| to == real),
                    "{} does not lead to {}, and that path changes with every version. \
                     Link it first: brew link diwork",
                    link.display(),
                    real.display()
                );
                link
            }
            None => plain(exe)?,
        };
        let text = path.to_str().unwrap_or("\0");
        ensure!(
            !text.contains(char::is_control),
            "the path {} cannot be written to a property list",
            path.display()
        );
        Ok(Program { path, is_copy })
    }
}

/// Whether cargo has built it there, and not installed it.
fn is_build(real: &Path) -> bool {
    real.ancestors().skip(1).any(|dir| {
        let mut tag = String::new();
        let read = File::open(dir.join("CACHEDIR.TAG"))
            .and_then(|file| file.take(1024).read_to_string(&mut tag));
        read.is_ok() && tag.contains("created by cargo")
    })
}

/// The prefix of the Homebrew that a file like
/// `<prefix>/Cellar/diwork/1.0.0/bin/diwork` belongs to.
fn cellar(real: &Path) -> Option<&Path> {
    let is_cellar = |dir: &&Path| dir.file_name().is_some_and(|name| name == "Cellar");
    real.ancestors().find(is_cellar)?.parent()
}

/// The path as it was given, which may be a link that an update changes, but without
/// `.` and `..`.
fn plain(exe: &Path) -> anyhow::Result<PathBuf> {
    // Leaves out each `.`.
    let path = std::path::absolute(exe)?;
    if !path.components().any(|part| part == Component::ParentDir) {
        return Ok(path);
    }
    match (path.parent(), path.file_name()) {
        (Some(dir), Some(name)) => Ok(dir.canonicalize()?.join(name)),
        _ => bail!("{} is not a program", path.display()),
    }
}

/// Tells a program from any other. Its place on the disk does not: macOS numbers the
/// devices anew after a restart, and a restored file has another inode.
pub(super) fn content(file: &Path) -> io::Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut File::open(file)?, &mut hash)?;
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// The content of what is there, if it can be a copy that we have made. We never make a
/// link.
pub(super) fn copied(copy: &Path) -> Option<String> {
    let is_file = copy.symlink_metadata().is_ok_and(|file| file.is_file());
    is_file.then(|| content(copy).ok()).flatten()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    /// A directory with files in it.
    fn tree(files: &[&str]) -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let real = root.path().canonicalize().unwrap();
        for name in files {
            std::fs::create_dir_all(real.join(name).parent().unwrap()).unwrap();
            std::fs::write(real.join(name), "").unwrap();
        }
        (root, real)
    }

    fn found(exe: PathBuf) -> anyhow::Result<Program> {
        Program::find(&exe, Path::new("/u/.local/bin/diwork"))
    }

    fn in_place(path: PathBuf) -> Program {
        Program {
            path,
            is_copy: false,
        }
    }

    #[test]
    fn homebrew_is_used_through_its_link_which_has_no_version() {
        let (_root, brew) = tree(&["Cellar/diwork/0.1.0/bin/diwork", "bin/other"]);
        let real = brew.join("Cellar/diwork/0.1.0/bin/diwork");
        let error = found(real.clone()).unwrap_err().to_string();
        assert!(error.contains("brew link diwork"), "{error}");
        let link = brew.join("bin/diwork");
        symlink("../Cellar/diwork/0.1.0/bin/diwork", &link).unwrap();
        std::fs::create_dir(brew.join("opt")).unwrap();
        symlink("../Cellar/diwork/0.1.0", brew.join("opt/diwork")).unwrap();
        for exe in [link.clone(), real, brew.join("opt/diwork/bin/diwork")] {
            assert_eq!(found(exe).unwrap(), in_place(link.clone()));
        }
        // It leads to another version than the one that was started.
        let old = brew.join("Cellar/diwork/0.0.9/bin/diwork");
        std::fs::create_dir_all(old.parent().unwrap()).unwrap();
        std::fs::write(&old, "").unwrap();
        assert!(found(old).is_err());
    }

    #[test]
    fn only_a_program_from_the_build_directory_is_copied() {
        let (_root, dir) = tree(&["repo/target/x/release/diwork", ".cargo/bin/diwork"]);
        let tag = "Signature: x\n# This file is a cache directory tag created by cargo.\n";
        std::fs::write(dir.join("repo/target/CACHEDIR.TAG"), tag).unwrap();
        let build = dir.join("repo/target/x/release/diwork");
        symlink(&build, dir.join("link")).unwrap();
        for exe in [build, dir.join("link")] {
            let program = found(exe).unwrap();
            assert!(program.is_copy);
            assert_eq!(program.path, Path::new("/u/.local/bin/diwork"));
        }
        let installed = dir.join(".cargo/bin/diwork");
        let unusual = dir.join(".cargo/./bin/../bin/diwork");
        for exe in [installed.clone(), unusual] {
            assert_eq!(found(exe).unwrap(), in_place(installed.clone()));
        }
        // A link stays one, as whoever made it may change it with an update.
        let link = dir.join("current");
        symlink(&installed, &link).unwrap();
        assert_eq!(found(link.clone()).unwrap(), in_place(link));
    }

    #[test]
    fn a_copy_is_told_by_its_content_and_is_never_a_link() {
        let (_root, dir) = tree(&["a", "b"]);
        std::fs::write(dir.join("a"), "abc").unwrap();
        let abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(copied(&dir.join("a")).as_deref(), Some(abc));
        assert_ne!(copied(&dir.join("b")).as_deref(), Some(abc));
        symlink(dir.join("a"), dir.join("link")).unwrap();
        for other in ["link", "missing", ""] {
            assert_eq!(copied(&dir.join(other)), None);
        }
    }
}

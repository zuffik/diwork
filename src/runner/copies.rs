//! The copies of directories from other machines that commands run in. A client fills
//! one with rsync before the run is given to us, and touches `<copy>.used` then.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::proto::Submit;
use crate::runner::runlog::Deleted;
use crate::workdir::copy_name;

/// How long a copy stays that nobody uses.
pub const KEEP_COPIES: Duration = Duration::from_secs(14 * 24 * 60 * 60);
const USED: &str = ".used";
/// A copy that is being deleted, so nobody finds it half gone.
const GONE: &str = ".gone";

/// What a command gets of the variables of the runner, as it has none of a user here.
const OURS: [&str; 10] = [
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "PATH",
    "LANG",
    "LC_ALL",
    "TZ",
    "TMPDIR",
    "XDG_RUNTIME_DIR",
];

/// The same command in the copy below `work`, and the shell code that goes before it.
pub fn in_copy(submit: &Submit, work: &Path) -> io::Result<(Submit, String)> {
    let no = |why: &str| io::Error::other(why.to_string());
    let (copy, name) = submit
        .copy
        .as_ref()
        .zip(copy_name(submit))
        .ok_or_else(|| no("it came without a copy of its directory"))?;
    let below = submit.dir.strip_prefix(&copy.root);
    let below = below.map_err(|_| no("its directory is not in what was copied"))?;
    let root = work.join(&name);
    let _ = std::fs::write(work.join(name + USED), "");
    let ours = OURS.iter().filter_map(|name| {
        let value = std::env::var(name).ok()?;
        Some((name.to_string(), value))
    });
    let mut env: BTreeMap<String, String> = ours.collect();
    env.extend(submit.env.clone());
    let there = quoted(&root.to_string_lossy());
    let mut before = String::new();
    if copy.git {
        before += &GIT.replace("ROOT", &there);
    }
    if let Some(prepare) = &copy.prepare {
        let prepare = quoted(prepare);
        before += &PREPARE.replace("ROOT", &there).replace("CODE", &prepare);
    }
    let submit = Submit {
        dir: root.join(below),
        env,
        ..submit.clone()
    };
    Ok((submit, before))
}

/// Tools ask git which files there are and what has changed, and `.git` is not copied.
const GIT: &str = r#"(
cd ROOT && command -v git || exit 0
diwork_commit() {
  git -c core.hooksPath=/dev/null add -A && git -c user.name=diwork -c user.email=diwork@localhost \
    -c commit.gpgsign=false -c core.hooksPath=/dev/null commit -q --allow-empty -m copy
}
[ -d .git ] && diwork_commit || { rm -rf .git && git init -q && diwork_commit; }
) >/dev/null 2>&1 || echo "diwork: the copy could not be made a git repository" >&2
"#;

/// Says something only if it fails.
const PREPARE: &str = r#"diwork_said=$( { cd ROOT && eval CODE; } 2>&1 ) || {
  printf '%s\n' "$diwork_said" "diwork: the copy could not be prepared" >&2
  exit 125
}
unset diwork_said
"#;

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// Deletes the copies that nobody has used for longer than `age`, except those in `keep`.
pub fn delete_copies(
    work: &Path,
    age: Duration,
    keep: &BTreeSet<String>,
    dry_run: bool,
    now: SystemTime,
    deleted: &mut Deleted,
) {
    let entries = match std::fs::read_dir(work) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return,
        Err(e) => return deleted.problem = Some(e),
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !entry.file_type().is_ok_and(|t| t.is_dir()) || keep.contains(&name) {
            continue;
        }
        // Left by one that was interrupted.
        let is_gone = name.ends_with(GONE);
        let used = work.join(format!("{name}{USED}"));
        let time = used.metadata().or_else(|_| entry.metadata());
        let time = time.and_then(|m| m.modified());
        let is_old = time.is_ok_and(|t| now.duration_since(t).unwrap_or_default() > age);
        if !is_gone && !is_old {
            continue;
        }
        let mut path = entry.path();
        let done = (|| {
            if dry_run {
                return Ok(());
            }
            if !is_gone {
                let gone = work.join(format!("{name}{GONE}"));
                if gone.exists() {
                    std::fs::remove_dir_all(&gone)?;
                }
                std::fs::rename(&path, &gone)?;
                path = gone;
                let _ = std::fs::remove_file(&used);
            }
            io::Result::Ok(())
        })();
        let bytes = size(&path);
        let done = done.and_then(|()| match dry_run {
            true => Ok(()),
            false => std::fs::remove_dir_all(&path),
        });
        match done {
            Ok(()) => {
                deleted.copies += 1;
                deleted.bytes += bytes;
            }
            Err(e) => deleted.problem = Some(e),
        }
    }
}

/// Of all files below, without following links.
fn size(path: &PathBuf) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let each = entries.flatten().map(|e| match e.metadata() {
        Ok(m) if m.is_dir() => size(&e.path()),
        Ok(m) => m.len(),
        Err(_) => 0,
    });
    each.sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_copies_that_nobody_uses_are_deleted() {
        let work = tempfile::tempdir().unwrap();
        let day = Duration::from_secs(24 * 60 * 60);
        let now = SystemTime::now();
        for (name, days) in [("old-1", 9), ("kept-2", 9), ("new-3", 1)] {
            let copy = work.path().join(name);
            std::fs::create_dir_all(copy.join("a/b")).unwrap();
            std::fs::write(copy.join("a/b/file"), "12345").unwrap();
            let used = work.path().join(format!("{name}.used"));
            let file = std::fs::File::create(used).unwrap();
            file.set_modified(now - days * day).unwrap();
        }
        std::fs::create_dir(work.path().join("cut-4.gone")).unwrap();
        let delete = |dry_run| {
            let keep = BTreeSet::from(["kept-2".to_string()]);
            let mut deleted = Deleted::default();
            delete_copies(work.path(), 7 * day, &keep, dry_run, now, &mut deleted);
            assert!(deleted.problem.is_none(), "{deleted:?}");
            (deleted.copies, deleted.bytes)
        };
        assert_eq!(delete(true), (2, 5));
        assert_eq!(delete(false), (2, 5));
        let left = std::fs::read_dir(work.path()).unwrap();
        let mut left: Vec<_> = left.map(|e| e.unwrap().file_name()).collect();
        left.sort();
        assert_eq!(left, ["kept-2", "kept-2.used", "new-3", "new-3.used"]);
        assert_eq!(delete(false), (0, 0));
    }
}

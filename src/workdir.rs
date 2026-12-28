//! Where the copy of a directory is on another machine. The coordinator tells the
//! client, and the runner works out the same.

use std::path::Path;

use sha2::{Digest, Sha256};

use crate::proto::Submit;

/// The name of the copy that the command of `submit` runs in. Each directory has its
/// own, also when two are in the same repository, so that no run changes the files of
/// another one. None if nothing can be copied.
pub fn copy_name(submit: &Submit) -> Option<String> {
    let copy = submit.copy.as_ref()?;
    let mut hash = Sha256::new();
    hash.update(submit.origin.as_bytes());
    hash.update([0]);
    hash.update(submit.dir.as_os_str().as_encoded_bytes());
    let hash = hash.finalize();
    let hash: String = hash.iter().take(6).map(|b| format!("{b:02x}")).collect();
    let name = copy.root.file_name().unwrap_or_default().to_string_lossy();
    let safe = |c: char| match c {
        c if c.is_ascii_alphanumeric() || "_-".contains(c) => c,
        _ => '-',
    };
    let name: String = name.chars().take(40).map(safe).collect();
    Some(format!("{name}-{hash}"))
}

/// Whether a path needs no quotes in any shell and is no option.
pub fn is_plain(path: &str) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || "/._-".contains(c);
    Path::new(path).is_absolute() && path.chars().all(plain)
}

/// Whether `ssh` and `rsync` take it for a host and nothing else.
pub fn is_host(ssh: &str) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || "._-@".contains(c);
    !ssh.is_empty() && !ssh.starts_with('-') && ssh.chars().all(plain)
}

/// As one word for a shell.
pub fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts_and_paths_that_could_be_more_than_that_are_not_taken() {
        for ssh in ["user@host.example", "box", "u@192.0.2.1"] {
            assert!(is_host(ssh), "{ssh}");
        }
        for ssh in ["", "-oProxyCommand=x", "a b", "h:22", "$(x)", "h;x"] {
            assert!(!is_host(ssh), "{ssh}");
        }
        assert!(is_plain("/home/u/.local/state/diwork/work"));
        for path in ["work", "/a b", "/a'b", "~/x", "/$HOME"] {
            assert!(!is_plain(path), "{path}");
        }
    }
}

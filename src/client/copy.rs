//! Copies the directory of a run to another machine, and its outputs back.

use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use super::{Conn, RETRY};
use crate::config::CopySpec;
use crate::proto::{CopyTo, Request, RunId, RunState};
use crate::workdir::{is_host, is_plain, quoted};

/// Never asks anything, and notices when the other machine is gone.
const SSH: &str = "ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 \
                   -o ServerAliveCountMax=3";
/// Of rsync: a file was gone before it could be copied. That is not worse than if it had
/// been deleted a moment earlier.
const VANISHED: i32 = 24;
/// Of rsync: something was not copied, for example because it is not there.
const PARTIAL: i32 = 23;

/// How often to try to get the outputs, for example after this machine has slept.
const PULLS: u32 = 3;
const PULL_AGAIN: Duration = Duration::from_secs(3);

/// What a client can copy.
#[derive(Clone)]
pub(super) struct Copier {
    pub spec: CopySpec,
    /// The directory of the run.
    pub dir: PathBuf,
}

/// A copy that is being made. Ends with this.
pub(super) struct Copying {
    id: u64,
    state: RunState,
    task: JoinHandle<()>,
}

impl Drop for Copying {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Copying {
    pub fn is_for(&self, id: u64, state: &RunState) -> bool {
        self.id == id && self.state == *state
    }

    /// Copies there, or back if the run is `pulling`, and tells the coordinator.
    pub fn start(
        copier: Copier,
        run: RunId,
        to: CopyTo,
        state: RunState,
        socket: PathBuf,
    ) -> Copying {
        let (id, back) = (to.id, state == RunState::Pulling);
        let task = tokio::spawn(async move {
            let copied = match back {
                true => copier.pull_patiently(&to).await,
                false => copier.push(&to).await,
            };
            let request = Request::Copied {
                run,
                id,
                error: copied.err(),
            };
            loop {
                if let Ok(mut conn) = Conn::open(&socket).await
                    && conn.ask(request.clone()).await.is_ok()
                {
                    return;
                }
                sleep(RETRY).await;
            }
        });
        Copying { id, state, task }
    }
}

impl Copier {
    async fn push(&self, to: &CopyTo) -> Result<(), String> {
        let there = checked(to)?;
        let mut rsync = rsync();
        let path = to.path.trim_end_matches('/');
        // An output of an earlier run must not come back as one of this run. Usually
        // they are excluded, so rsync would leave them.
        let mut old = String::new();
        for output in self.outputs()? {
            old += &format!(" {}", quoted(&format!("{path}/{output}")));
        }
        if !old.is_empty() {
            old = format!("rm -rf --{old} && ");
        }
        let first = format!("mkdir -p {path} && touch {path}.used && {old}rsync");
        rsync.args(["--delete", "--rsync-path", &first]);
        for pattern in &self.spec.exclude {
            rsync.arg(format!("--exclude={pattern}"));
        }
        rsync.args(["--", &with_slash(&self.spec.root)?, &there]);
        let (status, said) = finish(rsync, None).await?;
        match status.code() {
            Some(0 | VANISHED) => Ok(()),
            Some(PARTIAL) => Err(format!(
                "{}. If something in the old copy is in the way, this deletes the copies that \
                 nobody uses: diwork cleanup 0",
                short(&said)
            )),
            _ => Err(short(&said)),
        }
    }

    /// The outputs as paths below the root.
    fn outputs(&self) -> Result<Vec<String>, String> {
        let below = self.dir.strip_prefix(&self.spec.root).unwrap_or(&self.dir);
        let all = self.spec.outputs.iter().map(|output| {
            // Without any `.`
            let output: PathBuf = below.join(output).components().collect();
            let output = output.to_str().map(String::from);
            output.ok_or_else(|| "the name of an output is not UTF-8".into())
        });
        all.collect()
    }

    async fn pull_patiently(&self, to: &CopyTo) -> Result<(), String> {
        for _ in 1..PULLS {
            match self.pull(to).await {
                Err(e) if !e.starts_with(MISSING) => sleep(PULL_AGAIN).await,
                done => return done,
            }
        }
        self.pull(to).await
    }

    async fn pull(&self, to: &CopyTo) -> Result<(), String> {
        let there = checked(to)?;
        // As a list, so that no shell there reads the names.
        let list = self.outputs()?.join("\n") + "\n";
        let mut rsync = rsync();
        rsync.args(["-r", "--no-implied-dirs", "--files-from=-"]);
        // So that we can read what it says.
        rsync.args(["--rsync-path", "LC_ALL=C rsync"]);
        rsync.args(["--", &there, &with_slash(&self.spec.root)?]);
        let (status, said) = finish(rsync, Some(list)).await?;
        match status.code() {
            Some(0) => Ok(()),
            Some(PARTIAL) if only_missing(&said) => Err(format!("{MISSING}: {}", short(&said))),
            _ => Err(short(&said)),
        }
    }
}

/// Starts the reason when the outputs that are there have all come back.
pub(super) const MISSING: &str = "some are missing";

/// Whether all that rsync complains about is that files are not there.
fn only_missing(said: &str) -> bool {
    let mut complaints = said.lines().filter(|l| l.starts_with("rsync"));
    complaints.all(|line| {
        let is_missing = line.contains("link_stat") && line.contains("No such file or directory");
        // The rest comes on top of it: one that lost the connection has another code.
        is_missing
            || line.starts_with("rsync error: some files")
            || line.contains("warning:")
            || line.ends_with("write error: Broken pipe (32)")
    })
}

/// The start of what it said, in one line.
fn short(said: &str) -> String {
    let lines: Vec<&str> = said.lines().filter(|l| !l.trim().is_empty()).collect();
    let start = lines[..lines.len().min(3)].join("; ");
    start.replace(char::is_control, " ")
}

/// It comes from another machine, and must not become an option or a command here.
fn checked(to: &CopyTo) -> Result<String, String> {
    match is_host(&to.ssh) && is_plain(&to.path) {
        true => Ok(format!("{}:{}/", to.ssh, to.path)),
        false => Err("the runner has given no usable address".into()),
    }
}

/// The contents, not the directory itself.
fn with_slash(dir: &Path) -> Result<String, String> {
    let dir = dir.to_str().ok_or("the path is not UTF-8")?;
    Ok(format!("{}/", dir.trim_end_matches('/')))
}

fn rsync() -> Command {
    let mut command = Command::new("rsync");
    command.args(["-az", "--timeout=60", "-e", SSH]);
    // Ctrl+C is for us, and we end it with the run.
    command.process_group(0).kill_on_drop(true);
    command
}

/// Ends the process group of `child` when this process is gone, however it ended:
/// otherwise rsync would go on, and change files that the next run uses.
fn watch(child: &tokio::process::Child) -> std::io::Result<tokio::process::Child> {
    let group = child.id().unwrap_or_default();
    Command::new("sh")
        .args(["-c", r#"cat > /dev/null; kill -s TERM -- "-$1""#, "sh"])
        .arg(group.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
}

/// How it ended, and what it said.
async fn finish(
    mut command: Command,
    input: Option<String>,
) -> Result<(ExitStatus, String), String> {
    command
        .stdin(match input {
            Some(_) => Stdio::piped(),
            None => Stdio::null(),
        })
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .map_err(|e| format!("cannot start rsync: {e}"))?;
    let mut watcher = watch(&child).map_err(|e| format!("cannot start sh: {e}"))?;
    if let Some((mut stdin, input)) = child.stdin.take().zip(input) {
        // If it does not read, it says why.
        let _ = stdin.write_all(input.as_bytes()).await;
    }
    let output = child.wait_with_output().await.map_err(|e| e.to_string())?;
    // Killed, not closed, as the number of the group may belong to others from now on.
    let _ = watcher.kill().await;
    let said = String::from_utf8_lossy(&output.stderr);
    let said = match said.trim().is_empty() {
        true => format!("rsync: {}", output.status),
        false => said.into(),
    };
    Ok((output.status, said))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_files_that_are_not_there_count_as_missing() {
        let missing = "rsync: [sender] link_stat \"/w/a\" failed: No such file or directory (2)\n";
        let end = "rsync error: some files/attrs were not transferred (code 23) at main.c(1)\n";
        let pipe = "rsync: [Receiver] write error: Broken pipe (32)\n";
        assert!(only_missing(&[missing, end, pipe].concat()));
        for problem in [
            "rsync: [receiver] mkstemp \"/h/.a.x\" failed: Permission denied (13)\n",
            "rsync: [sender] send_files failed to open \"/w/b\": Permission denied (13)\n",
        ] {
            assert!(!only_missing(&[missing, problem, end].concat()));
        }
    }
}

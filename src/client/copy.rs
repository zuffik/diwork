//! Copies the directory of a run to another machine, and its outputs back.

use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};

use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use super::{Conn, RETRY};
use crate::config::CopySpec;
use crate::proto::{CopyTo, Request, RunId, RunState};
use crate::workdir::{is_host, is_plain};

/// Never asks anything, and notices when the other machine is gone.
const SSH: &str = "ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 \
                   -o ServerAliveCountMax=3";
/// Of rsync: a file was gone before it could be copied. That is not worse than if it had
/// been deleted a moment earlier.
const VANISHED: i32 = 24;
/// Of rsync: something was not copied, for example because it is not there.
const PARTIAL: i32 = 23;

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
                true => copier.pull(&to).await,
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
        let first = format!(
            "mkdir -p {0} && touch {0}.used && rsync",
            to.path.trim_end_matches('/')
        );
        rsync.args(["--delete", "--rsync-path", &first]);
        for pattern in &self.spec.exclude {
            rsync.arg(format!("--exclude={pattern}"));
        }
        rsync.args(["--", &with_slash(&self.spec.root)?, &there]);
        let (status, said) = finish(rsync, None).await?;
        match status.code() {
            Some(0 | VANISHED) => Ok(()),
            _ => Err(said),
        }
    }

    async fn pull(&self, to: &CopyTo) -> Result<(), String> {
        let there = checked(to)?;
        let below = self.dir.strip_prefix(&self.spec.root).unwrap_or(&self.dir);
        // As a list, so that no shell there reads the names.
        let mut list = String::new();
        for output in &self.spec.outputs {
            let output = below.join(output);
            list += output
                .to_str()
                .ok_or("the name of an output is not UTF-8")?;
            list.push('\n');
        }
        let mut rsync = rsync();
        rsync.args(["-r", "--no-implied-dirs", "--files-from=-"]);
        rsync.args(["--", &there, &with_slash(&self.spec.root)?]);
        let (status, said) = finish(rsync, Some(list)).await?;
        match status.code() {
            Some(0) => Ok(()),
            Some(PARTIAL) => Err(format!("{MISSING}: {said}")),
            _ => Err(said),
        }
    }
}

/// Starts the reason when the outputs that are there have all come back.
pub(super) const MISSING: &str = "some are missing";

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

/// How it ended, and the last that it said.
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
    if let Some((mut stdin, input)) = child.stdin.take().zip(input) {
        // If it does not read, it says why.
        let _ = stdin.write_all(input.as_bytes()).await;
    }
    let output = child.wait_with_output().await.map_err(|e| e.to_string())?;
    let said = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<&str> = said.lines().filter(|l| !l.trim().is_empty()).collect();
    let last = lines[..lines.len().min(3)].join("; ");
    let last = last.replace(char::is_control, " ");
    let said = match last.is_empty() {
        true => format!("rsync: {}", output.status),
        false => last,
    };
    Ok((output.status, said))
}

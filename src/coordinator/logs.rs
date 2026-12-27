//! Follows one run for one client: its state and its output, which is fetched
//! from the runner piece by piece, only as fast as the client takes it.

use std::io;

use tokio::io::AsyncWrite;
use tokio::sync::watch;
use tokio::time::timeout;

use super::core::{Core, Offline, Progress, Stopped};
use super::server::error;
use crate::proto::{Response, RunInfo, RunState};
use crate::runner::runlog::{INCOMPLETE, len_in_log};
use crate::wire::send;

#[derive(Clone, Copy, PartialEq)]
pub enum Mode {
    /// Everything about the run up to its end.
    Attach,
    /// Its output up to its end.
    Follow,
    /// The output there is now.
    Now,
}

/// Sends what `mode` asks for, from `next` in the log on. An error of the kind
/// `io::Error` means that the connection cannot go on.
pub async fn follow(
    core: &Core,
    w: &mut (impl AsyncWrite + Unpin),
    run: &str,
    mut progress: watch::Receiver<Progress>,
    mut next: u64,
    mode: Mode,
) -> io::Result<()> {
    let mut shown = None;
    // The runner whose log was last read to its end, by its connection. How long
    // a log is after a new connection is not known without asking.
    let mut read_from = None;
    let mut readable = true;
    // For a runner that is connected. One that is not may take as long as whoever
    // follows the run has patience.
    let answers_within = core.restart_grace().map_err(closed)?;
    loop {
        let now = progress.borrow_and_update().clone();
        let over = now.info.state.is_over();
        if mode == Mode::Attach && !over && shown.as_ref() != Some(&now.info) {
            send(w, &Response::Run(now.info.clone())).await?;
            shown = Some(now.info.clone());
        }

        let runner = match &now.info.state {
            // It has written nothing yet.
            RunState::Queued | RunState::Assigned => None,
            RunState::Unknown(_) if now.info.started_at.is_none() => None,
            _ => now.info.runner.as_deref().filter(|_| readable),
        };
        let news = over || now.len > next || read_from != Some(now.generation);
        if let Some(runner) = runner.filter(|_| news) {
            let read = core.read_log(run, runner, next);
            let Ok(read) = timeout(answers_within, read).await else {
                if over || mode == Mode::Now {
                    let message = format!("{runner} does not send it");
                    send(w, &error("log", message)).await?;
                    if mode != Mode::Attach {
                        return Ok(());
                    }
                    readable = false;
                }
                // Asked again otherwise.
                continue;
            };
            match read {
                Ok(chunk) => {
                    if let Some(message) = chunk.error {
                        // A run that ended before it started has no log.
                        if now.info.started_at.is_some() {
                            send(w, &error("log", message)).await?;
                            if mode != Mode::Attach {
                                return Ok(());
                            }
                        }
                        readable = false;
                        continue;
                    }
                    let whole = chunk.eof || chunk.records.is_empty();
                    let last = chunk.records.len().saturating_sub(1);
                    for (i, record) in chunk.records.into_iter().enumerate() {
                        let end = match i == last {
                            true => chunk.next,
                            false => next + len_in_log(&record)?,
                        };
                        let piece = Response::Log {
                            offset: next,
                            next: end,
                            stream: record.stream,
                            data_b64: record.data_b64,
                        };
                        send(w, &piece).await?;
                        next = end;
                        // Output says that the runner is back, also when its state
                        // here is older. If it leaves again, that is news.
                        shown = shown.filter(|info: &RunInfo| !info.runner_offline);
                    }
                    if !whole {
                        continue;
                    }
                    read_from = Some(now.generation);
                }
                Err(Offline) if mode != Mode::Attach && (over || mode == Mode::Now) => {
                    let message = format!("{runner}, which has the output, is not connected");
                    return send(w, &error("runner_offline", message)).await;
                }
                // It said how long the log is before it said that the run ended, and
                // all of that has been read.
                Err(Offline) if over && read_from == Some(now.generation) && now.len <= next => {}
                Err(Offline) if over => {
                    // The result, but not yet the end.
                    let info = RunInfo {
                        runner_offline: true,
                        ..now.info
                    };
                    if shown.as_ref() != Some(&info) {
                        send(w, &Response::Run(info.clone())).await?;
                        shown = Some(info);
                    }
                    progress.changed().await.map_err(|_| closed(Stopped))?;
                    continue;
                }
                Err(Offline) => {}
            }
        }
        if over || mode == Mode::Now {
            if readable && over && is_incomplete(&now.info) {
                let message = "not all of it could be stored";
                send(w, &error("log", message)).await?;
                if mode != Mode::Attach {
                    return Ok(());
                }
            }
            send(w, &Response::LogEnd).await?;
            if mode == Mode::Attach {
                send(w, &Response::Run(now.info)).await?;
            }
            return Ok(());
        }
        progress.changed().await.map_err(|_| closed(Stopped))?;
    }
}

/// Whether the runner could not store all of the output.
fn is_incomplete(info: &RunInfo) -> bool {
    let mut reasons = info.reason.iter().flat_map(|r| r.split("; "));
    reasons.any(|r| r.starts_with(INCOMPLETE))
}

pub fn closed(_: Stopped) -> io::Error {
    io::Error::other("the coordinator is ending")
}

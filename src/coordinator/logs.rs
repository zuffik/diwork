//! Follows one run for one client: its state and its output, which is fetched
//! from the runner piece by piece, only as fast as the client takes it.

use std::io;

use tokio::io::AsyncWrite;
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use super::core::{Core, Offline, Progress, Stopped};
use super::model::is_over;
use super::server::error;
use crate::proto::{Response, RunState};
use crate::runner::runlog::len_in_log;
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
    let mut give_up = None;
    let mut readable = true;
    loop {
        let now = progress.borrow_and_update().clone();
        let over = is_over(now.info.state);
        if mode == Mode::Attach && !over && shown.as_ref() != Some(&now.info) {
            send(w, &Response::Run(now.info.clone())).await?;
            shown = Some(now.info.clone());
        }

        let runner = match now.info.state {
            // It has written nothing yet.
            RunState::Queued | RunState::Assigned => None,
            _ => now.info.runner.as_deref().filter(|_| readable),
        };
        let news = over || now.len > next || read_from != Some(now.generation);
        if let Some(runner) = runner.filter(|_| news) {
            match core.read_log(run, runner, next).await {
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
                    // It may be back in a second. But the result is known and
                    // must not wait forever.
                    let limit = match give_up {
                        Some(limit) => limit,
                        None => Instant::now() + core.restart_grace().map_err(closed)?,
                    };
                    give_up = Some(limit);
                    match timeout_at(limit, progress.changed()).await {
                        Ok(changed) => changed.map_err(|_| closed(Stopped))?,
                        Err(_) => {
                            let message = format!("{runner} is not connected, output is missing");
                            send(w, &error("log", message)).await?;
                            readable = false;
                        }
                    }
                    continue;
                }
                Err(Offline) => {}
            }
        }
        if over || mode == Mode::Now {
            send(w, &Response::LogEnd).await?;
            if mode == Mode::Attach {
                send(w, &Response::Run(now.info)).await?;
            }
            return Ok(());
        }
        progress.changed().await.map_err(|_| closed(Stopped))?;
    }
}

pub fn closed(_: Stopped) -> io::Error {
    io::Error::other("the coordinator is ending")
}

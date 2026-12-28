//! What can be done with a run that somebody has started before. None of this
//! makes the client its owner: when the client ends, the run goes on.

use std::path::PathBuf;

use anyhow::{Context, bail, ensure};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use super::print::{to_stderr, to_stdout};
use super::run::{Follow, attach};
use super::{Conn, refusal};
use crate::proto::{Request, Response, RunId, Stream};

/// Returns once the run has ended, with its exit code.
pub async fn wait(run: String, socket: PathBuf) -> anyhow::Result<i32> {
    let (conn, run) = open(run, &socket).await?;
    attach(run, conn, socket, Follow::End).await
}

/// Whether the run was still going. It may take a while to end.
pub async fn cancel(run: String, socket: PathBuf) -> anyhow::Result<i32> {
    let (mut conn, run) = open(run, &socket).await?;
    match conn.ask(Request::Cancel { run }).await? {
        Response::Ok => Ok(0),
        other => bail!(refusal(other)),
    }
}

/// Moves a waiting run in the queue.
pub async fn prioritise(run: String, priority: i32, socket: PathBuf) -> anyhow::Result<i32> {
    let (mut conn, run) = open(run, &socket).await?;
    match conn.ask(Request::Priority { run, priority }).await? {
        Response::Ok => Ok(0),
        Response::Error { code, .. } if code == "bad_request" => {
            bail!("the coordinator is older than this diwork and must be restarted first")
        }
        other => bail!(refusal(other)),
    }
}

/// Prints the output there is, or with `follow` all of it up to the end.
pub async fn logs(run: String, follow: bool, socket: PathBuf) -> anyhow::Result<i32> {
    let (mut conn, run) = open(run, &socket).await?;
    if follow {
        return attach(run, conn, socket, Follow::Output).await;
    }
    let request = Request::Logs {
        run,
        offset: 0,
        follow: false,
    };
    conn.send(request).await?;
    let mut at = 0;
    loop {
        let message = conn.next().await;
        let message = message.context("some output is missing: the coordinator is gone")?;
        match message {
            Ok(Response::Log {
                offset,
                next,
                stream,
                data_b64,
            }) if offset == at => {
                let data = STANDARD.decode(data_b64);
                let data = data.context("some output is missing: it cannot be read")?;
                match stream {
                    Stream::Out => to_stdout(&data)?,
                    Stream::Err => to_stderr(&data)?,
                }
                at = next;
            }
            Ok(Response::LogEnd) => return Ok(0),
            Ok(Response::Error { code, message }) if code == "log" => {
                bail!("some output is missing: {message}")
            }
            Ok(Response::Error { message, .. }) => bail!(message),
            _ => bail!("some output is missing: it did not arrive"),
        }
    }
}

/// Connects and finds out which run is meant.
async fn open(run: String, socket: &std::path::Path) -> anyhow::Result<(Conn, RunId)> {
    let digits = run.strip_prefix("r-").unwrap_or_default();
    // Less could match a run that was not meant, as when a variable is empty.
    ensure!(!digits.is_empty(), "{run:?} is not the id of a run");
    let mut conn = Conn::open_and_compare(socket).await?;
    if digits.len() >= 8 {
        return Ok((conn, run));
    }
    let snapshot = conn.snapshot().await?;
    let ids: Vec<RunId> = snapshot.runs.into_iter().map(|r| r.run).collect();
    let run = whole(&run, ids)?;
    Ok((conn, run))
}

/// The only one of `ids` that begins with `start`.
fn whole(start: &str, ids: Vec<RunId>) -> anyhow::Result<RunId> {
    let mut found: Vec<RunId> = ids.into_iter().filter(|r| r.starts_with(start)).collect();
    ensure!(
        found.len() < 2,
        "{start} is the beginning of several runs: {}",
        found.join(", ")
    );
    found.pop().with_context(|| {
        format!(
            "{start} is not the beginning of a run that waits, runs or has just ended, \
             others need their whole id"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_beginning_must_mean_a_single_run() {
        let ids = || vec!["r-91bc0000".into(), "r-91bd0000".into()];
        assert_eq!(whole("r-91bc", ids()).unwrap(), "r-91bc0000");
        let error = whole("r-91b", ids()).unwrap_err().to_string();
        assert!(error.ends_with("several runs: r-91bc0000, r-91bd0000"));
        assert!(whole("r-0", ids()).is_err());
    }
}

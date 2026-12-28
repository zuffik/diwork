//! The connection to the coordinator.

use std::path::PathBuf;
use std::time::Duration;

use serde::Serialize;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::proto::{ClientRequest, Request, Response, RunnerHello, ToRunner};
use crate::wire::{Lines, SILENCE, send};

/// How long the coordinator may take to read or answer a message.
const PATIENCE: Duration = Duration::from_secs(5);
/// How long until the next attempt when the coordinator is not there.
pub const RETRY: Duration = Duration::from_secs(1);
/// The same when it turned this runner away for good, until one is updated.
const RETRY_REFUSED: Duration = Duration::from_secs(60);

/// Where the coordinator is.
pub enum Target {
    Socket(PathBuf),
    /// Host and port.
    Network(String),
}

type Reader = Box<dyn AsyncRead + Send + Unpin>;
type Writer = Box<dyn AsyncWrite + Send + Unpin>;

impl Target {
    async fn connect(&self) -> std::io::Result<(Reader, Writer)> {
        Ok(match self {
            Target::Socket(path) => {
                let (r, w) = UnixStream::connect(path).await?.into_split();
                (Box::new(r), Box::new(w))
            }
            Target::Network(address) => {
                let stream = TcpStream::connect(address).await?;
                stream.set_nodelay(true)?;
                let (r, w) = stream.into_split();
                (Box::new(r), Box::new(w))
            }
        })
    }
}

pub struct Link {
    lines: Lines<BufReader<Reader>>,
    writer: Writer,
    /// When something came last, if a dead connection would not be noticed otherwise.
    heard: Option<Instant>,
}

/// Why there is no connection.
pub struct NoLink {
    pub why: String,
    pub retry: Duration,
}

/// Bounds everything that waits for the coordinator, so that a coordinator that
/// hangs cannot keep the runner from ending in time.
pub struct Limits {
    pub stopped: watch::Receiver<bool>,
    /// Set once the runner is ending.
    pub deadline: Option<Instant>,
}

impl Limits {
    async fn within<T, E: ToString>(
        &mut self,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, String> {
        let patience = Instant::now() + PATIENCE;
        let limit = self.deadline.map_or(patience, |d| d.min(patience));
        tokio::select! {
            biased;
            done = work => done.map_err(|e| e.to_string()),
            _ = sleep_until(limit) => Err("it does not respond".into()),
            _ = stopped(&mut self.stopped), if self.deadline.is_none() => {
                Err("the runner is ending".into())
            }
        }
    }
}

/// Resolves when the runner is told to end.
pub async fn stopped(signal: &mut watch::Receiver<bool>) {
    // The sender lives as long as the service.
    let _ = signal.wait_for(|stopped| *stopped).await;
}

impl Link {
    /// Connects and introduces this runner.
    pub async fn open(
        target: &Target,
        hello: RunnerHello,
        limits: &mut Limits,
    ) -> Result<Link, NoLink> {
        let failed = |why: String| NoLink {
            why: format!("cannot reach the coordinator: {why}"),
            retry: RETRY,
        };
        let stream = limits.within(target.connect()).await;
        let (reader, writer) = stream.map_err(failed)?;
        let mut link = Link {
            lines: Lines::new(BufReader::new(reader)),
            writer,
            heard: matches!(target, Target::Network(_)).then(Instant::now),
        };
        let hello = ClientRequest::from(Request::RunnerHello(hello));
        link.send(&hello, limits).await.map_err(failed)?;
        let answer = limits.within(link.lines.next::<Response>()).await;
        match answer.map_err(failed)? {
            Some(Response::Ok) => Ok(link),
            Some(Response::Error { code, message }) => Err(NoLink {
                why: format!("the coordinator turned this runner away: {message}"),
                retry: match code.as_str() {
                    // The connection before this one is not closed yet.
                    "runner_name" => RETRY,
                    _ => RETRY_REFUSED,
                },
            }),
            Some(_) => Err(failed("it gave an unexpected answer".into())),
            None => Err(failed("it closed the connection".into())),
        }
    }

    /// After an error the connection cannot be used any more.
    pub async fn send(
        &mut self,
        message: &impl Serialize,
        limits: &mut Limits,
    ) -> Result<(), String> {
        limits.within(send(&mut self.writer, message)).await
    }

    /// The next message. Loses nothing when dropped early. After an error the
    /// connection cannot be used any more.
    pub async fn next(&mut self) -> Result<ToRunner, String> {
        let message = match self.heard {
            Some(at) => match timeout_at(at + SILENCE, self.lines.next()).await {
                Ok(message) => message,
                Err(_) => return Err("it is silent".into()),
            },
            None => self.lines.next().await,
        };
        self.heard = self.heard.map(|_| Instant::now());
        match message {
            Ok(Some(message)) => Ok(message),
            Ok(None) => Err("it closed the connection".into()),
            Err(e) => Err(e.to_string()),
        }
    }
}

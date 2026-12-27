//! Submits a command and stands in for it: its output, its exit code and its end
//! when the client is told to end.

use std::fs::File;
use std::future::{pending, poll_fn};
use std::io::{self, ErrorKind, Write};
use std::os::fd::{AsFd, AsRawFd};
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::ptr::null;
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use libc::{SIGHUP, SIGINT, SIGPIPE, SIGTERM, c_int};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, timeout};

use super::{Conn, say};
use crate::cli::FAILED;
use crate::proto::{Request, Response, RunId, RunInfo, RunState, Stream};

/// How long the client tries to get back to the coordinator. Time asleep does not
/// count.
const GIVE_UP: Duration = Duration::from_secs(10 * 60);
/// Between two attempts.
const RETRY: Duration = Duration::from_millis(250);
/// How long the client, told to end, tries to say so to the coordinator. Without
/// having heard it, that one cancels the run when the client does not come back.
const HEARD_WITHIN: Duration = Duration::from_secs(10);
/// A restart of the coordinator is over before this, so nobody has to know.
const QUIET: Duration = Duration::from_secs(5);

/// Runs what was asked for and returns the exit code of the client.
pub async fn run(request: Request, socket: PathBuf) -> anyhow::Result<i32> {
    // A signal still ends the client by itself: there is nothing to clean up.
    let mut conn = Conn::open_or_start(&socket).await?;
    let detach = match &request {
        Request::Submit(submit) => submit.detach,
        _ => return why(conn, request).await,
    };
    let mut signals = Signals::new()?;
    let unknown = "it is not known whether the command was queued";
    let answer = tokio::select! {
        biased;
        signal = signals.next() => {
            // Any other run is cancelled as this connection closes.
            if detach {
                say(unknown);
            }
            return Ok(128 + signal);
        }
        answer = conn.ask(request) => answer,
    };
    // Not submitted again: that could run the command twice.
    let answer = answer.with_context(|| unknown)?;
    let Response::Accepted { run } = answer else {
        bail!(refusal(answer));
    };
    if detach {
        writeln!(io::stdout(), "{run}").with_context(|| format!("{run} is queued"))?;
        return Ok(0);
    }
    follow(run, conn, socket, signals).await
}

async fn why(mut conn: Conn, request: Request) -> anyhow::Result<i32> {
    match conn.ask(request).await? {
        Response::Why { runner, reason } => {
            let decision = match runner {
                Some(runner) => format!("would start on {runner}"),
                None => "would not start now".into(),
            };
            // One line for each machine.
            let reasons = reason.replace("; ", "\n");
            writeln!(io::stdout(), "{decision}\n{reasons}")?;
            Ok(0)
        }
        other => bail!(refusal(other)),
    }
}

fn refusal(answer: Response) -> String {
    match answer {
        Response::Error { message, .. } => message,
        _ => "the coordinator gave an unexpected answer".into(),
    }
}

/// Stays until the run has ended, or until told to leave.
async fn follow(
    run: RunId,
    conn: Conn,
    socket: PathBuf,
    mut signals: Signals,
) -> anyhow::Result<i32> {
    let (output, mut printed) = printer()?;
    let follower = Follower {
        run: run.clone(),
        socket: socket.clone(),
        next: 0,
        waiting: None,
        output: output.clone(),
    };
    // The first signal that came. It decides the exit code.
    let mut told = None;
    let end = {
        let mut following = pin!(follower.follow(conn));
        let mut unheard: Pin<Box<dyn Future<Output = ()>>> = Box::pin(pending());
        loop {
            tokio::select! {
                biased;
                signal = signals.next() => {
                    if told.replace(signal).is_some() {
                        // The run is cancelled in any case, as the connection closes.
                        return Ok(128 + signal);
                    }
                    if signal == SIGINT {
                        let message = "ending the command, Ctrl+C again leaves at once";
                        // Skipped when the terminal does not keep up anyway.
                        let _ = output.try_send(Output::Message(message.into()));
                    }
                    unheard = Box::pin(cancel(&socket, &run));
                }
                broken = &mut printed => return Ok(unprinted(broken, told)),
                end = &mut following => break end,
                _ = &mut unheard => {
                    let why = format!("cannot reach the coordinator, {run} may still be going");
                    break End::Unknown(why);
                }
            }
        }
    };

    let (code, message) = verdict(&run, end, told);
    let finish = async {
        if let Some(message) = message {
            // Fails only when the printer has failed, which it tells itself.
            let _ = output.send(Output::Message(message)).await;
        }
        drop(output);
        printed.await
    };
    tokio::select! {
        biased;
        signal = signals.next() => Ok(128 + signal),
        printed = finish => match printed {
            Ok(Ok(())) => Ok(code),
            broken => Ok(unprinted(broken, told)),
        },
    }
}

/// The exit code when the output cannot be written.
fn unprinted(
    broken: Result<io::Result<()>, oneshot::error::RecvError>,
    told: Option<c_int>,
) -> i32 {
    let signal = match broken {
        // Nobody reads any more. That is how a command ends then.
        Ok(Err(e)) if e.kind() == ErrorKind::BrokenPipe => Some(SIGPIPE),
        Ok(Err(e)) => {
            say(&format!("cannot write the output: {e}"));
            None
        }
        _ => {
            say("internal error: the output stopped");
            None
        }
    };
    told.or(signal).map_or(FAILED, |signal| 128 + signal)
}

/// Why there is nothing more to follow.
#[derive(Debug, PartialEq)]
enum End {
    Over(Box<RunInfo>),
    /// The result will not be known here.
    Unknown(String),
}

/// The exit code, and what else there is to say.
fn verdict(run: &str, end: End, told: Option<c_int>) -> (i32, Option<String>) {
    let (code, message) = match end {
        End::Unknown(why) => (FAILED, Some(why)),
        End::Over(info) => {
            let info = *info;
            if let Some(code) = info.exit_code {
                // With a reason when something of ours went wrong with it.
                let message = info.reason.map(|reason| format!("{run}: {reason}"));
                return (told.map_or(code, |signal| 128 + signal), message);
            }
            let reason = info.reason.unwrap_or_else(|| "no reason given".into());
            let message = match info.state {
                // It was us.
                _ if told.is_some() && reason == "cancelled" => None,
                RunState::Lost => Some(format!("{run} was lost: {reason}")),
                _ if info.started_at.is_none() => Some(format!("{run} did not run: {reason}")),
                _ => Some(format!("{run} was ended: {reason}")),
            };
            (FAILED, message)
        }
    };
    (told.map_or(code, |signal| 128 + signal), message)
}

/// Asks the coordinator to end the run. Returns only if it does not hear it. On a
/// connection of its own, as the other one would be closed by it.
async fn cancel(socket: &Path, run: &str) {
    let heard = async {
        loop {
            if let Ok(mut conn) = Conn::open(socket).await
                && conn.ask(Request::Cancel { run: run.into() }).await.is_ok()
            {
                return;
            }
            sleep(RETRY).await;
        }
    };
    if timeout(HEARD_WITHIN, heard).await.is_ok() {
        pending().await
    }
}

struct Follower {
    run: RunId,
    socket: PathBuf,
    /// Where the output goes on that has not arrived yet.
    next: u64,
    /// Why the run waits, as last printed.
    waiting: Option<String>,
    output: mpsc::Sender<Output>,
}

impl Follower {
    async fn follow(mut self, mut conn: Conn) -> End {
        loop {
            let message = match conn.next().await {
                Some(message) => message,
                None => match timeout(GIVE_UP, self.come_back()).await {
                    Ok((new, message)) => {
                        conn = new;
                        message
                    }
                    Err(_) => {
                        return End::Unknown(format!(
                            "no connection to the coordinator for {} minutes, {} may still be going",
                            GIVE_UP.as_secs() / 60,
                            self.run
                        ));
                    }
                },
            };
            if let Some(end) = self.heard(message).await {
                return end;
            }
        }
    }

    /// Connects again. Counts only once something has arrived.
    async fn come_back(&self) -> (Conn, Response) {
        let begin = Instant::now();
        let mut said = false;
        loop {
            if let Ok(mut conn) = Conn::open(&self.socket).await {
                let attach = Request::Attach {
                    run: self.run.clone(),
                    owner: true,
                    offset: self.next,
                };
                if let Ok(message) = conn.ask(attach).await {
                    return (conn, message);
                }
            }
            if !said && begin.elapsed() >= QUIET {
                said = true;
                let message = "lost the coordinator, waiting for it to come back";
                self.print(Output::Message(message.into())).await;
            }
            sleep(RETRY).await;
        }
    }

    async fn heard(&mut self, message: Response) -> Option<End> {
        match message {
            Response::Log {
                next,
                stream,
                data_b64,
                ..
            } => {
                let output = match STANDARD.decode(data_b64) {
                    Ok(data) => Output::Data(stream, data),
                    Err(_) => Output::Message("a piece of the output is damaged".into()),
                };
                self.print(output).await;
                self.next = next;
            }
            Response::Run(info) => match info.state {
                RunState::Queued | RunState::Assigned | RunState::Running => {
                    if info.waiting_for.is_some() && info.waiting_for != self.waiting {
                        let reason = info.waiting_for.as_deref().unwrap_or_default();
                        self.print(Output::Message(format!("waiting: {reason}")))
                            .await;
                        self.waiting = info.waiting_for;
                    }
                }
                _ => return Some(End::Over(Box::new(info))),
            },
            // The result still follows.
            Response::Error { code, message } if code == "log" => {
                let message = format!("some output is missing: {message}");
                self.print(Output::Message(message)).await;
            }
            Response::Error { message, .. } => return Some(End::Unknown(message)),
            _ => {}
        }
        None
    }

    async fn print(&self, output: Output) {
        if self.output.send(output).await.is_err() {
            // The printer has failed. Whoever waits for it ends all this.
            pending().await
        }
    }
}

#[derive(Debug, PartialEq)]
enum Output {
    Data(Stream, Vec<u8>),
    /// Of diwork itself.
    Message(String),
}

/// Prints on a thread of its own, or a pipe that nobody reads would keep the
/// client from hearing signals. Tells when it has failed, or when everything is
/// printed and nothing more can come.
fn printer() -> io::Result<(mpsc::Sender<Output>, oneshot::Receiver<io::Result<()>>)> {
    // Without the buffers of the standard library.
    let mut out = File::from(io::stdout().as_fd().try_clone_to_owned()?);
    let mut err = File::from(io::stderr().as_fd().try_clone_to_owned()?);
    let (sender, outputs) = mpsc::channel(16);
    let (ended, printed) = oneshot::channel();
    std::thread::Builder::new().spawn(move || {
        // Fails only when the client is ending.
        let _ = ended.send(print(outputs, &mut out, &mut err));
    })?;
    Ok((sender, printed))
}

fn print(
    mut outputs: mpsc::Receiver<Output>,
    out: &mut (impl Write + AsRawFd),
    err: &mut (impl Write + AsRawFd),
) -> io::Result<()> {
    // The command has left a line of stderr unfinished.
    let mut unfinished = false;
    while let Some(output) = outputs.blocking_recv() {
        match output {
            Output::Data(Stream::Out, data) => write(out, &data)?,
            Output::Data(Stream::Err, data) => {
                write(err, &data)?;
                unfinished = data.last().map_or(unfinished, |b| *b != b'\n');
            }
            Output::Message(message) => {
                let start = if unfinished { "\n" } else { "" };
                write(err, format!("{start}diwork: {message}\n").as_bytes())?;
                unfinished = false;
            }
        }
    }
    Ok(())
}

/// Like `write_all`, but also for a pipe that somebody who shares it has made
/// non-blocking.
fn write(to: &mut (impl Write + AsRawFd), mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        match to.write(data) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                let mut room = libc::pollfd {
                    fd: to.as_raw_fd(),
                    events: libc::POLLOUT,
                    revents: 0,
                };
                // Whatever it says, writing again tells what is wrong.
                unsafe { libc::poll(&mut room, 1, -1) };
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The signals that ask the client to end.
struct Signals(Vec<(c_int, Signal)>);

impl Signals {
    /// Leaves out those that were ignored when the client was started, as `nohup`
    /// does: a command run directly would ignore them too.
    fn new() -> io::Result<Signals> {
        let heeded = [SIGINT, SIGTERM, SIGHUP]
            .into_iter()
            .filter(|&s| !is_ignored(s));
        let listen = |s| Ok((s, signal(SignalKind::from_raw(s))?));
        heeded.map(listen).collect::<io::Result<_>>().map(Signals)
    }

    async fn next(&mut self) -> c_int {
        poll_fn(|context| {
            for (number, signal) in &mut self.0 {
                if signal.poll_recv(context).is_ready() {
                    return Poll::Ready(*number);
                }
            }
            Poll::Pending
        })
        .await
    }
}

fn is_ignored(signal: c_int) -> bool {
    unsafe {
        let mut now: libc::sigaction = std::mem::zeroed();
        libc::sigaction(signal, null(), &mut now) == 0 && now.sa_sigaction == libc::SIG_IGN
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::unix::net::UnixStream;

    use super::*;

    fn info(state: RunState, exit_code: Option<i32>, reason: Option<&str>) -> RunInfo {
        RunInfo {
            run: "r-1".into(),
            project: "shop".into(),
            dir: "/work/shop".into(),
            id: "unit".into(),
            kind: Default::default(),
            state,
            runner: Some("box".into()),
            weight: 1,
            submitted_at: String::new(),
            started_at: Some("2026-01-01T17:35:50Z".into()),
            waiting_for: None,
            exit_code,
            duration_s: None,
            reason: reason.map(Into::into),
        }
    }

    #[test]
    fn the_verdict_has_the_code_and_what_the_user_does_not_know_yet() {
        use RunState::*;
        let over = |state, code, reason| End::Over(Box::new(info(state, code, reason)));
        let waited = RunInfo {
            started_at: None,
            ..info(Cancelled, None, Some("too long"))
        };
        for (end, told, code, message) in [
            (over(Finished, Some(3), None), None, 3, None),
            (
                over(Finished, Some(0), Some("log")),
                None,
                0,
                Some("r-1: log"),
            ),
            (
                over(Cancelled, None, Some("timeout")),
                None,
                125,
                Some("r-1 was ended: timeout"),
            ),
            (
                End::Over(Box::new(waited)),
                None,
                125,
                Some("r-1 did not run: too long"),
            ),
            (
                over(Lost, None, Some("gone")),
                None,
                125,
                Some("r-1 was lost: gone"),
            ),
            (
                over(Cancelled, None, Some("cancelled")),
                Some(SIGINT),
                130,
                None,
            ),
            (over(Finished, Some(0), None), Some(SIGTERM), 143, None),
            (
                over(Cancelled, None, Some("cancelled; 1 left")),
                Some(SIGINT),
                130,
                Some("r-1 was ended: cancelled; 1 left"),
            ),
            (End::Unknown("lost".into()), Some(SIGHUP), 129, Some("lost")),
        ] {
            let expected = (code, message.map(String::from));
            assert_eq!(verdict("r-1", end, told), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_client_gives_up_on_the_coordinator_after_10_minutes() {
        let dir = tempfile::tempdir().unwrap();
        let (output, mut outputs) = mpsc::channel(16);
        let follower = Follower {
            run: "r-1".into(),
            socket: dir.path().join("diwork.sock"),
            next: 0,
            waiting: None,
            output,
        };
        let (stream, other) = tokio::net::UnixStream::pair().unwrap();
        drop(other);
        let begin = Instant::now();
        let end = follower.follow(Conn::new(stream)).await;
        assert_eq!(begin.elapsed().as_secs(), 600);
        let End::Unknown(why) = end else {
            panic!("{end:?}")
        };
        assert!(why.contains("r-1 may still be going"), "{why}");
        // Said once.
        let message = "lost the coordinator, waiting for it to come back";
        assert_eq!(outputs.recv().await, Some(Output::Message(message.into())));
        assert_eq!(outputs.recv().await, None);
    }

    /// What `print` makes of `outputs` on stderr, with a reader that comes late.
    fn on_stderr(outputs: Vec<Output>) -> Vec<u8> {
        let (sender, receiver) = mpsc::channel(outputs.len());
        for output in outputs {
            sender.try_send(output).unwrap();
        }
        drop(sender);
        let (mut out, _out) = UnixStream::pair().unwrap();
        let (mut err, mut reader) = UnixStream::pair().unwrap();
        err.set_nonblocking(true).unwrap();
        let printing = std::thread::spawn(move || print(receiver, &mut out, &mut err));
        std::thread::sleep(Duration::from_millis(50));
        let mut read = Vec::new();
        reader.read_to_end(&mut read).unwrap();
        printing.join().unwrap().unwrap();
        read
    }

    #[test]
    fn messages_start_on_a_line_of_their_own() {
        let data = |text: &str| Output::Data(Stream::Err, text.into());
        let message = || Output::Message("x".into());
        let read = on_stderr(vec![
            message(),
            data("a\nb"),
            message(),
            message(),
            data("c\n"),
            message(),
        ]);
        let expected = "diwork: x\na\nb\ndiwork: x\ndiwork: x\nc\ndiwork: x\n";
        assert_eq!(String::from_utf8(read).unwrap(), expected);
    }

    #[test]
    fn a_non_blocking_pipe_loses_nothing() {
        let data: Vec<u8> = (0..1_000_000u32).map(|i| (i % 253) as u8).collect();
        let read = on_stderr(vec![Output::Data(Stream::Err, data.clone())]);
        assert!(read == data);
    }
}

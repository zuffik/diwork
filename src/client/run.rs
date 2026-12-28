//! Submits a command and stands in for it: its output, its exit code and its end
//! when the client is told to end.

use std::cell::Cell;
use std::future::{pending, poll_fn, ready};
use std::io::{self, ErrorKind, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::ptr::null;
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use libc::{SIGHUP, SIGINT, SIGPIPE, SIGTERM, c_int};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::copy::{Copier, Copying, MISSING};
use super::print::{self, Messages, Output, Printing, Room};
use super::{Asked, Conn, Incoming, Prepared, QUIET, RETRY, is_nested, nested, refusal, say};
use crate::cli::FAILED;
use crate::proto::{Request, Response, RunId, RunInfo, RunState};
use crate::runner::awake::Awake;

/// How long the client tries to get back to the coordinator. Time asleep does not
/// count.
const GIVE_UP: Duration = Duration::from_secs(10 * 60);
/// How long the client, told to end, tries to say so to the coordinator. Without
/// having heard it, that one cancels the run when the client does not come back.
pub(super) const HEARD_WITHIN: Duration = Duration::from_secs(10);
/// How long the client stays after it was told to end. Longer than a runner takes
/// to end a command that does not want to: 10 s, and 5 s more.
const LEAVE_WITHIN: Duration = Duration::from_secs(20);

/// Runs what was asked for and returns the exit code of the client.
pub async fn run(prepared: Prepared) -> anyhow::Result<i32> {
    let Asked {
        request,
        socket,
        machine,
    } = match prepared {
        Prepared::Here(asked) => *asked,
        // Returns only if it fails.
        Prepared::Elsewhere(mut command) => {
            return Err(command.exec()).context("cannot start bash");
        }
    };
    // A signal still ends the client by itself: there is nothing to clean up.
    let mut conn = match is_nested() {
        true => Conn::open_patiently(&socket).await?,
        false => Conn::open_and_compare(&socket).await?,
    };
    if let Request::Submit(submit) | Request::Why(submit) = &request
        && let Some(outer) = nested::outer(&mut conn, submit, &machine, &socket).await?
    {
        return match request {
            Request::Submit(submit) => nested::run(*submit, &outer, &machine, conn, &socket).await,
            Request::Why(submit) => nested::why(&submit, &outer, &machine, conn, &socket).await,
            _ => unreachable!("checked above"),
        };
    }
    let detach = match &request {
        Request::Submit(submit) => submit.detach,
        _ => return why(conn, request).await,
    };
    let copier = match &request {
        Request::Submit(submit) => submit.copy.clone().map(|spec| Copier {
            spec,
            dir: submit.dir.clone(),
        }),
        _ => None,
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
    follow(run, conn, socket, copier, signals).await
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

/// Stays until the run has ended and its output is printed, or until told to leave.
async fn follow(
    run: RunId,
    conn: Conn,
    socket: PathBuf,
    copier: Option<Copier>,
    mut signals: Signals,
) -> anyhow::Result<i32> {
    let Printing {
        output,
        mut output_done,
        messages,
        messages_done,
    } = print::start()?;
    let follower = Follower {
        run: run.clone(),
        socket: socket.clone(),
        owner: true,
        copier,
        copying: None,
        awake: Awake::default(),
        what: Follow::Output,
        next: 0,
        gap_at: None,
        waiting: None,
        away: None,
        ended: None,
        incomplete: false,
        output,
        messages: messages.clone(),
    };
    let over = Cell::new(false);
    let mut work = Box::pin(async {
        let end = tokio::select! {
            biased;
            broken = &mut output_done => return Err(broken),
            end = follower.follow(conn) => end,
        };
        over.set(true);
        match output_done.await {
            Ok(Ok(())) => Ok(end),
            broken => Err(broken),
        }
    });
    // The first signal that came. It decides the exit code.
    let mut told = None;
    let mut unheard: Pin<Box<dyn Future<Output = ()>>> = Box::pin(pending());
    let mut too_long: Pin<Box<dyn Future<Output = ()>>> = Box::pin(pending());
    let (code, message) = loop {
        tokio::select! {
            biased;
            signal = signals.next() => {
                if told.replace(signal).is_some() {
                    // The run is cancelled in any case, as the connection closes.
                    return Ok(128 + signal);
                }
                if signal == SIGINT {
                    messages.say(match over.get() {
                        true => "printing the rest of the output, Ctrl+C again leaves at once",
                        false => "ending the command, Ctrl+C again leaves at once",
                    });
                }
                if !over.get() {
                    unheard = Box::pin(cancel(&socket, &run));
                }
                too_long = Box::pin(sleep(LEAVE_WITHIN));
            }
            done = &mut work => break match done {
                Ok(end) => verdict(&run, end, told),
                Err(broken) => unprinted(broken, told),
            },
            _ = &mut unheard => {
                unheard = Box::pin(pending());
                if !over.get() {
                    let why = format!("cannot reach the coordinator, {run} may still be going");
                    break verdict(&run, End::Unknown(why), told);
                }
            }
            _ = &mut too_long => {
                let why = match over.get() {
                    true => "not all of the output was printed".into(),
                    false => format!("{run} has not ended yet and may still be going"),
                };
                break verdict(&run, End::Unknown(why), told);
            }
        }
    };

    // It has senders of messages too.
    drop(work);
    if let Some(message) = message {
        messages.say(message);
    }
    drop(messages);
    let said = async {
        // Whoever has told the client to end does not wait for a reader.
        let limit = told.map_or(Duration::MAX, |_| Duration::from_secs(1));
        let _ = timeout(limit, messages_done).await;
    };
    tokio::select! {
        biased;
        signal = signals.next() => Ok(128 + signal),
        _ = said => Ok(code),
    }
}

/// The exit code when the output cannot be written, and what to say about it.
fn unprinted(
    broken: Result<io::Result<()>, oneshot::error::RecvError>,
    told: Option<c_int>,
) -> (i32, Option<String>) {
    let (signal, message) = match broken {
        // Nobody reads any more. That is how a command ends then.
        Ok(Err(e)) if e.kind() == ErrorKind::BrokenPipe => (Some(SIGPIPE), None),
        Ok(Err(e)) => (None, Some(format!("cannot write the output: {e}"))),
        _ => (
            None,
            Some("internal error: the output has stopped".to_string()),
        ),
    };
    let code = told.or(signal).map_or(FAILED, |signal| 128 + signal);
    (code, message)
}

/// Why there is nothing more to follow.
#[derive(Debug, PartialEq)]
enum End {
    Over(Box<RunInfo>),
    /// Over, but not all of its output has arrived.
    Incomplete(Box<RunInfo>),
    /// The result will not be known here.
    Unknown(String),
}

/// The exit code, and what else there is to say.
fn verdict(run: &str, end: End, told: Option<c_int>) -> (i32, Option<String>) {
    let (code, message) = match end {
        End::Unknown(why) => (FAILED, Some(why)),
        End::Incomplete(info) if info.exit_code == Some(0) => {
            let reason = info.reason.map(|r| format!(": {r}")).unwrap_or_default();
            let what = "ended with 0, but some of its output is missing";
            (FAILED, Some(format!("{run} {what}{reason}")))
        }
        End::Incomplete(info) => return verdict(run, End::Over(info), told),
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

/// What somebody wants to have of a run.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Follow {
    /// Its output, and then its result.
    Output,
    /// Its result, as soon as it is known.
    End,
}

/// Follows a run without owning it, so a signal simply ends the client. Returns
/// the exit code of the client, which for the output says whether it is all there.
pub(super) async fn attach(
    run: RunId,
    mut conn: Conn,
    socket: PathBuf,
    what: Follow,
) -> anyhow::Result<i32> {
    let Printing {
        output,
        mut output_done,
        messages,
        messages_done,
    } = print::start()?;
    let follower = Follower {
        run: run.clone(),
        socket,
        owner: false,
        copier: None,
        copying: None,
        awake: Awake::default(),
        what,
        next: 0,
        gap_at: None,
        waiting: None,
        away: None,
        ended: None,
        incomplete: false,
        output,
        messages: messages.clone(),
    };
    // If this fails, the follower connects again.
    let _ = conn.send(follower.request()).await;
    let work = async {
        let end = tokio::select! {
            biased;
            broken = &mut output_done => return unprinted(broken, None),
            end = follower.follow(conn) => end,
        };
        match output_done.await {
            Ok(Ok(())) => {}
            broken => return unprinted(broken, None),
        }
        match end {
            End::Over(_) if what == Follow::Output => (0, None),
            // Said when it was found out.
            End::Incomplete(_) => (FAILED, None),
            end => verdict(&run, end, None),
        }
    };
    let (code, message) = tokio::select! {
        done = work => done,
        closed = print::stdout_closed(), if what == Follow::Output => return Err(closed.into()),
    };
    if let Some(message) = message {
        messages.say(message);
    }
    drop(messages);
    let _ = messages_done.await;
    Ok(code)
}

/// How often to print a reason for waiting in which only the numbers are new.
const NUMBERS_EVERY: Duration = Duration::from_secs(60);

struct Follower {
    run: RunId,
    socket: PathBuf,
    /// The run is cancelled when the client does not come back.
    owner: bool,
    /// Copies for a run on another machine.
    copier: Option<Copier>,
    copying: Option<Copying>,
    /// This machine has to be there until the outputs of a run elsewhere are back.
    awake: Awake,
    what: Follow,
    /// Where the output goes on that has not arrived yet.
    next: u64,
    /// Where output was missing, and was asked for again.
    gap_at: Option<u64>,
    /// Why the run waits, as last printed, and when.
    waiting: Option<(String, Instant)>,
    /// The runner of the run is not connected.
    away: Option<Away>,
    /// How the run ended, while its output is still to come.
    ended: Option<Box<RunInfo>>,
    /// Some of the output will never arrive.
    incomplete: bool,
    output: Output,
    messages: Messages,
}

enum Heard {
    Fine,
    /// Something did not arrive that comes after `next`.
    Gap,
    End(End),
}

struct Away {
    runner: String,
    since: Instant,
    said: bool,
}

impl Follower {
    async fn follow(mut self, mut conn: Conn) -> End {
        // The connection is of no use any more.
        let mut lost = false;
        loop {
            let begin = Instant::now();
            // Also notices a lost connection while nothing is read from it, because
            // the output waits for its reader.
            let room = tokio::select! {
                biased;
                _ = ready(()), if lost => None,
                room = self.output.room() => Some(room),
                _ = conn.closed() => None,
            };
            self.heard_nothing_for(begin.elapsed());
            let message = match &room {
                Some(_) => tokio::select! {
                    message = conn.next() => message,
                    _ = self.runner_due() => match self.runner_still_away() {
                        Some(end) => return end,
                        None => continue,
                    },
                },
                None => None,
            };
            let received = match message {
                Some(message) => (message, room),
                None => {
                    let begin = Instant::now();
                    // The old connection stays until the new one owns the run.
                    let Ok((new, message)) = timeout(GIVE_UP, self.come_back()).await else {
                        return self.gave_up("no connection to the coordinator");
                    };
                    conn = new;
                    lost = false;
                    self.heard_nothing_for(begin.elapsed());
                    (message, None)
                }
            };
            match self.heard(received) {
                Heard::Fine => {}
                Heard::End(end) => return end,
                Heard::Gap if self.gap_at == Some(self.next) => {
                    let run = &self.run;
                    return End::Unknown(format!("some of the output of {run} is missing"));
                }
                Heard::Gap => {
                    self.gap_at = Some(self.next);
                    lost = true;
                }
            }
        }
    }

    /// The runner may have been back meanwhile, so that time does not count.
    fn heard_nothing_for(&mut self, time: Duration) {
        if let Some(away) = &mut self.away {
            away.since += time;
        }
    }

    fn request(&self) -> Request {
        Request::Attach {
            run: self.run.clone(),
            owner: self.owner,
            offset: self.next,
        }
    }

    /// Connects again. Counts only once something has arrived.
    async fn come_back(&self) -> (Conn, Incoming) {
        let begin = Instant::now();
        let mut said = false;
        loop {
            if let Ok(mut conn) = Conn::open(&self.socket).await
                && conn.send(self.request()).await.is_ok()
                && let Some(message) = conn.next().await
            {
                return (conn, message);
            }
            if !said && begin.elapsed() >= QUIET {
                said = true;
                self.messages
                    .say("lost the coordinator, waiting for it to come back");
            }
            sleep(RETRY).await;
        }
    }

    /// Returns when there is something to do about a runner that is away.
    async fn runner_due(&self) {
        match &self.away {
            Some(away) => {
                let after = if away.said { GIVE_UP } else { QUIET };
                sleep_until(away.since + after).await
            }
            None => pending().await,
        }
    }

    fn runner_still_away(&mut self) -> Option<End> {
        let away = self.away.as_mut()?;
        let runner = &away.runner;
        if away.said {
            let why = format!("no connection to the runner {runner}");
            return Some(match self.ended.take() {
                Some(info) => {
                    let minutes = GIVE_UP.as_secs() / 60;
                    let missing = "some output is missing";
                    self.messages
                        .say(format!("{missing}: {why} for {minutes} minutes"));
                    End::Incomplete(info)
                }
                None => self.gave_up(&why),
            });
        }
        self.messages.say(format!(
            "lost the runner {runner}, waiting for it to come back"
        ));
        away.said = true;
        None
    }

    fn gave_up(&self, why: &str) -> End {
        let minutes = GIVE_UP.as_secs() / 60;
        let run = &self.run;
        End::Unknown(format!(
            "{why} for {minutes} minutes, {run} may still be going"
        ))
    }

    /// Never waits: the connection must not be left alone.
    fn heard(&mut self, (message, room): (Incoming, Option<Room>)) -> Heard {
        let Ok(message) = message else {
            return Heard::Gap;
        };
        match message {
            Response::Log { next, .. } if self.what == Follow::End => {
                self.runner_is_back();
                self.next = next;
            }
            Response::Log {
                offset,
                next,
                stream,
                data_b64,
            } => match STANDARD.decode(data_b64) {
                Ok(data) if offset == self.next => {
                    self.runner_is_back();
                    self.output.print(stream, data, room);
                    self.next = next;
                }
                _ => return Heard::Gap,
            },
            Response::Run(info) if !info.state.is_over() => self.going(info),
            // Not the last word: its output waits for the runner.
            Response::Run(info) if info.runner_offline && self.what == Follow::Output => {
                self.ended = Some(Box::new(info.clone()));
                self.going(info);
            }
            Response::Run(info) => {
                // Without its outputs a command has not done what it should.
                let back = "were not copied back: ";
                let not_back = info.reason.as_deref().and_then(|r| r.split_once(back));
                self.incomplete |= not_back.is_some_and(|(_, why)| !why.starts_with(MISSING));
                return Heard::End(match self.incomplete {
                    true => End::Incomplete(Box::new(info)),
                    false => End::Over(Box::new(info)),
                });
            }
            // The result still follows.
            Response::Error { code, .. } if code == "log" && self.what == Follow::End => {}
            Response::Error { code, message } if code == "log" => {
                self.incomplete = true;
                self.messages
                    .say(format!("some output is missing: {message}"));
            }
            Response::Error { message, .. } => return Heard::End(End::Unknown(message)),
            _ => {}
        }
        Heard::Fine
    }

    fn runner_is_back(&mut self) {
        if let Some(away) = self.away.take()
            && away.said
        {
            self.messages
                .say(format!("the runner {} is back", away.runner));
        }
    }

    /// Whether to print why the run waits. While others come and go, the numbers in it
    /// change all the time.
    fn is_news(&self, reason: &str) -> bool {
        let Some((last, at)) = &self.waiting else {
            return true;
        };
        last != reason && (!differ_in_numbers(last, reason) || at.elapsed() >= NUMBERS_EVERY)
    }

    /// Starts or ends a copy, if the run has come to that.
    fn copy(&mut self, info: &RunInfo) {
        let Some((to, copier)) = info.copy_to.as_ref().zip(self.copier.as_ref()) else {
            self.copying = None;
            return;
        };
        let current = self.copying.as_ref();
        if current.is_some_and(|c| c.is_for(to.id, &info.state)) {
            return;
        }
        // The old one first, as they would write to the same place.
        self.copying = None;
        self.awake.set(true);
        let runner = info.runner.as_deref().unwrap_or_default();
        self.messages.say(match info.state {
            RunState::Pulling => format!("copying the outputs back from {runner}"),
            _ => format!("copying {} to {runner}", info.project),
        });
        self.copying = Some(Copying::start(
            copier.clone(),
            self.run.clone(),
            to.clone(),
            info.state.clone(),
            self.socket.clone(),
        ));
    }

    fn going(&mut self, info: RunInfo) {
        self.copy(&info);
        if info.state == RunState::Queued {
            self.awake.set(false);
        }
        if let Some(reason) = info.waiting_for
            && self.is_news(&reason)
        {
            self.messages.say(format!("waiting: {reason}"));
            self.waiting = Some((reason, Instant::now()));
        }
        if !info.runner_offline {
            self.runner_is_back();
        } else if self.away.is_none() {
            self.away = Some(Away {
                runner: info.runner.unwrap_or_default(),
                since: Instant::now(),
                said: false,
            });
        }
    }
}

/// Whether the texts differ in nothing but numbers. A number inside of a name, as in the
/// id of a run, is a part of the name.
fn differ_in_numbers(a: &str, b: &str) -> bool {
    let is_number = |word: &str| word.bytes().all(|b| b.is_ascii_digit());
    let same = |(a, b): (&str, &str)| a == b || (is_number(a) && is_number(b));
    let (a, b) = (a.split(' '), b.split(' '));
    a.clone().count() == b.clone().count() && a.zip(b).all(same)
}

/// The signals that ask the client to end.
pub(super) struct Signals(Vec<(c_int, Signal)>);

impl Signals {
    /// Leaves out those that were ignored when the client was started, as `nohup`
    /// does: a command run directly would ignore them too.
    pub(super) fn new() -> io::Result<Signals> {
        let heeded = [SIGINT, SIGTERM, SIGHUP]
            .into_iter()
            .filter(|&s| !is_ignored(s));
        let listen = |s| Ok((s, signal(SignalKind::from_raw(s))?));
        heeded.map(listen).collect::<io::Result<_>>().map(Signals)
    }

    pub(super) async fn next(&mut self) -> c_int {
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
    use tokio::io::{AsyncWriteExt, BufReader};
    use tokio::net::{UnixListener, UnixStream};
    use tokio::sync::mpsc;

    use super::*;
    use crate::proto::{ClientRequest, Stream};
    use crate::wire::{Lines, send};

    fn info(state: RunState, exit_code: Option<i32>, reason: Option<&str>) -> RunInfo {
        RunInfo {
            run: "r-1".into(),
            project: "shop".into(),
            dir: "/work/shop".into(),
            id: "unit".into(),
            kind: Default::default(),
            command: "make".into(),
            agent: None,
            agent_session: None,
            state,
            runner: Some("box".into()),
            weight: 1,
            submitted_at: String::new(),
            started_at: Some("2026-01-01T17:35:50Z".into()),
            waiting_for: None,
            exit_code,
            duration_s: None,
            runner_offline: false,
            locks: Vec::new(),
            priority: 0,
            reason: reason.map(Into::into),
            copy_to: None,
        }
    }

    #[test]
    fn the_verdict_has_the_code_and_what_the_user_does_not_know_yet() {
        use RunState::*;
        let over = |state, code, reason| End::Over(Box::new(info(state, code, reason)));
        let incomplete = |code, reason| End::Incomplete(Box::new(info(Finished, code, reason)));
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
            (
                incomplete(Some(0), None),
                None,
                125,
                Some("r-1 ended with 0, but some of its output is missing"),
            ),
            (incomplete(Some(3), Some("log")), None, 3, Some("r-1: log")),
            (
                incomplete(None, Some("timeout")),
                None,
                125,
                Some("r-1 was ended: timeout"),
            ),
        ] {
            let expected = (code, message.map(String::from));
            assert_eq!(verdict("r-1", end, told), expected);
        }
    }

    /// A follower with a coordinator to play and the messages it prints.
    struct Played {
        follower: Follower,
        conn: Conn,
        coordinator: UnixStream,
        messages: mpsc::UnboundedReceiver<String>,
        _dir: tempfile::TempDir,
    }

    fn play() -> Played {
        let dir = tempfile::tempdir().unwrap();
        let (messages, said) = mpsc::unbounded_channel();
        let printing = print::start().unwrap();
        let follower = Follower {
            run: "r-1".into(),
            owner: true,
            copier: None,
            copying: None,
            awake: Awake::default(),
            what: Follow::Output,
            socket: dir.path().join("diwork.sock"),
            next: 0,
            gap_at: None,
            waiting: None,
            away: None,
            ended: None,
            incomplete: false,
            output: printing.output,
            messages: Messages(messages),
        };
        let (stream, coordinator) = UnixStream::pair().unwrap();
        Played {
            follower,
            conn: Conn::new(stream),
            coordinator,
            messages: said,
            _dir: dir,
        }
    }

    async fn all(mut messages: mpsc::UnboundedReceiver<String>) -> Vec<String> {
        let mut all = Vec::new();
        while let Some(message) = messages.recv().await {
            all.push(message);
        }
        all
    }

    fn running(runner_offline: bool) -> Response {
        Response::Run(RunInfo {
            runner_offline,
            ..info(RunState::Running, None, None)
        })
    }

    #[tokio::test(start_paused = true)]
    async fn the_client_gives_up_on_the_coordinator_after_10_minutes() {
        let played = play();
        drop(played.coordinator);
        let begin = Instant::now();
        let end = played.follower.follow(played.conn).await;
        assert_eq!(begin.elapsed().as_secs(), 600);
        let why = "no connection to the coordinator for 10 minutes, r-1 may still be going";
        assert_eq!(end, End::Unknown(why.into()));
        // Said once.
        let said = "lost the coordinator, waiting for it to come back";
        assert_eq!(all(played.messages).await, [said]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_client_gives_up_on_the_runner_after_10_minutes() {
        let mut played = play();
        send(&mut played.coordinator, &running(true)).await.unwrap();
        let begin = Instant::now();
        let end = played.follower.follow(played.conn).await;
        assert_eq!(begin.elapsed().as_secs(), 600);
        let why = "no connection to the runner box for 10 minutes, r-1 may still be going";
        assert_eq!(end, End::Unknown(why.into()));
        let said = "lost the runner box, waiting for it to come back";
        assert_eq!(all(played.messages).await, [said]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_runner_that_comes_back_is_named_only_if_its_absence_was() {
        let mut played = play();
        let coordinator = async {
            let to = &mut played.coordinator;
            for seconds in [2, 9 * 60, 9 * 60] {
                send(to, &running(true)).await.unwrap();
                sleep(Duration::from_secs(seconds)).await;
                send(to, &running(false)).await.unwrap();
                sleep(Duration::from_secs(60)).await;
            }
            let end = Response::Run(info(RunState::Finished, Some(0), None));
            send(to, &end).await.unwrap();
        };
        let (end, ()) = tokio::join!(played.follower.follow(played.conn), coordinator);
        assert!(matches!(end, End::Over(_)), "{end:?}");
        let lost = "lost the runner box, waiting for it to come back";
        let back = "the runner box is back";
        assert_eq!(all(played.messages).await, [lost, back, lost, back]);
    }

    fn ended_while_away(code: i32) -> Response {
        Response::Run(RunInfo {
            runner_offline: true,
            ..info(RunState::Finished, Some(code), None)
        })
    }

    #[tokio::test(start_paused = true)]
    async fn output_means_that_the_runner_is_back() {
        let mut played = play();
        let coordinator = async {
            let to = &mut played.coordinator;
            send(to, &ended_while_away(0)).await.unwrap();
            sleep(Duration::from_secs(9 * 60)).await;
            // Far longer than anybody waits for a runner.
            for i in 0..20 {
                send(to, &log(i, i + 1)).await.unwrap();
                sleep(Duration::from_secs(60)).await;
            }
            send(to, &Response::LogEnd).await.unwrap();
            let end = Response::Run(info(RunState::Finished, Some(0), None));
            send(to, &end).await.unwrap();
        };
        let (end, ()) = tokio::join!(played.follower.follow(played.conn), coordinator);
        assert!(matches!(end, End::Over(_)), "{end:?}");
        let lost = "lost the runner box, waiting for it to come back";
        assert_eq!(all(played.messages).await, [lost, "the runner box is back"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_known_result_outlives_the_runner_that_has_the_output() {
        let mut played = play();
        let to = &mut played.coordinator;
        send(to, &ended_while_away(3)).await.unwrap();
        let begin = Instant::now();
        let end = played.follower.follow(played.conn).await;
        assert_eq!(begin.elapsed().as_secs(), 600);
        assert_eq!(verdict("r-1", end, None), (3, None));
        let said = [
            "lost the runner box, waiting for it to come back",
            "some output is missing: no connection to the runner box for 10 minutes",
        ];
        assert_eq!(all(played.messages).await, said);
    }

    fn log(offset: u64, next: u64) -> Response {
        Response::Log {
            offset,
            next,
            stream: Stream::Out,
            data_b64: String::new(),
        }
    }

    /// Sends `first`, then on each new connection what `later` has for it. Returns
    /// how it ended and the offsets that were asked for.
    async fn after(first: &[&str], later: Vec<Vec<Response>>) -> (End, Vec<u64>) {
        let mut played = play();
        let listener = UnixListener::bind(&played.follower.socket).unwrap();
        for line in first {
            let line = format!("{line}\n");
            played.coordinator.write_all(line.as_bytes()).await.unwrap();
        }
        let mut asked = Vec::new();
        let coordinator = async {
            for messages in later {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut lines = Lines::new(BufReader::new(&mut stream));
                let request: ClientRequest = lines.next().await.unwrap().unwrap();
                let Request::Attach { offset, owner, .. } = request.request else {
                    panic!("{request:?}")
                };
                assert!(owner);
                asked.push(offset);
                for message in messages {
                    send(&mut stream, &message).await.unwrap();
                }
                // Stays open.
                std::mem::forget(stream);
            }
            pending().await
        };
        let following = played.follower.follow(played.conn);
        let end = tokio::select! {
            end = timeout(Duration::from_secs(10), following) => end.unwrap(),
            () = coordinator => unreachable!(),
        };
        (end, asked)
    }

    #[tokio::test]
    async fn output_that_did_not_arrive_is_asked_for_again() {
        let json = |message: &Response| serde_json::to_string(message).unwrap();
        let (one, gap) = (json(&log(0, 10)), json(&log(20, 30)));
        let bad_data = one.replace("\"data_b64\":\"\"", "\"data_b64\":\"?\"");
        let bad_log = gap.replace("\"next\":30", "\"next\":\"x\"");
        for (first, offset) in [
            (vec![&*one, &*gap], 10),
            (vec![&*one, &*bad_log], 10),
            (vec![&*one, "{nonsense}"], 10),
            (vec![&*bad_data], 0),
        ] {
            let end = Response::Run(info(RunState::Finished, Some(0), None));
            let rest = vec![log(offset, 30), Response::LogEnd, end];
            let (end, asked) = after(&first, vec![rest]).await;
            assert!(matches!(end, End::Over(_)), "{first:?}: {end:?}");
            assert_eq!(asked, [offset], "{first:?}");
            // The second time it is no accident.
            let (end, asked) = after(&first, vec![vec![log(offset + 7, 30)]]).await;
            let why = "some of the output of r-1 is missing";
            assert_eq!(end, End::Unknown(why.into()), "{first:?}");
            assert_eq!(asked, [offset]);
        }
    }

    #[tokio::test]
    async fn a_state_of_a_later_version_is_not_the_end() {
        let line = |state: RunState, code| {
            serde_json::to_string(&Response::Run(info(state, code, None))).unwrap()
        };
        let paused = line(RunState::Unknown("paused".into()), None);
        let end = line(RunState::Finished, Some(3));
        let (end, asked) = after(&[&paused, &end], vec![]).await;
        assert_eq!(verdict("r-1", end, None), (3, None));
        assert!(asked.is_empty());
    }

    #[tokio::test]
    async fn a_message_of_a_later_version_is_ignored() {
        let end = Response::Run(info(RunState::Finished, Some(0), None));
        let end = serde_json::to_string(&end).unwrap();
        let (end, asked) = after(&[r#"{"type":"news","x":1}"#, &end], vec![]).await;
        assert!(matches!(end, End::Over(_)), "{end:?}");
        assert!(asked.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_queued_run_may_wait_as_long_as_it_takes() {
        let mut played = play();
        let coordinator = async {
            let queued = Response::Run(RunInfo {
                runner: None,
                started_at: None,
                waiting_for: Some("box: not connected".into()),
                ..info(RunState::Queued, None, None)
            });
            let to = &mut played.coordinator;
            send(to, &queued).await.unwrap();
            sleep(Duration::from_secs(60 * 60)).await;
            let end = Response::Run(info(RunState::Finished, Some(0), None));
            send(to, &end).await.unwrap();
        };
        let (end, ()) = tokio::join!(played.follower.follow(played.conn), coordinator);
        assert!(matches!(end, End::Over(_)), "{end:?}");
        assert_eq!(all(played.messages).await, ["waiting: box: not connected"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reason_with_other_numbers_is_printed_once_a_minute() {
        let mut played = play();
        let mut hear = |reason: &str| {
            played.follower.going(RunInfo {
                runner: None,
                waiting_for: Some(reason.into()),
                ..info(RunState::Queued, None, None)
            });
        };
        // For 90 seconds, every 5 seconds.
        for i in 0..18 {
            hear(&format!("mac2: {} of 12 slots free", i % 4));
            sleep(Duration::from_secs(5)).await;
        }
        // These are other reasons, also if only a number is different in them.
        hear("mac3: 1 of 12 slots free");
        hear("directory in use by r-00000001 on mac3");
        hear("directory in use by r-00000002 on mac3");
        hear("directory in use by r-00000002 on mac3");
        drop(played.follower);
        let expected = [
            "waiting: mac2: 0 of 12 slots free",
            // After 12 times 5 seconds the number is the first one again.
            "waiting: mac2: 1 of 12 slots free",
            "waiting: mac3: 1 of 12 slots free",
            "waiting: directory in use by r-00000001 on mac3",
            "waiting: directory in use by r-00000002 on mac3",
        ];
        assert_eq!(all(played.messages).await, expected);
    }
}

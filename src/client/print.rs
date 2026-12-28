//! Writes the output of the command and the messages of diwork itself, each on a
//! thread of its own: whoever does not read them stops neither the client nor the
//! other thread.

use std::fs::File;
use std::io::{self, ErrorKind, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::Builder;
use std::time::Duration;

use anyhow::Context;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::sleep;

use crate::proto::Stream;

/// Pieces of output that may wait to be printed.
const ROOM: usize = 16;

/// Takes the output of the command. Never blocks: whoever has output asks for room
/// before getting more of it.
pub struct Output {
    pieces: mpsc::UnboundedSender<Piece>,
    room: Arc<Semaphore>,
}

struct Piece {
    stream: Stream,
    data: Vec<u8>,
    /// Given back once this is printed.
    _room: Option<Room>,
}

pub type Room = OwnedSemaphorePermit;

impl Output {
    /// Waits until less than the most allowed waits to be printed.
    pub async fn room(&self) -> Room {
        let room = self.room.clone().acquire_owned().await;
        room.expect("the semaphore is never closed")
    }

    pub fn print(&self, stream: Stream, data: Vec<u8>, room: Option<Room>) {
        // Fails when printing has failed. Whoever waits for its end hears of that.
        let _ = self.pieces.send(Piece {
            stream,
            data,
            _room: room,
        });
    }
}

/// Takes the messages of diwork itself. Never blocks.
#[derive(Clone)]
pub struct Messages(pub(super) mpsc::UnboundedSender<String>);

impl Messages {
    pub fn say(&self, message: impl Into<String>) {
        let _ = self.0.send(message.into());
    }
}

/// Nobody reads stdout or stderr any more. The client ends without a word then.
#[derive(Debug)]
pub struct Closed;

impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("nobody reads the output")
    }
}

impl std::error::Error for Closed {}

/// Writes at once, and waits for a slow reader.
pub fn to_stdout(data: &[u8]) -> anyhow::Result<()> {
    write_to(io::stdout().as_fd(), data)
}

pub fn to_stderr(data: &[u8]) -> anyhow::Result<()> {
    write_to(io::stderr().as_fd(), data)
}

fn write_to(fd: BorrowedFd<'_>, data: &[u8]) -> anyhow::Result<()> {
    let written = unbuffered(fd).and_then(|mut to| write(&mut to, data));
    match written {
        Err(e) if e.kind() == ErrorKind::BrokenPipe => Err(Closed.into()),
        result => result.context("cannot write the output"),
    }
}

/// Returns once nobody can read stdout any more, also while nothing is written.
pub async fn stdout_closed() -> Closed {
    loop {
        let mut out = libc::pollfd {
            fd: io::stdout().as_raw_fd(),
            // Without it, macOS does not tell of the other end.
            events: libc::POLLOUT,
            revents: 0,
        };
        let found = unsafe { libc::poll(&mut out, 1, 0) };
        if found == 1 && out.revents & (libc::POLLHUP | libc::POLLERR) != 0 {
            return Closed;
        }
        sleep(Duration::from_millis(250)).await;
    }
}

pub type Printed = oneshot::Receiver<io::Result<()>>;

/// What the threads print, and how to hear that they are done: when they have
/// failed, or when all is printed and nothing more can come.
pub struct Printing {
    pub output: Output,
    pub output_done: Printed,
    pub messages: Messages,
    pub messages_done: oneshot::Receiver<()>,
}

pub fn start() -> io::Result<Printing> {
    start_on(
        unbuffered(io::stdout().as_fd())?,
        unbuffered(io::stderr().as_fd())?,
    )
}

/// The same file without the buffer of the standard library.
fn unbuffered(fd: BorrowedFd<'_>) -> io::Result<File> {
    Ok(File::from(fd.try_clone_to_owned()?))
}

fn start_on(
    mut out: impl Write + AsRawFd + Send + 'static,
    err: impl Write + AsRawFd + Send + 'static,
) -> io::Result<Printing> {
    let err = Arc::new(Mutex::new(Stderr {
        to: err,
        unfinished: false,
    }));
    let (pieces, mut to_print) = mpsc::unbounded_channel::<Piece>();
    let (ended, output_done) = oneshot::channel();
    let shared = err.clone();
    Builder::new().spawn(move || {
        let mut print = || {
            while let Some(piece) = to_print.blocking_recv() {
                match piece.stream {
                    Stream::Out => write(&mut out, &piece.data)?,
                    Stream::Err => lock(&shared).data(&piece.data)?,
                }
            }
            Ok(())
        };
        // Fails only when the client is ending.
        let _ = ended.send(print());
    })?;
    let (messages, mut to_say) = mpsc::unbounded_channel::<String>();
    let (ended, messages_done) = oneshot::channel();
    Builder::new().spawn(move || {
        while let Some(message) = to_say.blocking_recv() {
            lock(&err).message(&message);
        }
        let _ = ended.send(());
    })?;
    Ok(Printing {
        output: Output {
            pieces,
            room: Arc::new(Semaphore::new(ROOM)),
        },
        output_done,
        messages: Messages(messages),
        messages_done,
    })
}

fn lock<T>(err: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    err.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Stderr<W> {
    to: W,
    /// The command has left a line unfinished.
    unfinished: bool,
}

impl<W: Write + AsRawFd> Stderr<W> {
    fn data(&mut self, data: &[u8]) -> io::Result<()> {
        write(&mut self.to, data)?;
        self.unfinished = data.last().map_or(self.unfinished, |b| *b != b'\n');
        Ok(())
    }

    fn message(&mut self, message: &str) {
        let start = if self.unfinished { "\n" } else { "" };
        // Nobody reads it. That concerns the messages only, not the run.
        let _ = write(
            &mut self.to,
            format!("{start}diwork: {message}\n").as_bytes(),
        );
        self.unfinished = false;
    }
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

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    #[test]
    fn messages_start_on_a_line_of_their_own() {
        let (to, mut reader) = UnixStream::pair().unwrap();
        let mut err = Stderr {
            to,
            unfinished: false,
        };
        err.message("x");
        err.data(b"a\nb").unwrap();
        err.message("x");
        err.message("x");
        err.data(b"c\n").unwrap();
        err.message("x");
        drop(err);
        let mut read = String::new();
        reader.read_to_string(&mut read).unwrap();
        let expected = "diwork: x\na\nb\ndiwork: x\ndiwork: x\nc\ndiwork: x\n";
        assert_eq!(read, expected);
    }

    #[test]
    fn a_non_blocking_pipe_loses_nothing() {
        let data: Vec<u8> = (0..1_000_000u32).map(|i| (i % 253) as u8).collect();
        let (mut to, mut reader) = UnixStream::pair().unwrap();
        to.set_nonblocking(true).unwrap();
        let expected = data.clone();
        let writing = std::thread::spawn(move || write(&mut to, &data));
        std::thread::sleep(Duration::from_millis(50));
        let mut read = Vec::new();
        reader.read_to_end(&mut read).unwrap();
        writing.join().unwrap().unwrap();
        assert!(read == expected);
    }

    #[tokio::test]
    async fn messages_arrive_while_nobody_reads_the_output() {
        let (out, _out) = UnixStream::pair().unwrap();
        let (err, mut reader) = UnixStream::pair().unwrap();
        let printing = start_on(out, err).unwrap();
        for _ in 0..ROOM {
            let room = printing.output.room().await;
            // More than the socket keeps, on every system.
            let piece = vec![0; 1024 * 1024];
            printing.output.print(Stream::Out, piece, Some(room));
        }
        // One piece at most has left through the socket.
        let more = timeout(Duration::from_millis(100), async {
            let _one = printing.output.room().await;
            let _two = printing.output.room().await;
            printing.output.room().await
        });
        assert!(more.await.is_err());
        printing.messages.say("x");
        let mut read = [0; 10];
        reader.read_exact(&mut read).unwrap();
        assert_eq!(&read, b"diwork: x\n");
    }

    #[tokio::test]
    async fn only_the_output_of_the_command_needs_a_reader() {
        let (out, _out) = UnixStream::pair().unwrap();
        let (err, reader) = UnixStream::pair().unwrap();
        drop(reader);
        let printing = start_on(out, err).unwrap();
        printing.messages.say("x");
        drop(printing.messages);
        printing.messages_done.await.unwrap();
        printing.output.print(Stream::Out, b"a".into(), None);
        printing.output.print(Stream::Err, b"b".into(), None);
        let broken = printing.output_done.await.unwrap().unwrap_err();
        assert_eq!(broken.kind(), ErrorKind::BrokenPipe);
    }
}

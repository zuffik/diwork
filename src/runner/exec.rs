//! Starts the command of a run, keeps its output and ends everything it started.

use std::collections::BTreeMap;
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, PoisonError, TryLockError};
use std::time::Duration;

use libc::{SIGKILL, SIGTERM, c_int, pid_t, rlim_t};
use tokio::io::AsyncReadExt;
use tokio::net::unix::pipe::Receiver;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep, timeout};

use crate::proto::{Stream, Submit};
use crate::runner::external::shared_among;
use crate::runner::procs;
use crate::runner::runlog::{LogWriter, MAX_RECORD};
use crate::runner::scope::{SCOPE_VARIABLE, Scope};

/// The open files a command may have, if the system allows that many. A service
/// started by launchd gets 256, which is too few for a build.
const OPEN_FILES: rlim_t = 65536;
/// A process may outlive a run unseen and hold its output open. So after the end
/// the output is read only this much longer.
const READ_REST: Duration = Duration::from_secs(2);
/// Most processes are gone soon after a signal. For those that are not, a look at
/// all processes is too much work to do it often.
pub(super) fn look_again(since: Instant) -> Duration {
    match since.elapsed() < Duration::from_secs(1) {
        true => Duration::from_millis(50),
        false => Duration::from_millis(250),
    }
}
/// Even SIGKILL cannot end a process stuck in the system. The run ends without
/// it after this long.
pub(super) const KILL_PATIENCE: Duration = Duration::from_secs(5);

/// Gives the living processes known to belong to a run. Every call looks again. It
/// may block.
pub type Owned = Arc<dyn Fn() -> Known + Send + Sync>;

/// Living processes: pid and start time.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Known {
    /// They belong to the run.
    pub owned: Vec<(i32, u64)>,
    /// They are in its process group, but do not belong to it.
    pub shared: Vec<(i32, u64)>,
}

/// What the machine says about how commands run.
pub struct Settings<'a> {
    /// Shell code that runs before the command.
    pub setup: Option<&'a str>,
    /// Added to the variables of the command, and wins over them.
    pub env: &'a BTreeMap<String, String>,
    pub nice: i32,
    /// Executables that never belong to a run.
    pub shared: &'a [String],
    /// What processes get between SIGTERM and SIGKILL.
    pub grace: Duration,
    /// None: clients inside of the command cannot know when it is ended.
    pub scope: Option<Scope>,
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq)]
pub struct Exit {
    /// 128+n after signal n. None when the run was killed.
    pub code: Option<i32>,
    /// Why the run was killed, and what went wrong with it on our side.
    pub reason: Option<String>,
    /// How long the command ran.
    pub duration: Duration,
    /// Not all of its output could be stored.
    pub incomplete: bool,
}

pub struct Running {
    /// The main process, which also gives its number to its session and process
    /// group if it has its own.
    pub pid: i32,
    pub start: u64,
    /// Ends the run for the reason sent.
    pub kill: mpsc::Sender<String>,
    pub done: oneshot::Receiver<Exit>,
}

/// Where the output of a command goes.
pub enum Output {
    /// To a log. The sender gets its length whenever it grows and is closed right
    /// before the run is done.
    Log(LogWriter, watch::Sender<u64>),
    /// Straight to the stdout and stderr of this process, which is a part of a run
    /// itself. The command stays in the process group of that run, so that it ends
    /// with the run whatever happens to this process.
    Inherited,
}

/// Runs the command of `s` in its directory. It gets the variables of `s` and those
/// of the settings, and inherits no others.
///
/// Blocks until the command runs, which takes long if its directory does not
/// respond. Must be called within a tokio runtime.
pub fn spawn(s: &Submit, settings: &Settings, output: Output, owned: Owned) -> io::Result<Running> {
    let &Settings {
        nice,
        grace,
        ref scope,
        ..
    } = settings;
    let mut command = Command::new("bash");
    command.arg("-c").arg(match settings.setup {
        // Not a `;`, which breaks after a comment or a newline.
        Some(setup) => format!("{setup}\n{}", s.command),
        None => s.command.clone(),
    });
    command.current_dir(&s.dir);
    command.env_clear().envs(&s.env).envs(settings.env);
    if let Some(scope) = scope {
        command.env(SCOPE_VARIABLE, scope.variable());
    }
    let runner = std::process::id() as pid_t;
    let own_group = matches!(output, Output::Log(..));
    unsafe { command.pre_exec(move || prepare(runner, nice, own_group)) };

    // All that can fail is done before the command starts.
    let mut child_ended = signal(SignalKind::child())?;
    let log = match output {
        Output::Log(log, grew) => Some((log, grew)),
        Output::Inherited => None,
    };
    let (child, pipes) = start(command, log.is_some()).map_err(|e| {
        let message = match s.dir.is_dir() {
            true => format!("cannot start bash: {e}"),
            false => format!("{} is not a directory", s.dir.display()),
        };
        io::Error::new(e.kind(), message)
    })?;
    let started = Instant::now();
    let mut main = Main::new(child, own_group, settings.shared, owned)?;
    main.scope = scope.clone();
    if let Some(scope) = &mut main.scope {
        scope.begin();
    }
    let (out, err) = pipes.unzip();

    let (kill, mut kill_requests) = mpsc::channel(1);
    let (exited, done) = oneshot::channel();
    let running = Running {
        pid: main.pid,
        start: main.start,
        kill,
        done,
    };
    let limit = s.task.timeout;
    let keep_children = s.task.keep_children;

    tokio::spawn(async move {
        let end = async {
            let killed = tokio::select! {
                biased;
                _ = main.ended(&mut child_ended) => None,
                Some(reason) = kill_requests.recv() => Some(reason),
                _ = sleep(limit.saturating_sub(started.elapsed())) => Some("timeout".to_string()),
            };
            // One is enough: whoever sends another must not wait for us.
            drop(kill_requests);
            end_run(&mut main, killed, started, keep_children, grace).await
        };

        let mut out = Pipe::new(out);
        let mut err = Pipe::new(err);
        let mut log = Log {
            open: log,
            failure: None,
        };
        let (mut exit, all_read) = {
            let mut copy = pin!(copy(&mut out, &mut err, &mut log));
            let mut end = pin!(end);
            let mut all_read = false;
            let exit = loop {
                tokio::select! {
                    exit = &mut end => break exit,
                    _ = &mut copy, if !all_read => all_read = true,
                }
            };
            all_read = all_read || timeout(READ_REST, copy).await.is_ok();
            (exit, all_read)
        };
        log.open = None;
        exit.incomplete = log.failure.is_some();
        exit.reason = join(exit.reason, log.failure.take());
        if let Some(scope) = &main.scope {
            scope.remove();
        }
        // Nobody may be interested any more.
        let _ = exited.send(exit);

        let may_write = keep_children || !main.shared.is_empty();
        let rest = async {
            if may_write && !all_read {
                // Writing to a closed pipe would kill the children that were kept,
                // and shared programs.
                copy(&mut out, &mut err, &mut log).await;
            }
        };
        tokio::join!(rest, main.reaped(&mut child_ended));
    });
    Ok(running)
}

/// Between fork and exec, already in the directory of the command. Only plain
/// system calls are allowed here.
fn prepare(runner: pid_t, nice: i32, own_group: bool) -> io::Result<()> {
    // A new session also has a process group of its own, but no terminal.
    if own_group && unsafe { libc::setsid() } == -1 {
        return Err(io::Error::last_os_error());
    }
    set_limits(nice)?;
    // Last, because entering the directory may have taken so long that the runner
    // has ended. Nobody would look after the command then.
    if unsafe { libc::getppid() } != runner {
        return Err(io::Error::from_raw_os_error(libc::ECANCELED));
    }
    Ok(())
}

fn set_limits(nice: i32) -> io::Result<()> {
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
            return Err(io::Error::last_os_error());
        }
        limit.rlim_cur = limit.rlim_max.min(OPEN_FILES);
        if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) != 0 {
            return Err(io::Error::last_os_error());
        }
        // Fails for a negative value without the right to it. The command can
        // run all the same.
        libc::nice(nice);
    }
    Ok(())
}

/// On macOS a new pipe is for a moment inherited by whatever starts just then, so
/// two programs must not start at once: one would hold the pipes of the other open.
static STARTING: Mutex<()> = Mutex::new(());

/// Starts a program that is not a run, without making it hold the pipes of one.
/// None while a command is being started, which may take long.
pub(super) fn start_helper(command: &mut Command) -> Option<io::Result<Child>> {
    let _one_at_a_time = match STARTING.try_lock() {
        Ok(guard) => guard,
        Err(TryLockError::Poisoned(e)) => e.into_inner(),
        Err(TryLockError::WouldBlock) => return None,
    };
    Some(command.spawn())
}

/// Makes every start wait until the result is dropped.
#[cfg(test)]
pub(super) fn hold_starts() -> std::sync::MutexGuard<'static, ()> {
    STARTING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Starts the command and returns the other ends of its stdout and stderr, unless it
/// has those of this process.
fn start(mut command: Command, piped: bool) -> io::Result<(Child, Option<(Receiver, Receiver)>)> {
    let _one_at_a_time = STARTING.lock().unwrap_or_else(PoisonError::into_inner);

    command.stdin(Stdio::null());
    if !piped {
        return Ok((command.spawn()?, None));
    }
    let (out, out_writer) = io::pipe()?;
    let (err, err_writer) = io::pipe()?;
    let out = Receiver::from_owned_fd(out.into())?;
    let err = Receiver::from_owned_fd(err.into())?;
    command.stdout(out_writer).stderr(err_writer);
    // Our copies of the writing ends are closed along with `command`.
    Ok((command.spawn()?, Some((out, err))))
}

/// Decides how the run ended and ends its processes.
async fn end_run(
    main: &mut Main,
    mut killed: Option<String>,
    started: Instant,
    keep_children: bool,
    grace: Duration,
) -> Exit {
    let mut duration = started.elapsed();
    // Kept children are nobody's concern.
    let mut left = Left {
        is_all: true,
        ..Left::default()
    };
    if killed.is_some() || !keep_children {
        let others = main.others().await;
        // The command may have ended by itself in the meantime.
        if main.has_ended() {
            killed = None;
        }
        if killed.is_some() || !keep_children {
            left = main.end_all(others, grace).await;
        }
    }
    if killed.is_some() {
        duration = started.elapsed();
    }
    let unsure = "it is not known whether all its processes ended";
    let unsure = (!left.is_all).then(|| unsure.to_string());
    let count = left.processes.len();
    let left = (count > 0).then(|| format!("{count} of its processes could not be ended"));
    let left = join(left, unsure);
    // Only now, because until then nobody else can get its number.
    let ended = main.has_ended().then(|| main.child.wait());
    let (code, unknown) = match ended {
        Some(Ok(status)) => (Some(exit_code(status)), None),
        Some(Err(e)) => (None, Some(format!("its exit code is not known: {e}"))),
        None => {
            let why = "its main process is a shared program and goes on";
            (None, Some(why.to_string()))
        }
    };
    Exit {
        code: code.filter(|_| killed.is_none()),
        reason: join(join(killed, left), unknown),
        duration,
        incomplete: false,
    }
}

fn exit_code(status: ExitStatus) -> i32 {
    let by_signal = || 128 + status.signal().unwrap_or(0);
    status.code().unwrap_or_else(by_signal)
}

fn join(a: Option<String>, b: Option<String>) -> Option<String> {
    match (a, b) {
        (Some(a), Some(b)) => Some(format!("{a}; {b}")),
        (a, b) => a.or(b),
    }
}

/// The living processes of a run except the main one.
#[derive(Default)]
struct Left {
    /// Pid and start time.
    processes: Vec<(i32, u64)>,
    /// False when there may be more, because the system or `Owned` failed to say.
    is_all: bool,
}

impl Left {
    fn is_nothing(&self) -> bool {
        self.is_all && self.processes.is_empty()
    }
}

/// The main process of a run. It is not reaped until `child.wait()`, so that no
/// other process or group can get its number.
struct Main {
    child: Child,
    pid: i32,
    start: u64,
    /// Whether all processes of its group are of the run.
    own_group: bool,
    /// Executables that never belong to a run.
    shared: Arc<[String]>,
    owned: Owned,
    scope: Option<Scope>,
}

impl Main {
    fn new(mut child: Child, own_group: bool, shared: &[String], owned: Owned) -> io::Result<Main> {
        let pid = child.id() as i32;
        let Some(start) = procs::start_time(pid) else {
            let error = io::Error::other("the system does not say when the command started");
            // It is ours and not reaped, so the number is right.
            unsafe { libc::kill(if own_group { -pid } else { pid }, SIGKILL) };
            child.wait()?;
            return Err(error);
        };
        Ok(Main {
            child,
            pid,
            start,
            own_group,
            shared: shared.into(),
            owned,
            scope: None,
        })
    }

    async fn ended(&self, child_ended: &mut Signal) {
        while !self.has_ended() {
            child_ended.recv().await;
        }
    }

    fn has_ended(&self) -> bool {
        unsafe {
            let mut info: libc::siginfo_t = std::mem::zeroed();
            let options = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;
            let result = libc::waitid(libc::P_PID, self.pid as _, &mut info, options);
            // It fails only when there is no such child any more.
            result != 0 || info.si_signo != 0
        }
    }

    /// Nothing more to wait for: a main process that has become a shared program is
    /// left alone, so it does not have to end.
    fn is_over(&self) -> bool {
        self.has_ended() || is_shared(self.pid, &self.shared)
    }

    /// Reaps a main process that was left alone. Until then it would be a zombie.
    async fn reaped(&mut self, child_ended: &mut Signal) {
        if let Ok(None) = self.child.try_wait() {
            self.ended(child_ended).await;
            let _ = self.child.wait();
        }
    }

    async fn others(&self) -> Left {
        let (main, start, own_group) = (self.pid, self.start, self.own_group);
        let (shared, owned) = (self.shared.clone(), self.owned.clone());
        let look = move || {
            let known = catch_unwind(AssertUnwindSafe(|| owned()));
            let procs = procs::all();
            let is_all = procs.is_some() && known.is_ok();
            let (procs, known) = (procs.unwrap_or_default(), known.unwrap_or_default());
            let mut processes = known.owned;
            if own_group {
                let group = procs.iter().filter(|p| p.pgid == main);
                processes.extend(group.map(|p| (p.pid, p.start)));
            }
            if !shared.is_empty() {
                let apart = shared_among(&procs, &shared, &known.shared, (main, start));
                processes.retain(|(pid, _)| !apart.contains(pid));
            }
            processes.sort();
            processes.dedup();
            processes.retain(|&(pid, start)| pid != main && may_signal(pid) && is_same(pid, start));
            Left { processes, is_all }
        };
        let look = tokio::task::spawn_blocking(look).await;
        look.unwrap_or_default()
    }

    /// Ends all processes of the run, `others` among them. Returns what is still
    /// there.
    async fn end_all(&self, others: Left, grace: Duration) -> Left {
        if self.is_over() && others.is_nothing() {
            return others;
        }
        // What starts from now on may be cleaning up, so it gets no SIGTERM.
        if self.is_first_to_signal() {
            let mut processes = others.processes;
            if !self.may_signal_group() {
                // Again after the mark: a nested command that started since the last
                // look may already rely on a signal from here. A signal to the group
                // finds it anyway, and a look would only leave more time in which a
                // command gets that signal twice.
                processes.extend(self.others().await.processes);
                processes.sort();
                processes.dedup();
            }
            self.signal(SIGTERM, &processes);
        }
        let begin = Instant::now();
        let gone = async {
            loop {
                sleep(look_again(begin)).await;
                if self.is_over() {
                    let others = self.others().await;
                    if others.is_nothing() {
                        return others;
                    }
                }
            }
        };
        if let Ok(nothing) = timeout(grace, gone).await {
            return nothing;
        }

        let begin = Instant::now();
        loop {
            // Again each time, for those that started in between.
            let others = self.others().await;
            // Without its main process ended, a run is not over.
            if self.is_over() && (others.is_nothing() || begin.elapsed() > KILL_PATIENCE) {
                return others;
            }
            self.signal(SIGKILL, &others.processes);
            sleep(look_again(begin)).await;
        }
    }

    /// Whether the processes do not get their SIGTERM from someone around this process,
    /// who is ending them as well. From now on, those inside hear the same.
    fn is_first_to_signal(&self) -> bool {
        let Some(scope) = &self.scope else {
            return true;
        };
        if scope.is_ended_from_outside() {
            return false;
        }
        if let Err(e) = scope.mark() {
            // Then some processes get the signal more than once.
            eprintln!("diwork: cannot tell nested commands about their end: {e}");
        }
        true
    }

    /// A shared program may be in the group, or get there just now. Then what starts
    /// right after the look at the processes gets no signal, only later the SIGKILL.
    fn may_signal_group(&self) -> bool {
        self.own_group && self.shared.is_empty()
    }

    /// Sends a signal to its own process group and to those outside it, once to each.
    fn signal(&self, signal: c_int, others: &[(i32, u64)]) {
        let group_is_ours = self.may_signal_group() && is_same(self.pid, self.start);
        if group_is_ours {
            unsafe { libc::kill(-self.pid, signal) };
        }
        for &(pid, start) in others.iter().chain([&(self.pid, self.start)]) {
            let in_group = || group_is_ours && unsafe { libc::getpgid(pid) } == self.pid;
            // The last look is right before the signal.
            if may_signal(pid)
                && !in_group()
                && !is_shared(pid, &self.shared)
                && is_same(pid, start)
            {
                unsafe { libc::kill(pid, signal) };
            }
        }
    }
}

/// 0, 1 and negative numbers mean more than one process, or the whole system.
pub(super) fn may_signal(pid: i32) -> bool {
    pid > 1 && pid != std::process::id() as i32
}

/// Whether the pid still belongs to the process that started at that time.
pub(super) fn is_same(pid: i32, start: u64) -> bool {
    procs::start_time(pid) == Some(start)
}

/// Whether the process is one of the programs that never belong to a run. Asked right
/// before a signal: a process may have become one since the last look.
pub(super) fn is_shared(pid: i32, names: &[String]) -> bool {
    !names.is_empty() && procs::exe(pid).is_some_and(|exe| names.contains(&exe))
}

struct Pipe {
    /// None when all has been read, or there is nothing to read.
    end: Option<Receiver>,
    buffer: Vec<u8>,
}

impl Pipe {
    fn new(end: Option<Receiver>) -> Pipe {
        Pipe {
            end,
            buffer: vec![0; MAX_RECORD],
        }
    }

    /// The next output, or None after the last. Loses nothing when dropped early.
    async fn read(&mut self) -> Option<io::Result<&[u8]>> {
        let read = self.end.as_mut()?.read(&mut self.buffer).await;
        match read {
            Ok(0) => self.end = None,
            Ok(n) => return Some(Ok(&self.buffer[..n])),
            Err(e) => {
                self.end = None;
                return Some(Err(e));
            }
        }
        None
    }
}

/// Copies output to the log as it comes, until the other ends are closed.
async fn copy(out: &mut Pipe, err: &mut Pipe, log: &mut Log) {
    while out.end.is_some() || err.end.is_some() {
        let (out_open, err_open) = (out.end.is_some(), err.end.is_some());
        tokio::select! {
            data = out.read(), if out_open => log.record(Stream::Out, data),
            data = err.read(), if err_open => log.record(Stream::Err, data),
        }
        // A command that never pauses would keep this thread from looking at its
        // sockets, for seconds and longer.
        tokio::task::yield_now().await;
    }
}

struct Log {
    /// The file, and who hears of its length. None once the run is done, or when
    /// there is no log.
    open: Option<(LogWriter, watch::Sender<u64>)>,
    /// Why writing failed. Output is thrown away after that, as after the end,
    /// because a command whose output nobody reads would hang.
    failure: Option<String>,
}

impl Log {
    fn record(&mut self, stream: Stream, data: Option<io::Result<&[u8]>>) {
        let (Some(data), Some((writer, grew)), None) = (data, &mut self.open, &self.failure) else {
            return;
        };
        match data.and_then(|data| writer.append(stream, data)) {
            Ok(len) => {
                grew.send_replace(len);
            }
            Err(e) => self.failure = Some(format!("its log is not complete: {e}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::runlog::read_from;

    #[tokio::test]
    async fn a_failing_log_stops_neither_the_command_nor_its_exit_code() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut log = LogWriter::create(&path).unwrap();
        let len = log.append(Stream::Out, b"before").unwrap();
        log.break_for_test(&path);
        let submit: Submit = serde_json::from_value(serde_json::json!({
            "origin": "here",
            "dir": dir.path(),
            "project": "project",
            // More than fits in a pipe.
            "command": "head -c 1000000 /dev/zero; exit 7",
            "task": {"id": "t", "kind": "other", "weight": 1, "timeout_s": 60, "described": true},
            "env": {"PATH": "/usr/bin:/bin"},
        }))
        .unwrap();
        let (grew, seen) = watch::channel(0);
        let owned: Owned = Arc::new(Known::default);
        let settings = Settings {
            setup: None,
            env: &BTreeMap::new(),
            nice: 0,
            shared: &[],
            grace: Duration::from_secs(1),
            scope: None,
        };
        let running = spawn(&submit, &settings, Output::Log(log, grew), owned);
        let exit = running.unwrap().done.await.unwrap();
        assert_eq!((exit.code, exit.incomplete), (Some(7), true));
        let reason = exit.reason.unwrap();
        assert!(reason.starts_with("its log is not complete: "), "{reason}");
        assert_eq!(*seen.borrow(), 0);
        let (records, next) = read_from(&path, 0, 1000).unwrap();
        assert_eq!((records.len(), next), (1, len));
    }

    /// What `prepare` says in a process whose parent, the runner, has ended or not.
    fn prepared(runner_ends: bool) -> Option<i32> {
        use std::io::Read;
        use std::os::fd::AsRawFd;

        let (mut answer, writer) = io::pipe().unwrap();
        // Only plain system calls in both processes: the test has other threads.
        let runner = unsafe { libc::fork() };
        assert_ne!(runner, -1);
        if runner == 0 {
            unsafe {
                let runner = libc::getpid();
                let child = libc::fork();
                if child != 0 {
                    if !runner_ends {
                        libc::waitpid(child, std::ptr::null_mut(), 0);
                    }
                    libc::_exit(0);
                }
                // About 10 s, so that nothing stays if this goes wrong.
                for _ in 0..10_000 {
                    if !runner_ends || libc::getppid() != runner {
                        break;
                    }
                    libc::usleep(1000);
                }
                let error = match prepare(runner, 0, true) {
                    Ok(()) => 0,
                    Err(e) => e.raw_os_error().unwrap_or(-1),
                };
                let error = error.to_ne_bytes();
                libc::write(writer.as_raw_fd(), error.as_ptr().cast(), error.len());
                libc::_exit(0);
            }
        }
        drop(writer);
        let mut error = [0; 4];
        answer.read_exact(&mut error).unwrap();
        unsafe { libc::waitpid(runner, std::ptr::null_mut(), 0) };
        Some(i32::from_ne_bytes(error)).filter(|e| *e != 0)
    }

    #[test]
    fn a_command_does_not_start_once_the_runner_has_ended() {
        assert_eq!(prepared(false), None);
        assert_eq!(prepared(true), Some(libc::ECANCELED));
    }

    #[test]
    fn signals_never_go_to_more_than_one_process_or_to_ourselves() {
        for pid in [i32::MIN, -100, -1, 0, 1, std::process::id() as i32] {
            assert!(!may_signal(pid), "{pid}");
        }
        assert!(may_signal(2));
    }
}

//! One look at the processes of this user.
//!
//! Read straight from the system, which gives the parent, the process group and
//! the precise start time of one process together. The processes are read one
//! after another, not all at one moment: some may start, end or change parents
//! in between, so what a snapshot says about two of them may not fit together.

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::config::ExternalRule;

#[cfg(target_os = "macos")]
use macos as os;

/// CPU use is averaged over at least this long.
const CPU_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Proc {
    pub pid: i32,
    pub ppid: i32,
    pub pgid: i32,
    /// Tells apart two processes that had the same pid. Microseconds since 1970
    /// on macOS, clock ticks since boot on Linux.
    pub start: u64,
    /// File name of the executable, not the title a process gives itself.
    pub exe: String,
    /// The command line, or empty when no rule needs it for this `exe`.
    pub args: String,
    /// 1.0 is one core fully used.
    pub cpu_cores: f32,
}

pub trait ProcSource: Send {
    /// The running processes of this user, without those that only wait to be reaped.
    fn snapshot(&mut self) -> Vec<Proc>;
}

/// The processes of this machine.
pub struct SystemProcs {
    /// Executables whose arguments some rule looks at.
    needs_args: BTreeSet<String>,
    cpu: CpuMeter,
    last: Vec<Proc>,
    /// Reused for the arguments of every process.
    args_buffer: Vec<u8>,
}

impl SystemProcs {
    pub fn new(rules: &[ExternalRule]) -> Self {
        let needs_args = rules
            .iter()
            .filter(|rule| rule.args_contain.is_some())
            .flat_map(|rule| rule.process.iter().cloned())
            .collect();
        SystemProcs {
            needs_args,
            cpu: CpuMeter::default(),
            last: Vec::new(),
            args_buffer: Vec::new(),
        }
    }
}

impl ProcSource for SystemProcs {
    fn snapshot(&mut self) -> Vec<Proc> {
        // An empty list would mean that every run has ended.
        let Some(found) = os::list() else {
            return self.last.clone();
        };
        let times: Vec<_> = found.iter().map(|p| (p.pid, p.start, p.cpu_ns)).collect();
        let cores = self.cpu.measure(&times, Instant::now());
        self.last = found
            .into_iter()
            .zip(cores)
            .map(|(p, cpu_cores)| Proc {
                args: if self.needs_args.contains(&p.exe) {
                    os::args(p.pid, &mut self.args_buffer).unwrap_or_default()
                } else {
                    String::new()
                },
                pid: p.pid,
                ppid: p.ppid,
                pgid: p.pgid,
                start: p.start,
                exe: p.exe,
                cpu_cores,
            })
            .collect();
        self.last.clone()
    }
}

/// `Proc::start` of one process, also when it has ended but was not reaped yet.
pub fn start_time(pid: i32) -> Option<u64> {
    os::start_time(pid)
}

/// `Proc::exe` of one process.
pub fn exe(pid: i32) -> Option<String> {
    os::exe(pid)
}

/// What `SystemProcs` sees, without arguments and CPU use. None when the system
/// does not say.
pub fn all() -> Option<Vec<Proc>> {
    let proc = |p: RawProc| Proc {
        pid: p.pid,
        ppid: p.ppid,
        pgid: p.pgid,
        start: p.start,
        exe: p.exe,
        args: String::new(),
        cpu_cores: 0.0,
    };
    Some(os::list()?.into_iter().map(proc).collect())
}

/// The running processes of this user in a process group: pid and start time.
/// None when the system does not say.
pub fn group(pgid: i32) -> Option<Vec<(i32, u64)>> {
    let members = os::list()?.into_iter().filter(|p| p.pgid == pgid);
    Some(members.map(|p| (p.pid, p.start)).collect())
}

/// For tests: a JSON array of `Proc`, read again for every snapshot. No file
/// means no processes.
pub struct FakeProcs(pub PathBuf);

impl ProcSource for FakeProcs {
    fn snapshot(&mut self) -> Vec<Proc> {
        match std::fs::read(&self.0) {
            Ok(json) => serde_json::from_slice(&json)
                .unwrap_or_else(|e| panic!("{}: {e}", self.0.display())),
            Err(_) => Vec::new(),
        }
    }
}

/// A process as the system describes it.
struct RawProc {
    pid: i32,
    ppid: i32,
    pgid: i32,
    start: u64,
    exe: String,
    /// CPU time used since the process started.
    cpu_ns: u64,
}

/// Turns CPU time used so far into cores in use.
#[derive(Default)]
struct CpuMeter {
    measured_at: Option<Instant>,
    /// By pid: start time, CPU time and cores when last measured.
    measured: HashMap<i32, (u64, u64, f32)>,
}

impl CpuMeter {
    /// Takes (pid, start, CPU time in ns) and answers in the same order.
    fn measure(&mut self, procs: &[(i32, u64, u64)], now: Instant) -> Vec<f32> {
        let elapsed = self.measured_at.map(|at| now.duration_since(at));
        let before = |pid: i32, start: u64| {
            let known = self.measured.get(&pid).filter(|m| m.0 == start);
            known.map(|m| (m.1, m.2))
        };
        let cores: Vec<f32> = procs
            .iter()
            .map(|&(pid, start, cpu_ns)| match elapsed {
                None => 0.0,
                Some(e) if e < CPU_INTERVAL => before(pid, start).map_or(0.0, |(_, cores)| cores),
                Some(e) => {
                    // A process not seen before did all its work since then.
                    let used_before = before(pid, start).map_or(0, |(ns, _)| ns);
                    let used = cpu_ns.saturating_sub(used_before);
                    (used as f64 / e.as_nanos() as f64) as f32
                }
            })
            .collect();
        if elapsed.is_none_or(|e| e >= CPU_INTERVAL) {
            self.measured_at = Some(now);
            self.measured = procs
                .iter()
                .zip(&cores)
                .map(|(&(pid, start, cpu_ns), &cores)| (pid, (start, cpu_ns, cores)))
                .collect();
        }
        cores
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use std::ffi::{c_char, c_int, c_void};
    use std::mem::{size_of, zeroed};
    use std::ptr::null_mut;

    use super::RawProc;

    /// From `sys/proc_info.h`.
    const PROC_UID_ONLY: u32 = 4;

    pub fn list() -> Option<Vec<RawProc>> {
        let (numer, denom) = timebase()?;
        let to_ns = |ticks: u64| (ticks as u128 * numer as u128 / denom as u128) as u64;
        let procs = pids()?
            .into_iter()
            .filter_map(|pid| {
                // Fails for a process that has ended since, reaped or not.
                let info: libc::proc_taskallinfo =
                    unsafe { pid_info(pid, libc::PROC_PIDTASKALLINFO, 0) }?;
                let bsd = &info.pbsd;
                Some(RawProc {
                    pid,
                    ppid: bsd.pbi_ppid as i32,
                    pgid: bsd.pbi_pgid as i32,
                    start: start(bsd),
                    exe: path_name(pid).unwrap_or_else(|| kernel_name(bsd)),
                    cpu_ns: to_ns(info.ptinfo.pti_total_user + info.ptinfo.pti_total_system),
                })
            })
            .collect::<Vec<_>>();
        // This process is always there.
        (!procs.is_empty()).then_some(procs)
    }

    pub fn start_time(pid: i32) -> Option<u64> {
        // 1 asks for processes that have ended but were not reaped too.
        let info: libc::proc_bsdinfo = unsafe { pid_info(pid, libc::PROC_PIDTBSDINFO, 1) }?;
        Some(start(&info))
    }

    fn start(info: &libc::proc_bsdinfo) -> u64 {
        info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec
    }

    /// CPU times come in units of this many nanoseconds, as a fraction.
    #[allow(deprecated)] // only in favour of another crate
    fn timebase() -> Option<(u32, u32)> {
        let mut base = libc::mach_timebase_info { numer: 0, denom: 0 };
        let result = unsafe { libc::mach_timebase_info(&mut base) };
        (result == 0 && base.denom != 0).then_some((base.numer, base.denom))
    }

    fn pids() -> Option<Vec<i32>> {
        let mut capacity = 1024;
        loop {
            let mut pids = vec![0i32; capacity];
            let bytes = (capacity * size_of::<i32>()) as c_int;
            let filled = unsafe {
                let uid = libc::geteuid();
                libc::proc_listpids(PROC_UID_ONLY, uid, pids.as_mut_ptr().cast(), bytes)
            };
            if filled <= 0 {
                return None;
            }
            if filled < bytes {
                pids.truncate(filled as usize / size_of::<i32>());
                pids.retain(|pid| *pid > 0);
                return Some(pids);
            }
            capacity *= 2;
        }
    }

    /// # Safety
    /// `T` must be the plain C struct that `flavor` fills in.
    unsafe fn pid_info<T>(pid: i32, flavor: c_int, arg: u64) -> Option<T> {
        let size = size_of::<T>() as c_int;
        unsafe {
            let mut info: T = zeroed();
            let buffer = (&raw mut info).cast::<c_void>();
            (libc::proc_pidinfo(pid, flavor, arg, buffer, size) == size).then_some(info)
        }
    }

    pub fn exe(pid: i32) -> Option<String> {
        path_name(pid).or_else(|| {
            let info = unsafe { pid_info(pid, libc::PROC_PIDTBSDINFO, 0) }?;
            Some(kernel_name(&info))
        })
    }

    fn path_name(pid: i32) -> Option<String> {
        let mut path = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
        let length =
            unsafe { libc::proc_pidpath(pid, path.as_mut_ptr().cast(), path.len() as u32) };
        let path = path.get(..usize::try_from(length).ok()?)?;
        let name = path.rsplit(|b| *b == b'/').next()?;
        (!name.is_empty()).then(|| String::from_utf8_lossy(name).into_owned())
    }

    /// The longer of the two names the kernel keeps, when it has it.
    fn kernel_name(info: &libc::proc_bsdinfo) -> String {
        let text = |chars: &[c_char]| {
            let bytes: Vec<u8> = chars
                .iter()
                .map(|c| *c as u8)
                .take_while(|b| *b != 0)
                .collect();
            String::from_utf8_lossy(&bytes).into_owned()
        };
        let name = text(&info.pbi_name);
        if name.is_empty() {
            text(&info.pbi_comm)
        } else {
            name
        }
    }

    pub fn args(pid: i32, buffer: &mut Vec<u8>) -> Option<String> {
        parse_args(read_args(pid, buffer)?)
    }

    /// The memory in which a process got its arguments and environment.
    fn read_args(pid: i32, buffer: &mut Vec<u8>) -> Option<&[u8]> {
        // With too little room the system gives the end, which is environment.
        // So there is always room for the most a process can have.
        if buffer.is_empty() {
            buffer.resize(max_args()?, 0);
        }
        let mut size = buffer.len();
        let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
        let data = buffer.as_mut_ptr().cast();
        let result = unsafe { libc::sysctl(mib.as_mut_ptr(), 3, data, &mut size, null_mut(), 0) };
        (result == 0).then(|| buffer.get(..size))?
    }

    fn max_args() -> Option<usize> {
        let mut mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
        let mut max: c_int = 0;
        let mut size = size_of::<c_int>();
        let data = (&raw mut max).cast();
        let result = unsafe { libc::sysctl(mib.as_mut_ptr(), 2, data, &mut size, null_mut(), 0) };
        // The number of arguments comes on top.
        (result == 0 && max > 0).then_some(max as usize + size_of::<c_int>())
    }

    /// The number of arguments, the path, zeros, the arguments and then the
    /// environment, which must not get out of here.
    fn parse_args(data: &[u8]) -> Option<String> {
        /// The arguments start at a multiple of this, counted from the path.
        const ALIGN: usize = 8;
        let (count, rest) = data.split_first_chunk::<4>()?;
        let count = usize::try_from(i32::from_ne_bytes(*count)).ok()?;
        let path_end = rest.iter().position(|b| *b == 0)?;
        let zeros = rest[path_end..].iter().position(|b| *b != 0)?;
        let first = path_end + zeros;
        // More zeros than the alignment needs: the first arguments are empty, and
        // counting from the first one that is not would end in the environment.
        if zeros > ALIGN || !first.is_multiple_of(ALIGN) {
            return None;
        }
        let args: Vec<_> = rest[first..]
            .split(|b| *b == 0)
            .take(count)
            .map(String::from_utf8_lossy)
            .collect();
        Some(args.join(" "))
    }

    #[cfg(test)]
    mod tests {
        use std::os::unix::process::CommandExt;
        use std::process::Command;

        use super::*;

        #[test]
        fn args_end_before_the_environment() {
            let mut data = 3i32.to_ne_bytes().to_vec();
            data.extend(b"/opt/tool\0\0\0\0\0\0\0tool\0\0two words\0SECRET=1\0");
            assert_eq!(parse_args(&data).unwrap(), "tool  two words");
            assert_eq!(parse_args(&[1, 0]), None);
        }

        #[test]
        fn empty_first_arguments_never_let_the_environment_out() {
            // From a path that needs no padding to one that needs the most.
            for path in ["/opt/to", "/opt/too", "/opt/tool"] {
                let padding = 8 - path.len() % 8;
                for empty in 0..20 {
                    let mut data = (empty as i32 + 1).to_ne_bytes().to_vec();
                    data.extend(path.as_bytes());
                    data.extend(vec![0; padding + empty]);
                    data.extend(b"last\0SECRET=1\0");
                    let expected = (empty == 0).then(|| "last".to_string());
                    assert_eq!(parse_args(&data), expected, "{path} {empty}");
                }
            }
        }

        #[test]
        fn a_real_process_with_an_empty_name_shows_nothing() {
            let args = args_of_child(Command::new("/bin/sleep").arg0("").arg("60"));
            assert_eq!(args, None);
        }

        #[test]
        fn a_large_environment_does_not_push_the_arguments_out() {
            let mut command = Command::new("/bin/sleep");
            command.arg("60").env("LARGE", "x".repeat(500_000));
            assert_eq!(args_of_child(&mut command).unwrap(), "/bin/sleep 60");
        }

        fn args_of_child(command: &mut Command) -> Option<String> {
            let mut child = command.env("SECRET", "1").spawn().unwrap();
            let mut buffer = Vec::new();
            let args = args(child.id() as i32, &mut buffer);
            // The second time it holds what was read before.
            let again = super::args(child.id() as i32, &mut buffer);
            child.kill().unwrap();
            child.wait().unwrap();
            assert_eq!(args, again);
            args
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod os {
    use std::path::Path;

    use super::{RawProc, linux};

    const PROC: &str = "/proc";

    pub fn list() -> Option<Vec<RawProc>> {
        linux::list(Path::new(PROC))
    }

    pub fn args(pid: i32, buffer: &mut Vec<u8>) -> Option<String> {
        linux::args(Path::new(PROC), pid, buffer)
    }

    pub fn start_time(pid: i32) -> Option<u64> {
        linux::start_time(Path::new(PROC), pid)
    }

    pub fn exe(pid: i32) -> Option<String> {
        linux::exe(Path::new(PROC), pid)
    }
}

/// Reads `/proc`. Also built for tests elsewhere, which give it another directory.
#[cfg(any(not(target_os = "macos"), test))]
mod linux {
    use std::fs::File;
    use std::io::Read;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    use super::RawProc;

    struct Stat {
        name: String,
        state: u8,
        ppid: i32,
        pgid: i32,
        cpu_ticks: u64,
        start: u64,
    }

    pub fn list(root: &Path) -> Option<Vec<RawProc>> {
        let uid = unsafe { libc::geteuid() };
        let ticks_per_s = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let tick_ns = 1_000_000_000 / u64::try_from(ticks_per_s).ok().filter(|t| *t > 0)?;
        let procs = std::fs::read_dir(root)
            .ok()?
            .flatten()
            .filter_map(|entry| {
                let pid: i32 = entry.file_name().to_str()?.parse().ok()?;
                if entry.metadata().ok()?.uid() != uid {
                    return None;
                }
                let stat = stat(root, pid)?;
                // Ended, waiting to be reaped.
                if matches!(stat.state, b'Z' | b'X') {
                    return None;
                }
                Some(RawProc {
                    pid,
                    ppid: stat.ppid,
                    pgid: stat.pgid,
                    start: stat.start,
                    exe: path_name(root, pid).unwrap_or(stat.name),
                    cpu_ns: stat.cpu_ticks * tick_ns,
                })
            })
            .collect::<Vec<_>>();
        // This process is always there.
        (!procs.is_empty()).then_some(procs)
    }

    pub fn start_time(root: &Path, pid: i32) -> Option<u64> {
        stat(root, pid).map(|stat| stat.start)
    }

    fn stat(root: &Path, pid: i32) -> Option<Stat> {
        let data = std::fs::read(root.join(pid.to_string()).join("stat")).ok()?;
        let data = String::from_utf8_lossy(&data);
        // The name is in parentheses and may contain anything, even more of them.
        let (before, after) = data.rsplit_once(')')?;
        let (_, name) = before.split_once('(')?;
        let fields: Vec<&str> = after.split_whitespace().collect();
        let number = |i: usize| fields.get(i)?.parse::<u64>().ok();
        Some(Stat {
            name: name.to_string(),
            state: *fields.first()?.as_bytes().first()?,
            ppid: number(1)? as i32,
            pgid: number(2)? as i32,
            cpu_ticks: number(11)? + number(12)?,
            start: number(19)?,
        })
    }

    #[cfg_attr(target_os = "macos", allow(dead_code))]
    pub fn exe(root: &Path, pid: i32) -> Option<String> {
        path_name(root, pid).or_else(|| Some(stat(root, pid)?.name))
    }

    fn path_name(root: &Path, pid: i32) -> Option<String> {
        let path = std::fs::read_link(root.join(pid.to_string()).join("exe")).ok()?;
        let name = path.file_name()?.as_bytes();
        // Added when the file was replaced or removed since.
        let name = name.strip_suffix(b" (deleted)").unwrap_or(name);
        Some(String::from_utf8_lossy(name).into_owned())
    }

    pub fn args(root: &Path, pid: i32, buffer: &mut Vec<u8>) -> Option<String> {
        buffer.clear();
        let mut file = File::open(root.join(pid.to_string()).join("cmdline")).ok()?;
        file.read_to_end(buffer).ok()?;
        let data = buffer.strip_suffix(b"\0").unwrap_or(buffer);
        let args: Vec<_> = data
            .split(|b| *b == 0)
            .map(String::from_utf8_lossy)
            .collect();
        Some(args.join(" "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::When;

    fn rule_with_args(exe: &str) -> ExternalRule {
        ExternalRule {
            name: "rule".into(),
            process: vec![exe.into()],
            args_contain: Some("anything".into()),
            slots: 1,
            when: When::Running,
            block_from: None,
            per_instance: false,
            locks: BTreeSet::new(),
        }
    }

    fn own_exe() -> String {
        let path = std::env::current_exe().unwrap();
        path.file_name().unwrap().to_str().unwrap().to_string()
    }

    fn myself(source: &mut SystemProcs) -> Proc {
        let pid = std::process::id() as i32;
        let procs = source.snapshot();
        procs.into_iter().find(|p| p.pid == pid).unwrap()
    }

    #[test]
    fn real_snapshot_contains_this_test_process_with_args() {
        let me = myself(&mut SystemProcs::new(&[rule_with_args(&own_exe())]));
        assert_eq!(me.exe, own_exe());
        assert_eq!(exe(me.pid), Some(own_exe()));
        assert_eq!(me.args, std::env::args().collect::<Vec<_>>().join(" "));
        assert_eq!(me.ppid, std::os::unix::process::parent_id() as i32);
        assert_eq!(me.pgid, unsafe { libc::getpgrp() });
        assert_eq!(Some(me.start), start_time(me.pid));
    }

    #[test]
    fn args_are_read_only_for_programs_whose_rule_needs_them() {
        let mut without_args = rule_with_args(&own_exe());
        without_args.args_contain = None;
        let rules = [without_args, rule_with_args("other")];
        assert_eq!(myself(&mut SystemProcs::new(&rules)).args, "");
    }

    #[test]
    fn a_child_has_a_later_start_and_disappears_when_it_ends() {
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        let start = start_time(pid);
        let mut source = SystemProcs::new(&[]);
        let seen = source.snapshot().into_iter().find(|p| p.pid == pid);
        child.kill().unwrap();
        // Ended but not reaped yet: still has a start time, no longer runs.
        let ended = std::time::Instant::now();
        while source.snapshot().iter().any(|p| p.pid == pid) {
            assert!(ended.elapsed().as_secs() < 10);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let start_when_ended = start_time(pid);
        child.wait().unwrap();

        let seen = seen.unwrap();
        assert_eq!(seen.exe, "sleep");
        assert_eq!(seen.ppid, std::process::id() as i32);
        assert_eq!(Some(seen.start), start);
        assert_eq!(start_when_ended, start);
        assert!(start > start_time(seen.ppid));
        assert_eq!(start_time(pid), None);
    }

    #[test]
    fn real_cpu_use_is_measured_in_cores() {
        let mut source = SystemProcs::new(&[]);
        assert_eq!(myself(&mut source).cpu_cores, 0.0);
        let begin = std::time::Instant::now();
        while begin.elapsed() < CPU_INTERVAL + Duration::from_millis(100) {
            std::hint::black_box(0);
        }
        let cores = myself(&mut source).cpu_cores;
        // Loose, because the machine may be busy and other tests run alongside.
        assert!((0.1..64.0).contains(&cores), "{cores}");
    }

    #[test]
    fn cpu_use_covers_new_idle_and_replaced_processes() {
        const SEC: u64 = 1_000_000_000;
        let t = Instant::now();
        let later = |ms| t + Duration::from_millis(ms);
        let mut cpu = CpuMeter::default();
        assert_eq!(cpu.measure(&[(1, 1, 50 * SEC)], t), [0.0]);
        // Pid 2 is new: all it used, it used since the last look.
        let now = [(1, 1, 51 * SEC), (2, 1, 3 * SEC)];
        assert_eq!(cpu.measure(&now, later(2000)), [0.5, 1.5]);
        // Too soon to measure again: the last values stay.
        let now = [(1, 1, 51 * SEC), (2, 1, 3 * SEC), (3, 1, SEC)];
        assert_eq!(cpu.measure(&now, later(2010)), [0.5, 1.5, 0.0]);
        // Pid 1 went idle, pid 2 is another process.
        let now = [(1, 1, 51 * SEC), (2, 9, SEC)];
        assert_eq!(cpu.measure(&now, later(4000)), [0.0, 0.5]);
    }

    #[test]
    fn fake_processes_are_read_from_the_file_each_time() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("procs.json");
        let mut source = FakeProcs(path.clone());
        assert_eq!(source.snapshot(), []);
        let json = r#"[{"pid":10,"ppid":1,"pgid":10,"start":5,"exe":"make","args":"make all","cpu_cores":0.5}]"#;
        std::fs::write(&path, json).unwrap();
        let procs = source.snapshot();
        assert_eq!((procs[0].pid, procs[0].exe.as_str()), (10, "make"));
        std::fs::write(&path, "[]").unwrap();
        assert_eq!(source.snapshot(), []);
    }

    /// The Linux code reads plain files, so a made-up `/proc` tests it anywhere.
    #[test]
    fn linux_proc_files_are_read() {
        let root = tempfile::tempdir().unwrap();
        let add = |pid: i32, stat: &str, exe: &str| {
            let dir = root.path().join(pid.to_string());
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(dir.join("stat"), stat).unwrap();
            std::fs::write(dir.join("cmdline"), "tool\0--flag\0two words\0").unwrap();
            if !exe.is_empty() {
                std::os::unix::fs::symlink(exe, dir.join("exe")).unwrap();
            }
        };
        let rest = "0 0 -1 4194304 1 2 3 4 150 50 7 8 20 0 1 0 123456 1000 10";
        add(
            42,
            &format!("42 (a) b (c) S 7 40 {rest}"),
            "/opt/tool (deleted)",
        );
        add(43, &format!("43 (short name) R 42 40 {rest}"), "");
        add(44, &format!("44 (ended) Z 42 40 {rest}"), "");
        std::fs::create_dir(root.path().join("self")).unwrap();

        let mut raw = linux::list(root.path()).unwrap();
        raw.sort_by_key(|p| p.pid);
        assert_eq!(raw.len(), 2);
        assert_eq!((raw[0].pid, raw[0].ppid, raw[0].pgid), (42, 7, 40));
        assert_eq!((raw[0].start, raw[0].exe.as_str()), (123456, "tool"));
        let tick = 1_000_000_000 / unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as u64;
        assert_eq!(raw[0].cpu_ns, 200 * tick);
        assert_eq!(raw[1].exe, "short name");
        assert_eq!(
            linux::args(root.path(), 42, &mut Vec::new()).unwrap(),
            "tool --flag two words"
        );
        // Also for a process that ended and was not reaped yet.
        assert_eq!(linux::start_time(root.path(), 44), Some(123456));
        assert_eq!(linux::list(&root.path().join("missing")).map(|_| ()), None);
    }
}

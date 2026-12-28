//! The output of a run in a file: one JSON `LogRecord` per line, in the order it
//! came. A position in the log is the byte at which a line starts.

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::time::{Duration, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::config::show_size;
use crate::proto::{LogRecord, RunId, Stream};

/// The most output in one record, before it is encoded.
pub const MAX_RECORD: usize = 64 * 1024;

pub struct LogWriter {
    file: File,
    /// Where the last whole line ends.
    len: u64,
    max: u64,
}

impl LogWriter {
    /// Only this user can read the file. One that exists is never overwritten.
    pub fn create(p: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(p)?;
        Ok(LogWriter {
            file,
            len: 0,
            max: u64::MAX,
        })
    }

    /// A record that would make the file longer than this is an error.
    pub fn with_max(mut self, max: u64) -> Self {
        self.max = max;
        self
    }

    /// Adds output and returns the new length of the log. After an error, the
    /// records written before it are still whole.
    pub fn append(&mut self, s: Stream, d: &[u8]) -> io::Result<u64> {
        for data in d.chunks(MAX_RECORD) {
            let line = line(&LogRecord {
                stream: s,
                data_b64: STANDARD.encode(data),
            })?;
            if self.len + line.len() as u64 > self.max {
                let max = show_size(self.max);
                return Err(io::Error::other(format!(
                    "it has reached the limit of {max}, which is `max_log` in runner.toml"
                )));
            }
            if let Err(e) = self.file.write_all_at(&line, self.len) {
                // Readers ignore half a line at the end, so this may fail too.
                let _ = self.file.set_len(self.len);
                return Err(e);
            }
            self.len += line.len() as u64;
        }
        Ok(self.len)
    }

    /// Every later write fails, like on a full disk.
    #[cfg(test)]
    pub fn break_for_test(&mut self, p: &Path) {
        self.file = File::open(p).unwrap();
    }
}

/// How long the output of a run is kept.
pub const KEEP: Duration = Duration::from_secs(30 * 24 * 60 * 60);

#[derive(Debug, Default)]
pub struct Deleted {
    pub logs: u64,
    /// Copies of directories.
    pub copies: u64,
    pub bytes: u64,
    /// Why there may be more to delete.
    pub problem: Option<io::Error>,
}

/// Which logs to delete.
pub struct Old {
    /// How long nobody has written to them.
    pub age: Duration,
    /// Runs whose logs are kept.
    pub needed: BTreeSet<RunId>,
    /// Only counts them.
    pub dry_run: bool,
}

/// Deletes the logs in `dir` that are `old`. Other files are left alone.
pub fn delete_old(dir: &Path, old: &Old, now: SystemTime) -> Deleted {
    let mut deleted = Deleted::default();
    if let Err(e) = delete_each(dir, old, now, &mut deleted) {
        deleted.problem = Some(e);
    }
    deleted
}

fn delete_each(dir: &Path, old: &Old, now: SystemTime, deleted: &mut Deleted) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(run) = name.to_str().and_then(run_of) else {
            continue;
        };
        if old.needed.contains(run) {
            continue;
        }
        let delete = || -> io::Result<Option<u64>> {
            // Of a link, not of what it leads to.
            let m = entry.metadata()?;
            // A time in the future is not old.
            let age = now.duration_since(m.modified()?).unwrap_or_default();
            if !m.is_file() || age <= old.age {
                return Ok(None);
            }
            if !old.dry_run {
                std::fs::remove_file(entry.path())?;
            }
            Ok(Some(m.len()))
        };
        match delete() {
            Ok(None) => {}
            Ok(Some(bytes)) => {
                deleted.logs += 1;
                deleted.bytes += bytes;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            // One that cannot be deleted must not keep the others.
            Err(e) => deleted.problem = Some(e),
        }
    }
    Ok(())
}

/// The run whose log has this name. Only names that diwork gives.
fn run_of(name: &str) -> Option<&str> {
    let run = name.strip_suffix(".log")?;
    let number = run.strip_prefix("r-")?;
    let is_hex = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    (number.len() == 8 && number.bytes().all(is_hex)).then_some(run)
}

fn line(record: &LogRecord) -> io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    Ok(line)
}

/// How many bytes of the log a record takes.
pub fn len_in_log(record: &LogRecord) -> io::Result<u64> {
    Ok(line(record)?.len() as u64)
}

/// Reads records from `offset`, about `max` bytes of the file but at least one
/// record if there is any. Also returns where the next one starts. A line that
/// is not whole, because it is being written or the runner crashed, is left out.
pub fn read_from(p: &Path, offset: u64, max: u32) -> io::Result<(Vec<LogRecord>, u64)> {
    let mut file = File::open(p)?;
    if offset > 0 {
        let mut before = [0];
        file.seek(SeekFrom::Start(offset - 1))?;
        if file.read(&mut before)? == 0 || before != *b"\n" {
            let message = format!("no record starts at {offset}");
            return Err(io::Error::new(ErrorKind::InvalidInput, message));
        }
    }
    let mut file = BufReader::new(file);
    let mut records = Vec::new();
    let mut next = offset;
    let mut line = Vec::new();
    loop {
        line.clear();
        file.read_until(b'\n', &mut line)?;
        let end = next + line.len() as u64;
        if line.last() != Some(&b'\n') || (!records.is_empty() && end - offset > max.into()) {
            return Ok((records, next));
        }
        records.push(serde_json::from_slice(&line)?);
        next = end;
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn data(records: &[LogRecord]) -> Vec<(Stream, Vec<u8>)> {
        let decode = |r: &LogRecord| (r.stream, STANDARD.decode(&r.data_b64).unwrap());
        records.iter().map(decode).collect()
    }

    #[test]
    fn output_is_read_back_from_any_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut log = LogWriter::create(&path).unwrap();
        assert_eq!(log.append(Stream::Out, b"").unwrap(), 0);
        assert_eq!(read_from(&path, 0, 1000).unwrap(), (vec![], 0));
        let first = log.append(Stream::Out, b"\xff\0a\n").unwrap();
        let second = log.append(Stream::Err, b"b").unwrap();
        assert_eq!(second, std::fs::metadata(&path).unwrap().len());

        let (records, next) = read_from(&path, 0, 1000).unwrap();
        let expected = [
            (Stream::Out, b"\xff\0a\n".to_vec()),
            (Stream::Err, b"b".to_vec()),
        ];
        assert_eq!((data(&records), next), (expected.to_vec(), second));
        assert_eq!(len_in_log(&records[0]).unwrap(), first);
        assert_eq!(len_in_log(&records[1]).unwrap(), second - first);
        // Always at least one record, or a reader would never get past it.
        let (records, next) = read_from(&path, 0, 1).unwrap();
        assert_eq!((data(&records), next), (expected[..1].to_vec(), first));
        let (records, next) = read_from(&path, first, 1).unwrap();
        assert_eq!((data(&records), next), (expected[1..].to_vec(), second));
        assert_eq!(read_from(&path, second, 1000).unwrap(), (vec![], second));
    }

    #[test]
    fn long_output_is_split_into_records() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let output: Vec<u8> = (0..MAX_RECORD * 2 + 1).map(|i| i as u8).collect();
        let mut log = LogWriter::create(&path).unwrap();
        let len = log.append(Stream::Out, &output).unwrap();
        let (records, next) = read_from(&path, 0, u32::MAX).unwrap();
        let sizes: Vec<usize> = data(&records).iter().map(|r| r.1.len()).collect();
        assert_eq!((sizes, next), (vec![MAX_RECORD, MAX_RECORD, 1], len));
        let joined: Vec<u8> = data(&records).into_iter().flat_map(|r| r.1).collect();
        assert!(joined == output);
    }

    #[test]
    fn an_offset_inside_a_record_or_past_the_end_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut log = LogWriter::create(&path).unwrap();
        let len = log.append(Stream::Out, b"abc").unwrap();
        for offset in [1, len - 1, len + 1, len + 100] {
            let error = read_from(&path, offset, 1000).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput, "{offset}");
        }
    }

    #[test]
    fn a_log_never_gets_longer_than_its_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut log = LogWriter::create(&path).unwrap();
        let first = log.append(Stream::Out, b"abc").unwrap();
        let mut log = log.with_max(2 * first);
        assert_eq!(log.append(Stream::Out, b"def").unwrap(), 2 * first);
        let error = log.append(Stream::Out, b"g").unwrap_err();
        assert!(error.to_string().contains("`max_log`"), "{error}");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 2 * first);
        assert_eq!(read_from(&path, 0, 1000).unwrap().0.len(), 2);
    }

    fn file_age(path: &Path, modified: SystemTime) {
        let file = OpenOptions::new().write(true).open(path).unwrap();
        file.set_modified(modified).unwrap();
    }

    #[test]
    fn a_directory_that_cannot_be_read_is_a_problem() {
        let old = Old {
            age: KEEP,
            needed: BTreeSet::new(),
            dry_run: false,
        };
        let deleted = delete_old(Path::new("/nonexistent"), &old, SystemTime::now());
        assert!(deleted.problem.is_some() && deleted.logs == 0);
    }

    #[test]
    fn only_old_logs_of_runs_that_are_over_are_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let day = Duration::from_secs(24 * 60 * 60);
        let file = |name: &str, age: Duration| {
            let file = File::create(dir.path().join(name)).unwrap();
            file.set_modified(now - age).unwrap();
        };
        file("r-00000001.log", 31 * day);
        file("r-0123abcd.log", 400 * day);
        file("r-00000002.log", 29 * day);
        file("r-00000003.log", 31 * day);
        let foreign = [
            "notes.log",
            "r-1.log",
            "r-0000000g.log",
            "r-0000000A.log",
            "r-000000011.log",
            "r-00000001.log.old",
            "x-00000001.log",
            "r-00000001",
        ];
        for name in foreign {
            file(name, 400 * day);
        }
        std::fs::create_dir(dir.path().join("r-00000004.log")).unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();
        outside.as_file().set_modified(now - 400 * day).unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("r-00000005.log")).unwrap();
        // The directory and the link are old as well.
        let later = now + 400 * day;
        let old = |dry_run| Old {
            age: KEEP,
            needed: BTreeSet::from(["r-00000003".to_string()]),
            dry_run,
        };
        std::fs::write(dir.path().join("r-00000001.log"), "12345").unwrap();
        file_age(&dir.path().join("r-00000001.log"), now - 31 * day);
        let delete = |dry_run, now| {
            let deleted = delete_old(dir.path(), &old(dry_run), now);
            assert!(deleted.problem.is_none(), "{deleted:?}");
            (deleted.logs, deleted.bytes)
        };
        let there = |name: &str| dir.path().join(name).symlink_metadata().is_ok();
        assert_eq!(delete(true, now), (2, 5));
        assert!(there("r-00000001.log") && there("r-0123abcd.log"));
        assert_eq!(delete(false, now), (2, 5));
        assert!(!there("r-00000001.log") && !there("r-0123abcd.log"));
        assert!(there("r-00000002.log") && there("r-00000003.log"));
        assert_eq!(delete(false, later), (1, 0));
        assert!(!there("r-00000002.log") && there("r-00000003.log"));
        assert!(there("r-00000004.log") && there("r-00000005.log"));
        assert!(foreign.into_iter().all(there));
        // A clock that was wrong.
        file("r-00000006.log", Duration::ZERO);
        assert_eq!(delete(false, now - 400 * day), (0, 0));
        assert!(there("r-00000006.log"));
    }

    #[test]
    fn a_torn_last_line_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut log = LogWriter::create(&path).unwrap();
        let first = log.append(Stream::Out, b"abc").unwrap();
        let second = log.append(Stream::Out, b"def").unwrap();
        for torn in [first + 1, second - 1] {
            let file = OpenOptions::new().write(true).open(&path).unwrap();
            file.set_len(torn).unwrap();
            let (records, next) = read_from(&path, 0, 1000).unwrap();
            assert_eq!((records.len(), next), (1, first));
            assert_eq!(read_from(&path, first, 1000).unwrap(), (vec![], first));
            log.len = first;
            log.append(Stream::Out, b"def").unwrap();
        }
    }

    #[test]
    fn the_file_is_private_and_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        LogWriter::create(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let error = LogWriter::create(&path).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::AlreadyExists);
    }
}

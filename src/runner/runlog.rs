//! The output of a run in a file: one JSON `LogRecord` per line, in the order it
//! came. A position in the log is the byte at which a line starts.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::proto::{LogRecord, Stream};

/// Begins the reason of a run whose output could not all be written.
pub const INCOMPLETE: &str = "its log is not complete";
/// The most output in one record, before it is encoded.
pub const MAX_RECORD: usize = 64 * 1024;

pub struct LogWriter {
    file: File,
    /// Where the last whole line ends.
    len: u64,
}

impl LogWriter {
    /// Only this user can read the file. One that exists is never overwritten.
    pub fn create(p: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(p)?;
        Ok(LogWriter { file, len: 0 })
    }

    /// Adds output and returns the new length of the log. After an error, the
    /// records written before it are still whole.
    pub fn append(&mut self, s: Stream, d: &[u8]) -> io::Result<u64> {
        for data in d.chunks(MAX_RECORD) {
            let line = line(&LogRecord {
                stream: s,
                data_b64: STANDARD.encode(data),
            })?;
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

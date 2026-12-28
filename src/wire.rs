//! Framing: one JSON message per line.

use std::io;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::error::Category;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// Longest line accepted, without its newline.
pub const MAX_LINE: usize = 16 * 1024 * 1024;

/// Over a network each side says something at least this often.
pub const TALK_EVERY: Duration = Duration::from_secs(10);
/// After this long without a word the connection is dead.
pub const SILENCE: Duration = Duration::from_secs(30);

/// Writes `m` as one line and flushes it.
///
/// Not cancel-safe: dropped before it finishes, it may leave half a line
/// behind. After an interrupted `send` the connection must be closed.
pub async fn send<T: Serialize>(w: &mut (impl AsyncWrite + Unpin), m: &T) -> io::Result<()> {
    let mut line = serde_json::to_vec(m)?;
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}

#[derive(Debug)]
pub enum WireError {
    Io(io::Error),
    /// A line over `MAX_LINE`. The connection cannot be used any further.
    TooLong,
    /// A line that is not the expected message. The next one can still be read.
    /// Holds nothing of the line, which may carry environment values.
    Invalid {
        category: Category,
        line: usize,
        /// 0 when the position is not known, like `line`.
        column: usize,
    },
}

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WireError::Io(e) => write!(f, "connection failed: {e}"),
            WireError::TooLong => write!(f, "message longer than {MAX_LINE} bytes"),
            WireError::Invalid {
                category,
                line,
                column,
            } => write!(
                f,
                "invalid message: {category:?} error at line {line} column {column}"
            ),
        }
    }
}

impl std::error::Error for WireError {}

impl From<io::Error> for WireError {
    fn from(e: io::Error) -> Self {
        WireError::Io(e)
    }
}

/// Messages of a connection, read line by line.
pub struct Lines<R> {
    reader: R,
    /// The line read so far. Kept here so that dropping `next` loses nothing.
    line: Vec<u8>,
    too_long: bool,
}

impl<R: AsyncBufRead + Unpin> Lines<R> {
    pub fn new(reader: R) -> Self {
        Lines {
            reader,
            line: Vec::new(),
            too_long: false,
        }
    }

    pub fn get_ref(&self) -> &R {
        &self.reader
    }

    /// The next message, or `None` once the other side has closed.
    pub async fn next<T: DeserializeOwned>(&mut self) -> Result<Option<T>, WireError> {
        let Some(line) = self.next_line().await? else {
            return Ok(None);
        };
        let message = serde_json::from_slice(&line);
        message.map(Some).map_err(|e| WireError::Invalid {
            category: e.classify(),
            line: e.line(),
            column: e.column(),
        })
    }

    /// The next line as it came, without its newline. The last one may be cut.
    pub async fn next_line(&mut self) -> Result<Option<Vec<u8>>, WireError> {
        loop {
            if self.too_long {
                return Err(WireError::TooLong);
            }
            let chunk = self.reader.fill_buf().await?;
            if chunk.is_empty() {
                if self.line.is_empty() {
                    return Ok(None);
                }
                break;
            }
            let newline = chunk.iter().position(|&b| b == b'\n');
            let part = &chunk[..newline.unwrap_or(chunk.len())];
            if self.line.len() + part.len() > MAX_LINE {
                self.too_long = true;
                self.line = Vec::new();
                continue;
            }
            self.line.extend_from_slice(part);
            let used = part.len() + usize::from(newline.is_some());
            self.reader.consume(used);
            if newline.is_some() {
                break;
            }
        }
        // Not `clear`: a large message must not keep its memory.
        Ok(Some(std::mem::take(&mut self.line)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::ClientRequest;
    use serde_json::{Value, json};
    use tokio::io::{AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn what_is_sent_is_read_line_by_line() {
        let mut bytes = Vec::new();
        send(&mut bytes, &json!({"a":"x\ny"})).await.unwrap();
        send(&mut bytes, &json!(2)).await.unwrap();
        assert_eq!(bytes.iter().filter(|b| **b == b'\n').count(), 2);
        let mut lines = Lines::new(BufReader::with_capacity(3, &bytes[..]));
        assert_eq!(
            lines.next::<Value>().await.unwrap(),
            Some(json!({"a":"x\ny"}))
        );
        assert_eq!(lines.next::<Value>().await.unwrap(), Some(json!(2)));
        assert_eq!(lines.next::<Value>().await.unwrap(), None);
    }

    #[tokio::test]
    async fn eof_is_none() {
        let mut lines = Lines::new(&b""[..]);
        assert!(lines.next::<Value>().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn garbage_line_is_an_error() {
        let mut lines = Lines::new(&b"not json\n1\n"[..]);
        assert!(matches!(
            lines.next::<Value>().await,
            Err(WireError::Invalid { .. })
        ));
        assert_eq!(lines.next::<u32>().await.unwrap(), Some(1));
    }

    /// Reads `line` as a request and returns everything the error can show.
    async fn shown_error(line: &str) -> String {
        let mut lines = Lines::new(line.as_bytes());
        let error = lines.next::<ClientRequest>().await.unwrap_err();
        assert!(std::error::Error::source(&error).is_none());
        format!("{error} | {error:?} | {error:#?}")
    }

    fn submit_line(env: &str) -> String {
        format!(
            r#"{{"type":"submit","origin":"box","dir":"/work/app","project":"app","command":"make","task":{{"id":"app","kind":"build","weight":4,"weight_on":{{}},"needs":[],"prefer":[],"on":null,"locks":[],"timeout_s":60,"keep_children":false,"described":true}},"env":{env},"detach":false,"force":false}}"#
        )
    }

    #[tokio::test]
    async fn an_error_shows_nothing_of_the_message() {
        let good = submit_line(r#"{"TOKEN":"s3cr3t-value"}"#);
        let mut lines = Lines::new(good.as_bytes());
        assert!(lines.next::<ClientRequest>().await.unwrap().is_some());

        for (line, secret, category) in [
            (submit_line(r#""TOKEN=s3cr3t-value""#), "s3cr3t", "Data"),
            (submit_line(r#"{"TOKEN":918273645}"#), "918273645", "Data"),
            (
                good[..good.find("value").unwrap()].to_string(),
                "s3cr3t",
                "Eof",
            ),
        ] {
            let shown = shown_error(&line).await;
            assert!(!shown.contains(secret), "{shown}");
            assert!(!shown.contains("TOKEN"), "{shown}");
            assert!(shown.contains(category), "{shown}");
            assert!(shown.contains("column"), "{shown}");
        }
    }

    #[tokio::test]
    async fn a_line_of_exactly_16_mib_is_read() {
        let mut bytes = vec![b' '; MAX_LINE - 1];
        bytes.extend_from_slice(b"1\n");
        let mut lines = Lines::new(BufReader::new(&bytes[..]));
        assert_eq!(lines.next::<u32>().await.unwrap(), Some(1));
    }

    #[tokio::test]
    async fn line_over_16_mib_is_an_error() {
        // Endless, so the test only ends if reading stops at the limit.
        let mut lines = Lines::new(BufReader::new(tokio::io::repeat(b' ')));
        assert!(matches!(
            lines.next::<Value>().await,
            Err(WireError::TooLong)
        ));
        // The rest of that line must never pass for a message.
        assert!(matches!(
            lines.next::<Value>().await,
            Err(WireError::TooLong)
        ));
    }

    #[tokio::test]
    async fn a_dropped_read_loses_nothing() {
        let (mut tx, rx) = tokio::io::duplex(64);
        let mut lines = Lines::new(BufReader::new(rx));
        tx.write_all(b"[1,").await.unwrap();
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        {
            let read = std::pin::pin!(lines.next::<Value>());
            assert!(Future::poll(read, &mut context).is_pending());
        }
        tx.write_all(b"2]\n").await.unwrap();
        assert_eq!(lines.next::<Value>().await.unwrap(), Some(json!([1, 2])));
    }
}

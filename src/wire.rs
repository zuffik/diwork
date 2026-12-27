//! Framing: one JSON message per line.

use std::io;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// Longest line accepted, without its newline.
pub const MAX_LINE: usize = 16 * 1024 * 1024;

/// Writes `m` as one line and flushes it.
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
    Invalid(serde_json::Error),
}

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WireError::Io(e) => write!(f, "connection failed: {e}"),
            WireError::TooLong => write!(f, "message longer than {MAX_LINE} bytes"),
            WireError::Invalid(e) => write!(f, "invalid message: {e}"),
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

    /// The next message, or `None` once the other side has closed.
    pub async fn next<T: DeserializeOwned>(&mut self) -> Result<Option<T>, WireError> {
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
        let message = serde_json::from_slice(&self.line);
        // Not `clear`: a large message must not keep its memory.
        self.line = Vec::new();
        message.map(Some).map_err(WireError::Invalid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            Err(WireError::Invalid(_))
        ));
        assert_eq!(lines.next::<u32>().await.unwrap(), Some(1));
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

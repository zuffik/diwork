//! Has the runners delete the output of old runs.

use std::path::Path;

use anyhow::bail;

use super::print::to_stdout;
use super::{Conn, refusal, say};
use crate::cli::FAILED;
use crate::proto::{Cleaned, Request, Response};

/// Ends with an error if a runner could not be cleaned, after all the others were.
pub async fn cleanup(days: u32, dry_run: bool, socket: &Path) -> anyhow::Result<i32> {
    let mut conn = Conn::open_and_compare(socket).await?;
    let request = Request::Cleanup {
        older_than_s: u64::from(days) * 24 * 60 * 60,
        dry_run,
    };
    let runners = match conn.ask(request).await? {
        Response::Cleanup { runners } => runners,
        Response::Error { code, .. } if code == "bad_request" => {
            bail!("the coordinator is older than this diwork and must be restarted first")
        }
        other => bail!(refusal(other)),
    };
    let mut code = 0;
    for r in &runners {
        if r.error.is_none() || r.logs + r.copies > 0 {
            to_stdout(line(r, dry_run).as_bytes())?;
        }
        if let Some(error) = &r.error {
            say(&format!("{}: {error}", r.runner));
            code = FAILED;
        }
    }
    Ok(code)
}

fn line(r: &Cleaned, dry_run: bool) -> String {
    let what = if dry_run { "would delete" } else { "deleted" };
    let runs = if r.logs == 1 { "run" } else { "runs" };
    let copies = match r.copies {
        0 => String::new(),
        1 => " and 1 copy of a directory".into(),
        n => format!(" and {n} copies of directories"),
    };
    let size = match r.bytes {
        n @ 0..1_000 => format!("{n} B"),
        n @ 1_000..1_000_000 => format!("{} KB", n / 1_000),
        n @ 1_000_000..1_000_000_000 => format!("{} MB", n / 1_000_000),
        n => format!("{:.1} GB", n as f64 / 1e9),
    };
    format!(
        "{}: {what} the output of {} {runs}{copies}, {size}\n",
        r.runner, r.logs
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_says_how_much() {
        let cleaned = |logs, bytes| Cleaned {
            runner: "box".into(),
            logs,
            copies: 0,
            bytes,
            error: None,
        };
        let expected = "box: deleted the output of 1 run, 999 B\n";
        assert_eq!(line(&cleaned(1, 999), false), expected);
        let expected = "box: would delete the output of 54 runs, 81 MB\n";
        assert_eq!(line(&cleaned(54, 81_400_000), true), expected);
        let expected = "box: deleted the output of 0 runs, 0 B\n";
        assert_eq!(line(&cleaned(0, 0), false), expected);
        assert!(line(&cleaned(2, 1_260_000_000), false).ends_with(" 1.3 GB\n"));
        assert!(line(&cleaned(2, 1_000), false).ends_with(" 1 KB\n"));
    }
}

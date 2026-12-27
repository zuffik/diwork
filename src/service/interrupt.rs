//! Ctrl+C and its like during an installation: they cancel it as long as nothing was
//! changed, and have no effect after that. Leaving in the middle would leave no
//! service running.

use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use libc::{SIGHUP, SIGINT, SIGTERM, c_int};
use tokio::time::sleep;

const NOTHING: i32 = 0;
/// It is too late to cancel. Every other number is the signal that came.
const TOO_LATE: i32 = -1;
/// How long it may take until a signal is noticed.
pub(super) const NOTICE: Duration = Duration::from_millis(50);

/// What was heard so far.
pub struct Interrupt(AtomicI32);

/// Told to end before anything was changed. Has the exit code.
#[derive(Debug)]
pub struct Cancelled(pub i32);

impl std::fmt::Display for Cancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cancelled, nothing was installed or removed")
    }
}

impl std::error::Error for Cancelled {}

impl Interrupt {
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Interrupt {
        Interrupt(AtomicI32::new(NOTHING))
    }

    /// A signal came. Safe to call in its handler.
    pub fn tell(&self, signal: i32) {
        self.replace_nothing(signal);
    }

    /// The signal that came in time.
    pub fn told(&self) -> Option<i32> {
        Some(self.0.load(Ordering::SeqCst)).filter(|signal| *signal > 0)
    }

    pub(super) fn check(&self) -> Result<(), Cancelled> {
        self.told()
            .map_or(Ok(()), |signal| Err(Cancelled(128 + signal)))
    }

    /// From here on nothing is heard any more, unless something was already.
    pub(super) fn close(&self) -> Result<(), Cancelled> {
        self.replace_nothing(TOO_LATE);
        self.check()
    }

    /// The first one wins.
    fn replace_nothing(&self, with: i32) {
        let order = Ordering::SeqCst;
        // Fails when there is something already.
        let _ = self.0.compare_exchange(NOTHING, with, order, order);
    }

    /// Does the work, unless a signal comes first.
    pub(super) async fn or<T>(&self, work: impl Future<Output = T>) -> Result<T, Cancelled> {
        let told = async {
            loop {
                if let Err(cancelled) = self.check() {
                    return cancelled;
                }
                sleep(NOTICE).await;
            }
        };
        tokio::select! {
            biased;
            cancelled = told => Err(cancelled),
            done = work => Ok(done),
        }
    }
}

static HEARD: Interrupt = Interrupt::new();

extern "C" fn hear(signal: c_int) {
    HEARD.tell(signal);
}

/// Listens to the signals from now on. One that was ignored before stays ignored, as
/// after `nohup`.
pub fn listen() -> &'static Interrupt {
    for signal in [SIGINT, SIGTERM, SIGHUP] {
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            if libc::sigaction(signal, std::ptr::null(), &mut action) != 0
                || action.sa_sigaction == libc::SIG_IGN
            {
                continue;
            }
            let handler: extern "C" fn(c_int) = hear;
            action.sa_sigaction = handler as usize;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            libc::sigaction(signal, &action, std::ptr::null_mut());
        }
    }
    &HEARD
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signal_counts_only_before_the_first_change() {
        let early = Interrupt::new();
        assert!(early.check().is_ok());
        early.tell(SIGINT);
        early.tell(SIGTERM);
        assert_eq!(early.check().unwrap_err().0, 130);
        assert_eq!(early.close().unwrap_err().0, 130);

        let late = Interrupt::new();
        late.close().unwrap();
        late.tell(SIGINT);
        assert_eq!(late.told(), None);
        assert!(late.check().is_ok() && late.close().is_ok());
    }
}

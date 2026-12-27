//! Keeps the machine from sleeping while it is not used by hand.

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::runner::exec::start_helper;
use crate::runner::trouble::Trouble;

/// How long to wait before trying again when the helper does not stay.
const RETRY: Duration = Duration::from_secs(10);

/// Prevents sleep as long as it is on. Only macOS has something to prevent here.
#[derive(Default)]
pub struct Awake {
    helper: Option<Child>,
    started: Option<Instant>,
    trouble: Trouble,
}

impl Awake {
    pub fn set(&mut self, on: bool) {
        if !on {
            return self.off();
        }
        if !cfg!(target_os = "macos") {
            return;
        }
        if let Some(helper) = &mut self.helper {
            if matches!(helper.try_wait(), Ok(None)) {
                return;
            }
            self.helper = None;
            self.trouble
                .say("caffeinate ended, this machine may fall asleep during a run".into());
        }
        if self.started.is_some_and(|at| at.elapsed() < RETRY) {
            return;
        }
        let mut command = Command::new("caffeinate");
        // With -w it ends by itself if this process crashes.
        command.args(["-i", "-w", &std::process::id().to_string()]);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // Tried again soon.
        let Some(started) = start_helper(&mut command) else {
            return;
        };
        self.started = Some(Instant::now());
        match started {
            Ok(helper) => self.helper = Some(helper),
            Err(e) => self
                .trouble
                .say(format!("cannot prevent sleep during a run: {e}")),
        }
    }

    fn off(&mut self) {
        self.started = None;
        self.trouble.over();
        if let Some(mut helper) = self.helper.take() {
            // It fails only when the helper has ended, which is what we want.
            let _ = helper.kill();
            let _ = helper.wait();
        }
    }
}

impl Drop for Awake {
    fn drop(&mut self) {
        self.off();
    }
}

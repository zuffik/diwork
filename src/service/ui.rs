//! How an installation talks to whoever started it: in a terminal with a spinner and
//! a choice by arrow keys, anywhere else with plain lines.

use std::cell::RefCell;
use std::io::{self, ErrorKind, IsTerminal};
use std::os::fd::AsRawFd;
use std::sync::mpsc::{RecvTimeoutError, channel};

use anyhow::{Context, bail};
use cliclack::{ProgressBar, Theme, ThemeState};
use console::Term;

use super::interrupt::{Interrupt, NOTICE};
use crate::client::say;

pub trait Ui {
    /// What it is all about.
    fn begin(&self, title: &str);
    /// What is done from now on and may take a while.
    fn step(&self, doing: &str);
    /// How the step has ended.
    fn done(&self, what: &str);
    /// Something else to know.
    fn tell(&self, text: &str);
    fn can_ask(&self) -> bool;
    /// The number of the chosen option, or None when the user wants to cancel. The
    /// options have a name and a detail; the first one is selected from the start.
    fn choose(&self, question: &str, options: &[(String, String)])
    -> anyhow::Result<Option<usize>>;
    /// The last word, one of these two.
    fn finish(&self, text: &str);
    fn fail(&self, text: &str);
}

/// The one that fits what this process is connected to.
pub(super) fn ui(interrupt: &'static Interrupt) -> Box<dyn Ui> {
    let dumb = std::env::var_os("TERM").is_none_or(|t| t.is_empty() || t == "dumb");
    match io::stdin().is_terminal() && io::stderr().is_terminal() && !dumb {
        true => Box::new(Terminal::new(interrupt)),
        false => Box::new(Plain),
    }
}

/// Lines on stderr, each with `diwork: ` before it.
pub struct Plain;

impl Ui for Plain {
    fn begin(&self, _: &str) {}

    fn step(&self, _: &str) {}

    fn done(&self, what: &str) {
        say(&harmless(what));
    }

    fn tell(&self, text: &str) {
        say(&harmless(text));
    }

    fn can_ask(&self) -> bool {
        false
    }

    fn choose(&self, _: &str, _: &[(String, String)]) -> anyhow::Result<Option<usize>> {
        bail!("there is no terminal to ask on")
    }

    fn finish(&self, text: &str) {
        say(&harmless(text));
    }

    fn fail(&self, text: &str) {
        say(&harmless(text));
    }
}

/// As cliclack looks by itself, but what a cancelled choice means is said by us.
struct Look;

impl Theme for Look {
    fn format_footer_with_message(&self, state: &ThemeState, message: &str) -> String {
        let (line, message) = match state {
            ThemeState::Active => ("└", message),
            ThemeState::Error(message) => ("└", message.as_str()),
            ThemeState::Cancel | ThemeState::Submit => ("│", ""),
        };
        let line = format!("{line}  {message}");
        format!("{}\n", self.bar_color(state).apply_to(line.trim_end()))
    }
}

/// All of it is on stderr, so stdout can be somewhere else.
pub struct Terminal {
    interrupt: &'static Interrupt,
    /// Of the step that goes on.
    spinner: RefCell<Option<ProgressBar>>,
}

impl Terminal {
    pub fn new(interrupt: &'static Interrupt) -> Terminal {
        let set = |name| std::env::var_os(name).filter(|v| !v.is_empty());
        let plain = set("NO_COLOR").is_some() || set("CLICOLOR").is_some_and(|v| v == "0");
        // By itself, cliclack looks whether stdout is a terminal, although it writes to
        // stderr.
        console::set_colors_enabled(!plain);
        console::set_colors_enabled_stderr(!plain);
        cliclack::set_theme(Look);
        Terminal {
            interrupt,
            spinner: RefCell::new(None),
        }
    }

    /// Takes the spinner away, if there is one.
    fn clear(&self) {
        if let Some(spinner) = self.spinner.take() {
            spinner.clear();
        }
    }
}

// Whoever has closed the terminal misses what is written, so errors do not matter.
impl Ui for Terminal {
    fn begin(&self, title: &str) {
        let _ = cliclack::intro(harmless(title));
    }

    fn step(&self, doing: &str) {
        self.clear();
        let spinner = cliclack::spinner();
        spinner.start(harmless(doing));
        self.spinner.replace(Some(spinner));
    }

    fn done(&self, what: &str) {
        match self.spinner.take() {
            Some(spinner) => spinner.stop(harmless(what)),
            None => drop(cliclack::log::step(harmless(what))),
        }
    }

    fn tell(&self, text: &str) {
        self.clear();
        let _ = cliclack::log::info(harmless(text));
    }

    fn can_ask(&self) -> bool {
        true
    }

    fn choose(
        &self,
        question: &str,
        options: &[(String, String)],
    ) -> anyhow::Result<Option<usize>> {
        self.clear();
        let mode = Mode::now();
        let question = harmless(question);
        let options: Vec<_> = options
            .iter()
            .map(|(name, detail)| (harmless(name), harmless(detail)))
            .collect();
        let (sender, answer) = channel();
        // On a thread of its own: it waits for a key and cannot be told to stop.
        std::thread::spawn(move || {
            let mut select = cliclack::select(question);
            for (i, (name, detail)) in options.into_iter().enumerate() {
                select = select.item(i, name, detail);
            }
            // Fails when nobody waits any more.
            let _ = sender.send(select.interact());
        });
        loop {
            return match answer.recv_timeout(NOTICE) {
                Ok(Ok(chosen)) => Ok(Some(chosen)),
                // Esc or Ctrl+C.
                Ok(Err(e)) if e.kind() == ErrorKind::Interrupted => Ok(None),
                Ok(Err(e)) => Err(e).context("cannot ask"),
                Err(RecvTimeoutError::Disconnected) => bail!("cannot ask"),
                Err(RecvTimeoutError::Timeout) if self.interrupt.told().is_none() => continue,
                Err(RecvTimeoutError::Timeout) => {
                    mode.restore();
                    Ok(None)
                }
            };
        }
    }

    fn finish(&self, text: &str) {
        self.clear();
        let _ = cliclack::outro(harmless(text));
    }

    fn fail(&self, text: &str) {
        self.clear();
        let _ = cliclack::outro_cancel(harmless(text));
    }
}

/// How the terminal treats input, which the choice changes.
struct Mode(Option<libc::termios>);

impl Mode {
    fn now() -> Mode {
        let mut mode = std::mem::MaybeUninit::uninit();
        let got = unsafe { libc::tcgetattr(io::stdin().as_raw_fd(), mode.as_mut_ptr()) };
        Mode((got == 0).then(|| unsafe { mode.assume_init() }))
    }

    fn restore(&self) {
        if let Some(mode) = &self.0 {
            unsafe { libc::tcsetattr(io::stdin().as_raw_fd(), libc::TCSANOW, mode) };
        }
        let _ = Term::stderr().show_cursor();
    }
}

/// Names come from elsewhere and must not do anything to the terminal.
fn harmless(text: &str) -> String {
    text.replace(char::is_control, "\u{fffd}")
}

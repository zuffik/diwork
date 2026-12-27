//! Configuration files and the settings of a single task.

pub mod runner;
pub mod tasks;

pub use runner::{ExternalRule, RunnerConfig, When, load_runner};
pub use tasks::{Kind, Overrides, TaskSpec, parse_duration, resolve};

//! Configuration files and the settings of a single task.

pub mod coordinator;
pub mod runner;
pub mod tasks;

pub use coordinator::{CoordinatorConfig, load_coordinator};
pub use runner::{ExternalRule, RunnerConfig, When, load_runner, show_size};
pub use tasks::{CopySpec, Kind, Overrides, TaskSpec, parse_duration, resolve};

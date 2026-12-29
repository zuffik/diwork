//! `runner.toml`: what a machine offers and what else runs on it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, anyhow, ensure};
use serde::{Deserialize, Serialize};

use crate::proto::LOCAL;
use crate::workdir::is_host;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerConfig {
    pub name: String,
    /// `unix` for the local socket, otherwise an address.
    pub coordinator: String,
    pub slots: u32,
    /// Higher is chosen first.
    pub priority: i32,
    /// Includes the operating system and architecture of this machine.
    pub capabilities: BTreeSet<String>,
    /// Shell code run before every command.
    pub setup: Option<String>,
    pub nice: i32,
    pub env: BTreeMap<String, String>,
    pub start_on_memory_warning: bool,
    /// Nothing new starts above this load average for each core. `None`: the load does
    /// not matter, only the slots do.
    pub max_load_per_core: Option<f64>,
    pub external: Vec<ExternalRule>,
    /// Executable file names of programs that never belong to a run, even if one
    /// started them. Compared exactly.
    pub shared: Vec<String>,
    /// The most bytes that the log of one run may have.
    pub max_log: u64,
    /// Where a client on another machine copies files to.
    pub ssh: Option<String>,
}

impl RunnerConfig {
    /// Whether the coordinator is on another machine.
    pub fn is_remote(&self) -> bool {
        self.coordinator != LOCAL
    }
}

/// Shows the names of the variables only.
impl std::fmt::Debug for RunnerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunnerConfig")
            .field("name", &self.name)
            .field("coordinator", &self.coordinator)
            .field("slots", &self.slots)
            .field("priority", &self.priority)
            .field("capabilities", &self.capabilities)
            .field("setup", &self.setup)
            .field("nice", &self.nice)
            .field("env", &self.env.keys().collect::<Vec<_>>())
            .field("start_on_memory_warning", &self.start_on_memory_warning)
            .field("max_load_per_core", &self.max_load_per_core)
            .field("external", &self.external)
            .field("shared", &self.shared)
            .field("max_log", &self.max_log)
            .field("ssh", &self.ssh)
            .finish()
    }
}

/// A program started outside diwork that takes slots while it runs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalRule {
    pub name: String,
    /// Executable file names, compared exactly.
    pub process: Vec<String>,
    pub args_contain: Option<String>,
    pub slots: u32,
    pub when: When,
    /// While the program runs, runs needing this many slots or more wait.
    pub block_from: Option<u32>,
    pub per_instance: bool,
    /// Held on its runner as long as the program takes slots.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub locks: BTreeSet<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum When {
    #[default]
    Running,
    Busy,
}

/// The file as written. Unknown keys are errors here, while the public types
/// stay tolerant because they also travel over the wire.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunnerFile {
    name: String,
    #[serde(default = "unix")]
    coordinator: String,
    slots: u32,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    capabilities: BTreeSet<String>,
    setup: Option<String>,
    #[serde(default)]
    nice: i32,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    start_on_memory_warning: bool,
    max_load_per_core: Option<f64>,
    #[serde(default)]
    external: Vec<ExternalFile>,
    #[serde(default)]
    shared: Vec<String>,
    #[serde(default = "default_max_log")]
    max_log: String,
    ssh: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalFile {
    name: String,
    process: Vec<String>,
    args_contain: Option<String>,
    slots: u32,
    #[serde(default)]
    when: When,
    block_from: Option<u32>,
    #[serde(default)]
    per_instance: bool,
    #[serde(default)]
    locks: BTreeSet<String>,
}

fn unix() -> String {
    LOCAL.to_string()
}

fn default_max_log() -> String {
    "1GB".to_string()
}

/// Capability names of the machine this binary runs on.
fn platform_capabilities() -> [String; 2] {
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        other => other,
    };
    [std::env::consts::OS.to_string(), arch.to_string()]
}

/// The number of bytes as one would write it in a file.
pub fn show_size(size: u64) -> String {
    let units = SIZE_UNITS.iter().rev();
    let mut fitting = units.filter(|(_, bytes)| size > 0 && size.is_multiple_of(*bytes));
    match fitting.next() {
        Some((unit, bytes)) => format!("{}{unit}", size / bytes),
        None => format!("{size} bytes"),
    }
}

const SIZE_UNITS: [(&str, u64); 4] = [
    ("KB", 1_000),
    ("MB", 1_000_000),
    ("GB", 1_000_000_000),
    ("TB", 1_000_000_000_000),
];
/// Every record has to fit into a log.
const SMALLEST_LOG: u64 = 1_000_000;

fn parse_size(text: &str) -> anyhow::Result<u64> {
    let parsed = || {
        let mut units = SIZE_UNITS.iter();
        let (number, bytes) = units.find_map(|(u, b)| Some((text.strip_suffix(u)?, b)))?;
        if !number.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        number.parse::<u64>().ok()?.checked_mul(*bytes)
    };
    parsed().with_context(|| format!("`{text}` is not a size like 500MB or 2GB"))
}

/// Reads and validates a `runner.toml`.
pub fn load_runner(path: &Path) -> anyhow::Result<RunnerConfig> {
    let in_file = || path.display().to_string();
    let text = std::fs::read_to_string(path).with_context(in_file)?;
    let file: RunnerFile = toml::from_str(&text).with_context(in_file)?;
    validate(file).with_context(in_file)
}

fn validate(file: RunnerFile) -> anyhow::Result<RunnerConfig> {
    ensure!(!file.name.is_empty(), "`name` must not be empty");
    ensure!(file.slots > 0, "`slots` must be at least 1");
    ensure!(
        file.max_load_per_core.is_none_or(|max| max > 0.0),
        "`max_load_per_core` must be above 0"
    );
    if let Some(ssh) = &file.ssh {
        ensure!(
            is_host(ssh),
            "`ssh` must be a host or user@host, not `{ssh}`"
        );
    }
    for name in &file.shared {
        ensure!(
            !name.is_empty() && !name.contains('/'),
            "`shared` needs names of executable files without a directory, not `{name}`"
        );
        ensure!(
            name != "bash",
            "`shared` must not contain `bash`, which runs every command: no run could be ended"
        );
    }
    // In one message with the size, as only that says what is wrong.
    let max_log = parse_size(&file.max_log).map_err(|e| anyhow!("`max_log`: {e}"))?;
    ensure!(max_log >= SMALLEST_LOG, "`max_log` must be at least 1MB");
    let external = file
        .external
        .into_iter()
        .map(|rule| {
            let name = rule.name.clone();
            validate_external(rule).with_context(|| format!("external rule `{name}`"))
        })
        .collect::<anyhow::Result<_>>()?;
    let mut capabilities = file.capabilities;
    capabilities.extend(platform_capabilities());
    Ok(RunnerConfig {
        name: file.name,
        coordinator: file.coordinator,
        slots: file.slots,
        priority: file.priority,
        capabilities,
        setup: file.setup,
        nice: file.nice,
        env: file.env,
        start_on_memory_warning: file.start_on_memory_warning,
        max_load_per_core: file.max_load_per_core,
        external,
        shared: file.shared,
        max_log,
        ssh: file.ssh,
    })
}

fn validate_external(rule: ExternalFile) -> anyhow::Result<ExternalRule> {
    ensure!(!rule.process.is_empty(), "`process` must not be empty");
    ensure!(rule.slots > 0, "`slots` must be at least 1");
    ensure!(
        rule.block_from != Some(0),
        "`block_from` must be at least 1"
    );
    Ok(ExternalRule {
        name: rule.name,
        process: rule.process,
        args_contain: rule.args_contain,
        slots: rule.slots,
        when: rule.when,
        block_from: rule.block_from,
        per_instance: rule.per_instance,
        locks: rule.locks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(toml: &str) -> anyhow::Result<RunnerConfig> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner.toml");
        std::fs::write(&path, toml).unwrap();
        load_runner(&path)
    }

    const MINIMAL: &str = "name = \"box\"\nslots = 8\n";

    #[test]
    fn runner_defaults() {
        let c = load(&format!(
            "{MINIMAL}[[external]]\nname = \"editor\"\nprocess = [\"Editor\"]\nslots = 3\n"
        ))
        .unwrap();
        assert_eq!(c.coordinator, "unix");
        assert_eq!((c.priority, c.nice), (0, 0));
        assert!(!c.start_on_memory_warning);
        assert_eq!(c.max_load_per_core, None);
        assert_eq!((c.setup, c.ssh), (None, None));
        assert!(c.env.is_empty() && c.shared.is_empty());
        assert_eq!(c.max_log, 1_000_000_000);
        assert_eq!(c.external[0].when, When::Running);
        assert!(!c.external[0].per_instance && c.external[0].locks.is_empty());
        assert_eq!(c.external[0].block_from, None);
        let os = if cfg!(target_os = "macos") {
            "macos"
        } else {
            "linux"
        };
        let arch = if cfg!(target_arch = "aarch64") {
            "arm64"
        } else {
            "x86_64"
        };
        assert_eq!(c.capabilities, BTreeSet::from([os.into(), arch.into()]));
    }

    #[test]
    fn every_key_of_the_runner_file_is_read() {
        let c = load(
            r#"
            name = "box"
            coordinator = "192.0.2.1:7420"
            slots = 8
            priority = 10
            capabilities = ["node"]
            setup = "true"
            nice = 10
            start_on_memory_warning = true
            max_load_per_core = 2.0
            ssh = "user@host.example"
            shared = ["cache-server"]
            max_log = "250MB"

            [env]
            A = "1"

            [[external]]
            name = "compiler"
            process = ["cc1", "ld"]
            args_contain = "big"
            slots = 4
            when = "busy"
            block_from = 4
            per_instance = true
            locks = ["port", "simulator"]
            "#,
        )
        .unwrap();
        assert_eq!(c.coordinator, "192.0.2.1:7420");
        assert_eq!((c.slots, c.priority, c.nice), (8, 10, 10));
        assert!(c.capabilities.contains("node"));
        assert_eq!(c.setup.as_deref(), Some("true"));
        assert!(c.start_on_memory_warning);
        assert_eq!(c.max_load_per_core, Some(2.0));
        assert_eq!(c.ssh.as_deref(), Some("user@host.example"));
        assert_eq!(c.env["A"], "1");
        assert_eq!(c.shared, ["cache-server"]);
        assert_eq!(c.max_log, 250_000_000);
        assert_eq!(
            c.external,
            vec![ExternalRule {
                name: "compiler".into(),
                process: vec!["cc1".into(), "ld".into()],
                args_contain: Some("big".into()),
                slots: 4,
                when: When::Busy,
                block_from: Some(4),
                per_instance: true,
                locks: BTreeSet::from(["port".into(), "simulator".into()]),
            }]
        );
    }

    #[test]
    fn zero_slots_zero_weight_and_zero_block_from_are_rejected() {
        let rule = "[[external]]\nname = \"e\"\nprocess = [\"E\"]\n";
        for (toml, key) in [
            ("name = \"box\"\nslots = 0\n".to_string(), "slots"),
            (format!("{MINIMAL}{rule}slots = 0\n"), "slots"),
            (
                format!("{MINIMAL}{rule}slots = 1\nblock_from = 0\n"),
                "block_from",
            ),
        ] {
            let message = format!("{:#}", load(&toml).unwrap_err());
            assert!(message.contains(key), "{message}");
            assert!(message.contains("runner.toml"), "{message}");
        }
    }

    #[test]
    fn a_rule_without_processes_is_rejected() {
        let toml = format!("{MINIMAL}[[external]]\nname = \"e\"\nprocess = []\nslots = 1\n");
        assert!(load(&toml).is_err());
    }

    #[test]
    fn a_size_that_cannot_be_read_is_an_error_that_shows_how() {
        let with = |size: &str| load(&format!("{MINIMAL}max_log = {size}\n"));
        assert_eq!(with("\"2TB\"").unwrap().max_log, 2_000_000_000_000);
        assert_eq!(with("\"1000KB\"").unwrap().max_log, 1_000_000);
        let malformed = [
            "",
            "1",
            "GB",
            "1 GB",
            "1.5GB",
            "-1GB",
            "+1GB",
            "1gb",
            "1GiB",
            "1é",
            "99999999999TB",
        ];
        for size in malformed {
            let message = format!("{:#}", with(&format!("\"{size}\"")).unwrap_err());
            let expected = format!("`max_log`: `{size}` is not a size like 500MB or 2GB");
            assert!(message.contains(&expected), "{message}");
            assert!(message.contains("runner.toml"), "{message}");
        }
        for small in ["0GB", "999KB"] {
            let message = format!("{:#}", with(&format!("\"{small}\"")).unwrap_err());
            assert!(
                message.contains("`max_log` must be at least 1MB"),
                "{message}"
            );
        }
        assert!(with("5").is_err());
    }

    #[test]
    fn a_size_is_shown_as_one_would_write_it() {
        for (size, shown) in [
            (1_000_000_000, "1GB"),
            (250_000_000, "250MB"),
            (1_500_000, "1500KB"),
            (1_000_001, "1000001 bytes"),
        ] {
            assert_eq!(show_size(size), shown);
        }
    }

    #[test]
    fn shared_names_that_cannot_work_are_rejected() {
        for name in ["", "/usr/bin/server", "bash"] {
            let toml = format!("{MINIMAL}shared = [\"server\", \"{name}\"]\n");
            let message = format!("{:#}", load(&toml).unwrap_err());
            assert!(message.contains("`shared`"), "{message}");
            assert!(message.contains("runner.toml"), "{message}");
        }
    }

    #[test]
    fn unknown_runner_key_is_an_error_naming_the_file_and_key() {
        for toml in [
            format!("{MINIMAL}slotz = 1\n"),
            format!(
                "{MINIMAL}[[external]]\nname = \"e\"\nprocess = [\"E\"]\nslots = 1\nslotz = 1\n"
            ),
        ] {
            let message = format!("{:#}", load(&toml).unwrap_err());
            assert!(message.contains("slotz"), "{message}");
            assert!(message.contains("runner.toml"), "{message}");
        }
    }
}

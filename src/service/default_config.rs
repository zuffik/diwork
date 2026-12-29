//! The `runner.toml` that a machine gets when it has none.

/// The `runner.toml` of a machine that has none yet. A `#` right before a setting
/// only turns that setting off, one before a space begins an explanation.
pub fn default_config(
    coordinator: &str,
    ssh: Option<&str>,
    host: &str,
    cores: usize,
    capabilities: &[&str],
) -> String {
    let coordinator = toml::Value::from(coordinator);
    let name = machine_name(host);
    // With less, a build would be refused.
    let slots = (cores / 2).max(4);
    let capabilities = toml::Value::from(capabilities.to_vec());
    let ssh = match ssh {
        Some(ssh) => format!("ssh = {}", toml::Value::from(ssh)),
        None => "#ssh = \"user@192.0.2.7\"".into(),
    };
    format!(
        r##"# What this machine offers to diwork, and what else runs on it.
# All settings: https://github.com/zuffik/diwork/blob/main/docs/configuration.md
# After a change run: diwork runner install

# The name of this machine in `diwork status` and for `--on`.
name = "{name}"

# How much may run at once. A test takes 1 slot, a check or an end-to-end test 2 and
# a build 4, unless a task says otherwise. A run that needs more slots than there are
# is refused, unless it has `--force`. A new file gets half of the processor cores, but
# at least 4.
slots = {slots}

# What a task can ask for with `needs`. Any names you like.
capabilities = {capabilities}

# How much the commands give way to other programs, from 0 (not at all) to 20.
#nice = 0

# Whether to start something new while the system reports that memory is getting low.
#start_on_memory_warning = false

# Only the slots decide how much runs at once. With this, nothing new starts either while
# the load average of the last minute is higher than this for each core.
#max_load_per_core = 3.0

# Where the coordinator is, as chosen when this was installed: "unix" for this machine,
# or the address of another one.
coordinator = {coordinator}

# How the machine with the coordinator reaches this one with ssh. Needed only if that is
# another machine: directories are copied with it. It must work without a password.
{ssh}

# Which machine is chosen first when a command may run on more than one.
#priority = 0

# Programs that others use too, for example a cache server for builds. diwork never
# ends them, not even when a command has started them. `shared` has the exact names of
# their executable files.
#shared = ["example-cache-server"]

# The most that the log of one run may have. What comes after that is thrown away.
#max_log = "1GB"

# Shell code to run before every command.
#setup = "ulimit -c 0"

# Variables for every command. They win over those of whoever starts it.
#[env]
#EXAMPLE = "1"

# A program that takes slots although it was not started by diwork. `process` has the
# exact names of its executable files. While this one is open, it takes 3 slots, and
# whatever needs 4 or more waits until it is closed.
#[[external]]
#name = "editor"
#process = ["ExampleEditor"]
#slots = 3
#block_from = 4
"##
    )
}

/// The first part of the host name, in lower case and with nothing but letters of
/// ASCII, digits and dashes.
pub(super) fn machine_name(host: &str) -> String {
    let short = host.split('.').next().unwrap_or_default();
    let mut name = String::new();
    for c in short.to_lowercase().chars() {
        match c.is_ascii_alphanumeric() {
            true => name.push(c),
            false if name.ends_with('-') => {}
            false => name.push('-'),
        }
    }
    let name = name.trim_matches('-');
    // Without a letter it is a part of an address.
    match name.contains(|c: char| c.is_ascii_lowercase()) {
        true => name.to_string(),
        false => "mac".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_runner;

    fn parsed(text: &str) -> crate::config::RunnerConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner.toml");
        std::fs::write(&path, text).unwrap();
        load_runner(&path).unwrap()
    }

    #[test]
    fn the_default_configuration_fits_the_machine() {
        let c = parsed(&default_config(
            "unix",
            None,
            "Studio-2.example.com",
            10,
            &["macos", "xcode"],
        ));
        assert_eq!((c.name.as_str(), c.slots), ("studio-2", 5));
        assert!(c.capabilities.contains("macos") && c.capabilities.contains("xcode"));
        assert!(c.external.is_empty());
        let c = parsed(&default_config("unix", None, "x", 2, &[]));
        assert_eq!(c.slots, 4, "a build must fit");
        assert!(!c.capabilities.contains("xcode"));
    }

    #[test]
    fn a_runner_of_another_machine_says_how_it_is_reached() {
        let there = Some("me@192.0.2.7");
        let c = parsed(&default_config("192.0.2.1:7420", there, "x", 4, &["linux"]));
        assert_eq!(c.coordinator, "192.0.2.1:7420");
        assert_eq!(c.ssh.as_deref(), there);
        assert!(c.capabilities.contains("linux"));
    }

    #[test]
    fn the_name_has_only_allowed_characters() {
        for (host, name) in [
            ("Jo's Büro Mac", "jo-s-b-ro-mac"),
            ("--a--", "a"),
            ("192.0.2.1", "mac"),
            ("", "mac"),
            ("\"\n", "mac"),
        ] {
            assert_eq!(
                parsed(&default_config("unix", None, host, 8, &[])).name,
                name
            );
        }
    }

    /// Lines that are only commented out have no space after the `#`.
    #[test]
    fn what_is_commented_out_in_the_default_configuration_is_valid_too() {
        let text = default_config("unix", None, "mac", 8, &[]);
        let plain = parsed(&text);
        let lines = text.lines().map(|line| match line.strip_prefix('#') {
            Some(rest) if !rest.starts_with(' ') => rest,
            _ => line,
        });
        let all = parsed(&lines.collect::<Vec<_>>().join("\n"));
        assert_eq!(all.external.len(), 1);
        assert!(all.setup.is_some() && !all.env.is_empty() && !all.shared.is_empty());
        // The rest shows the defaults.
        assert_eq!((all.priority, all.nice), (plain.priority, plain.nice));
        assert_eq!(
            (all.coordinator.as_str(), all.max_log),
            ("unix", plain.max_log)
        );
        assert_eq!(
            (all.max_load_per_core, plain.max_load_per_core),
            (Some(3.0), None)
        );
        assert_eq!(all.start_on_memory_warning, plain.start_on_memory_warning);
    }
}

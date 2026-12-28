//! `diwork.toml`, `config.toml` and the resulting settings of one command.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use globset::Glob;
use serde::{Deserialize, Deserializer, Serialize};

const PROJECT_FILE: &str = "diwork.toml";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Test,
    E2e,
    Build,
    Check,
    #[default]
    Other,
    /// Of a later version, as it came in a message or from the store. Neither a
    /// configuration nor a new run may have it.
    #[serde(untagged)]
    Unknown(String),
}

impl Kind {
    pub fn name(&self) -> &str {
        match self {
            Kind::Test => "test",
            Kind::E2e => "e2e",
            Kind::Build => "build",
            Kind::Check => "check",
            Kind::Other => "other",
            Kind::Unknown(name) => name,
        }
    }

    /// Reads one that this version knows.
    fn known<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Kind>, D::Error> {
        match Option::deserialize(d)? {
            Some(Kind::Unknown(name)) => {
                let known = &["test", "e2e", "build", "check", "other"];
                Err(serde::de::Error::unknown_variant(&name, known))
            }
            kind => Ok(kind),
        }
    }

    pub fn default_weight(&self) -> u32 {
        match self {
            Kind::Test | Kind::Other | Kind::Unknown(_) => 1,
            Kind::E2e | Kind::Check => 2,
            Kind::Build => 4,
        }
    }
}

/// Settings given on the command line. They win over any file.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Overrides {
    pub id: Option<String>,
    #[serde(default, deserialize_with = "Kind::known")]
    pub kind: Option<Kind>,
    pub weight: Option<u32>,
    pub needs: Vec<String>,
    pub on: Option<String>,
    pub locks: Vec<String>,
    #[serde(default)]
    pub priority: Option<i32>,
    pub timeout: Option<Duration>,
    /// More than those of the task.
    #[serde(default)]
    pub outputs: Vec<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub id: String,
    pub kind: Kind,
    pub weight: u32,
    /// Weight on particular runners, by runner name.
    #[serde(default)]
    pub weight_on: BTreeMap<String, u32>,
    #[serde(default)]
    pub needs: BTreeSet<String>,
    #[serde(default)]
    pub prefer: Vec<String>,
    #[serde(default)]
    pub on: Option<String>,
    #[serde(default)]
    pub locks: Vec<String>,
    /// Place in the queue: higher ones come first. Left out when 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub priority: i32,
    /// `timeout_s` on the wire: whole seconds, rounded up.
    #[serde(rename = "timeout_s", with = "whole_seconds")]
    pub timeout: Duration,
    #[serde(default)]
    pub keep_children: bool,
    /// An undescribed command may only run on the machine it came from.
    pub described: bool,
}

fn is_zero(n: &i32) -> bool {
    *n == 0
}

mod whole_seconds {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        // Rounded up, so that a short limit never becomes none at all.
        s.serialize_u64(d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0)))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        u64::deserialize(d).map(Duration::from_secs)
    }
}

/// How the directory of a run gets to another machine and back.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CopySpec {
    /// What is copied: the git repository that the directory is in, or itself.
    pub root: PathBuf,
    /// `root` is a git repository, so its copy becomes one too.
    #[serde(default)]
    pub git: bool,
    /// Patterns of rsync for what is not copied.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Shell code that runs in the copy of `root` before the command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepare: Option<String>,
    /// What is copied back, below the directory of the run.
    #[serde(default)]
    pub outputs: Vec<PathBuf>,
    /// The only variables that go along.
    #[serde(default)]
    pub env: Vec<String>,
}

/// Never copied: they belong to the machine that has made them.
const NOT_COPIED: [&str; 3] = [".git", "node_modules", "target"];

/// Both `diwork.toml` and the global `config.toml`.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TasksFile {
    /// Kept as a table so that the order of writing survives.
    #[serde(default)]
    tasks: toml::Table,
    #[serde(default)]
    copy: CopyFile,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyFile {
    #[serde(default)]
    exclude: Vec<String>,
    prepare: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskFile {
    #[serde(rename = "match")]
    pattern: Option<String>,
    #[serde(default, deserialize_with = "Kind::known")]
    kind: Option<Kind>,
    weight: Option<u32>,
    #[serde(default)]
    weight_on: BTreeMap<String, u32>,
    #[serde(default)]
    needs: BTreeSet<String>,
    #[serde(default)]
    prefer: Vec<String>,
    #[serde(default)]
    locks: Vec<String>,
    #[serde(default)]
    priority: i32,
    timeout: Option<String>,
    #[serde(default)]
    keep_children: bool,
    #[serde(default)]
    outputs: Vec<PathBuf>,
}

/// A task of a file after validation.
struct Task {
    id: String,
    matches: Option<globset::GlobMatcher>,
    file: TaskFile,
    timeout: Option<Duration>,
}

/// Parses `90s`, `30m` or `2h`.
pub fn parse_duration(text: &str) -> anyhow::Result<Duration> {
    let parsed = || {
        let (number, unit) = text.split_at_checked(text.len().checked_sub(1)?)?;
        let scale = match unit {
            "s" => 1,
            "m" => 60,
            "h" => 3600,
            _ => return None,
        };
        if !number.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let seconds = number.parse::<u64>().ok()?.checked_mul(scale)?;
        Some(Duration::from_secs(seconds))
    };
    parsed().with_context(|| format!("`{text}` is not a duration like 90s, 30m or 2h"))
}

/// Works out the settings of `command` run in `dir`: flags, then the first
/// matching task of the project, then of the `global` file, then the kind.
pub fn resolve(
    dir: &Path,
    command: &str,
    o: &Overrides,
    global: &Path,
) -> anyhow::Result<(TaskSpec, CopySpec)> {
    ensure!(o.weight != Some(0), "--weight must be at least 1");
    ensure!(
        o.timeout != Some(Duration::ZERO),
        "--timeout must be above 0"
    );
    let (project, project_copy) = match project_file(dir)? {
        Some(path) => load_tasks(&path)?,
        None => Default::default(),
    };
    let (global, global_copy) = load_tasks(global)?;

    let tasks = || project.iter().chain(&global);
    // `--id` picks the task of that name. Without one it is only a label and
    // the command is matched as usual.
    let named = o.id.as_ref().and_then(|id| tasks().find(|t| t.id == *id));
    let task =
        named.or_else(|| tasks().find(|t| t.matches.as_ref().is_some_and(|m| m.is_match(command))));

    let id = match (&o.id, task) {
        (Some(id), _) => id.clone(),
        (None, Some(task)) => task.id.clone(),
        (None, None) => first_word(command)?,
    };
    let file = task.map(|t| &t.file);
    let kind = o
        .kind
        .clone()
        .or(file.and_then(|f| f.kind.clone()))
        .unwrap_or_default();
    let weight = o
        .weight
        .or(file.and_then(|f| f.weight))
        .unwrap_or_else(|| kind.default_weight());
    // A weight given by hand holds on every runner.
    let weight_on = match (o.weight, file) {
        (None, Some(f)) => f.weight_on.clone(),
        _ => BTreeMap::new(),
    };
    let needs = if o.needs.is_empty() {
        file.map(|f| f.needs.clone()).unwrap_or_default()
    } else {
        o.needs.iter().cloned().collect()
    };
    let locks = if o.locks.is_empty() {
        file.map(|f| f.locks.clone()).unwrap_or_default()
    } else {
        o.locks.clone()
    };

    let mut outputs = file.map(|f| f.outputs.clone()).unwrap_or_default();
    for output in &o.outputs {
        check_output(output).context("--output")?;
        outputs.push(output.clone());
    }
    let excluded = [global_copy.exclude, project_copy.exclude].concat();
    // A home directory may be a repository as well, and has a lot that is nobody's business.
    let root = git_root(dir).filter(|root| !holds_home(root));
    let copy = CopySpec {
        root: root.unwrap_or(dir).into(),
        git: root.is_some(),
        exclude: NOT_COPIED
            .map(String::from)
            .into_iter()
            .chain(excluded)
            .collect(),
        prepare: project_copy.prepare.or(global_copy.prepare),
        outputs,
        env: Vec::new(),
    };
    let task = TaskSpec {
        id,
        kind,
        weight,
        weight_on,
        needs,
        prefer: file.map(|f| f.prefer.clone()).unwrap_or_default(),
        on: o.on.clone(),
        locks,
        priority: o.priority.or(file.map(|f| f.priority)).unwrap_or(0),
        timeout: o
            .timeout
            .or(task.and_then(|t| t.timeout))
            .unwrap_or(DEFAULT_TIMEOUT),
        keep_children: file.is_some_and(|f| f.keep_children),
        described: task.is_some() || !o.needs.is_empty() || o.on.is_some(),
    };
    Ok((task, copy))
}

/// The nearest `diwork.toml` between `dir` and the root of its git repository.
/// Outside a repository only `dir` itself is searched.
fn project_file(dir: &Path) -> anyhow::Result<Option<PathBuf>> {
    let dir = dir
        .canonicalize()
        .with_context(|| dir.display().to_string())?;
    let root = git_root(&dir).unwrap_or(&dir);
    Ok(dir
        .ancestors()
        .take_while(|a| a.starts_with(root))
        .map(|a| a.join(PROJECT_FILE))
        .find(|p| p.exists()))
}

/// Whether the home directory is in it, or is it. That is never copied.
pub fn holds_home(dir: &Path) -> bool {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let home = home.and_then(|home| home.canonicalize().ok());
    dir.parent().is_none() || home.is_some_and(|home| home.starts_with(dir))
}

/// The nearest directory with a `.git`, which is a file in a worktree.
pub fn git_root(dir: &Path) -> Option<&Path> {
    dir.ancestors().find(|a| a.join(".git").exists())
}

/// The tasks of a file in the order of writing, and how to copy. A missing file has none.
fn load_tasks(path: &Path) -> anyhow::Result<(Vec<Task>, CopyFile)> {
    let in_file = || path.display().to_string();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
        Err(e) => return Err(e).with_context(in_file),
    };
    let file: TasksFile = toml::from_str(&text).with_context(in_file)?;
    let tasks = file.tasks.into_iter().map(|(id, value)| {
        let context = format!("{}: task `{id}`", path.display());
        load_task(id, value).context(context)
    });
    Ok((tasks.collect::<anyhow::Result<_>>()?, file.copy))
}

/// It must not lead out of the directory, on neither machine.
fn check_output(output: &Path) -> anyhow::Result<()> {
    let mut parts = output.components();
    let inside = parts.all(|c| matches!(c, Component::Normal(_) | Component::CurDir));
    if !inside || output.file_name().is_none() {
        bail!(
            "`outputs` must be paths inside the directory, not `{}`",
            output.display()
        );
    }
    Ok(())
}

fn load_task(id: String, value: toml::Value) -> anyhow::Result<Task> {
    let file: TaskFile = value.try_into()?;
    ensure!(file.weight != Some(0), "`weight` must be at least 1");
    ensure!(
        file.weight_on.values().all(|w| *w > 0),
        "`weight_on` must be at least 1"
    );
    for output in &file.outputs {
        check_output(output)?;
    }
    let matches = match &file.pattern {
        Some(pattern) => Some(Glob::new(pattern).context("`match`")?.compile_matcher()),
        None => None,
    };
    let timeout = match &file.timeout {
        Some(text) => {
            let timeout = parse_duration(text).context("`timeout`")?;
            ensure!(!timeout.is_zero(), "`timeout` must be above 0");
            Some(timeout)
        }
        None => None,
    };
    Ok(Task {
        id,
        matches,
        file,
        timeout,
    })
}

/// The first word of the command, without its path.
fn first_word(command: &str) -> anyhow::Result<String> {
    let word = command
        .split_whitespace()
        .next()
        .context("the command is empty")?;
    let name = Path::new(word).file_name().and_then(|n| n.to_str());
    Ok(name.unwrap_or(word).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A temporary project with a git root, and a place for a global file.
    struct Fixture {
        root: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(root.path().join("project/.git")).unwrap();
            Fixture { root }
        }

        fn dir(&self) -> PathBuf {
            self.root.path().join("project")
        }

        fn global(&self) -> PathBuf {
            self.root.path().join("config.toml")
        }

        fn project_file(self, toml: &str) -> Self {
            std::fs::write(self.dir().join("diwork.toml"), toml).unwrap();
            self
        }

        fn global_file(self, toml: &str) -> Self {
            std::fs::write(self.global(), toml).unwrap();
            self
        }

        fn resolve(&self, command: &str, o: &Overrides) -> anyhow::Result<TaskSpec> {
            Ok(resolve(&self.dir(), command, o, &self.global())?.0)
        }

        fn plain(&self, command: &str) -> TaskSpec {
            self.resolve(command, &Overrides::default()).unwrap()
        }
    }

    fn weight(weight: u32) -> Overrides {
        Overrides {
            weight: Some(weight),
            ..Overrides::default()
        }
    }

    fn id(id: &str) -> Overrides {
        Overrides {
            id: Some(id.into()),
            ..Overrides::default()
        }
    }

    #[test]
    fn kinds_have_their_default_weights() {
        let weights = [Kind::Test, Kind::E2e, Kind::Build, Kind::Check, Kind::Other]
            .map(|kind| kind.default_weight());
        assert_eq!(weights, [1, 2, 4, 2, 1]);
    }

    #[test]
    fn undescribed_command_is_other_and_local() {
        let t = Fixture::new().plain("cargo test");
        assert_eq!((t.kind, t.weight, t.described), (Kind::Other, 1, false));
        assert_eq!(t.id, "cargo");
        assert_eq!(t.timeout, Duration::from_secs(3600));
        assert!(!t.keep_children);
        assert!(t.needs.is_empty() && t.locks.is_empty() && t.prefer.is_empty());
        assert_eq!(t.priority, 0);
    }

    #[test]
    fn default_id_is_the_first_word_without_its_path() {
        assert_eq!(
            Fixture::new().plain("./scripts/build.sh --all").id,
            "build.sh"
        );
    }

    #[test]
    fn precedence_flags_then_project_then_global_then_kind() {
        let f = Fixture::new()
            .project_file("[tasks.app]\nmatch = \"make app*\"\nkind = \"build\"\n")
            .global_file("[tasks.any]\nmatch = \"make*\"\nkind = \"check\"\nweight = 3\n");
        assert_eq!(f.resolve("make app", &weight(5)).unwrap().weight, 5);
        assert_eq!(f.plain("make app").weight, 4);
        assert_eq!(f.plain("make docs").weight, 3);
        assert_eq!(f.plain("make docs").id, "any");
    }

    #[test]
    fn first_match_in_writing_order_wins() {
        let f = Fixture::new().project_file(
            "[tasks.zeta]\nmatch = \"make*\"\nweight = 7\n[tasks.alpha]\nmatch = \"make*\"\nweight = 2\n",
        );
        assert_eq!(
            (f.plain("make").id.as_str(), f.plain("make").weight),
            ("zeta", 7)
        );
    }

    #[test]
    fn star_crosses_slashes() {
        let f =
            Fixture::new().project_file("[tasks.e2e]\nmatch = \"*integration*\"\nkind = \"e2e\"\n");
        assert_eq!(f.plain("run tests/integration/api").kind, Kind::E2e);
    }

    #[test]
    fn every_key_of_a_task_and_the_copy_table_are_accepted() {
        let f = Fixture::new().project_file(
            r#"
            [tasks.ios]
            match = "make ios"
            kind = "build"
            weight = 5
            weight_on = { small = 2 }
            needs = ["xcode"]
            prefer = ["big"]
            locks = ["simulator"]
            priority = -5
            timeout = "90m"
            keep_children = true
            outputs = ["app/build"]

            [copy]
            exclude = ["*.pem"]
            prepare = "make deps"
            "#,
        );
        assert_eq!(
            f.plain("make ios"),
            TaskSpec {
                id: "ios".into(),
                kind: Kind::Build,
                weight: 5,
                weight_on: BTreeMap::from([("small".into(), 2)]),
                needs: BTreeSet::from(["xcode".into()]),
                prefer: vec!["big".into()],
                on: None,
                locks: vec!["simulator".into()],
                priority: -5,
                timeout: Duration::from_secs(90 * 60),
                keep_children: true,
                described: true,
            }
        );
    }

    #[test]
    fn flags_replace_what_the_task_says() {
        let f = Fixture::new().project_file(
            "[tasks.t]\nmatch = \"make\"\nkind = \"test\"\nweight_on = { small = 4 }\nneeds = [\"a\"]\nlocks = [\"x\"]\npriority = 7\ntimeout = \"2h\"\n",
        );
        let o = Overrides {
            kind: Some(Kind::Build),
            weight: Some(2),
            needs: vec!["b".into()],
            on: Some("big".into()),
            locks: vec!["y".into()],
            priority: Some(0),
            timeout: Some(Duration::from_secs(5)),
            ..Overrides::default()
        };
        let t = f.resolve("make", &o).unwrap();
        assert_eq!((t.kind, t.weight), (Kind::Build, 2));
        assert!(t.weight_on.is_empty(), "--weight holds on every runner");
        assert_eq!(t.needs, BTreeSet::from(["b".into()]));
        assert_eq!(t.on.as_deref(), Some("big"));
        assert_eq!(t.locks, ["y"]);
        assert_eq!(t.priority, 0);
        assert_eq!(f.plain("make").priority, 7);
        assert_eq!(t.timeout, Duration::from_secs(5));
    }

    #[test]
    fn project_file_is_found_from_a_subdirectory() {
        let f = Fixture::new().project_file("[tasks.t]\nmatch = \"make\"\nkind = \"test\"\n");
        let sub = f.dir().join("a/b");
        std::fs::create_dir_all(&sub).unwrap();
        let (t, _) = resolve(&sub, "make", &Overrides::default(), &f.global()).unwrap();
        assert_eq!((t.id.as_str(), t.described), ("t", true));
    }

    #[test]
    fn project_file_above_the_git_root_is_ignored() {
        let f = Fixture::new();
        std::fs::write(
            f.root.path().join("diwork.toml"),
            "[tasks.t]\nmatch = \"make\"\n",
        )
        .unwrap();
        assert!(!f.plain("make").described);
    }

    #[test]
    fn id_flag_selects_a_task_without_a_match() {
        let f = Fixture::new()
            .project_file("[tasks.ios]\nkind = \"build\"\n")
            .global_file("[tasks.web]\nmatch = \"never\"\nkind = \"check\"\n");
        let t = f.resolve("make", &id("ios")).unwrap();
        assert_eq!(
            (t.id.as_str(), t.kind, t.described),
            ("ios", Kind::Build, true)
        );
        assert_eq!(f.resolve("make", &id("web")).unwrap().kind, Kind::Check);
    }

    #[test]
    fn unknown_id_is_a_label_and_match_rules_still_apply() {
        let f = Fixture::new().project_file("[tasks.t]\nmatch = \"make\"\nkind = \"build\"\n");
        let t = f.resolve("make", &id("nightly")).unwrap();
        assert_eq!(
            (t.id.as_str(), t.kind, t.weight, t.described),
            ("nightly", Kind::Build, 4, true)
        );
        let t = f.resolve("other", &id("nightly")).unwrap();
        assert_eq!(
            (t.id.as_str(), t.kind, t.described),
            ("nightly", Kind::Other, false)
        );
    }

    #[test]
    fn a_task_named_by_id_wins_over_a_matching_one() {
        let f = Fixture::new()
            .project_file("[tasks.t]\nmatch = \"make\"\nkind = \"build\"\n")
            .global_file("[tasks.named]\nkind = \"check\"\n");
        assert_eq!(f.resolve("make", &id("named")).unwrap().kind, Kind::Check);
    }

    #[test]
    fn needs_or_on_flag_makes_it_described() {
        let f = Fixture::new();
        let needs = Overrides {
            needs: vec!["xcode".into()],
            ..Overrides::default()
        };
        let on = Overrides {
            on: Some("big".into()),
            ..Overrides::default()
        };
        assert!(f.resolve("make", &needs).unwrap().described);
        assert!(f.resolve("make", &on).unwrap().described);
        assert!(!f.resolve("make", &weight(2)).unwrap().described);
    }

    #[test]
    fn unknown_key_is_an_error_naming_the_file_and_key() {
        for toml in [
            "[tasks.t]\nmatch = \"make\"\nwieght = 2\n",
            "wieght = 2\n",
            "[copy]\nwieght = 2\n",
        ] {
            let project = Fixture::new().project_file(toml);
            let global = Fixture::new().global_file(toml);
            for (f, file) in [(project, "diwork.toml"), (global, "config.toml")] {
                let error = f.resolve("make", &Overrides::default()).unwrap_err();
                let message = format!("{error:#}");
                assert!(message.contains("wieght"), "{message}");
                assert!(message.contains(file), "{message}");
            }
        }
    }

    #[test]
    fn invalid_values_are_rejected_naming_the_file_and_key() {
        for (line, key) in [
            ("weight = 0", "weight"),
            ("weight_on = { small = 0 }", "weight_on"),
            ("timeout = \"soon\"", "timeout"),
            ("timeout = \"0s\"", "timeout"),
            ("kind = \"deploy\"", "deploy"),
            ("outputs = [\"/abs\"]", "outputs"),
            ("outputs = [\"a/../../b\"]", "outputs"),
            ("match = \"a[\"", "match"),
        ] {
            let f = Fixture::new().project_file(&format!("[tasks.t]\n{line}\n"));
            let error = f.resolve("make", &Overrides::default()).unwrap_err();
            let message = format!("{error:#}");
            assert!(message.contains(key), "{line}: {message}");
            assert!(message.contains("diwork.toml"), "{line}: {message}");
        }
    }

    #[test]
    fn zero_weight_flag_is_rejected() {
        assert!(Fixture::new().resolve("make", &weight(0)).is_err());
    }

    #[test]
    fn durations_are_seconds_minutes_or_hours() {
        for (text, seconds) in [("90s", 90), ("30m", 1800), ("2h", 7200)] {
            assert_eq!(parse_duration(text).unwrap(), Duration::from_secs(seconds));
        }
        for text in [
            "",
            "s",
            "10",
            "1d",
            "-1s",
            "+1s",
            "1.5h",
            "99999999999999999h",
        ] {
            assert!(parse_duration(text).is_err(), "{text}");
        }
    }
}

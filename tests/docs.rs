//! README.md and docs/configuration.md must be true: their examples are read with
//! the real loader, and no key may be missing or made up.

use std::collections::BTreeSet;

use diwork::config::{Overrides, load_runner, resolve};

const README: &str = include_str!("../README.md");
const CONFIGURATION: &str = include_str!("../docs/configuration.md");
const RUNNER: &str = include_str!("../src/config/runner.rs");
const TASKS: &str = include_str!("../src/config/tasks.rs");

/// The blocks of TOML with what follows `toml` at their beginning.
fn examples(document: &str) -> Vec<(&str, &str)> {
    let blocks = document.split("```").skip(1).step_by(2);
    blocks
        .filter_map(|block| {
            let (info, text) = block.split_once('\n').unwrap();
            Some((info.strip_prefix("toml")?.trim(), text))
        })
        .collect()
}

fn check(kind: &str, text: &str) {
    let root = tempfile::tempdir().unwrap();
    let file = |name: &str| root.path().join(name);
    let nowhere = file("none");
    let loaded = match kind {
        "runner" | "external" => {
            let needed = ["", "name = \"x\"\nslots = 1\n"][usize::from(kind == "external")];
            std::fs::write(file("runner.toml"), format!("{needed}{text}")).unwrap();
            load_runner(&file("runner.toml")).map(|_| ())
        }
        "project" | "config" => {
            std::fs::write(file("diwork.toml"), text).unwrap();
            let project = file("project");
            std::fs::create_dir(&project).unwrap();
            let (dir, global) = match kind {
                "project" => (root.path(), &nowhere),
                _ => (project.as_path(), &file("diwork.toml")),
            };
            resolve(dir, "true", &Overrides::default(), global).map(|_| ())
        }
        _ => panic!("what is {kind:?}?"),
    };
    loaded.unwrap_or_else(|e| panic!("{e:#}\n{text}"));
}

#[test]
fn readme_config_example_parses() {
    let examples = examples(README);
    let kinds: Vec<_> = examples.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(kinds, ["runner", "project"]);
    for (kind, text) in examples {
        check(kind, text);
    }
}

#[test]
fn every_configuration_example_parses() {
    let examples = examples(CONFIGURATION);
    assert!(examples.len() >= 5);
    for (kind, text) in examples {
        check(kind, text);
    }
}

/// The two files that explain what hides what must do what the text says.
#[test]
fn a_task_of_the_project_hides_a_global_one_as_described() {
    let (_, section) = CONFIGURATION.split_once("never a mixture").unwrap();
    let examples = examples(section);
    let [("config", global), ("project", project)] = examples[..] else {
        panic!("{examples:?}")
    };
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config.toml");
    std::fs::write(&config, global).unwrap();
    std::fs::write(root.path().join("diwork.toml"), project).unwrap();
    let task = |command| {
        let resolved = resolve(root.path(), command, &Overrides::default(), &config);
        resolved.unwrap().0
    };
    let (app, docs) = (task("make app"), task("make docs"));
    assert_eq!((app.weight, app.locks.len()), (4, 0));
    assert_eq!((docs.weight, docs.locks.len()), (6, 1));
}

/// The keys of a struct in the source, as serde has them.
fn keys<'a>(source: &'a str, name: &str) -> BTreeSet<&'a str> {
    let begin = format!("\nstruct {name} {{\n");
    let (_, body) = source.split_once(&begin).unwrap();
    let (body, _) = body.split_once("\n}\n").unwrap();
    let mut keys = BTreeSet::new();
    let mut renamed = None;
    for line in body.lines().map(str::trim) {
        if line.starts_with("//") {
            continue;
        }
        if line.starts_with("#[") {
            if let Some((_, rest)) = line.split_once("rename = \"") {
                renamed = rest.split('"').next();
            }
        } else if let Some((field, _)) = line.split_once(':') {
            keys.insert(renamed.take().unwrap_or(field));
        }
    }
    assert!(!keys.is_empty());
    keys
}

/// The part of the document below `heading`, up to the next one.
fn section(heading: &str) -> &'static str {
    let begin = format!("\n{heading}\n");
    let (_, rest) = CONFIGURATION.split_once(&begin).expect(heading);
    rest.split("\n##").next().unwrap()
}

/// The first column of the table with the header `Key`.
fn documented(heading: &str) -> BTreeSet<&'static str> {
    let (_, table) = section(heading).split_once("| Key |").expect(heading);
    let rows = table.lines().skip(2).take_while(|l| l.starts_with('|'));
    rows.map(|row| {
        let cells: Vec<_> = row.split(" | ").collect();
        assert!(cells.len() >= 4, "no type, default or meaning: {row}");
        cells[0].trim_start_matches("| ").trim_matches('`')
    })
    .collect()
}

#[test]
fn every_key_is_documented_and_none_is_made_up() {
    let examples: String = examples(CONFIGURATION).iter().map(|(_, t)| *t).collect();
    for (source, name, heading) in [
        (RUNNER, "RunnerFile", "## `runner.toml`"),
        (RUNNER, "ExternalFile", "## Programs outside of diwork"),
        (TASKS, "TasksFile", "## `diwork.toml` and `config.toml`"),
        (TASKS, "TaskFile", "### A task"),
        (TASKS, "CopyFile", "### Copy"),
    ] {
        let keys = keys(source, name);
        assert_eq!(documented(heading), keys, "{name}");
        for key in keys {
            let shown = examples.lines().any(|line| {
                line.starts_with(&format!("{key} = "))
                    || line.trim_matches(['[', ']']).split('.').next() == Some(key)
            });
            assert!(shown, "no example has {key}");
        }
    }
}

/// The anchors that GitHub makes of the headings.
fn anchors(text: &str) -> BTreeSet<String> {
    let headings = text.lines().filter(|l| l.starts_with('#'));
    let anchor = |line: &str| {
        let text = line.trim_start_matches('#').trim().to_lowercase();
        let kept = |c: &char| c.is_alphanumeric() || " -_".contains(*c);
        text.chars()
            .filter(kept)
            .collect::<String>()
            .replace(' ', "-")
    };
    headings.map(anchor).collect()
}

#[test]
fn links_between_the_documents_lead_somewhere() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let api = include_str!("../docs/api.md");
    for (dir, text) in [("", README), ("docs", CONFIGURATION), ("docs", api)] {
        for link in text.split("](").skip(1) {
            let link = link.split(')').next().unwrap();
            if link.starts_with("https://") {
                continue;
            }
            let (file, anchor) = link.split_once('#').unwrap_or((link, ""));
            let file = root.join(dir).join(file);
            assert!(file.exists(), "{link}");
            if !anchor.is_empty() {
                let text = match file.is_dir() {
                    true => text.to_string(),
                    false => std::fs::read_to_string(file).unwrap(),
                };
                assert!(anchors(&text).contains(anchor), "{link}");
            }
        }
    }
}

//! docs/api.md must be true: its examples are read with the real types.

use std::collections::BTreeSet;

use diwork::proto::{ClientRequest, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Deserializer, Value};

const API: &str = include_str!("../docs/api.md");

/// The examples: what follows `json` at the beginning of a block, and its messages.
fn examples() -> Vec<(&'static str, Value)> {
    examples_in(API)
}

fn examples_in(document: &'static str) -> Vec<(&'static str, Value)> {
    let mut examples = Vec::new();
    let mut blocks = document.split("```");
    // Text and blocks take turns.
    while let (Some(_), Some(block)) = (blocks.next(), blocks.next()) {
        let (info, text) = block.split_once('\n').unwrap();
        let Some(kind) = info.strip_prefix("json") else {
            continue;
        };
        for value in Deserializer::from_str(text).into_iter() {
            let value = value.unwrap_or_else(|e| panic!("{e}: {text}"));
            examples.push((kind.trim(), value));
        }
    }
    examples
}

/// Everything in `part` is in `whole` as well, so no field is made up.
fn contains(whole: &Value, part: &Value) -> bool {
    match (whole, part) {
        (Value::Object(whole), Value::Object(part)) => part
            .iter()
            .all(|(k, v)| whole.get(k).is_some_and(|w| contains(w, v))),
        (Value::Array(whole), Value::Array(part)) => {
            whole.len() == part.len() && whole.iter().zip(part).all(|(w, p)| contains(w, p))
        }
        _ => whole == part,
    }
}

fn is_real<T: Serialize + DeserializeOwned>(example: &Value) {
    let message: T =
        serde_json::from_value(example.clone()).unwrap_or_else(|e| panic!("{e}: {example}"));
    let sent = serde_json::to_value(&message).unwrap();
    assert!(contains(&sent, example), "{example}\n{sent}");
}

#[test]
fn every_example_is_a_real_message() {
    for (kind, example) in examples() {
        match kind {
            "request" => {
                assert_eq!(example["api"], 1, "{example}");
                is_real::<ClientRequest>(&example);
            }
            "response" | "event" => {
                is_real::<Response>(&example);
                assert_eq!(kind == "event", example.get("ts").is_some(), "{example}");
            }
            _ => panic!("what is {kind:?}?"),
        }
    }
}

#[test]
fn the_example_in_the_readme_is_real() {
    let readme = include_str!("../README.md");
    let (_, request) = readme.split_once("echo '").unwrap();
    let request = request.split('\'').next().unwrap();
    is_real::<ClientRequest>(&serde_json::from_str(request).unwrap());
    let examples = examples_in(readme);
    assert_eq!(examples.len(), 1);
    is_real::<Response>(&examples[0].1);
}

/// The names of the types of messages in the source of `name`, as serde has them.
fn variants(name: &str) -> BTreeSet<String> {
    let source = include_str!("../src/proto.rs");
    let (_, body) = source
        .split_once(&format!("pub enum {name} {{\n"))
        .unwrap_or_else(|| panic!("no {name}"));
    let (body, _) = body.split_once("\n}\n").unwrap();
    let mut names = BTreeSet::new();
    let mut renamed = None;
    for line in body.lines() {
        if let Some(name) = line.trim().strip_prefix("#[serde(rename = \"") {
            renamed = name.strip_suffix("\")]").map(String::from);
        }
        let variant = line.strip_prefix("    ").unwrap_or_default();
        if !variant.starts_with(|c: char| c.is_ascii_uppercase()) {
            continue;
        }
        let end = variant.find(|c: char| !c.is_alphanumeric()).unwrap();
        let mut snake = String::new();
        for (i, c) in variant[..end].char_indices() {
            if c.is_uppercase() && i > 0 {
                snake.push('_');
            }
            snake.push(c.to_ascii_lowercase());
        }
        names.insert(renamed.take().unwrap_or(snake));
    }
    names
}

#[test]
fn every_message_has_an_example() {
    let shown = |kinds: &[&str]| -> BTreeSet<String> {
        let examples = examples().into_iter().filter(|(k, _)| kinds.contains(k));
        examples
            .map(|(_, e)| e["type"].as_str().unwrap().to_string())
            .collect()
    };
    let mut requests = variants("Request");
    // Not public.
    assert!(requests.remove("runner_hello"));
    assert_eq!(shown(&["request"]), requests);
    let mut responses = variants("Response");
    // Has a type of its own.
    assert!(responses.remove("event"));
    assert_eq!(shown(&["response"]), responses);
    assert_eq!(shown(&["event"]), variants("EventBody"));
}

#[test]
fn every_error_code_is_explained() {
    let mut codes = BTreeSet::new();
    for source in [
        include_str!("../src/coordinator/server.rs"),
        include_str!("../src/coordinator/logs.rs"),
    ] {
        for call in source.split("error(").skip(1) {
            if let Some(rest) = call.trim_start().strip_prefix('"') {
                codes.insert(rest.split('"').next().unwrap());
            }
        }
    }
    assert!(codes.len() >= 11, "{codes:?}");
    for code in codes {
        assert!(API.contains(&format!("\n| `{code}` | ")), "{code}");
    }
}

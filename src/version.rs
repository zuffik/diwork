//! Which diwork this is, and what to say when a service runs another one.

use std::sync::OnceLock;

use crate::proto::Snapshot;

/// The version of this program. For tests, `DIWORK_TEST_VERSION` sets another one, but
/// never in a release build.
pub fn version() -> &'static str {
    static VERSION: OnceLock<String> = OnceLock::new();
    VERSION.get_or_init(|| {
        let is_test = cfg!(debug_assertions);
        let chosen = is_test.then(|| std::env::var("DIWORK_TEST_VERSION").ok());
        let chosen = chosen.flatten();
        let chosen = chosen.filter(|v| !v.is_empty());
        chosen.unwrap_or_else(|| env!("CARGO_PKG_VERSION").into())
    })
}

/// For a service at its start: says that it does not tell its real version.
pub fn say_if_chosen() {
    if version() != env!("CARGO_PKG_VERSION") {
        eprintln!(
            "diwork: DIWORK_TEST_VERSION is set: this claims to be {}",
            version()
        );
    }
}

/// Whether `a` was made before `b`. One that cannot be read counts as older.
pub fn is_older(a: &str, b: &str) -> bool {
    a != b && key(a) < key(b)
}

/// The numbers, whether it is a release, and the parts after `-` if it is not.
type Key<'a> = ([u64; 3], bool, Vec<(Option<u64>, &'a str)>);

/// Something that is ordered as versions are. A version before a release, like
/// `1.0.0-rc.2`, comes before that release.
fn key(version: &str) -> Option<Key<'_>> {
    let version = version.split('+').next()?;
    let (numbers, before) = match version.split_once('-') {
        Some((numbers, before)) => (numbers, Some(before)),
        None => (version, None),
    };
    let mut parts = numbers.split('.').map(|part| part.parse().ok());
    let numbers = [parts.next()??, parts.next()??, parts.next()??];
    if parts.next().is_some() {
        return None;
    }
    let before = before.into_iter().flat_map(|b| b.split('.'));
    let before: Vec<_> = before.map(|part| (part.parse().ok(), part)).collect();
    Some((numbers, before.is_empty(), before))
}

/// What to say when a service that runs now has another version than this program,
/// and how to solve it. `installed`: launchd takes care of the services.
pub fn mismatch(snapshot: &Snapshot, ours: &str, installed: bool) -> Option<String> {
    // Only an old one does not tell its version.
    let coordinator = snapshot.version.as_deref().unwrap_or("of unknown version");
    let (far, near): (Vec<_>, Vec<_>) = snapshot.runners.iter().partition(|r| r.remote);
    let runners = near.into_iter();
    let runners = runners.filter_map(|r| {
        let version = r.version.as_deref()?;
        Some((format!("the runner {}", r.name), version, true))
    });
    let services = std::iter::once(("the coordinator".to_string(), coordinator, false));
    let (behind, ahead): (Vec<_>, Vec<_>) = services
        .chain(runners)
        .filter(|(_, version, _)| *version != ours)
        .partition(|(_, version, _)| !is_older(ours, version));
    let list = |services: &[(String, &str, bool)]| {
        let each = services.iter().map(|(name, v, _)| format!("{name} is {v}"));
        each.collect::<Vec<_>>().join(", ")
    };
    let mut parts = Vec::new();
    if !behind.is_empty() {
        let remedy = match behind.iter().any(|(_, _, is_runner)| *is_runner) {
            _ if !installed => "start them again with this version",
            // It takes care of the coordinator as well.
            true => "to update: diwork runner install",
            false => "to update: diwork coordinator install",
        };
        parts.push(format!("{}, {remedy}", list(&behind)));
    }
    if !ahead.is_empty() {
        parts.push(format!(
            "{}, update this program, or look for a newer one with: which -a diwork",
            list(&ahead)
        ));
    }
    let far = far
        .iter()
        .filter_map(|r| Some((&r.name, r.version.as_deref()?)));
    for (name, version) in far.filter(|(_, version)| *version != ours) {
        let remedy = match is_older(ours, version) {
            true => "update this program",
            false => "to update, on that machine: diwork runner install",
        };
        parts.push(format!("the runner {name} is {version}, {remedy}"));
    }
    let text = format!("this is diwork {ours}, but {}", parts.join("; "));
    (!parts.is_empty()).then(|| text.replace(char::is_control, "\u{fffd}"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn versions_are_ordered_by_their_numbers() {
        let ordered = [
            "unknown",
            "0.0.9",
            "0.1.0-alpha",
            "0.1.0-rc.2",
            "0.1.0-rc.10",
            "0.1.0",
            "0.9.1",
            "0.10.0",
            "1.0.0",
        ];
        for (i, a) in ordered.iter().enumerate() {
            for (j, b) in ordered.iter().enumerate() {
                assert_eq!(is_older(a, b), i < j, "{a} {b}");
            }
        }
        assert!(!is_older("1.0.0+a", "1.0.0+b") && !is_older("1.0.0+b", "1.0.0+a"));
    }

    fn said(coordinator: Option<&str>, runner: Option<&str>) -> Option<String> {
        let mut snapshot = json!({"api": 1, "seq": 1, "runs": [], "runners": [
            {"name": "mac", "online": true, "slots": 8, "used": 0, "blocked": null, "external": []}]});
        if let Some(version) = coordinator {
            snapshot["version"] = json!(version);
        }
        if let Some(version) = runner {
            snapshot["runners"][0]["version"] = json!(version);
        }
        mismatch(&serde_json::from_value(snapshot).unwrap(), "0.2.0", true)
    }

    #[test]
    fn the_remedy_depends_on_who_is_behind() {
        assert_eq!(said(Some("0.2.0"), Some("0.2.0")), None);
        // It is not connected, so nothing is known about it.
        assert_eq!(said(Some("0.2.0"), None), None);
        for (coordinator, runner, expected) in [
            (
                Some("0.1.0"),
                Some("0.2.0"),
                "the coordinator is 0.1.0, to update: diwork coordinator install",
            ),
            (
                None,
                Some("0.2.0"),
                "the coordinator is of unknown version, to update: diwork coordinator install",
            ),
            (
                Some("0.2.0"),
                Some("0.1.0"),
                "the runner mac is 0.1.0, to update: diwork runner install",
            ),
            (
                Some("0.1.0"),
                Some("0.1.0"),
                "the coordinator is 0.1.0, the runner mac is 0.1.0, to update: \
                 diwork runner install",
            ),
            (
                Some("0.3.0"),
                Some("0.2.0"),
                "the coordinator is 0.3.0, update this program, or look for a newer one with: \
                 which -a diwork",
            ),
            (
                Some("0.3.0"),
                Some("0.1.0"),
                "the runner mac is 0.1.0, to update: diwork runner install; \
                 the coordinator is 0.3.0, update this program, or look for a newer one with: \
                 which -a diwork",
            ),
        ] {
            let expected = format!("this is diwork 0.2.0, but {expected}");
            assert_eq!(said(coordinator, runner), Some(expected));
        }
    }

    #[test]
    fn services_started_by_hand_are_not_to_be_installed() {
        let snapshot = json!({"api": 1, "seq": 1, "runs": [], "runners": []});
        let snapshot = serde_json::from_value(snapshot).unwrap();
        let said = mismatch(&snapshot, "0.2.0", false).unwrap();
        assert!(said.contains("start them again") && !said.contains("install"));
    }
}

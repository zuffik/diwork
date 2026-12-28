//! Which coding agent, if any, has started this command. Only a hint for people: agents say
//! it in different ways or not at all, and anybody can say it.

use std::collections::BTreeMap;

use crate::runner::procs::{self, Proc};

/// The file names of agents that are programs of their own.
const PROGRAMS: [(&str, &str); 6] = [
    ("claude", "claude"),
    ("codex", "codex"),
    ("opencode", "opencode"),
    ("gemini", "gemini"),
    ("copilot", "copilot"),
    ("cursor-agent", "cursor"),
];

/// What agents set for the commands that they run.
const VARIABLES: [(&str, &str); 6] = [
    ("CLAUDECODE", "claude"),
    ("CODEX_THREAD_ID", "codex"),
    ("CODEX_CI", "codex"),
    ("OPENCODE", "opencode"),
    ("GEMINI_CLI", "gemini"),
    ("CURSOR_AGENT", "cursor"),
];

/// Where agents say in which session a command runs.
const SESSIONS: [(&str, &str); 3] = [
    ("claude", "CLAUDE_CODE_SESSION_ID"),
    ("codex", "CODEX_THREAD_ID"),
    ("opencode", "OPENCODE_SESSION_ID"),
];

pub fn agent(env: &BTreeMap<String, String>) -> Option<String> {
    let procs = procs::all().unwrap_or_default();
    above(&procs, std::process::id() as i32)
        .map(Into::into)
        .or_else(|| said(env))
}

/// The session of this agent. There may be another one, of the agent that has started it.
pub fn session(agent: &str, env: &BTreeMap<String, String>) -> Option<String> {
    let (_, variable) = SESSIONS.iter().find(|(name, _)| *name == agent)?;
    let id = env.get(*variable)?;
    let is_plain = |c: char| c.is_ascii_alphanumeric() || "-_".contains(c);
    let is_id = !id.is_empty() && id.len() <= 128 && id.chars().all(is_plain);
    is_id.then(|| id.clone())
}

/// The nearest one above this process. An agent may have been started by another one, and
/// then has the variables of both.
fn above(procs: &[Proc], mut pid: i32) -> Option<&'static str> {
    // Not more steps than processes: what was read one after another may have a circle.
    for _ in procs {
        let proc = procs.iter().find(|p| p.pid == pid)?;
        if let Some((_, name)) = PROGRAMS.iter().find(|(exe, _)| *exe == proc.exe) {
            return Some(name);
        }
        pid = proc.ppid;
    }
    None
}

/// For agents that run in `node` or `python`, and commands that have lost their parent.
fn said(env: &BTreeMap<String, String>) -> Option<String> {
    let is_set = |name: &str| env.get(name).is_some_and(|v| !v.is_empty() && v != "0");
    // Meant for any agent, with its name and perhaps more, like `claude-code_2-1_agent`.
    if let Some(value) = env.get("AI_AGENT").filter(|v| is_name(v)) {
        let known = PROGRAMS.iter().find(|(_, name)| value.starts_with(name));
        return Some(known.map_or(value.as_str(), |(_, name)| name).into());
    }
    let (_, name) = VARIABLES.iter().find(|(variable, _)| is_set(variable))?;
    Some((*name).into())
}

/// Whether it can be shown as it is, and says more than yes.
fn is_name(value: &str) -> bool {
    let is_plain = |c: char| c.is_ascii_alphanumeric() || "-_.@/".contains(c);
    value.len() <= 64
        && value.starts_with(|c: char| c.is_ascii_alphabetic())
        && value.chars().all(is_plain)
        && value != "true"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn procs(list: &[(i32, i32, &str)]) -> Vec<Proc> {
        let proc = |(pid, ppid, exe): &(i32, i32, &str)| Proc {
            pid: *pid,
            ppid: *ppid,
            pgid: *pid,
            start: 1,
            exe: exe.to_string(),
            args: String::new(),
            cpu_cores: 0.0,
        };
        list.iter().map(proc).collect()
    }

    fn env(list: &[(&str, &str)]) -> BTreeMap<String, String> {
        let owned = |(k, v): &(&str, &str)| (k.to_string(), v.to_string());
        list.iter().map(owned).collect()
    }

    #[test]
    fn the_nearest_agent_above_counts() {
        let list = [(2, 1, "claude"), (3, 2, "zsh"), (4, 3, "codex")];
        let mut list = list.to_vec();
        list.extend([(5, 4, "bash"), (6, 5, "diwork"), (7, 3, "diwork")]);
        assert_eq!(above(&procs(&list), 6), Some("codex"));
        assert_eq!(above(&procs(&list), 7), Some("claude"));
        // The app of the same name, in which people have a terminal as well.
        let app = procs(&[(2, 1, "Claude"), (3, 2, "zsh"), (4, 3, "diwork")]);
        assert_eq!(above(&app, 4), None);
        let circle = procs(&[(2, 3, "zsh"), (3, 2, "zsh")]);
        assert_eq!(above(&circle, 3), None);
    }

    #[test]
    fn the_session_is_that_of_the_agent_itself() {
        let env = env(&[
            ("CLAUDE_CODE_SESSION_ID", "0b01497b-05a4"),
            ("OPENCODE_SESSION_ID", "ses_4fA"),
            ("CODEX_THREAD_ID", "a b"),
        ]);
        assert_eq!(session("claude", &env).as_deref(), Some("0b01497b-05a4"));
        assert_eq!(session("opencode", &env).as_deref(), Some("ses_4fA"));
        // Not one that can be shown, and none of another agent instead.
        assert_eq!(session("codex", &env), None);
        assert_eq!(session("gemini", &env), None);
    }

    #[test]
    fn otherwise_the_variables_say_it() {
        for (variables, expected) in [
            (vec![], None),
            (vec![("CLAUDECODE", "1")], Some("claude")),
            (vec![("CLAUDECODE", "")], None),
            (vec![("CODEX_THREAD_ID", "0199")], Some("codex")),
            // Settings of a person, who may use none of them now.
            (vec![("OPENCODE_ENABLE_EXA", "1")], None),
            (vec![("OPENCODE", "1")], Some("opencode")),
            (vec![("AI_AGENT", "claude-code_2-1_agent")], Some("claude")),
            (
                vec![("AI_AGENT", "helper"), ("OPENCODE", "1")],
                Some("helper"),
            ),
            (vec![("AI_AGENT", "1"), ("OPENCODE", "1")], Some("opencode")),
            (vec![("AI_AGENT", "a \u{1b}[31m")], None),
        ] {
            assert_eq!(said(&env(&variables)).as_deref(), expected, "{variables:?}");
        }
    }
}

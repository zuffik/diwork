//! Which processes belong to runs, and the slots that programs take by rules.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::config::{ExternalRule, When};
use crate::proto::{ExternalInfo, RunId};
use crate::runner::procs::Proc;

/// An external program keeps its slots this long after it was last seen, so
/// they do not flicker between the steps of a build.
const RELEASE_AFTER: Duration = Duration::from_secs(15);
/// A `busy` rule applies above this many cores...
const BUSY_CORES: f32 = 0.5;
/// ...held for this long.
const BUSY_FOR: Duration = Duration::from_secs(10);

/// What one look at the processes showed.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Observed {
    /// Programs outside diwork that take slots now, in the order of the rules.
    pub external: Vec<ExternalInfo>,
    /// For every tracked run, the slots its own processes would take by the rules.
    pub runs: BTreeMap<RunId, u32>,
    /// The locks of those rules, for the runs that have any.
    pub run_locks: BTreeMap<RunId, BTreeSet<String>>,
}

/// Tells the processes of diwork's runs from all others and counts both.
pub struct Tracker {
    rules: Vec<ExternalRule>,
    /// One per rule, in the same order.
    external: Vec<ExternalState>,
    runs: BTreeMap<RunId, Run>,
    /// Living processes of runs by pid, with their start time.
    owned: BTreeMap<i32, (u64, RunId)>,
    /// Executables of programs that never belong to a run.
    shared: Vec<String>,
    /// Living processes of these programs and what they started, by pid, with their
    /// start time and process group. Remembered, because the parent that shows it
    /// may end.
    apart: BTreeMap<i32, (u64, i32)>,
}

#[derive(Clone, Default)]
struct ExternalState {
    busy_since: Option<Instant>,
    /// `last_counted[i]` is when more than `i` instances were last counted.
    last_counted: Vec<Instant>,
}

struct Run {
    pid: i32,
    start: u64,
    /// Whether the process group `pid` is known to still be the one the run made.
    holds_group: bool,
    /// Nobody has looked since the runner before this one crashed, so only a
    /// known process in the group shows that it is still the same group.
    after_a_pause: bool,
    /// One per rule, in the same order.
    busy_since: Vec<Option<Instant>>,
}

type ByPid<'a> = HashMap<i32, &'a Proc>;
type Children<'a> = HashMap<i32, Vec<&'a Proc>>;

impl Tracker {
    pub fn new(rules: Vec<ExternalRule>) -> Self {
        Tracker {
            external: vec![ExternalState::default(); rules.len()],
            rules,
            runs: BTreeMap::new(),
            owned: BTreeMap::new(),
            shared: Vec::new(),
            apart: BTreeMap::new(),
        }
    }

    /// Processes with these executables, and what they start, never belong to a run.
    pub fn with_shared(mut self, names: &[String]) -> Self {
        self.shared = names.to_vec();
        self
    }

    /// Starts tracking a run by its main process and the process group with the
    /// same number. Call it before taking the first snapshot that can contain
    /// the run, or its processes count as external.
    pub fn add_run(&mut self, run: RunId, pid: i32, start: u64) {
        self.owned.insert(pid, (start, run.clone()));
        self.runs.insert(
            run,
            Run {
                pid,
                start,
                holds_group: pid > 1,
                after_a_pause: false,
                busy_since: vec![None; self.rules.len()],
            },
        );
    }

    /// Goes on tracking a run that was tracked before a pause of any length, with
    /// the processes known then: its own and the shared ones in its group. Those that
    /// got a pid of theirs since do not count.
    pub fn resume_run(
        &mut self,
        run: RunId,
        pid: i32,
        start: u64,
        owned: &[(i32, u64)],
        shared: &[(i32, u64)],
    ) {
        let in_group = |&(shared, start): &(i32, u64)| (shared, (start, pid));
        self.apart.extend(shared.iter().map(in_group));
        self.add_run(run.clone(), pid, start);
        for &(pid, start) in owned {
            self.owned.insert(pid, (start, run.clone()));
        }
        if let Some(run) = self.runs.get_mut(&run) {
            run.after_a_pause = true;
        }
    }

    /// Stops tracking a run. What is left of it counts as external from now on.
    pub fn remove_run(&mut self, run: &str) {
        self.runs.remove(run);
        self.owned.retain(|_, (_, owner)| owner != run);
    }

    /// The living processes of a run as of the last update: pid and start time.
    pub fn owned(&self, run: &str) -> Vec<(i32, u64)> {
        self.owned
            .iter()
            .filter(|(_, (_, owner))| owner == run)
            .map(|(pid, (start, _))| (*pid, *start))
            .collect()
    }

    /// The living shared processes in the process group of a run as of the last
    /// update: pid and start time. Others never look like processes of the run.
    pub fn shared(&self, run: &str) -> Vec<(i32, u64)> {
        let Some(run) = self.runs.get(run) else {
            return Vec::new();
        };
        self.apart
            .iter()
            .filter(|(_, (_, group))| *group == run.pid)
            .map(|(pid, (start, _))| (*pid, *start))
            .collect()
    }

    /// Takes a new snapshot into account. Ownership and slots are as of `now`.
    pub fn update(&mut self, procs: &[Proc], now: Instant) -> Observed {
        let by_pid: ByPid = procs.iter().map(|p| (p.pid, p)).collect();
        self.update_owned(procs, &by_pid);

        let mut outside = Vec::new();
        let mut inside: HashMap<&str, Vec<&Proc>> = HashMap::new();
        for p in procs {
            match self.owned.get(&p.pid) {
                Some((_, run)) => inside.entry(run).or_default().push(p),
                None => outside.push(p),
            }
        }

        let mut seen = Observed::default();
        for (rule, state) in self.rules.iter().zip(&mut self.external) {
            let count = instances(rule, &outside, &by_pid, &mut state.busy_since, now);
            let held = state.hold(count, now);
            if held > 0 {
                seen.external.push(ExternalInfo {
                    name: rule.name.clone(),
                    slots: rule.slots.saturating_mul(held),
                    block_from: rule.block_from,
                    locks: rule.locks.clone(),
                });
            }
        }
        for (id, run) in &mut self.runs {
            let members = inside.get(id.as_str()).map_or(&[][..], Vec::as_slice);
            let mut weight = 0u32;
            let mut locks = BTreeSet::new();
            for (rule, busy_since) in self.rules.iter().zip(&mut run.busy_since) {
                let count = instances(rule, members, &by_pid, busy_since, now);
                weight = weight.saturating_add(rule.slots.saturating_mul(count));
                if count > 0 {
                    locks.extend(rule.locks.iter().cloned());
                }
            }
            seen.runs.insert(id.clone(), weight);
            if !locks.is_empty() {
                seen.run_locks.insert(id.clone(), locks);
            }
        }
        seen
    }

    /// Forgets processes that are gone and adds new ones that belong to a run.
    fn update_owned(&mut self, procs: &[Proc], by_pid: &ByPid) {
        let alive = |pid: i32, start: u64| by_pid.get(&pid).is_some_and(|p| p.start == start);
        self.owned.retain(|pid, (start, _)| alive(*pid, *start));
        self.apart.retain(|pid, (start, _)| alive(*pid, *start));
        let children = children(procs, by_pid);
        if !self.shared.is_empty() || !self.apart.is_empty() {
            // Also when a shared program started this runner.
            let is_main = |p: &Proc| {
                let mut runs = self.runs.values();
                runs.any(|run| (run.pid, run.start) == (p.pid, p.start))
            };
            add_shared(procs, &children, &self.shared, &mut self.apart, is_main);
            // One may have become shared since the last look.
            self.owned.retain(|pid, _| !self.apart.contains_key(pid));
        }

        for (id, run) in &mut self.runs {
            if std::mem::take(&mut run.after_a_pause) {
                let known = |p: &Proc| self.owned.get(&p.pid).is_some_and(|(_, r)| r == id);
                run.holds_group &= procs.iter().any(|p| p.pgid == run.pid && known(p));
            }
            if alive(run.pid, run.start) {
                // Again, in case the last snapshot was older than the run.
                if !self.apart.contains_key(&run.pid) {
                    self.owned.insert(run.pid, (run.start, id.clone()));
                }
                run.holds_group = run.pid > 1;
            } else {
                // A pid is not given out while a process group has its number. So
                // the group is still ours unless it was empty in between, or
                // another process with that pid shows that it was. This assumes
                // that updates never pause for long while a run is tracked: in a
                // long pause the group could end, and its number be given to a
                // new group whose first process has ended again as well.
                run.holds_group = run.holds_group
                    && !by_pid.contains_key(&run.pid)
                    && procs.iter().any(|p| p.pgid == run.pid);
            }
        }

        let groups: HashMap<i32, &RunId> = self
            .runs
            .iter()
            .filter(|(_, run)| run.holds_group)
            .map(|(id, run)| (run.pid, id))
            .collect();
        for p in procs.iter().filter(|p| !self.apart.contains_key(&p.pid)) {
            if let Some(id) = groups.get(&p.pgid) {
                self.owned
                    .entry(p.pid)
                    .or_insert_with(|| (p.start, (*id).clone()));
            }
        }

        let mut to_visit: Vec<i32> = self.owned.keys().copied().collect();
        while let Some(pid) = to_visit.pop() {
            let id = self.owned[&pid].1.clone();
            for child in children.get(&pid).into_iter().flatten() {
                if self.apart.contains_key(&child.pid) {
                    continue;
                }
                if let Entry::Vacant(entry) = self.owned.entry(child.pid) {
                    entry.insert((child.start, id.clone()));
                    to_visit.push(child.pid);
                }
            }
        }
    }
}

impl ExternalState {
    /// How many instances take slots when `count` of them run now.
    fn hold(&mut self, count: u32, now: Instant) -> u32 {
        let count = count as usize;
        if self.last_counted.len() < count {
            self.last_counted.resize(count, now);
        }
        self.last_counted[..count].fill(now);
        self.last_counted
            .retain(|last| now.duration_since(*last) < RELEASE_AFTER);
        self.last_counted.len() as u32
    }
}

/// How many times a rule applies to `members`, the processes of one run or all
/// those outside runs. At most once, unless the rule counts every instance.
fn instances(
    rule: &ExternalRule,
    members: &[&Proc],
    by_pid: &ByPid,
    busy_since: &mut Option<Instant>,
    now: Instant,
) -> u32 {
    let matching: HashSet<i32> = members
        .iter()
        .filter(|p| matches(rule, p))
        .map(|p| p.pid)
        .collect();
    let below_matching = |p: &Proc| ancestors(p, by_pid).any(|a| matching.contains(&a.pid));

    if rule.when == When::Busy {
        let cores: f32 = members
            .iter()
            .filter(|p| p.cpu_cores > 0.0)
            .filter(|p| matching.contains(&p.pid) || below_matching(p))
            .map(|p| p.cpu_cores)
            .sum();
        if cores <= BUSY_CORES {
            *busy_since = None;
            return 0;
        }
        let since = *busy_since.get_or_insert(now);
        if now.duration_since(since) < BUSY_FOR {
            return 0;
        }
    }
    if rule.per_instance {
        let top = members
            .iter()
            .filter(|p| matching.contains(&p.pid) && !below_matching(p));
        top.count() as u32
    } else {
        u32::from(!matching.is_empty())
    }
}

fn matches(rule: &ExternalRule, p: &Proc) -> bool {
    rule.process.contains(&p.exe)
        && rule
            .args_contain
            .as_ref()
            .is_none_or(|text| p.args.contains(text))
}

/// Which of `procs` are shared programs or were started by one, seen from a run with
/// this main process. `known` are those found earlier.
pub(crate) fn shared_among(
    procs: &[Proc],
    names: &[String],
    known: &[(i32, u64)],
    main: (i32, u64),
) -> HashSet<i32> {
    let by_pid: ByPid = procs.iter().map(|p| (p.pid, p)).collect();
    let mut apart = BTreeMap::new();
    for (pid, start) in known {
        if by_pid.get(pid).is_some_and(|p| p.start == *start) {
            apart.insert(*pid, (*start, 0));
        }
    }
    let children = children(procs, &by_pid);
    let is_main = |p: &Proc| (p.pid, p.start) == main;
    add_shared(procs, &children, names, &mut apart, is_main);
    apart.into_keys().collect()
}

/// Adds the processes with one of `names`, and all that those in `apart` started. The
/// main process of a run belongs to its run whoever started the runner, unless it is
/// a shared program itself.
fn add_shared(
    procs: &[Proc],
    children: &Children,
    names: &[String],
    apart: &mut BTreeMap<i32, (u64, i32)>,
    is_main: impl Fn(&Proc) -> bool,
) {
    for p in procs {
        if names.contains(&p.exe) || apart.contains_key(&p.pid) {
            // A process may change its group.
            apart.insert(p.pid, (p.start, p.pgid));
        }
    }
    let mut to_visit: Vec<i32> = apart.keys().copied().collect();
    while let Some(pid) = to_visit.pop() {
        for child in children.get(&pid).into_iter().flatten() {
            if !is_main(child)
                && let Entry::Vacant(entry) = apart.entry(child.pid)
            {
                entry.insert((child.start, child.pgid));
                to_visit.push(child.pid);
            }
        }
    }
}

fn children<'a>(procs: &'a [Proc], by_pid: &ByPid) -> Children<'a> {
    let mut children = Children::new();
    for p in procs {
        if let Some(parent) = parent(p, by_pid) {
            children.entry(parent.pid).or_default().push(p);
        }
    }
    children
}

/// The parent of a process. A "parent" that started later only got the pid of
/// the real one while the snapshot was being taken.
fn parent<'a>(p: &Proc, by_pid: &ByPid<'a>) -> Option<&'a Proc> {
    by_pid
        .get(&p.ppid)
        .copied()
        .filter(|parent| parent.pid != p.pid && parent.start <= p.start)
}

fn ancestors<'a>(p: &Proc, by_pid: &ByPid<'a>) -> impl Iterator<Item = &'a Proc> {
    // The limit ends a loop of parents, which an inexact snapshot could contain.
    std::iter::successors(parent(p, by_pid), |p| parent(p, by_pid)).take(by_pid.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proc(pid: i32, ppid: i32, exe: &str) -> Proc {
        Proc {
            pid,
            ppid,
            pgid: pid,
            start: pid as u64 * 1000,
            exe: exe.into(),
            args: String::new(),
            cpu_cores: 0.0,
        }
    }

    fn rule(name: &str, process: &str, slots: u32) -> ExternalRule {
        ExternalRule {
            name: name.into(),
            process: vec![process.into()],
            args_contain: None,
            slots,
            when: When::Running,
            block_from: None,
            per_instance: false,
            locks: BTreeSet::new(),
        }
    }

    fn locking(lock: &str, rule: ExternalRule) -> ExternalRule {
        ExternalRule {
            locks: [lock.into()].into(),
            ..rule
        }
    }

    fn slots(seen: &Observed) -> Vec<(&str, u32)> {
        seen.external
            .iter()
            .map(|e| (e.name.as_str(), e.slots))
            .collect()
    }

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    /// A tracker of run `r` whose main process is 100.
    fn with_run(rules: Vec<ExternalRule>) -> Tracker {
        let mut tracker = Tracker::new(rules);
        tracker.add_run("r".into(), 100, 100_000);
        tracker
    }

    fn owned_pids(tracker: &Tracker) -> Vec<i32> {
        tracker.owned("r").into_iter().map(|(pid, _)| pid).collect()
    }

    #[test]
    fn rule_counts_once_for_many_processes() {
        let mut r = rule("editor", "Editor", 3);
        r.block_from = Some(4);
        let mut tracker = Tracker::new(vec![r]);
        let procs = [
            proc(10, 1, "Editor"),
            proc(11, 1, "Editor"),
            proc(12, 10, "Editor"),
        ];
        assert_eq!(
            tracker.update(&procs, Instant::now()).external,
            [ExternalInfo {
                name: "editor".into(),
                slots: 3,
                block_from: Some(4),
                locks: BTreeSet::new(),
            }]
        );
    }

    #[test]
    fn per_instance_counts_each_but_not_its_descendants_with_the_same_rule() {
        let mut r = rule("compiler", "cc", 2);
        r.per_instance = true;
        let mut tracker = Tracker::new(vec![r]);
        let procs = [
            proc(10, 1, "cc"),
            proc(11, 10, "sh"),
            proc(12, 11, "cc"),
            proc(20, 1, "cc"),
        ];
        let seen = tracker.update(&procs, Instant::now());
        assert_eq!(slots(&seen), [("compiler", 4)]);
    }

    #[test]
    fn exact_name_ignores_npm_exec_xcodebuildmcp() {
        let mut tracker = Tracker::new(vec![rule("xcode", "xcodebuild", 4)]);
        let mut npm = proc(10, 1, "node");
        npm.args = "npm exec xcodebuildmcp".into();
        let procs = [npm, proc(11, 1, "xcodebuildmcp"), proc(12, 1, "Xcodebuild")];
        let seen = tracker.update(&procs, Instant::now());
        assert_eq!(slots(&seen), []);
    }

    #[test]
    fn args_contain_distinguishes_dotnet_programs() {
        let mut r = rule("build tool", "dotnet", 4);
        r.args_contain = Some("BuildTool.dll".into());
        let mut tracker = Tracker::new(vec![r]);
        let now = Instant::now();
        let mut server = proc(10, 1, "dotnet");
        server.args = "dotnet Server.dll".into();
        assert_eq!(slots(&tracker.update(&[server.clone()], now)), []);
        let mut build = proc(11, 1, "dotnet");
        build.args = "dotnet BuildTool.dll all".into();
        let seen = tracker.update(&[server, build], now);
        assert_eq!(slots(&seen), [("build tool", 4)]);
    }

    #[test]
    fn build_started_inside_the_editor_adds_to_the_editor() {
        let mut tracker = Tracker::new(vec![rule("editor", "Editor", 3), rule("build", "make", 4)]);
        let procs = [proc(10, 1, "Editor"), proc(11, 10, "make")];
        let seen = tracker.update(&procs, Instant::now());
        assert_eq!(slots(&seen), [("editor", 3), ("build", 4)]);
    }

    #[test]
    fn own_descendants_are_not_external_even_after_reparenting() {
        let mut tracker = with_run(vec![rule("build", "make", 4)]);
        let now = Instant::now();
        // Each has its own process group, so only descent can tell.
        let all = [
            proc(100, 1, "sh"),
            proc(101, 100, "sh"),
            proc(102, 101, "make"),
        ];
        assert_eq!(slots(&tracker.update(&all, now)), []);
        assert_eq!(
            tracker.owned("r"),
            [(100, 100_000), (101, 101_000), (102, 102_000)]
        );

        let orphan = proc(102, 1, "make");
        let new_child = proc(103, 102, "make");
        let seen = tracker.update(&[orphan, new_child], now + secs(2));
        assert_eq!(slots(&seen), []);
        assert_eq!(owned_pids(&tracker), [102, 103]);
    }

    #[test]
    fn observed_weight_is_the_sum_of_rules_inside_the_run() {
        let mut each = rule("compiler", "cc", 1);
        each.per_instance = true;
        let mut tracker = with_run(vec![rule("build", "make", 4), each]);
        let procs = [
            proc(100, 1, "make"),
            proc(101, 100, "cc"),
            proc(102, 100, "cc"),
            proc(200, 1, "cc"),
        ];
        let now = Instant::now();
        let seen = tracker.update(&procs, now);
        assert_eq!(seen.runs, BTreeMap::from([("r".to_string(), 6)]));
        assert_eq!(slots(&seen), [("compiler", 1)]);

        // No 15 s release inside a run.
        let seen = tracker.update(&[proc(100, 1, "sh")], now + secs(2));
        assert_eq!(seen.runs, BTreeMap::from([("r".to_string(), 0)]));
    }

    #[test]
    fn reused_pid_with_a_new_start_time_is_not_owned() {
        let mut tracker = with_run(vec![rule("build", "make", 4)]);
        let now = Instant::now();
        tracker.update(&[proc(100, 1, "sh"), proc(101, 100, "make")], now);

        let mut main = proc(100, 1, "make");
        main.start = 900_000;
        let mut child = proc(101, 100, "make");
        child.start = 901_000;
        let mut same_group = proc(102, 1, "make");
        same_group.start = 902_000;
        same_group.pgid = 100;
        let seen = tracker.update(&[main, child, same_group], now + secs(2));
        assert_eq!(tracker.owned("r"), []);
        assert_eq!(slots(&seen), [("build", 4)]);
        assert_eq!(seen.runs["r"], 0);
    }

    #[test]
    fn a_child_older_than_its_parent_is_not_a_child() {
        // The parent died and a process of the run got its pid during the snapshot.
        let mut tracker = with_run(vec![]);
        let mut foreign = proc(50, 100, "sh");
        foreign.start = 99_999;
        tracker.update(&[proc(100, 1, "sh"), foreign], Instant::now());
        assert_eq!(owned_pids(&tracker), [100]);
    }

    #[test]
    fn the_process_group_belongs_to_the_run_after_its_main_process_ends() {
        let mut tracker = with_run(vec![]);
        let now = Instant::now();
        tracker.update(&[proc(100, 1, "sh")], now);
        // Started and orphaned between two updates.
        let mut left = proc(105, 1, "server");
        left.pgid = 100;
        tracker.update(&[left], now + secs(2));
        assert_eq!(owned_pids(&tracker), [105]);
    }

    #[test]
    fn an_emptied_process_group_is_not_trusted_again() {
        let mut tracker = with_run(vec![]);
        let now = Instant::now();
        tracker.update(&[proc(100, 1, "sh")], now);
        tracker.update(&[], now + secs(2));
        let mut foreign = proc(105, 1, "server");
        foreign.pgid = 100;
        tracker.update(&[foreign], now + secs(4));
        assert!(owned_pids(&tracker).is_empty());
    }

    /// A run whose main process was 100, resumed with these known processes.
    fn resumed(owned: &[(i32, u64)]) -> Tracker {
        let mut tracker = Tracker::new(vec![]);
        tracker.resume_run("r".into(), 100, 100_000, owned, &[]);
        tracker
    }

    #[test]
    fn after_a_pause_children_and_the_group_of_known_processes_are_found() {
        let mut tracker = resumed(&[(100, 100_000), (105, 105_000), (106, 106_000)]);
        let in_group = |pid: i32, ppid: i32| Proc {
            pgid: 100,
            ..proc(pid, ppid, "sh")
        };
        // The main process has ended, 110 started and lost its parent, 111 left
        // the group and 106 is somebody else by now.
        let mut other = proc(106, 1, "sh");
        other.start += 1;
        let child_of_other = proc(112, 106, "sh");
        let procs = [in_group(105, 1), in_group(110, 1), proc(111, 105, "sh")];
        let procs = [&procs[..], &[other, child_of_other]].concat();
        let now = Instant::now();
        tracker.update(&procs, now);
        assert_eq!(owned_pids(&tracker), [105, 110, 111]);
        // From now on somebody looks, so it is still the same group.
        tracker.update(&[in_group(113, 1)], now + secs(1));
        assert_eq!(owned_pids(&tracker), [113]);
    }

    #[test]
    fn after_a_pause_a_group_without_a_known_process_is_foreign() {
        let mut tracker = resumed(&[(100, 100_000), (105, 105_000)]);
        let mut foreign = proc(110, 1, "sh");
        foreign.pgid = 100;
        let now = Instant::now();
        tracker.update(&[foreign.clone(), proc(105, 1, "sh")], now);
        assert_eq!(owned_pids(&tracker), [105]);
        tracker.update(&[foreign], now + secs(1));
        assert!(owned_pids(&tracker).is_empty());
    }

    #[test]
    fn a_main_process_in_a_foreign_group_does_not_claim_that_group() {
        let mut tracker = with_run(vec![]);
        let mut main = proc(100, 7, "sh");
        main.pgid = 7;
        let mut neighbour = proc(8, 7, "sh");
        neighbour.pgid = 7;
        tracker.update(&[proc(7, 1, "sh"), neighbour, main], Instant::now());
        assert_eq!(owned_pids(&tracker), [100]);
    }

    #[test]
    fn a_removed_run_owns_nothing() {
        let mut tracker = with_run(vec![rule("build", "make", 4)]);
        let now = Instant::now();
        let procs = [proc(100, 1, "make")];
        assert_eq!(slots(&tracker.update(&procs, now)), []);
        tracker.remove_run("r");
        assert_eq!(tracker.owned("r"), []);
        let seen = tracker.update(&procs, now);
        assert_eq!(slots(&seen), [("build", 4)]);
        assert!(seen.runs.is_empty());
    }

    #[test]
    fn slots_are_released_15s_after_the_process_disappears() {
        let mut tracker = Tracker::new(vec![rule("build", "make", 4)]);
        let now = Instant::now();
        tracker.update(&[proc(10, 1, "make")], now);
        let seen = tracker.update(&[], now + secs(14));
        assert_eq!(slots(&seen), [("build", 4)]);
        assert_eq!(slots(&tracker.update(&[], now + secs(15))), []);
    }

    #[test]
    fn a_program_holds_its_locks_exactly_as_long_as_its_slots() {
        let mut busy = locking("disk", rule("indexer", "indexer", 2));
        busy.when = When::Busy;
        let mut tracker = Tracker::new(vec![locking("port", rule("server", "server", 1)), busy]);
        let now = Instant::now();
        let mut indexer = proc(11, 1, "indexer");
        indexer.cpu_cores = 1.0;
        let both = [proc(10, 1, "server"), indexer];
        let mut locks = |procs: &[Proc], at| {
            let seen = tracker.update(procs, now + secs(at)).external;
            seen.into_iter().flat_map(|e| e.locks).collect::<Vec<_>>()
        };
        assert_eq!(locks(&both, 0), ["port"]);
        assert_eq!(locks(&both, 10), ["port", "disk"]);
        assert_eq!(locks(&[], 24), ["port", "disk"]);
        assert!(locks(&[], 25).is_empty());
    }

    #[test]
    fn a_run_holds_the_locks_of_the_rules_that_match_inside_of_it_while_they_do() {
        let mut tracker = with_run(vec![
            locking("studio", rule("editor", "Editor", 3)),
            locking("port", rule("server", "server", 1)),
        ]);
        let now = Instant::now();
        let inside = [proc(100, 1, "sh"), proc(101, 100, "Editor")];
        let seen = tracker.update(&inside, now);
        let studio = BTreeSet::from(["studio".to_string()]);
        assert_eq!(seen.run_locks, BTreeMap::from([("r".to_string(), studio)]));
        assert!(seen.external.is_empty());
        // Like the slots, at once.
        let seen = tracker.update(&inside[..1], now + secs(2));
        assert!(seen.run_locks.is_empty());
    }

    #[test]
    fn instances_are_released_one_by_one() {
        let mut r = rule("compiler", "cc", 2);
        r.per_instance = true;
        let mut tracker = Tracker::new(vec![r]);
        let now = Instant::now();
        let one = proc(10, 1, "cc");
        tracker.update(&[one.clone(), proc(11, 1, "cc")], now);
        let one = [one];
        assert_eq!(
            slots(&tracker.update(&one, now + secs(10))),
            [("compiler", 4)]
        );
        assert_eq!(
            slots(&tracker.update(&one, now + secs(15))),
            [("compiler", 2)]
        );
        assert_eq!(
            slots(&tracker.update(&[], now + secs(29))),
            [("compiler", 2)]
        );
        assert_eq!(slots(&tracker.update(&[], now + secs(30))), []);
    }

    #[test]
    fn busy_needs_ten_seconds_over_half_a_core() {
        let mut r = rule("indexer", "indexer", 2);
        r.when = When::Busy;
        let mut tracker = Tracker::new(vec![r]);
        let now = Instant::now();
        // The program itself is idle, its helpers work.
        let procs = |cores: f32| {
            let mut a = proc(11, 10, "helper");
            let mut b = proc(12, 11, "helper");
            a.cpu_cores = cores / 2.0;
            b.cpu_cores = cores / 2.0;
            let mut other = proc(20, 1, "helper");
            other.cpu_cores = 4.0;
            [proc(10, 1, "indexer"), a, b, other]
        };
        for (at, cores, expected) in [
            (0, 0.6, 0),
            (8, 0.6, 0),
            (9, 0.5, 0), // exactly half a core is not enough and starts over
            (10, 0.6, 0),
            (19, 0.6, 0),
            (20, 0.6, 2),
            (22, 0.0, 2), // calm again, released like a program that ended
            (34, 0.0, 2),
            (35, 0.0, 0),
        ] {
            let seen = tracker.update(&procs(cores), now + secs(at));
            let total: u32 = seen.external.iter().map(|e| e.slots).sum();
            assert_eq!(total, expected, "at {at} s");
        }
    }

    #[test]
    fn work_of_a_run_does_not_make_an_outside_program_busy() {
        let mut r = rule("terminal", "Terminal", 1);
        r.when = When::Busy;
        let mut tracker = with_run(vec![r]);
        let now = Instant::now();
        let mut main = proc(100, 10, "sh");
        main.cpu_cores = 3.0;
        let procs = [proc(10, 1, "Terminal"), main];
        for at in [0, 10, 20] {
            assert_eq!(slots(&tracker.update(&procs, now + secs(at))), []);
        }
    }

    /// Like `with_run`, but `server` is shared.
    fn with_server(rules: Vec<ExternalRule>) -> Tracker {
        with_run(rules).with_shared(&["server".into()])
    }

    /// In the process group of the run.
    fn member(pid: i32, ppid: i32, exe: &str) -> Proc {
        Proc {
            pgid: 100,
            ..proc(pid, ppid, exe)
        }
    }

    #[test]
    fn a_shared_program_and_what_it_started_never_belong_to_a_run() {
        let mut tracker = with_server(vec![rule("worker", "worker", 2)]);
        let now = Instant::now();
        let all = [
            member(100, 1, "bash"),
            member(101, 100, "server"),
            member(102, 101, "worker"),
            member(103, 102, "sh"),
            member(104, 100, "Server"),
            proc(105, 100, "server"),
            proc(106, 105, "sh"),
        ];
        let seen = tracker.update(&all, now);
        assert_eq!(owned_pids(&tracker), [100, 104]);
        assert_eq!(slots(&seen), [("worker", 2)]);
        assert_eq!(seen.runs["r"], 0);
        assert_eq!(
            tracker.shared("r"),
            [(101, 101_000), (102, 102_000), (103, 103_000)]
        );
        // Nothing shows it any more, except that it was seen before.
        let left = [all[0].clone(), member(102, 1, "worker"), all[4].clone()];
        tracker.update(&left, now);
        assert_eq!(owned_pids(&tracker), [100, 104]);
        assert_eq!(tracker.shared("r"), [(102, 102_000)]);
        // Another process with the number of the old one.
        let mut other = member(102, 100, "sh");
        other.start += 1;
        tracker.update(&[all[0].clone(), other], now);
        assert_eq!(owned_pids(&tracker), [100, 102]);
    }

    #[test]
    fn a_process_that_becomes_a_shared_program_leaves_the_run() {
        let mut tracker = with_server(Vec::new());
        let now = Instant::now();
        let before = [
            member(100, 1, "bash"),
            member(101, 100, "bash"),
            member(102, 101, "sh"),
        ];
        tracker.update(&before, now);
        assert_eq!(owned_pids(&tracker), [100, 101, 102]);
        let after = [
            before[0].clone(),
            member(101, 100, "server"),
            before[2].clone(),
        ];
        tracker.update(&after, now);
        assert_eq!(owned_pids(&tracker), [100]);
        // Even the first one.
        tracker.update(&[member(100, 1, "server"), before[1].clone()], now);
        assert!(owned_pids(&tracker).is_empty());
    }

    #[test]
    fn a_run_is_a_run_also_when_a_shared_program_started_the_runner() {
        let mut tracker = with_server(Vec::new());
        let all = [
            proc(10, 1, "server"),
            proc(11, 10, "diwork"),
            member(100, 11, "bash"),
            member(101, 100, "sh"),
        ];
        tracker.update(&all, Instant::now());
        assert_eq!(owned_pids(&tracker), [100, 101]);
    }

    #[test]
    fn what_was_shared_before_a_crash_still_is() {
        let mut tracker = Tracker::new(Vec::new()).with_shared(&["server".into()]);
        let owned = [(100, 100_000)];
        tracker.resume_run("r".into(), 100, 100_000, &owned, &[(102, 102_000)]);
        let left = [
            member(100, 1, "bash"),
            member(102, 1, "worker"),
            member(103, 1, "sh"),
        ];
        tracker.update(&left, Instant::now());
        assert_eq!(owned_pids(&tracker), [100, 103]);
        assert_eq!(tracker.shared("r"), [(102, 102_000)]);
    }
}

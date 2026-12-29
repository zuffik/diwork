//! Decides which queued run starts where. Pure: it only looks at its arguments.

use std::cmp::{Ordering, Reverse};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use crate::config::TaskSpec;
use crate::proto::{ExternalInfo, Pressure, RunId};

/// A run that has waited this long for slots alone gets them held.
const HOLD_AFTER: Duration = Duration::from_secs(5 * 60);

/// Why nothing starts on a runner while the installer replaces or removes it.
pub const HELD: &str = "diwork is being updated or removed there";

#[derive(Debug, Clone, PartialEq)]
pub struct RunnerView {
    pub name: String,
    pub online: bool,
    pub draining: bool,
    /// Its diwork is being replaced, see `HELD`.
    pub held: bool,
    pub slots: u32,
    pub priority: i32,
    pub capabilities: BTreeSet<String>,
    pub external: Vec<ExternalInfo>,
    pub pressure: Pressure,
    pub load_high: bool,
    pub start_on_memory_warning: bool,
    /// On another machine than the coordinator, so a run needs a copy there.
    pub remote: bool,
    /// Sequence number of the last assignment to this runner.
    pub last_assigned: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Queued {
    pub run: RunId,
    /// Name of the machine `dir` is on.
    pub origin: String,
    pub dir: PathBuf,
    pub task: TaskSpec,
    /// Ignore slots, pressure, load and `block_from`.
    pub force: bool,
    pub waited: Duration,
    /// Its directory can be copied to another machine.
    pub can_move: bool,
}

/// A run that holds its slots, directory and locks.
#[derive(Debug, Clone, PartialEq)]
pub struct Active {
    pub run: RunId,
    pub runner: String,
    pub origin: String,
    pub dir: PathBuf,
    /// The assigned weight, or what the run was seen to take if that is more.
    pub weight: u32,
    pub locks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Assign {
        runner: String,
        /// Weight on that runner.
        weight: u32,
    },
    Wait {
        reason: String,
    },
    /// No known runner can ever take the run.
    Reject {
        reason: String,
    },
}

/// Slots taken on `r` by active runs and by programs outside diwork.
/// Can be more than the runner has.
pub fn used(r: &RunnerView, active: &[Active]) -> u32 {
    active
        .iter()
        .filter(|a| a.runner == r.name)
        .map(|a| a.weight)
        .fold(external_slots(r), u32::saturating_add)
}

/// Why the state of the machine lets nothing new start on `r`.
pub fn guard(r: &RunnerView) -> Option<&'static str> {
    match r.pressure {
        Pressure::Critical => Some("memory is critically low"),
        Pressure::Warning if !r.start_on_memory_warning => Some("memory is low"),
        _ if r.load_high => Some("load is too high"),
        _ => None,
    }
}

/// Decides about every run of `queue`, which is ordered from the oldest. Those with
/// the highest priority come first, also in what is returned. Each decision counts with
/// the assignments made before it.
pub fn decide(
    queue: &[Queued],
    runners: &[RunnerView],
    active: &[Active],
) -> Vec<(RunId, Outcome)> {
    let mut plan = Plan {
        runners: runners.to_vec(),
        active: active.to_vec(),
        holds: Vec::new(),
    };
    let mut queue: Vec<&Queued> = queue.iter().collect();
    // Stable, so the oldest stay first among equals.
    queue.sort_by_key(|q| Reverse(q.task.priority));
    queue
        .into_iter()
        .map(|q| (q.run.clone(), plan.place(q)))
        .collect()
}

/// The state as it will be after the decisions made so far.
struct Plan {
    runners: Vec<RunnerView>,
    active: Vec<Active>,
    holds: Vec<Hold>,
}

/// Free slots kept for a run that waits for more of them. As the run does not
/// fit yet, nothing is left on that runner for those it is held against.
struct Hold {
    runner: String,
    run: RunId,
    priority: i32,
    /// The run has waited for long, so its slots are held against its equals too.
    /// Otherwise only against lower priorities.
    against_equals: bool,
}

impl Hold {
    fn keeps_out(&self, priority: i32) -> bool {
        priority < self.priority || self.against_equals && priority == self.priority
    }
}

/// Why a run cannot start on a runner now.
enum Obstacle {
    /// Applies even with `force`.
    Firm(String),
    /// Protects the machine: pressure, load or `block_from`.
    Guard(String),
    /// Nothing but slots is missing.
    Slots(String),
}

impl Obstacle {
    fn reason(&self) -> &str {
        match self {
            Obstacle::Firm(reason) | Obstacle::Guard(reason) | Obstacle::Slots(reason) => reason,
        }
    }
}

impl Plan {
    fn place(&mut self, q: &Queued) -> Outcome {
        let only = match &q.task.on {
            Some(name) => Some(name),
            None if q.task.described => None,
            None => Some(&q.origin),
        };
        let known: Vec<&RunnerView> = self
            .runners
            .iter()
            .filter(|r| only.is_none_or(|name| r.name == *name))
            // Whoever calls itself like this machine is not this machine.
            .filter(|r| q.task.on.is_some() || q.task.described || !r.remote)
            .collect();
        // Perhaps a wrong name, or one from before. This machine itself may be on its way.
        if let (true, Some(name)) = (known.is_empty() && !self.runners.is_empty(), &q.task.on) {
            let names: Vec<&str> = self.runners.iter().map(|r| r.name.as_str()).collect();
            return Outcome::Reject {
                reason: format!("there is no {name}, only {}", names.join(", ")),
            };
        }
        if known.is_empty() {
            return Outcome::Wait {
                reason: match only {
                    Some(name) => format!("{name}: not connected"),
                    None => "no runner is connected".into(),
                },
            };
        }

        let unsuitable: Vec<Option<String>> = known.iter().map(|r| unsuitable(q, r)).collect();
        if unsuitable.iter().all(Option::is_some) {
            return Outcome::Reject {
                reason: join(unsuitable.into_iter().flatten()),
            };
        }
        let suitable = || {
            known
                .iter()
                .zip(&unsuitable)
                .filter(|(_, why)| why.is_none())
                .map(|(r, _)| *r)
        };

        if let Some(a) = self
            .active
            .iter()
            .find(|a| a.origin == q.origin && a.dir == q.dir)
        {
            return Outcome::Wait {
                reason: format!("directory in use by {} on {}", a.run, a.runner),
            };
        }

        let mut candidates: Vec<&RunnerView> = suitable().filter(|r| r.online).collect();
        if candidates.is_empty() {
            return Outcome::Wait {
                reason: join(suitable().map(|r| format!("{}: not connected", r.name))),
            };
        }
        if candidates.iter().any(|r| q.task.prefer.contains(&r.name)) {
            candidates.retain(|r| q.task.prefer.contains(&r.name));
        }

        let checked: Vec<(&RunnerView, Option<Obstacle>)> = candidates
            .into_iter()
            .map(|r| (r, self.obstacle(q, r)))
            .collect();
        let free = checked.iter().filter(|(_, o)| o.is_none()).map(|(r, _)| *r);
        let forced = checked
            .iter()
            .filter(|(_, o)| q.force && !matches!(o, Some(Obstacle::Firm(_))))
            .map(|(r, _)| *r);
        // Force is a last resort: a runner with room is better than a full one.
        if let Some(r) = self.best(q, free).or_else(|| self.best(q, forced)) {
            let (runner, weight) = (r.name.clone(), weight_on(q, r));
            self.assign(q, &runner, weight);
            return Outcome::Assign { runner, weight };
        }

        let reason = join(
            checked
                .iter()
                .filter_map(|(_, o)| o.as_ref())
                .map(|o| o.reason().to_string()),
        );
        // Where other programs leave too little room, no finished run
        // would help, so holding slots would only stop everyone else.
        let lacks_only_slots = checked
            .iter()
            .filter(|(_, o)| matches!(o, Some(Obstacle::Slots(_))))
            .map(|(r, _)| *r)
            .filter(|r| external_slots(r).saturating_add(weight_on(q, r)) <= r.slots);
        let hold = self.hold(q, lacks_only_slots);
        self.holds.extend(hold);
        Outcome::Wait { reason }
    }

    /// What to hold for `q`, which lacks nothing but slots on these runners.
    fn hold<'a>(&self, q: &Queued, runners: impl Iterator<Item = &'a RunnerView>) -> Option<Hold> {
        let priority = q.task.priority;
        // Only for the oldest one of each priority, or nobody could overtake any more.
        let mut others = self.holds.iter();
        let against_equals =
            q.waited >= HOLD_AFTER && !others.any(|h| h.against_equals && h.priority == priority);
        // Nothing is gained where everybody it would keep out is kept out already. As
        // nobody after it has a higher priority, any hold there does for the lower ones.
        let is_open = |r: &&RunnerView| {
            let mut there = self.holds.iter().filter(|h| h.runner == r.name);
            !there.any(|h| !against_equals || h.keeps_out(priority))
        };
        self.best(q, runners.filter(is_open)).map(|r| Hold {
            runner: r.name.clone(),
            run: q.run.clone(),
            priority,
            against_equals,
        })
    }

    /// The first reason in the order of what the user can do about it.
    fn obstacle(&self, q: &Queued, r: &RunnerView) -> Option<Obstacle> {
        let name = &r.name;
        if r.held {
            return Some(Obstacle::Firm(format!("{name}: {HELD}")));
        }
        if r.draining {
            return Some(Obstacle::Firm(format!("{name}: draining")));
        }
        for a in self.active.iter().filter(|a| a.runner == *name) {
            if let Some(lock) = q.task.locks.iter().find(|l| a.locks.contains(l)) {
                let reason = format!("{name}: lock {lock} held by {}", a.run);
                return Some(Obstacle::Firm(reason));
            }
        }

        for program in &r.external {
            if let Some(lock) = q.task.locks.iter().find(|l| program.locks.contains(*l)) {
                let reason = format!("{name}: lock {lock} held by {}", program.name);
                return Some(Obstacle::Firm(reason));
            }
        }

        let weight = weight_on(q, r);
        let blocking: BTreeSet<&str> = r
            .external
            .iter()
            .filter(|e| e.block_from.is_some_and(|from| weight >= from))
            .map(|e| e.name.as_str())
            .collect();
        if !blocking.is_empty() {
            let programs = Vec::from_iter(blocking).join(", ");
            let reason = format!("{name}: waiting for {programs} to close");
            return Some(Obstacle::Guard(reason));
        }
        if let Some(guard) = guard(r) {
            return Some(Obstacle::Guard(format!("{name}: {guard}")));
        }

        let free = r.slots.saturating_sub(used(r, &self.active));
        if free < weight {
            let reason = format!("{name}: {free} of {weight} slots free");
            return Some(Obstacle::Slots(reason));
        }
        let mut holds = self.holds.iter().filter(|h| h.runner == *name);
        let hold = holds.find(|h| h.keeps_out(q.task.priority))?;
        let reason = format!("{name}: free slots are held for {}", hold.run);
        Some(Obstacle::Slots(reason))
    }

    /// The most suitable of `runners` for `q`.
    fn best<'a>(
        &self,
        q: &Queued,
        runners: impl Iterator<Item = &'a RunnerView>,
    ) -> Option<&'a RunnerView> {
        let rank = |r: &RunnerView| {
            (
                r.pressure != Pressure::Normal,
                Reverse(r.priority),
                r.remote || r.name != q.origin,
            )
        };
        runners.min_by(|a, b| {
            rank(a)
                .cmp(&rank(b))
                .then_with(|| self.compare_occupancy(a, b))
                .then(a.last_assigned.cmp(&b.last_assigned))
        })
    }

    /// Compares used / slots without rounding.
    fn compare_occupancy(&self, a: &RunnerView, b: &RunnerView) -> Ordering {
        let used = |r| u64::from(used(r, &self.active));
        (used(a) * u64::from(b.slots)).cmp(&(used(b) * u64::from(a.slots)))
    }

    fn assign(&mut self, q: &Queued, runner: &str, weight: u32) {
        let last = self.runners.iter().map(|r| r.last_assigned).max();
        if let Some(r) = self.runners.iter_mut().find(|r| r.name == runner) {
            r.last_assigned = last.unwrap_or(0) + 1;
        }
        self.active.push(Active {
            run: q.run.clone(),
            runner: runner.to_string(),
            origin: q.origin.clone(),
            dir: q.dir.clone(),
            weight,
            locks: q.task.locks.clone(),
        });
    }
}

/// Why `r` can never take `q`, whatever runs there now.
fn unsuitable(q: &Queued, r: &RunnerView) -> Option<String> {
    if r.remote && !q.can_move {
        let why = "is another machine, and this run cannot be copied there";
        return Some(format!("{}: {why}", r.name));
    }
    let missing: Vec<&str> = q
        .task
        .needs
        .difference(&r.capabilities)
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Some(format!("{}: has no {}", r.name, missing.join(", ")));
    }
    let weight = weight_on(q, r);
    (weight > r.slots && !q.force)
        .then(|| format!("{}: has {} slots, {weight} needed", r.name, r.slots))
}

fn weight_on(q: &Queued, r: &RunnerView) -> u32 {
    let own = q.task.weight_on.get(&r.name);
    own.copied().unwrap_or(q.task.weight)
}

fn external_slots(r: &RunnerView) -> u32 {
    r.external
        .iter()
        .map(|e| e.slots)
        .fold(0, u32::saturating_add)
}

fn join(reasons: impl Iterator<Item = String>) -> String {
    reasons.collect::<Vec<_>>().join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Kind;
    use std::collections::BTreeMap;

    fn runner(name: &str, slots: u32) -> RunnerView {
        RunnerView {
            name: name.into(),
            online: true,
            draining: false,
            held: false,
            slots,
            priority: 0,
            capabilities: BTreeSet::new(),
            external: Vec::new(),
            pressure: Pressure::Normal,
            load_high: false,
            start_on_memory_warning: false,
            remote: false,
            last_assigned: 0,
        }
    }

    fn mac(slots: u32) -> RunnerView {
        runner("mac", slots)
    }

    fn external(name: &str, slots: u32, block_from: Option<u32>) -> ExternalInfo {
        ExternalInfo {
            name: name.into(),
            slots,
            block_from,
            locks: BTreeSet::new(),
        }
    }

    fn mac_with_editor() -> RunnerView {
        RunnerView {
            external: vec![external("editor", 3, Some(4))],
            ..mac(8)
        }
    }

    /// A described run from `mac` in a directory of its own.
    fn run(id: &str, weight: u32) -> Queued {
        Queued {
            run: id.into(),
            origin: "mac".into(),
            dir: format!("/work/{id}").into(),
            task: TaskSpec {
                id: "task".into(),
                kind: Kind::Other,
                weight,
                weight_on: BTreeMap::new(),
                needs: BTreeSet::new(),
                prefer: Vec::new(),
                on: None,
                locks: Vec::new(),
                priority: 0,
                timeout: Duration::from_secs(60),
                keep_children: false,
                described: true,
            },
            force: false,
            waited: Duration::ZERO,
            can_move: true,
        }
    }

    fn waited(seconds: u64, q: Queued) -> Queued {
        Queued {
            waited: Duration::from_secs(seconds),
            ..q
        }
    }

    fn forced(q: Queued) -> Queued {
        Queued { force: true, ..q }
    }

    fn task(q: Queued, change: impl FnOnce(&mut TaskSpec)) -> Queued {
        let mut q = q;
        change(&mut q.task);
        q
    }

    fn active(id: &str, runner: &str, weight: u32) -> Active {
        Active {
            run: id.into(),
            runner: runner.into(),
            origin: "mac".into(),
            dir: format!("/work/{id}").into(),
            weight,
            locks: Vec::new(),
        }
    }

    fn prio(priority: i32, q: Queued) -> Queued {
        task(q, |t| t.priority = priority)
    }

    /// Outcomes as text: `mac/4`, `wait: ...` or `reject: ...`. In the order of `queue`,
    /// not of the decisions.
    fn outcomes(queue: &[Queued], runners: &[RunnerView], active: &[Active]) -> Vec<String> {
        let mut decided = decide(queue, runners, active);
        assert_eq!(decided.len(), queue.len());
        let place = |id: &RunId| queue.iter().position(|q| q.run == *id).unwrap();
        decided.sort_by_key(|(run, _)| place(run));
        decided
            .into_iter()
            .map(|(_, outcome)| match outcome {
                Outcome::Assign { runner, weight } => format!("{runner}/{weight}"),
                Outcome::Wait { reason } => format!("wait: {reason}"),
                Outcome::Reject { reason } => format!("reject: {reason}"),
            })
            .collect()
    }

    fn outcome(q: Queued, runners: &[RunnerView], active: &[Active]) -> String {
        outcomes(&[q], runners, active).remove(0)
    }

    #[test]
    fn two_builds_of_four_fit_eight_and_the_third_waits() {
        let queue = [run("a", 4), run("b", 4), run("c", 4)];
        assert_eq!(
            outcomes(&queue, &[mac(8)], &[]),
            ["mac/4", "mac/4", "wait: mac: 0 of 4 slots free"]
        );
    }

    #[test]
    fn open_editor_blocks_four_slots_and_up_but_not_two() {
        let queue = [run("a", 4), run("b", 5), run("c", 2)];
        let wait = "wait: mac: waiting for editor to close";
        assert_eq!(
            outcomes(&queue, &[mac_with_editor()], &[]),
            [wait, wait, "mac/2"]
        );
    }

    #[test]
    fn block_from_uses_the_weight_on_that_runner() {
        let light = task(run("a", 4), |t| t.weight_on = [("mac".into(), 1)].into());
        assert_eq!(outcome(light, &[mac_with_editor()], &[]), "mac/1");
        let heavy = task(run("a", 1), |t| t.weight_on = [("mac".into(), 4)].into());
        assert_eq!(
            outcome(heavy, &[mac_with_editor()], &[]),
            "wait: mac: waiting for editor to close"
        );
    }

    #[test]
    fn lowest_block_from_of_several_programs_wins() {
        let r = RunnerView {
            external: vec![
                external("editor", 1, Some(4)),
                external("game", 1, Some(2)),
                external("server", 1, None),
            ],
            ..mac(8)
        };
        let queue = [run("a", 1), run("b", 2), run("c", 4)];
        assert_eq!(
            outcomes(&queue, &[r], &[]),
            [
                "mac/1",
                "wait: mac: waiting for game to close",
                "wait: mac: waiting for editor, game to close"
            ]
        );
    }

    #[test]
    fn blocked_build_reserves_nothing_even_after_five_minutes() {
        // Not enough slots either: the editor is still what it waits for.
        let queue = [waited(3600, run("build", 4)), run("a", 1), run("b", 1)];
        assert_eq!(
            outcomes(&queue, &[mac_with_editor()], &[active("x", "mac", 3)]),
            ["wait: mac: waiting for editor to close", "mac/1", "mac/1"]
        );
    }

    #[test]
    fn a_run_that_other_programs_leave_no_room_for_reserves_nothing() {
        let r = RunnerView {
            external: vec![external("editor", 5, None)],
            ..mac(8)
        };
        let queue = [waited(3600, run("build", 4)), run("a", 1)];
        assert_eq!(
            outcomes(&queue, &[r], &[]),
            ["wait: mac: 3 of 4 slots free", "mac/1"]
        );
    }

    #[test]
    fn build_waiting_five_minutes_for_slots_reserves_them() {
        let busy = [active("x", "mac", 6)];
        let small = |seconds| {
            let queue = [waited(seconds, run("build", 4)), run("small", 1)];
            let mut all = outcomes(&queue, &[mac(8)], &busy);
            assert_eq!(all[0], "wait: mac: 2 of 4 slots free");
            all.remove(1)
        };
        let held = "wait: mac: free slots are held for build";
        assert_eq!(small(301), held);
        assert_eq!(small(300), held);
        assert_eq!(small(299), "mac/1");
    }

    #[test]
    fn only_the_oldest_waiting_run_reserves_and_only_on_one_runner() {
        let runners = [
            RunnerView {
                priority: 1,
                ..mac(8)
            },
            runner("box", 8),
        ];
        let busy = [active("x", "mac", 6), active("y", "box", 6)];
        let queue = [
            waited(400, run("old", 4)),
            waited(350, run("next", 4)),
            run("small", 1),
        ];
        assert_eq!(outcomes(&queue, &runners, &busy)[2], "box/1");
    }

    #[test]
    fn once_enough_slots_are_free_the_reserving_run_starts() {
        let queue = [waited(301, run("build", 4)), run("a", 1), run("b", 1)];
        assert_eq!(
            outcomes(&queue, &[mac(8)], &[active("x", "mac", 3)]),
            ["mac/4", "mac/1", "wait: mac: 0 of 1 slots free"]
        );
    }

    #[test]
    fn small_run_may_overtake_before_that() {
        let queue = [waited(200, run("build", 4)), run("small", 2)];
        assert_eq!(
            outcomes(&queue, &[mac(8)], &[active("x", "mac", 6)]),
            ["wait: mac: 2 of 4 slots free", "mac/2"]
        );
    }

    fn warned(start: bool, r: RunnerView) -> RunnerView {
        RunnerView {
            pressure: Pressure::Warning,
            start_on_memory_warning: start,
            ..r
        }
    }

    #[test]
    fn memory_warning_waits_or_starts_by_config() {
        assert_eq!(
            outcome(run("a", 1), &[warned(false, mac(8))], &[]),
            "wait: mac: memory is low"
        );
        assert_eq!(outcome(run("a", 1), &[warned(true, mac(8))], &[]), "mac/1");
    }

    #[test]
    fn memory_warning_prefers_another_suitable_runner_when_starting_is_allowed() {
        let warned_mac = RunnerView {
            priority: 10,
            ..warned(true, mac(8))
        };
        let runners = [warned_mac, runner("box", 4)];
        assert_eq!(outcome(run("a", 1), &runners, &[]), "box/1");
        // It cannot go elsewhere, so it starts here.
        assert_eq!(
            outcome(run("a", 1), &runners, &[active("x", "box", 4)]),
            "mac/1"
        );
    }

    #[test]
    fn critical_pressure_and_high_load_always_wait() {
        let critical = RunnerView {
            pressure: Pressure::Critical,
            start_on_memory_warning: true,
            ..mac(8)
        };
        assert_eq!(
            outcome(run("a", 1), &[critical], &[]),
            "wait: mac: memory is critically low"
        );
        for start in [false, true] {
            let loaded = RunnerView {
                load_high: true,
                start_on_memory_warning: start,
                ..mac(8)
            };
            assert_eq!(
                outcome(run("a", 1), &[loaded], &[]),
                "wait: mac: load is too high"
            );
        }
    }

    #[test]
    fn force_ignores_slots_pressure_and_block_from_but_not_directory_and_locks() {
        let r = RunnerView {
            pressure: Pressure::Critical,
            load_high: true,
            ..mac_with_editor()
        };
        let full = Active {
            locks: vec!["port".into()],
            ..active("x", "mac", 8)
        };
        let check = |q| outcome(q, std::slice::from_ref(&r), std::slice::from_ref(&full));
        assert_eq!(check(forced(run("a", 4))), "mac/4");
        assert_eq!(check(forced(run("a", 9))), "mac/9");
        assert_eq!(
            check(forced(run("x", 4))),
            "wait: directory in use by x on mac"
        );
        let locked = task(run("a", 4), |t| t.locks = vec!["port".into()]);
        assert_eq!(check(forced(locked)), "wait: mac: lock port held by x");
    }

    /// A run that needs the lock `port`.
    fn with_lock(id: &str, weight: u32) -> Queued {
        task(run(id, weight), |t| t.locks = vec!["port".into()])
    }

    /// Eight slots, one of them taken by a program that holds the lock `port`.
    fn mac_with_server() -> RunnerView {
        RunnerView {
            external: vec![ExternalInfo {
                locks: ["port".into()].into(),
                ..external("server", 1, None)
            }],
            ..mac(8)
        }
    }

    #[test]
    fn a_program_holds_its_lock_against_everyone_who_needs_it_even_with_force() {
        let waits = "wait: mac: lock port held by server";
        let queue = [
            with_lock("a", 1),
            forced(with_lock("b", 1)),
            task(run("c", 1), |t| t.locks = vec!["other".into()]),
            run("d", 1),
        ];
        let expected = [waits, waits, "mac/1", "mac/1"];
        assert_eq!(outcomes(&queue, &[mac_with_server()], &[]), expected);
        // It is a lock of that machine only.
        let runners = [mac_with_server(), runner("box", 8)];
        assert_eq!(outcome(with_lock("a", 1), &runners, &[]), "box/1");
    }

    #[test]
    fn a_run_that_waits_for_the_lock_of_a_program_reserves_nothing() {
        let queue = [waited(3600, with_lock("build", 6)), run("a", 1)];
        let expected = ["wait: mac: lock port held by server", "mac/1"];
        let busy = [active("x", "mac", 4)];
        assert_eq!(outcomes(&queue, &[mac_with_server()], &busy), expected);
    }

    #[test]
    fn force_still_takes_a_runner_with_room_first() {
        let runners = [
            RunnerView {
                priority: 10,
                ..mac(8)
            },
            runner("box", 8),
        ];
        let busy = [active("x", "mac", 8)];
        assert_eq!(outcome(forced(run("a", 4)), &runners, &busy), "box/4");
    }

    #[test]
    fn external_can_exceed_slots_without_underflow() {
        let r = RunnerView {
            external: vec![external("editor", 7, None), external("server", 4, None)],
            ..mac(8)
        };
        assert_eq!(used(&r, &[]), 11);
        assert_eq!(
            outcome(run("a", 1), std::slice::from_ref(&r), &[]),
            "wait: mac: 0 of 1 slots free"
        );
        // Nor does a senseless weight overflow.
        assert_eq!(used(&r, &[active("x", "mac", u32::MAX)]), u32::MAX);
    }

    #[test]
    fn used_counts_only_that_runner() {
        let runs = [active("x", "mac", 2), active("y", "box", 4)];
        assert_eq!(used(&mac_with_editor(), &runs), 5);
    }

    #[test]
    fn same_directory_and_same_lock_are_exclusive() {
        let runners = [mac(8), runner("box", 8)];
        let in_dir = |id, dir: &str| Queued {
            dir: dir.into(),
            ..run(id, 1)
        };
        let queue = [in_dir("a", "/work/app"), in_dir("b", "/work/app")];
        assert_eq!(
            outcomes(&queue, &runners, &[]),
            ["mac/1", "wait: directory in use by a on mac"]
        );
        // The same path on another machine is another directory.
        let elsewhere = Queued {
            origin: "box".into(),
            ..in_dir("c", "/work/x")
        };
        assert_eq!(
            outcome(elsewhere, &runners, &[active("x", "mac", 1)]),
            "box/1"
        );

        let locked = |id| task(run(id, 1), |t| t.locks = vec!["port".into()]);
        assert_eq!(
            outcomes(&[locked("a"), locked("b"), locked("c")], &runners, &[]),
            [
                "mac/1",
                "box/1",
                "wait: mac: lock port held by a; box: lock port held by b"
            ]
        );
    }

    #[test]
    fn the_highest_priority_is_first_and_then_the_oldest() {
        let queue = [
            prio(-1, run("a", 1)),
            run("b", 1),
            prio(10, run("c", 1)),
            run("d", 1),
            prio(10, run("e", 1)),
        ];
        let decided = decide(&queue, &[mac(3)], &[]);
        let ids: Vec<_> = decided.iter().map(|(run, _)| run.as_str()).collect();
        assert_eq!(ids, ["c", "e", "b", "d", "a"]);
        let full = "wait: mac: 0 of 1 slots free";
        let expected = [full, "mac/1", "mac/1", full, "mac/1"];
        assert_eq!(outcomes(&queue, &[mac(3)], &[]), expected);
    }

    #[test]
    fn slots_are_held_at_once_but_only_against_lower_priorities() {
        let queue = [
            prio(10, run("build", 6)),
            run("low", 1),
            prio(10, run("equal", 1)),
            prio(11, run("high", 1)),
        ];
        let busy = [active("x", "mac", 4)];
        let expected = [
            "wait: mac: 3 of 6 slots free",
            "wait: mac: free slots are held for build",
            "mac/1",
            "mac/1",
        ];
        assert_eq!(outcomes(&queue, &[mac(8)], &busy), expected);
        // 0 is nothing special.
        let queue = [run("build", 6), prio(-1, run("low", 1)), run("equal", 1)];
        let expected = [
            "wait: mac: 4 of 6 slots free",
            "wait: mac: free slots are held for build",
            "mac/1",
        ];
        assert_eq!(outcomes(&queue, &[mac(8)], &busy), expected);
    }

    #[test]
    fn equals_may_overtake_until_five_minutes_at_any_priority() {
        let busy = [active("x", "mac", 4)];
        let next = |seconds| {
            let build = waited(seconds, prio(10, run("build", 6)));
            let queue = [build, prio(10, run("equal", 1))];
            outcomes(&queue, &[mac(8)], &busy).pop().unwrap()
        };
        assert_eq!(next(299), "mac/1");
        assert_eq!(next(300), "wait: mac: free slots are held for build");
    }

    #[test]
    fn a_hold_for_a_priority_and_one_for_a_long_wait_do_not_prevent_each_other() {
        let runners = [mac(8), runner("box", 8)];
        let busy = [active("x", "mac", 1), active("y", "box", 1)];
        let queue = |seconds| {
            [
                waited(360, run("old", 8)),
                waited(seconds, prio(10, run("urgent", 8))),
                run("low", 1),
                prio(10, run("equal", 1)),
            ]
        };
        // Each has a runner of its own, and `equal` gets past the one for `urgent`.
        let low = "wait: mac: free slots are held for urgent; box: free slots are held for old";
        let decided = outcomes(&queue(60), &runners, &busy);
        assert_eq!(decided[2..], [low, "mac/1"]);
        // The same when both have waited for long.
        let decided = outcomes(&queue(360), &runners, &busy);
        assert_eq!(decided[2..], [low, "box/1"]);
        // With one runner, what is held for the higher one holds for all below it.
        let decided = outcomes(&queue(60), &runners[..1], &busy);
        let low = "wait: mac: free slots are held for urgent";
        assert_eq!(decided[2..], [low, "mac/1"]);
        // And when that one has got what it needs, the other rule is still there.
        let mut queue = queue(60);
        queue[1].task.weight = 2;
        let decided = outcomes(&queue, &runners[..1], &busy);
        let low = "wait: mac: free slots are held for old";
        assert_eq!(decided[1..], ["mac/2", low, "mac/1"]);
    }

    #[test]
    fn a_priority_holds_nothing_where_free_slots_would_not_help() {
        // Something else is missing.
        let queue = [prio(10, run("build", 5)), run("low", 1)];
        let busy = [active("x", "mac", 4)];
        let waits = "wait: mac: waiting for editor to close";
        let decided = outcomes(&queue, &[mac_with_editor()], &busy);
        assert_eq!(decided, [waits, "mac/1"]);
        let queue = [prio(10, with_lock("build", 6)), run("low", 1)];
        let waits = "wait: mac: lock port held by server";
        let decided = outcomes(&queue, &[mac_with_server()], &busy);
        assert_eq!(decided, [waits, "mac/1"]);
        // Programs outside of diwork alone leave too little room.
        let crowded = RunnerView {
            external: vec![external("game", 3, None)],
            ..mac(8)
        };
        let queue = [prio(10, run("build", 6)), run("low", 1)];
        let decided = outcomes(&queue, &[crowded], &[]);
        assert_eq!(decided, ["wait: mac: 5 of 6 slots free", "mac/1"]);
    }

    #[test]
    fn undescribed_run_stays_on_its_origin() {
        let runners = [
            mac(8),
            RunnerView {
                priority: 10,
                ..runner("box", 8)
            },
        ];
        let plain = || task(run("a", 4), |t| t.described = false);
        let busy = [active("x", "mac", 8)];
        assert_eq!(outcome(plain(), &runners, &[]), "mac/4");
        assert_eq!(
            outcome(plain(), &runners, &busy),
            "wait: mac: 0 of 4 slots free"
        );
        assert_eq!(
            outcome(plain(), &runners[1..], &[]),
            "wait: mac: not connected"
        );
        let on = task(plain(), |t| t.on = Some("box".into()));
        assert_eq!(outcome(on, &runners, &[]), "box/4");
    }

    #[test]
    fn on_allows_only_that_runner() {
        let runners = [mac(8), runner("box", 2)];
        let on = |weight, name: &str| task(run("a", weight), |t| t.on = Some(name.into()));
        assert_eq!(
            outcome(on(1, "box"), &runners, &[active("x", "box", 2)]),
            "wait: box: 0 of 1 slots free"
        );
        assert_eq!(
            outcome(on(4, "box"), &runners, &[]),
            "reject: box: has 2 slots, 4 needed"
        );
        assert_eq!(
            outcome(on(1, "attic"), &runners, &[]),
            "reject: there is no attic, only mac, box"
        );
    }

    #[test]
    fn prefer_waits_while_preferred_is_online_and_falls_back_when_offline() {
        let other = runner("box", 4);
        let prefers = |name: &str| task(run("a", 1), |t| t.prefer = vec![name.into()]);
        let busy = [active("x", "box", 4)];
        assert_eq!(
            outcome(prefers("box"), &[mac(8), other.clone()], &[]),
            "box/1"
        );
        assert_eq!(
            outcome(prefers("box"), &[mac(8), other.clone()], &busy),
            "wait: box: 0 of 1 slots free"
        );
        let offline = RunnerView {
            online: false,
            ..other.clone()
        };
        assert_eq!(outcome(prefers("box"), &[mac(8), offline], &[]), "mac/1");
        assert_eq!(outcome(prefers("attic"), &[mac(8)], &[]), "mac/1");
        // Waiting for a runner that can never take it would be forever.
        let needs = task(prefers("box"), |t| t.needs = ["xcode".into()].into());
        let able = RunnerView {
            capabilities: ["xcode".into()].into(),
            ..mac(8)
        };
        assert_eq!(outcome(needs, &[able, other], &[]), "mac/1");
    }

    #[test]
    fn higher_priority_then_local_directory_then_lower_occupancy_then_round_robin() {
        let from_attic = |id| Queued {
            origin: "attic".into(),
            ..run(id, 1)
        };
        let first = RunnerView {
            priority: 1,
            ..runner("box", 8)
        };
        let busy = [active("x", "box", 4)];
        assert_eq!(outcome(run("a", 1), &[mac(8), first], &busy), "box/1");

        let runners = [runner("box", 8), mac(8)];
        let busy = [active("x", "mac", 4)];
        assert_eq!(outcome(run("a", 1), &runners, &busy), "mac/1");
        assert_eq!(outcome(from_attic("a"), &runners, &busy), "box/1");

        // By share, not by count: 2 of 16 is less than 1 of 4.
        let runners = [runner("box", 4), mac(16)];
        let busy = [active("x", "mac", 2), active("y", "box", 1)];
        assert_eq!(outcome(from_attic("a"), &runners, &busy), "mac/1");

        let after = |last_assigned, r| RunnerView { last_assigned, ..r };
        let runners = [after(7, mac(8)), after(3, runner("box", 8))];
        assert_eq!(outcome(from_attic("a"), &runners, &[]), "box/1");
        let queue = ["a", "b", "c", "d"].map(from_attic);
        assert_eq!(
            outcomes(&queue, &runners, &[]),
            ["box/1", "mac/1", "box/1", "mac/1"]
        );
    }

    #[test]
    fn impossible_needs_or_weight_is_rejected_and_offline_only_waits() {
        let able = RunnerView {
            capabilities: ["xcode".into()].into(),
            ..runner("box", 4)
        };
        let runners = [mac(8), able.clone()];
        let needs = |weight, need: &str| task(run("a", weight), |t| t.needs = [need.into()].into());
        assert_eq!(
            outcome(needs(1, "cuda"), &runners, &[]),
            "reject: mac: has no cuda; box: has no cuda"
        );
        assert_eq!(
            outcome(run("a", 9), &runners, &[]),
            "reject: mac: has 8 slots, 9 needed; box: has 4 slots, 9 needed"
        );
        // Each runner alone would do for one half of it.
        assert_eq!(
            outcome(needs(5, "xcode"), &runners, &[]),
            "reject: mac: has no xcode; box: has 4 slots, 5 needed"
        );
        let offline = RunnerView {
            online: false,
            ..able
        };
        assert_eq!(
            outcome(needs(1, "xcode"), &[mac(8), offline], &[]),
            "wait: box: not connected"
        );
        // Nothing is known yet, so nothing is known to be impossible.
        assert_eq!(
            outcome(run("a", 1), &[], &[]),
            "wait: no runner is connected"
        );
    }

    #[test]
    fn draining_runner_gets_nothing_new() {
        let draining = RunnerView {
            draining: true,
            ..mac(8)
        };
        let runners = [draining, runner("box", 8)];
        assert_eq!(outcome(run("a", 1), &runners, &[]), "box/1");
        for q in [run("a", 1), forced(run("a", 1))] {
            assert_eq!(outcome(q, &runners[..1], &[]), "wait: mac: draining");
        }
    }

    #[test]
    fn a_held_runner_gets_nothing_new() {
        let held = RunnerView {
            held: true,
            ..mac(8)
        };
        for q in [run("a", 1), forced(run("a", 1))] {
            let expected = format!("wait: mac: {HELD}");
            assert_eq!(outcome(q, std::slice::from_ref(&held), &[]), expected);
        }
    }
}

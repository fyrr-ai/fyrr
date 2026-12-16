//! Every schedule of a few serving-head reads, against [`Order`] and against
//! main's rule, which this module keeps as a test-only transcription.
//!
//! A read starts, takes its snapshot of the stored head at some instant
//! between its start and its end, and ends. The rule sees what `fresh_inner`
//! sees: its start instant, the revision it captured, and what the GET
//! returned. The oracle knows the order of the snapshots:
//!
//! - I1, after every read that ends: the cache holds nothing, or the snapshot
//!   of the latest observation among the reads that ended, and nothing when
//!   that observation found no head. A transient failure observes nothing.
//! - R1, for every call: it never returns a head older than an observation
//!   the cache had already processed.
//! - L1, at the end: one more read, alone, is held (or nothing after a
//!   deletion).
//! - Against main, on the same schedule (main sees each call's first attempt
//!   and never repeats): the rule never holds a stale snapshot while main
//!   holds the latest or nothing, and with no change of incarnation and no
//!   deletion it adds no GET and no refusal. The copy the order of starts
//!   would hold ([`Order::by_start`]) is main's held copy after every read,
//!   so the rule holds a head only where main holds one. No read here is
//!   `extra`: `an_extra_read_leaves_the_copy_of_the_order_of_starts` and the
//!   async cases in `tests.rs` cover that flag.
//!
//! The walk advances the clock before any read event, or (with equal instants
//! allowed, as under tokio's paused clock) not. One read, or two (three in an
//! ignored walk), fail transiently per schedule. Not modelled: deployment keys (no incarnation, no
//! order between key sets), a head whose content, identity and policy move
//! apart (one generation stands for all three), `force_read`, and the age
//! limit that `read_for` and `read_strong` apply to what a read returns. The
//! async cases in `tests.rs` cover that limit:
//! `a_shared_read_that_outlasts_the_age_limit_is_not_served`,
//! `a_newer_head_that_aged_out_is_not_served_to_a_check` and
//! `a_head_no_read_holds_is_not_served_to_a_check`.

use super::order::{Decision, Ended, Handover, Order, Seen, Snapshot, hand_over, hand_over_strong};

type Time = u32;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Version {
    /// The index of this version in the history.
    id: usize,
    incarnation: u8,
    generation: u8,
    deleted: bool,
}

impl Snapshot for Version {
    fn same_incarnation(&self, other: &Self) -> bool {
        self.incarnation == other.incarnation
    }
    fn newer(&self, other: &Self) -> bool {
        self.generation > other.generation
    }
}

/// Main's `fresh_inner` for serving heads (origin/main 1c9f9284c,
/// head_cache.rs 644-683; `first()` leaves `latest` unset).
#[derive(Clone, Debug)]
struct Main {
    held: Option<Version>,
    latest: Option<Time>,
}

/// What main decides; `Return` is a head returned and not held.
#[derive(Clone, Copy, PartialEq, Debug)]
enum MainDecision {
    Hold,
    Return,
    Refuse,
    Fail,
}

impl Main {
    fn end(&mut self, started: Time, seen: Option<Version>, clear_on_err: bool) -> MainDecision {
        let latest = self.latest.is_none_or(|latest| latest <= started);
        if let Some(incoming) = seen
            && let Some(current) = self.held
            && incoming.incarnation == current.incarnation
        {
            if latest && current.newer(&incoming) {
                self.latest = Some(started);
                return MainDecision::Refuse;
            }
            if !latest && incoming.newer(&current) {
                self.held = None;
            }
        }
        match seen {
            Some(head) if latest => {
                self.latest = Some(started);
                self.held = Some(head);
                MainDecision::Hold
            }
            Some(_) => MainDecision::Return,
            None => {
                if latest && clear_on_err {
                    self.latest = Some(started);
                    self.held = None;
                }
                MainDecision::Fail
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Slot {
    Idle,
    Running {
        started: Time,
        revision: u64,
        /// The version stored when the read started.
        from: usize,
        first: bool,
        clear_on_err: bool,
        /// For a repeat: what main decided on the call's first attempt.
        main: Option<MainDecision>,
    },
    Done,
}

#[derive(Clone, Copy)]
struct Setup {
    reads: usize,
    /// Every read starts and ends at its own instant, as a real clock gives.
    distinct: bool,
    /// The first read goes through `read_strong`.
    strong_first: bool,
    /// The store answers a missing head as it answers a failure.
    not_found_is_failure: bool,
    /// How many reads may fail transiently.
    failures: u8,
}

const SLOTS: usize = 8;

#[derive(Clone)]
struct Sim {
    order: Order<Time, Version>,
    main: Main,
    time: Time,
    current: usize,
    slots: [Slot; SLOTS],
    used: usize,
    /// The latest version a completed read observed, and main's (no repeats).
    observed: usize,
    main_observed: usize,
    failures: u8,
    repeats: u32,
    refused_vs_main: bool,
    i1: bool,
    r1: bool,
    stale_vs_main: bool,
    main_i1: bool,
    held_vs_main: bool,
    /// `t` the clock advances, `sN` read N starts, `w>V` version V is
    /// written, `eN=V` read N ends having seen version V (`err`: a failure),
    /// `rN` a repeat starts as read N.
    log: Vec<String>,
}

#[derive(Default, Debug)]
struct Tally {
    schedules: u64,
    i1: u64,
    l1: u64,
    r1: u64,
    stale_vs_main: u64,
    gets_above_main: u64,
    refused_vs_main: u64,
    main_i1: u64,
    held_vs_main: u64,
    example: Option<String>,
}

struct Walk<'a> {
    history: &'a [Version],
    setup: Setup,
    tally: Tally,
}

impl Walk<'_> {
    fn run(&mut self) {
        let first = self.history[0];
        let mut slots = [Slot::Done; SLOTS];
        slots[..self.setup.reads].fill(Slot::Idle);
        self.step(Sim {
            order: Order::first(0, first),
            main: Main {
                held: Some(first),
                latest: None,
            },
            time: 0,
            current: 0,
            slots,
            used: self.setup.reads,
            observed: 0,
            main_observed: 0,
            failures: 0,
            repeats: 0,
            refused_vs_main: false,
            i1: false,
            r1: false,
            stale_vs_main: false,
            main_i1: false,
            held_vs_main: false,
            log: Vec::new(),
        });
    }

    fn step(&mut self, sim: Sim) {
        let mut moved = false;
        for tick in [false, true] {
            if self.setup.distinct && !tick {
                continue;
            }
            let mut ticked = sim.clone();
            if tick {
                ticked.time += 1;
                ticked.log.push("t".into());
            }
            // Reads of one kind are alike: only the first idle one starts.
            let mut kinds = [false; 2];
            for i in 0..self.setup.reads {
                let strong = self.setup.strong_first && i == 0;
                if !matches!(ticked.slots[i], Slot::Idle)
                    || std::mem::replace(&mut kinds[strong as usize], true)
                {
                    continue;
                }
                let mut next = ticked.clone();
                next.slots[i] = Slot::Running {
                    started: next.time,
                    revision: next.order.revision(),
                    from: next.current,
                    first: true,
                    clear_on_err: !strong,
                    main: None,
                };
                next.log.push(format!("s{i}"));
                self.step(next);
                moved = true;
            }
            for i in 0..ticked.used {
                let Slot::Running { from, .. } = ticked.slots[i] else {
                    continue;
                };
                let mut seen: Vec<Option<usize>> = (from..=ticked.current).map(Some).collect();
                if ticked.failures < self.setup.failures {
                    seen.push(None);
                }
                for seen in seen {
                    let mut next = ticked.clone();
                    self.end(&mut next, i, seen);
                    self.step(next);
                    moved = true;
                }
            }
        }
        if sim.current + 1 < self.history.len() {
            let mut next = sim.clone();
            next.current += 1;
            next.log.push(format!("w>{}", next.current));
            self.step(next);
            moved = true;
        }
        if !moved {
            self.leaf(sim);
        }
    }

    fn seen(&self, seen: Option<usize>) -> Seen<Version> {
        match seen.map(|v| self.history[v]) {
            Some(version) if !version.deleted => Seen::Head(version),
            Some(_) if !self.setup.not_found_is_failure => Seen::NotFound,
            _ => Seen::Failed,
        }
    }

    fn stale(&self, held: Option<Version>, observed: usize) -> bool {
        held.is_some_and(|held| held.id != observed || self.history[observed].deleted)
    }

    fn end(&self, sim: &mut Sim, i: usize, seen: Option<usize>) {
        let Slot::Running {
            started,
            revision,
            first,
            clear_on_err,
            main,
            ..
        } = sim.slots[i]
        else {
            unreachable!()
        };
        let observed_before = sim.observed;
        let decision = sim.order.end(Ended {
            started,
            revision,
            seen: self.seen(seen),
            first,
            clear_on_err,
            extra: false,
        });
        sim.slots[i] = Slot::Done;
        sim.log.push(match seen {
            Some(v) => format!("e{i}={v}"),
            None => format!("e{i}=err"),
        });
        if seen.is_none() {
            sim.failures += 1;
        }
        if let Some(seen) = seen {
            sim.observed = sim.observed.max(seen);
        }
        let head = seen
            .map(|v| self.history[v])
            .filter(|version| !version.deleted);
        let main_decision = match main {
            Some(first) => first,
            None => {
                let decided = sim.main.end(started, head, clear_on_err);
                if let Some(seen) = seen {
                    sim.main_observed = sim.main_observed.max(seen);
                }
                decided
            }
        };
        let returned = match decision {
            Decision::Hold | Decision::Return => head.map(|head| head.id),
            Decision::Newer(held) => Some(held.id),
            _ => None,
        };
        if returned.is_some_and(|id| id < observed_before) {
            sim.r1 = true;
        }
        if decision == Decision::Refuse && main_decision != MainDecision::Refuse {
            sim.refused_vs_main = true;
        }
        if decision == Decision::Repeat {
            sim.repeats += 1;
            let j = sim.used;
            sim.used += 1;
            // The repeat starts in the same task, before any other event.
            sim.slots[j] = Slot::Running {
                started: sim.time,
                revision: sim.order.revision(),
                from: sim.current,
                first: false,
                clear_on_err,
                main: Some(main_decision),
            };
            sim.log.push(format!("r{j}"));
        }
        let held = sim.order.held().map(|(held, _)| *held);
        let stale = self.stale(held, sim.observed);
        let main_stale = self.stale(sim.main.held, sim.main_observed);
        sim.i1 |= stale;
        sim.main_i1 |= main_stale;
        sim.stale_vs_main |= stale && !main_stale;
        sim.held_vs_main |= sim.order.by_start() != sim.main.held.as_ref()
            || held.is_some() && sim.main.held.is_none();
    }

    fn leaf(&mut self, sim: Sim) {
        let seen = self.seen(Some(sim.current));
        let t = &mut self.tally;
        t.schedules += 1;
        t.i1 += sim.i1 as u64;
        t.r1 += sim.r1 as u64;
        t.stale_vs_main += sim.stale_vs_main as u64;
        t.refused_vs_main += sim.refused_vs_main as u64;
        t.main_i1 += sim.main_i1 as u64;
        t.held_vs_main += sim.held_vs_main as u64;
        let main_holds_latest = sim
            .main
            .held
            .is_some_and(|held| held.id == sim.main_observed)
            && !self.history[sim.main_observed].deleted;
        let above = sim.repeats > 0 || (sim.order.held().is_none() && main_holds_latest);
        t.gets_above_main += above as u64;
        if (sim.i1 || sim.r1 || sim.stale_vs_main || sim.held_vs_main) && t.example.is_none() {
            t.example = Some(sim.log.join(" "));
        }
        // L1: one more read, alone, after every read has ended.
        let mut last = sim.order.clone();
        let version = self.history[sim.current];
        let revision = last.revision();
        let decision = last.end(Ended {
            started: sim.time + 1,
            revision,
            seen,
            first: true,
            clear_on_err: true,
            extra: false,
        });
        let settled = if version.deleted {
            last.held().is_none()
        } else {
            decision == Decision::Hold && last.held().map(|(held, _)| held) == Some(&version)
        };
        if !settled {
            t.l1 += 1;
            t.example
                .get_or_insert_with(|| format!("L1: {}", sim.log.join(" ")));
        }
    }
}

const fn head(id: usize, incarnation: u8, generation: u8) -> Version {
    Version {
        id,
        incarnation,
        generation,
        deleted: false,
    }
}
const fn gone(id: usize) -> Version {
    Version {
        id,
        incarnation: u8::MAX,
        generation: 0,
        deleted: true,
    }
}

/// The stored head over time, and whether it only publishes within one
/// incarnation (no re-creation, no deletion).
const HISTORIES: &[(&str, bool, &[Version])] = &[
    ("A", true, &[head(0, 0, 0)]),
    ("A1->A2", true, &[head(0, 0, 0), head(1, 0, 1)]),
    ("A->B", false, &[head(0, 0, 0), head(1, 1, 0)]),
    (
        "A->B1->B2",
        false,
        &[head(0, 0, 0), head(1, 1, 0), head(2, 1, 1)],
    ),
    (
        "A->B->C",
        false,
        &[head(0, 0, 0), head(1, 1, 0), head(2, 2, 0)],
    ),
    ("A->gone", false, &[head(0, 0, 0), gone(1)]),
    (
        "A->B->gone",
        false,
        &[head(0, 0, 0), head(1, 1, 0), gone(2)],
    ),
    (
        "A->gone->B",
        false,
        &[head(0, 0, 0), gone(1), head(2, 1, 0)],
    ),
];

/// A head deleted twice: the second deletion must not be taken for the first.
const TWO_DELETIONS: &[(&str, bool, &[Version])] = &[
    (
        "A->gone->B->gone",
        false,
        &[head(0, 0, 0), gone(1), head(2, 1, 0), gone(3)],
    ),
    (
        "A->gone->B->gone->C",
        false,
        &[
            head(0, 0, 0),
            gone(1),
            head(2, 1, 0),
            gone(3),
            head(4, 2, 0),
        ],
    ),
];

/// Walks every history and checks the invariants. Returns main's I1 breaks,
/// so a caller can see the oracle finds main's defects.
fn check(setup: Setup, histories: &[(&str, bool, &[Version])]) -> u64 {
    let mut main_i1 = 0;
    let mut failures = Vec::new();
    for (name, publishes, history) in histories {
        let mut walk = Walk {
            history,
            setup,
            tally: Tally::default(),
        };
        walk.run();
        let t = walk.tally;
        main_i1 += t.main_i1;
        // A store that cannot tell a missing head from a failure leaves main's
        // deletion breaks in place: there only "never staler than main" holds.
        let deletion_blind = setup.not_found_is_failure && name.contains("gone");
        let broken = (!deletion_blind && (t.i1 > 0 || t.r1 > 0))
            || t.l1 > 0
            || t.stale_vs_main > 0
            || t.held_vs_main > 0
            || (*publishes && (t.gets_above_main > 0 || t.refused_vs_main > 0));
        if broken {
            failures.push(format!("{name}: {t:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    main_i1
}

fn setup(reads: usize, distinct: bool) -> Setup {
    Setup {
        reads,
        distinct,
        strong_first: false,
        not_found_is_failure: false,
        failures: 1,
    }
}

#[test]
fn every_schedule_of_three_reads_on_a_real_clock() {
    let main_breaks = check(setup(3, true), HISTORIES);
    assert!(main_breaks > 0, "the oracle must find main's defects");
    check(
        Setup {
            strong_first: true,
            ..setup(3, true)
        },
        HISTORIES,
    );
    check(
        Setup {
            not_found_is_failure: true,
            ..setup(3, true)
        },
        HISTORIES,
    );
    check(setup(3, true), &TWO_DELETIONS[..1]);
}

#[test]
fn every_schedule_of_three_reads_with_two_failures() {
    check(
        Setup {
            failures: 2,
            ..setup(3, true)
        },
        HISTORIES,
    );
}

#[test]
#[ignore = "34 s in an optimised build: cargo test -p fyrr-reader --lib ordering_tests -- --ignored"]
fn every_schedule_of_three_reads_over_two_deletions_or_three_failures() {
    for strong_first in [false, true] {
        for not_found_is_failure in [false, true] {
            check(
                Setup {
                    strong_first,
                    not_found_is_failure,
                    ..setup(3, true)
                },
                TWO_DELETIONS,
            );
        }
    }
    check(
        Setup {
            failures: 2,
            ..setup(3, true)
        },
        TWO_DELETIONS,
    );
    check(
        Setup {
            failures: 3,
            ..setup(3, true)
        },
        HISTORIES,
    );
}

#[test]
#[ignore = "46M schedules, 6 min in an optimised build: cargo test -p fyrr-reader --lib ordering_tests -- --ignored"]
fn every_schedule_of_three_reads_with_equal_instants() {
    for strong_first in [false, true] {
        for not_found_is_failure in [false, true] {
            check(
                Setup {
                    strong_first,
                    not_found_is_failure,
                    ..setup(3, false)
                },
                HISTORIES,
            );
        }
    }
}

#[test]
#[ignore = "6M schedules, 50 s in an optimised build: cargo test -p fyrr-reader --lib ordering_tests -- --ignored"]
fn every_schedule_of_four_reads_on_a_real_clock() {
    check(setup(4, true), HISTORIES);
}

#[test]
fn failures_are_kept_as_one_entry_of_each_kind() {
    let a = head(0, 0, 0);
    let mut order = Order::first(0, a);
    for started in 1..=1000 {
        for first in [true, false] {
            let revision = order.revision();
            let decision = order.end(Ended {
                started,
                revision,
                seen: Seen::Failed,
                first,
                clear_on_err: true,
                extra: false,
            });
            assert_eq!(decision, Decision::Fail);
        }
    }
    // The head, one failed first attempt and one failed repeat.
    assert_eq!(order.len(), 3);
    assert!(order.held().is_none());
    let revision = order.revision();
    let decision = order.end(Ended {
        started: 1001,
        revision,
        seen: Seen::Head(a),
        first: true,
        clear_on_err: true,
        extra: false,
    });
    assert_eq!(
        (decision, order.len(), order.held()),
        (Decision::Hold, 1, Some((&a, &a)))
    );
}

/// `hand_over` and `hand_over_strong` over every combination of their inputs:
/// the copy left (none, or its read's start before, at or after the waiting
/// read's, young or not), the latest start processed, and whether the read
/// returned a head.
#[test]
fn a_waiting_caller_is_handed_only_a_young_copy() {
    let read_started: Time = 1;
    let mut copies = vec![None];
    for started in 0..=2 {
        for young in [false, true] {
            copies.push(Some((started, young, started)));
        }
    }
    for held in copies {
        for latest in [None, Some(0), Some(1), Some(2)] {
            for ok in [false, true] {
                let handed = hand_over(held, latest, read_started, ok);
                let from_here = held.is_some_and(|(started, _, _)| started >= read_started);
                let young = held.is_some_and(|(_, young, _)| young);
                let later = latest.is_some_and(|latest| latest > read_started);
                let own = held.is_some_and(|(started, _, _)| started == read_started);
                let case = format!("{held:?} {latest:?} {ok}");
                let expected = if young && (from_here || ok) {
                    // A young copy, from this read or a later one, or whatever
                    // this read saw when it returned a head.
                    Handover::Held(held.unwrap().2)
                } else if later {
                    Handover::Unordered
                } else if own {
                    // Its own copy, aged out before the caller took the lock.
                    Handover::Outlasted
                } else if ok {
                    // A head nothing young stands for.
                    Handover::Unordered
                } else {
                    Handover::Error
                };
                assert_eq!(handed, expected, "{case}");
                let strong = hand_over_strong(held, read_started);
                assert_eq!(
                    strong,
                    (young && from_here).then(|| held.unwrap().2),
                    "{case}"
                );
            }
        }
    }
}

#[test]
fn of_equal_copies_read_at_one_instant_the_later_by_the_wall_clock_is_kept() {
    /// A copy and the wall-clock start of its read.
    #[derive(Clone, Copy, PartialEq, Debug)]
    struct Wall(u8);
    impl Snapshot for Wall {
        fn same_incarnation(&self, _: &Self) -> bool {
            true
        }
        fn newer(&self, _: &Self) -> bool {
            false
        }
        fn started_later(&self, other: &Self) -> bool {
            self.0 > other.0
        }
    }
    for order_of_ends in [[1, 2], [2, 1]] {
        let mut order = Order::first(0, Wall(0));
        let revision = order.revision();
        for wall in order_of_ends {
            order.end(Ended {
                started: 1,
                revision,
                seen: Seen::Head(Wall(wall)),
                first: true,
                clear_on_err: true,
                extra: false,
            });
        }
        assert_eq!(order.candidate(), Some(&Wall(2)), "{order_of_ends:?}");
    }
}

/// A read the order of starts would not have made leaves that order's copy
/// as it was; the held head then ages from that copy's start.
#[test]
fn an_extra_read_leaves_the_copy_of_the_order_of_starts() {
    let (a1, a2) = (head(0, 0, 0), head(1, 0, 1));
    for extra in [false, true] {
        let mut order = Order::first(0, a1);
        let revision = order.revision();
        let decision = order.end(Ended {
            started: 1,
            revision,
            seen: Seen::Head(a2),
            first: true,
            clear_on_err: true,
            extra,
        });
        let by_start = if extra { &a1 } else { &a2 };
        assert_eq!(
            (decision, order.held()),
            (Decision::Hold, Some((&a2, by_start))),
            "extra: {extra}"
        );
    }
}

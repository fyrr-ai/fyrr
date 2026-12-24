//! Deterministic model-based simulation tests for Write API request ordering
//! (`write_api::order::Order` + `Turn` + `Touches`): arrival-order publication
//! for overlapping document writes and `Touches::All` (schema/filter writes),
//! disjoint independence across namespaces and documents, conditional CAS
//! application, and deadlock-free withdrawal/cancellation.

use super::*;
use fyrr_test_support::sim::{Choice, Config, Failure, Model, Tape, replay, run};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Poll, Waker};

const SLOTS: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum TargetScope {
    Doc(u8),
    Docs(u8, u8),
    All,
}

impl TargetScope {
    fn to_touches(self) -> Touches {
        match self {
            Self::Doc(d) => Touches::Documents(BTreeSet::from([format!("d{d}")])),
            Self::Docs(a, b) => {
                Touches::Documents(BTreeSet::from([format!("d{a}"), format!("d{b}")]))
            }
            Self::All => Touches::All,
        }
    }

    fn meets(self, other: Self) -> bool {
        self.to_touches().meets(&other.to_touches())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum OrderAction {
    Arrive {
        slot: u8,
        ns: u8,
        scope: TargetScope,
    },
    /// Attempt to advance past `after_earlier_decisions` and call `decided()` + `touches()`.
    Decide { slot: u8 },
    /// Attempt to publish (polled once via `poll`, completes immediately if unblocked).
    TryPublish { slot: u8 },
    /// Withdraw/cancel a request (deadline exceeded or client abort -> drops `Turn`).
    Withdraw { slot: u8 },
}

struct PendingReq {
    arrival: u64,
    ns: u8,
    scope: TargetScope,
    decided: bool,
    turn: Option<Turn>,
}

struct OrderHarness {
    bug: Option<String>,
    order: Arc<Order>,
    slots: Vec<Option<PendingReq>>,
    published_log: Arc<StdMutex<Vec<(u64, u8, TargetScope)>>>,
    /// Per-(ns, doc) conditional ownership to verify strict arrival-order CAS.
    owners: Arc<StdMutex<BTreeMap<(u8, u8), u64>>>,
}

impl OrderHarness {
    fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
        let mut cx = Context::from_waker(Waker::noop());
        fut.poll(&mut cx)
    }

    fn ns_name(ns: u8) -> &'static str {
        if ns == 0 { "ns-a" } else { "ns-b" }
    }
}

struct OrderModel;

impl Model for OrderModel {
    type Action = OrderAction;
    type Harness = OrderHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> OrderHarness {
        OrderHarness {
            bug: bug.map(str::to_owned),
            order: Arc::<Order>::default(),
            slots: (0..SLOTS).map(|_| None).collect(),
            published_log: Arc::new(StdMutex::new(Vec::new())),
            owners: Arc::new(StdMutex::new(BTreeMap::new())),
        }
    }

    fn choices(&self, h: &OrderHarness) -> Vec<Choice<OrderAction>> {
        let mut out = Vec::new();
        for slot in 0..SLOTS {
            match &h.slots[usize::from(slot)] {
                None => {
                    for ns in 0..2 {
                        out.push(Choice::weighted(
                            OrderAction::Arrive {
                                slot,
                                ns,
                                scope: TargetScope::Doc(0),
                            },
                            3,
                        ));
                        out.push(Choice::weighted(
                            OrderAction::Arrive {
                                slot,
                                ns,
                                scope: TargetScope::Doc(1),
                            },
                            3,
                        ));
                        out.push(Choice::weighted(
                            OrderAction::Arrive {
                                slot,
                                ns,
                                scope: TargetScope::Docs(0, 2),
                            },
                            2,
                        ));
                        out.push(Choice::weighted(
                            OrderAction::Arrive {
                                slot,
                                ns,
                                scope: TargetScope::All,
                            },
                            2,
                        ));
                    }
                }
                Some(req) => {
                    if !req.decided {
                        out.push(Choice::weighted(OrderAction::Decide { slot }, 5));
                    } else {
                        out.push(Choice::weighted(OrderAction::TryPublish { slot }, 5));
                    }
                    out.push(Choice::weighted(OrderAction::Withdraw { slot }, 2));
                }
            }
        }
        out
    }

    async fn step(&self, h: &mut OrderHarness, action: &OrderAction) -> Result<(), Failure> {
        match *action {
            OrderAction::Arrive { slot, ns, scope } => {
                let idx = usize::from(slot);
                if h.slots[idx].is_some() {
                    return Ok(());
                }
                let turn = h.order.arrive(OrderHarness::ns_name(ns));
                let arrival = turn.at;
                h.slots[idx] = Some(PendingReq {
                    arrival,
                    ns,
                    scope,
                    decided: false,
                    turn: Some(turn),
                });
            }
            OrderAction::Decide { slot } => {
                let idx = usize::from(slot);
                let Some(req) = h.slots[idx].as_ref() else {
                    return Ok(());
                };
                if req.decided {
                    return Ok(());
                }
                let my_arrival = req.arrival;
                let my_ns = req.ns;
                let earlier_undecided =
                    h.slots.iter().flatten().any(|other| {
                        other.ns == my_ns && other.arrival < my_arrival && !other.decided
                    });

                let ready = if h.bug.as_deref() == Some("skip-decision-barrier") {
                    true
                } else {
                    let turn = req.turn.as_ref().unwrap();
                    let fut = turn.after_earlier_decisions();
                    tokio::pin!(fut);
                    OrderHarness::poll_once(fut).is_ready()
                };

                if ready && earlier_undecided {
                    return Err(Failure::new(
                        "decision-barrier-order",
                        format!(
                            "request {my_arrival} in ns {my_ns} passed after_earlier_decisions while an earlier request had not decided"
                        ),
                    ));
                }
                if !ready && !earlier_undecided {
                    return Err(Failure::new(
                        "decision-barrier-progress",
                        format!(
                            "request {my_arrival} in ns {my_ns} was blocked even though all earlier requests decided"
                        ),
                    ));
                }
                if ready {
                    let req = h.slots[idx].as_mut().unwrap();
                    let turn = req.turn.as_ref().unwrap();
                    turn.decided();
                    let touches = if h.bug.as_deref() == Some("skip-touches-all")
                        && req.scope == TargetScope::All
                    {
                        Touches::Documents(BTreeSet::from(["d99".into()]))
                    } else {
                        req.scope.to_touches()
                    };
                    turn.touches(touches).unwrap();
                    req.decided = true;
                }
            }
            OrderAction::TryPublish { slot } => {
                let idx = usize::from(slot);
                let Some(req) = h.slots[idx].as_ref() else {
                    return Ok(());
                };
                if !req.decided {
                    return Ok(());
                }
                let my_arrival = req.arrival;
                let my_ns = req.ns;
                let my_scope = req.scope;
                let earlier_conflict = h.slots.iter().flatten().any(|other| {
                    other.ns == my_ns
                        && other.arrival < my_arrival
                        && (!other.decided || other.scope.meets(my_scope))
                });

                let turn = h.slots[idx].as_mut().unwrap().turn.take().unwrap();
                let published_log = h.published_log.clone();
                let owners = h.owners.clone();
                // Check readiness without consuming `turn` when blocked:
                // `State::blocked` is exactly what `Turn::publish` waits on.
                let is_blocked = h.order.lock().blocked(turn.at);
                if is_blocked {
                    if !earlier_conflict {
                        // Put back before returning error.
                        h.slots[idx].as_mut().unwrap().turn = Some(turn);
                        return Err(Failure::new(
                            "disjoint-never-blocked",
                            format!(
                                "request {my_arrival} ({my_scope:?}) in ns {my_ns} blocked with no conflicting earlier request"
                            ),
                        ));
                    }
                    // Still blocked — confirm `Turn::publish` actually yields Pending if polled,
                    // wait: `publish` takes `self`, so keep `turn` parked until unblocked.
                    h.slots[idx].as_mut().unwrap().turn = Some(turn);
                    return Ok(());
                }

                if earlier_conflict {
                    // Put turn back and fail: real `Order` allowed overtaking a conflict!
                    h.slots[idx].as_mut().unwrap().turn = Some(turn);
                    return Err(Failure::new(
                        "no-conflict-overtake",
                        format!(
                            "request {my_arrival} ({my_scope:?}) in ns {my_ns} was unblocked despite conflicting earlier request"
                        ),
                    ));
                }

                let fut = turn.publish(|| {
                    published_log
                        .lock()
                        .unwrap()
                        .push((my_arrival, my_ns, my_scope));
                    if let TargetScope::Doc(d) = my_scope {
                        owners
                            .lock()
                            .unwrap()
                            .entry((my_ns, d))
                            .or_insert(my_arrival);
                    }
                });
                tokio::pin!(fut);
                let polled = OrderHarness::poll_once(fut);
                if polled.is_pending() {
                    return Err(Failure::new(
                        "publish-ready-completes",
                        "unblocked Turn::publish unexpectedly returned Pending",
                    ));
                }
                h.slots[idx] = None;
            }
            OrderAction::Withdraw { slot } => {
                let idx = usize::from(slot);
                if let Some(mut req) = h.slots[idx].take() {
                    if h.bug.as_deref() == Some("leak-dropped-turn") {
                        // Planted bug: leak the turn (forget it without dropping) so waiters deadlock.
                        if let Some(turn) = req.turn.take() {
                            std::mem::forget(turn);
                        }
                    } else {
                        drop(req.turn.take());
                    }
                }
            }
        }
        Ok(())
    }

    async fn check(&self, h: &OrderHarness) -> Result<(), Failure> {
        // Every pair of published conflicting requests in the same namespace
        // must appear in strictly increasing arrival order.
        let log = h.published_log.lock().unwrap();
        for (i, &(arr_a, ns_a, scope_a)) in log.iter().enumerate() {
            for &(arr_b, ns_b, scope_b) in &log[(i + 1)..] {
                if ns_a == ns_b && scope_a.meets(scope_b) && arr_b < arr_a {
                    return Err(Failure::new(
                        "arrival-order-preserved",
                        format!(
                            "conflicting requests in ns {ns_a} published out of order: {arr_a} ({scope_a:?}) before {arr_b} ({scope_b:?})"
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    async fn check_healed(&self, h: &mut OrderHarness) -> Result<(), Failure> {
        // Drain all remaining requests in arrival order: every remaining request
        // must decide and publish with zero deadlock and leave `order.waiting` empty.
        let mut remaining: Vec<usize> = h
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().map(|r| (r.arrival, i)))
            .collect::<BTreeMap<_, _>>()
            .into_values()
            .collect();
        for idx in remaining.drain(..) {
            if let Some(req) = h.slots[idx].as_mut() {
                if !req.decided {
                    let turn = req.turn.as_ref().unwrap();
                    let fut = turn.after_earlier_decisions();
                    tokio::pin!(fut);
                    if OrderHarness::poll_once(fut).is_pending() {
                        return Err(Failure::new(
                            "order-drain-liveness",
                            format!(
                                "request {} deadlocked waiting to decide during drain",
                                req.arrival
                            ),
                        ));
                    }
                    turn.decided();
                    turn.touches(req.scope.to_touches()).unwrap();
                    req.decided = true;
                }
                let turn = req.turn.take().unwrap();
                let fut = turn.publish(|| {});
                tokio::pin!(fut);
                if OrderHarness::poll_once(fut).is_pending() {
                    return Err(Failure::new(
                        "order-drain-liveness",
                        format!(
                            "request {} deadlocked waiting to publish during drain",
                            req.arrival
                        ),
                    ));
                }
            }
            h.slots[idx] = None;
        }
        if !h.order.lock().waiting.is_empty() {
            return Err(Failure::new(
                "order-drain-liveness",
                "order.waiting is not empty after all requests drained",
            ));
        }
        Ok(())
    }

    fn action_tag(&self, action: &OrderAction) -> Option<u8> {
        Some(match action {
            OrderAction::Arrive {
                scope: TargetScope::All,
                ..
            } => 0,
            OrderAction::Arrive { .. } => 1,
            OrderAction::Decide { .. } => 2,
            OrderAction::TryPublish { .. } => 3,
            OrderAction::Withdraw { .. } => 4,
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn write_api_order_simulation_passes() {
    let cfg = Config::new(0x02DE_0001).runs(150).max_steps(36).from_env();
    run(&OrderModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread")]
async fn write_api_order_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        ("skip-touches-all", "no-conflict-overtake", 5),
        ("skip-decision-barrier", "decision-barrier-order", 3),
        ("leak-dropped-turn", "decision-barrier-progress", 4),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = Config::new(0x02DE_BAD1)
            .runs(200)
            .max_steps(30)
            .drain_ratio(if bug == "leak-dropped-turn" {
                1.0
            } else {
                0.35
            })
            .plant_bug(bug);
        let outcome = run(&OrderModel, &cfg).await;
        let ce = outcome
            .counterexample()
            .unwrap_or_else(|| panic!("planted bug `{bug}` was not caught"));
        assert_eq!(
            ce.failure.id, expected_id,
            "unexpected id for `{bug}`:\n{ce}"
        );
        assert!(
            ce.tape.total_steps() <= max_steps,
            "expected `{bug}` <= {max_steps} steps, got {}:\n{ce}",
            ce.tape.total_steps()
        );
        let decoded = Tape::<OrderAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&OrderModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&OrderModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

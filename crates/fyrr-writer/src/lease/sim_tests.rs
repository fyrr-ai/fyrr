//! Deterministic model-based simulation tests for `LeaseGuard` and `head.json`
//! coordination, driven by `fyrr_test_support::sim` over an in-memory fault-injecting
//! `ObjectStore` and virtual wall + monotonic clocks.

use super::tests::held_store;
use super::*;
use chrono::{DateTime, TimeDelta, Utc};
use fyrr_core::clock::VirtualClock;
use fyrr_storage::hooked::Hooked;
use fyrr_test_support::sim::{Choice, Config, Failure, Model, Tape, replay, run};
use object_store::memory::InMemory;
use serde::{Deserialize, Serialize};
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, Ordering};

const WRITERS: u8 = 3;
const TTL_SECS: u64 = 3;
const NAMESPACE: &str = "sim-ns";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum PutFault {
    None,
    /// Transient storage error before the conditional PUT reaches storage.
    FailBefore,
    /// Conditional PUT commits in storage, then its response is lost (503).
    AppliedWithoutResponse,
    /// Conditional PUT is rejected with `412 Precondition Failed` before writing.
    Precondition,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum LeaseAction {
    Acquire {
        writer: u8,
        fault: PutFault,
    },
    /// Two writers race `acquire_on` concurrently via `tokio::join!`.
    RaceAcquire {
        a: u8,
        b: u8,
    },
    Renew {
        writer: u8,
        fault: PutFault,
    },
    Publish {
        writer: u8,
        fault: PutFault,
    },
    /// A live holder races `publish` and `renew_once` concurrently.
    RacePublishRenew {
        writer: u8,
        fault: PutFault,
    },
    Release {
        writer: u8,
        fault: PutFault,
    },
    Crash {
        writer: u8,
    },
    /// Advance both virtual wall clock and Tokio monotonic clock together.
    AdvanceBoth {
        secs: u64,
    },
    /// Advance only wall clock (simulates another host's clock running ahead).
    SkewWallClock {
        secs: u64,
    },
    /// Advance only Tokio monotonic clock (simulates local process pause).
    PauseMonotonic {
        secs: u64,
    },
}

struct LeaseHarness {
    _clock: VirtualClock,
    raw_store: Arc<dyn ObjectStore>,
    store: Arc<dyn ObjectStore>,
    next_fault: Arc<StdMutex<PutFault>>,
    injected_ambiguous: Arc<AtomicBool>,
    path: Path,
    ttl: Duration,
    s3_mode: bool,
    bug: Option<String>,
    writers: Vec<Option<Arc<LeaseGuard>>>,
    /// Thin reference facts the store alone cannot report.
    max_observed_epoch: u64,
    max_observed_seq: u64,
    max_acknowledged_seq: u64,
}

impl LeaseHarness {
    async fn read_head(&self) -> Result<ServingHead, Failure> {
        fyrr_storage::read_contract(self.raw_store.as_ref(), &self.path)
            .await
            .map_err(|e| Failure::new("head-readable", format!("failed to parse head.json: {e}")))
    }

    fn arm_fault(&self, fault: PutFault) {
        self.injected_ambiguous.store(false, Ordering::SeqCst);
        *self.next_fault.lock().unwrap() = fault;
    }

    fn clear_fault(&self) {
        *self.next_fault.lock().unwrap() = PutFault::None;
    }

    fn noop_observed() -> fyrr_storage::ObservedDurability {
        // Non-local URI yields `ObservedDurability(None)` without opening any backend.
        let cfg = fyrr_core::config::parse(
            "[namespace]\nname='sim-ns'\n[storage]\nuri='s3://sim-bucket/ns'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        fyrr_storage::observed_durability(&cfg).unwrap()
    }
}

struct LeaseModel {
    s3_mode: bool,
}

impl Model for LeaseModel {
    type Action = LeaseAction;
    type Harness = LeaseHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> LeaseHarness {
        let start = DateTime::<Utc>::from_timestamp(1_770_000_000, 0).unwrap();
        let clock = VirtualClock::start(start);
        let raw_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let next_fault = Arc::new(StdMutex::new(PutFault::None));
        let injected_ambiguous = Arc::new(AtomicBool::new(false));
        let hooked = Hooked::new(raw_store.clone()).on_put({
            let next_fault = next_fault.clone();
            let injected_ambiguous = injected_ambiguous.clone();
            move |inner, path, payload, options| {
                let fault = {
                    let mut slot = next_fault.lock().unwrap();
                    let f = *slot;
                    *slot = PutFault::None;
                    f
                };
                let injected_ambiguous = injected_ambiguous.clone();
                async move {
                    match fault {
                        PutFault::None => inner.put_opts(&path, payload, options).await,
                        PutFault::FailBefore => {
                            injected_ambiguous.store(true, Ordering::SeqCst);
                            Err(object_store::Error::Generic {
                                store: "sim",
                                source: "injected 503 before put".into(),
                            })
                        }
                        PutFault::Precondition => Err(object_store::Error::Precondition {
                            path: path.to_string(),
                            source: "injected 412 precondition".into(),
                        }),
                        PutFault::AppliedWithoutResponse => {
                            let applied = inner.put_opts(&path, payload, options).await;
                            match applied {
                                Ok(_) => {
                                    injected_ambiguous.store(true, Ordering::SeqCst);
                                    Err(object_store::Error::Generic {
                                        store: "sim",
                                        source: "injected 503 after put committed".into(),
                                    })
                                }
                                Err(err) => Err(err),
                            }
                        }
                    }
                }
            }
        });
        let store: Arc<dyn ObjectStore> = Arc::new(hooked);
        let path = Path::from(format!("namespaces/{NAMESPACE}/head.json"));

        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace = NAMESPACE.to_owned();
        head.lease = None;
        if let Some(content) = &mut head.content {
            content.sequence = 1;
            content.publication_id = "pub-000001".to_owned();
            content.lance_version = 1;
            content.manifest = "publications/pub-000001.json".to_owned();
            content.committed_at = start;
        }
        head.updated_at = start;
        cas_put(raw_store.as_ref(), &path, &head, PutMode::Create)
            .await
            .unwrap();

        LeaseHarness {
            _clock: clock,
            raw_store,
            store,
            next_fault,
            injected_ambiguous,
            path,
            ttl: Duration::from_secs(TTL_SECS),
            s3_mode: self.s3_mode,
            bug: bug.map(str::to_owned),
            writers: vec![None; usize::from(WRITERS)],
            max_observed_epoch: 0,
            max_observed_seq: 1,
            max_acknowledged_seq: 1,
        }
    }

    fn choices(&self, h: &LeaseHarness) -> Vec<Choice<LeaseAction>> {
        let mut out = Vec::new();
        for w in 0..WRITERS {
            let held = h.writers[usize::from(w)].is_some();
            if !held {
                out.push(Choice::weighted(
                    LeaseAction::Acquire {
                        writer: w,
                        fault: PutFault::None,
                    },
                    4,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Acquire {
                        writer: w,
                        fault: PutFault::FailBefore,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Acquire {
                        writer: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    1,
                ));
            } else {
                out.push(Choice::weighted(
                    LeaseAction::Publish {
                        writer: w,
                        fault: PutFault::None,
                    },
                    4,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Publish {
                        writer: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    2,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Publish {
                        writer: w,
                        fault: PutFault::Precondition,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Publish {
                        writer: w,
                        fault: PutFault::FailBefore,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Renew {
                        writer: w,
                        fault: PutFault::None,
                    },
                    3,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Renew {
                        writer: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Release {
                        writer: w,
                        fault: PutFault::None,
                    },
                    3,
                ));
                out.push(Choice::weighted(
                    LeaseAction::Release {
                        writer: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    1,
                ));
                out.push(Choice::weighted(LeaseAction::Crash { writer: w }, 2));
            }
        }
        // Concurrent races between free writers and between publish/renew.
        for a in 0..WRITERS {
            for b in (a + 1)..WRITERS {
                if h.writers[usize::from(a)].is_none() && h.writers[usize::from(b)].is_none() {
                    out.push(Choice::weighted(LeaseAction::RaceAcquire { a, b }, 2));
                }
            }
            if h.writers[usize::from(a)].is_some() {
                out.push(Choice::weighted(
                    LeaseAction::RacePublishRenew {
                        writer: a,
                        fault: PutFault::None,
                    },
                    2,
                ));
                out.push(Choice::weighted(
                    LeaseAction::RacePublishRenew {
                        writer: a,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    1,
                ));
            }
        }
        out.push(Choice::weighted(LeaseAction::AdvanceBoth { secs: 1 }, 3));
        out.push(Choice::weighted(LeaseAction::AdvanceBoth { secs: 4 }, 2));
        out.push(Choice::weighted(LeaseAction::SkewWallClock { secs: 4 }, 1));
        out.push(Choice::weighted(LeaseAction::PauseMonotonic { secs: 4 }, 1));
        out
    }

    async fn step(&self, h: &mut LeaseHarness, action: &LeaseAction) -> Result<(), Failure> {
        match *action {
            LeaseAction::Acquire { writer, fault } => {
                let idx = usize::from(writer);
                if h.writers[idx].is_some() {
                    return Ok(());
                }
                let prev_epoch = h.max_observed_epoch;
                let precondition_is_certain = if h.bug.as_deref() == Some("s3-precondition-certain")
                {
                    true
                } else {
                    !h.s3_mode
                };
                h.arm_fault(fault);
                let result = LeaseGuard::acquire_on(
                    h.store.clone(),
                    h.path.clone(),
                    NAMESPACE,
                    LeaseHarness::noop_observed(),
                    h.ttl,
                    precondition_is_certain,
                    &format!("{NAMESPACE}:w{writer}"),
                    None,
                )
                .await;
                h.clear_fault();

                if let Ok(guard) = result {
                    if guard.holder().epoch <= prev_epoch {
                        return Err(Failure::new(
                            "acquire-epoch-strictly-increases",
                            format!(
                                "writer {writer} acquired epoch {} <= previous max {prev_epoch}",
                                guard.holder().epoch
                            ),
                        ));
                    }
                    h.writers[idx] = Some(guard);
                }
            }
            LeaseAction::RaceAcquire { a, b } => {
                if a == b
                    || h.writers[usize::from(a)].is_some()
                    || h.writers[usize::from(b)].is_some()
                {
                    return Ok(());
                }
                let prev_epoch = h.max_observed_epoch;
                let precondition_is_certain = !h.s3_mode;
                // Hold the first PUT until the second racer also reads head.json,
                // guaranteeing real interleaving of two concurrent acquisitions.
                let base_a: Arc<dyn ObjectStore> =
                    if h.bug.as_deref() == Some("race-double-acquire") {
                        // Planted bug: store drops conditional CAS (Overwrite), so both
                        // concurrent racers succeed on the same ETag!
                        Arc::new(Hooked::new(h.store.clone()).on_put(
                            |inner, path, payload, mut opts| async move {
                                opts.mode = PutMode::Overwrite;
                                inner.put_opts(&path, payload, opts).await
                            },
                        ))
                    } else {
                        h.store.clone()
                    };
                let (store_a, entered, resume) = held_store(base_a, false);
                let store_b: Arc<dyn ObjectStore> =
                    if h.bug.as_deref() == Some("race-double-acquire") {
                        Arc::new(Hooked::new(h.store.clone()).on_put(
                            |inner, path, payload, mut opts| async move {
                                opts.mode = PutMode::Overwrite;
                                inner.put_opts(&path, payload, opts).await
                            },
                        ))
                    } else {
                        h.store.clone()
                    };
                let tag_a = format!("{NAMESPACE}:w{a}");
                let tag_b = format!("{NAMESPACE}:w{b}");
                let fut_a = LeaseGuard::acquire_on(
                    store_a,
                    h.path.clone(),
                    NAMESPACE,
                    LeaseHarness::noop_observed(),
                    h.ttl,
                    precondition_is_certain,
                    &tag_a,
                    None,
                );
                let fut_b = async {
                    // Wait until A reaches its conditional PUT (if head is free),
                    // then run B concurrently and release A so both race on the same ETag.
                    let _ =
                        tokio::time::timeout(Duration::from_millis(5), entered.notified()).await;
                    let res = LeaseGuard::acquire_on(
                        store_b,
                        h.path.clone(),
                        NAMESPACE,
                        LeaseHarness::noop_observed(),
                        h.ttl,
                        precondition_is_certain,
                        &tag_b,
                        None,
                    )
                    .await;
                    resume.notify_one();
                    res
                };
                let (res_a, res_b) = tokio::join!(fut_a, fut_b);
                match (res_a, res_b) {
                    (Ok(ga), Ok(gb)) => {
                        return Err(Failure::new(
                            "acquire-race-exclusivity",
                            format!(
                                "both writers {a} (epoch {}) and {b} (epoch {}) won concurrent acquire",
                                ga.holder().epoch,
                                gb.holder().epoch
                            ),
                        ));
                    }
                    (Ok(g), Err(_)) => {
                        if g.holder().epoch <= prev_epoch {
                            return Err(Failure::new(
                                "acquire-epoch-strictly-increases",
                                format!("racer {a} epoch {} <= {prev_epoch}", g.holder().epoch),
                            ));
                        }
                        h.writers[usize::from(a)] = Some(g);
                    }
                    (Err(_), Ok(g)) => {
                        if g.holder().epoch <= prev_epoch {
                            return Err(Failure::new(
                                "acquire-epoch-strictly-increases",
                                format!("racer {b} epoch {} <= {prev_epoch}", g.holder().epoch),
                            ));
                        }
                        h.writers[usize::from(b)] = Some(g);
                    }
                    (Err(_), Err(_)) => {}
                }
            }
            LeaseAction::RacePublishRenew { writer, fault } => {
                let Some(guard) = h.writers[usize::from(writer)].clone() else {
                    return Ok(());
                };
                let Ok(mut next) = guard.head().await else {
                    return Ok(());
                };
                let next_seq = next
                    .content
                    .as_ref()
                    .map_or(1, |c| c.sequence.saturating_add(1));
                let now = fyrr_core::clock::now();
                if let Some(content) = &mut next.content {
                    content.sequence = next_seq;
                    content.publication_id = format!("pub-{next_seq:06}");
                    content.lance_version = next_seq;
                    content.manifest = format!("publications/pub-{next_seq:06}.json");
                    content.committed_at = now;
                }
                next.updated_at = now;

                h.arm_fault(fault);
                let (pub_res, _renew_ok) = tokio::join!(guard.publish(next), guard.renew_once());
                h.clear_fault();

                if pub_res.is_ok() {
                    if next_seq > h.max_acknowledged_seq {
                        h.max_acknowledged_seq = next_seq;
                    }
                    if !guard.published().await {
                        return Err(Failure::new(
                            "published-flag-set",
                            "concurrent publish returned Ok but published() is false",
                        ));
                    }
                }
            }
            LeaseAction::Renew { writer, fault } => {
                let Some(guard) = h.writers[usize::from(writer)].clone() else {
                    return Ok(());
                };
                h.arm_fault(fault);
                let _ = guard.renew_once().await;
                h.clear_fault();
            }
            LeaseAction::Publish { writer, fault } => {
                let Some(guard) = h.writers[usize::from(writer)].clone() else {
                    return Ok(());
                };
                let Ok(mut next) = guard.head().await else {
                    return Ok(());
                };
                let next_seq = next
                    .content
                    .as_ref()
                    .map_or(1, |c| c.sequence.saturating_add(1));
                let now = fyrr_core::clock::now();
                if let Some(content) = &mut next.content {
                    content.sequence = next_seq;
                    content.publication_id = format!("pub-{next_seq:06}");
                    content.lance_version = next_seq;
                    content.manifest = format!("publications/pub-{next_seq:06}.json");
                    content.committed_at = now;
                }
                next.updated_at = now;

                h.arm_fault(fault);
                let res = guard.publish(next).await;
                h.clear_fault();

                match res {
                    Ok(()) => {
                        if next_seq > h.max_acknowledged_seq {
                            h.max_acknowledged_seq = next_seq;
                        }
                        if !guard.published().await {
                            return Err(Failure::new(
                                "published-flag-set",
                                "publish returned Ok but published() is false",
                            ));
                        }
                    }
                    Err(WriterError::HeadCasFailed) => {
                        let uncertain = guard.write_uncertain().await;
                        if h.injected_ambiguous.load(Ordering::SeqCst) {
                            if !uncertain {
                                return Err(Failure::new(
                                    "publish-reply-certainty",
                                    format!(
                                        "ambiguous {fault:?} failure must mark write_uncertain()"
                                    ),
                                ));
                            }
                        } else if fault == PutFault::Precondition {
                            let expect_uncertain = h.s3_mode;
                            if uncertain != expect_uncertain {
                                return Err(Failure::new(
                                    "publish-reply-certainty",
                                    format!(
                                        "412 precondition in s3_mode={} yielded uncertain={uncertain}, expected {expect_uncertain}",
                                        h.s3_mode
                                    ),
                                ));
                            }
                        }
                    }
                    Err(_) => {}
                }
            }
            LeaseAction::Release { writer, fault } => {
                let idx = usize::from(writer);
                let Some(guard) = h.writers[idx].take() else {
                    return Ok(());
                };
                let expected_epoch = guard.holder().epoch;

                if h.bug.as_deref() == Some("clobber-on-release") {
                    // Planted bug: release verifies lease ownership via `stored()`
                    // but writes back its stale cached head instead of the stored
                    // head, clobbering a publish whose response was lost.
                    let stale = guard.state.lock().await.held.document.clone();
                    if let Ok((_, version)) = guard.stored().await {
                        let mut broken = stale;
                        if let Some(lease) = &mut broken.lease {
                            lease.expires_at = DateTime::UNIX_EPOCH;
                        }
                        let _ = cas_put(
                            h.raw_store.as_ref(),
                            &h.path,
                            &broken,
                            PutMode::Update(version),
                        )
                        .await;
                    }
                    return Ok(());
                }

                if h.bug.as_deref() == Some("drop-epoch-on-release") {
                    // Planted bug: release clears head.lease to None instead of
                    // retaining the epoch with UNIX_EPOCH expiry.
                    if let Ok((mut head, version)) = guard.stored().await {
                        head.lease = None;
                        let _ = cas_put(
                            h.raw_store.as_ref(),
                            &h.path,
                            &head,
                            PutMode::Update(version),
                        )
                        .await;
                    }
                    return Ok(());
                }

                h.arm_fault(fault);
                let released = guard.release_head().await;
                h.clear_fault();

                if let Ok(Some(head)) = released {
                    let retained = head.lease.as_ref().is_some_and(|l| {
                        l.epoch == expected_epoch && l.expires_at == DateTime::UNIX_EPOCH
                    });
                    if !retained {
                        return Err(Failure::new(
                            "release-retains-epoch",
                            format!(
                                "released head did not retain epoch {expected_epoch} with UNIX_EPOCH: {:?}",
                                head.lease
                            ),
                        ));
                    }
                }
            }
            LeaseAction::Crash { writer } => {
                let crashed = h.writers[usize::from(writer)].take();
                if crashed.is_some() && h.bug.as_deref() == Some("wedge-lease") {
                    // Planted bug: crashed holder leaves a lease that never expires.
                    if let Ok(object) = h.raw_store.get(&h.path).await {
                        let version = version_of(&object.meta);
                        if let Ok(mut head) =
                            serde_json::from_slice::<ServingHead>(&object.bytes().await.unwrap())
                        {
                            if let Some(lease) = &mut head.lease {
                                lease.expires_at = fyrr_core::clock::now() + TimeDelta::days(365);
                            }
                            let _ = cas_put(
                                h.raw_store.as_ref(),
                                &h.path,
                                &head,
                                PutMode::Update(version),
                            )
                            .await;
                        }
                    }
                }
            }
            LeaseAction::AdvanceBoth { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
                tokio::time::advance(Duration::from_secs(secs)).await;
            }
            LeaseAction::SkewWallClock { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
            }
            LeaseAction::PauseMonotonic { secs } => {
                tokio::time::advance(Duration::from_secs(secs)).await;
            }
        }
        let head = h.read_head().await?;
        let stored_epoch = head.lease.as_ref().map_or(0, |l| l.epoch);
        if stored_epoch < h.max_observed_epoch {
            return Err(Failure::new(
                "epoch-monotonic",
                format!(
                    "stored epoch {stored_epoch} regressed below {}",
                    h.max_observed_epoch
                ),
            ));
        }
        h.max_observed_epoch = stored_epoch;
        let stored_seq = head.content.as_ref().map_or(0, |c| c.sequence);
        if stored_seq < h.max_observed_seq {
            return Err(Failure::new(
                "sequence-monotonic",
                format!(
                    "stored sequence {stored_seq} regressed below {}",
                    h.max_observed_seq
                ),
            ));
        }
        h.max_observed_seq = stored_seq;
        Ok(())
    }

    async fn check(&self, h: &LeaseHarness) -> Result<(), Failure> {
        let head = h.read_head().await?;

        // 1. Stored epoch is monotonically non-decreasing; never dropped once taken.
        let stored_epoch = head.lease.as_ref().map_or(0, |l| l.epoch);
        if stored_epoch < h.max_observed_epoch {
            return Err(Failure::new(
                "epoch-monotonic",
                format!(
                    "stored epoch {stored_epoch} regressed below max observed {}",
                    h.max_observed_epoch
                ),
            ));
        }
        // Note: `check` takes `&LeaseHarness` so we track high-water marks below in `check_monotonic`,
        // and we also verify against `max_acknowledged_seq` directly.

        // 2. Stored content sequence never regresses below any acknowledged publish.
        let stored_seq = head.content.as_ref().map_or(0, |c| c.sequence);
        if stored_seq < h.max_acknowledged_seq {
            return Err(Failure::new(
                "committed-publish-preserved",
                format!(
                    "stored sequence {stored_seq} regressed below acknowledged {}",
                    h.max_acknowledged_seq
                ),
            ));
        }
        if stored_seq < h.max_observed_seq {
            return Err(Failure::new(
                "sequence-monotonic",
                format!(
                    "stored sequence {stored_seq} regressed below previously stored {}",
                    h.max_observed_seq
                ),
            ));
        }

        // 3. Lease exclusivity: at most one writer can pass `held_in_storage()`.
        let mut live_holders = Vec::new();
        for (idx, slot) in h.writers.iter().enumerate() {
            if let Some(guard) = slot
                && guard.held_in_storage().await.is_ok()
            {
                live_holders.push((idx, guard.holder().epoch));
            }
        }
        if live_holders.len() > 1 {
            return Err(Failure::new(
                "lease-exclusivity",
                format!("multiple writers believe they hold storage lease: {live_holders:?}"),
            ));
        }
        Ok(())
    }

    async fn check_healed(&self, h: &mut LeaseHarness) -> Result<(), Failure> {
        // Clear any pending fault and advance past TTL so any abandoned lease lapses.
        h.clear_fault();
        let drain = TTL_SECS + 1;
        h._clock.advance(TimeDelta::seconds(drain as i64));
        tokio::time::advance(Duration::from_secs(drain)).await;

        // A fresh writer must now be able to acquire, publish seq+1, and release cleanly.
        let before = h.read_head().await?;
        let before_seq = before.content.as_ref().map_or(0, |c| c.sequence);
        let guard = LeaseGuard::acquire_on(
            h.raw_store.clone(),
            h.path.clone(),
            NAMESPACE,
            LeaseHarness::noop_observed(),
            h.ttl,
            !h.s3_mode,
            &format!("{NAMESPACE}:healer"),
            None,
        )
        .await
        .map_err(|e| {
            Failure::new(
                "heal-liveness",
                format!("fresh writer could not acquire lease after heal + TTL: {e}"),
            )
        })?;
        let mut next = guard
            .head()
            .await
            .map_err(|e| Failure::new("heal-liveness", format!("healer lost fresh lease: {e}")))?;
        let target_seq = before_seq + 1;
        let now = fyrr_core::clock::now();
        if let Some(content) = &mut next.content {
            content.sequence = target_seq;
            content.publication_id = format!("pub-{target_seq:06}");
            content.lance_version = target_seq;
            content.manifest = format!("publications/pub-{target_seq:06}.json");
            content.committed_at = now;
        }
        next.updated_at = now;
        guard
            .publish(next)
            .await
            .map_err(|e| Failure::new("heal-liveness", format!("healer failed to publish: {e}")))?;
        guard
            .release_head()
            .await
            .map_err(|e| Failure::new("heal-liveness", format!("healer failed to release: {e}")))?;
        let after = h.read_head().await?;
        let after_seq = after.content.as_ref().map_or(0, |c| c.sequence);
        if after_seq != target_seq {
            return Err(Failure::new(
                "heal-liveness",
                format!("healer published {target_seq} but stored head has {after_seq}"),
            ));
        }
        Ok(())
    }

    fn action_tag(&self, action: &LeaseAction) -> Option<u8> {
        Some(match action {
            LeaseAction::Acquire {
                fault: PutFault::None,
                ..
            } => 0,
            LeaseAction::Acquire { .. } => 1,
            LeaseAction::RaceAcquire { .. } => 10,
            LeaseAction::Renew { .. } => 2,
            LeaseAction::Publish {
                fault: PutFault::None,
                ..
            } => 3,
            LeaseAction::Publish { .. } => 4,
            LeaseAction::RacePublishRenew { .. } => 11,
            LeaseAction::Release { .. } => 5,
            LeaseAction::Crash { .. } => 6,
            LeaseAction::AdvanceBoth { .. } => 7,
            LeaseAction::SkewWallClock { .. } => 8,
            LeaseAction::PauseMonotonic { .. } => 9,
        })
    }

    fn shrink_action(&self, action: &LeaseAction) -> Vec<LeaseAction> {
        let simpler_fault = |f: PutFault| match f {
            PutFault::None => Vec::new(),
            _ => vec![PutFault::None],
        };
        match *action {
            LeaseAction::Acquire { writer, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| LeaseAction::Acquire { writer, fault: f })
                .collect(),
            LeaseAction::Renew { writer, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| LeaseAction::Renew { writer, fault: f })
                .collect(),
            LeaseAction::Publish { writer, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| LeaseAction::Publish { writer, fault: f })
                .collect(),
            LeaseAction::RacePublishRenew { writer, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| LeaseAction::RacePublishRenew { writer, fault: f })
                .collect(),
            LeaseAction::Release { writer, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| LeaseAction::Release { writer, fault: f })
                .collect(),
            LeaseAction::AdvanceBoth { secs } if secs > 1 => {
                vec![LeaseAction::AdvanceBoth { secs: 1 }]
            }
            LeaseAction::SkewWallClock { secs } if secs > 1 => {
                vec![LeaseAction::SkewWallClock { secs: 1 }]
            }
            LeaseAction::PauseMonotonic { secs } if secs > 1 => {
                vec![LeaseAction::PauseMonotonic { secs: 1 }]
            }
            LeaseAction::RaceAcquire { .. }
            | LeaseAction::Crash { .. }
            | LeaseAction::AdvanceBoth { .. }
            | LeaseAction::SkewWallClock { .. }
            | LeaseAction::PauseMonotonic { .. } => Vec::new(),
        }
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn lease_coordination_simulation_passes_for_local_and_s3_semantics() {
    for (seed, s3_mode) in [(0xF122_0001, false), (0xF122_0002, true)] {
        let model = LeaseModel { s3_mode };
        let cfg = Config::new(seed).runs(80).max_steps(28).from_env();
        run(&model, &cfg).await.assert_passed();
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn lease_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        ("clobber-on-release", true, "sequence-monotonic", 4),
        ("drop-epoch-on-release", false, "epoch-monotonic", 2),
        (
            "s3-precondition-certain",
            true,
            "publish-reply-certainty",
            2,
        ),
        ("wedge-lease", false, "heal-liveness", 2),
        ("race-double-acquire", false, "acquire-race-exclusivity", 1),
    ];
    for (bug, s3_mode, expected_id, max_shrunk_steps) in cases {
        let model = LeaseModel { s3_mode };
        let cfg = Config::new(0xBAD_5EED)
            .runs(120)
            .max_steps(24)
            .drain_ratio(if bug == "wedge-lease" { 1.0 } else { 0.35 })
            .plant_bug(bug);
        let outcome = run(&model, &cfg).await;
        let ce = outcome
            .counterexample()
            .unwrap_or_else(|| panic!("planted bug `{bug}` was not caught"));
        assert_eq!(
            ce.failure.id, expected_id,
            "unexpected failure id for planted bug `{bug}`:\n{ce}"
        );
        assert!(
            ce.tape.total_steps() <= max_shrunk_steps,
            "expected `{bug}` to shrink to <= {max_shrunk_steps} steps, got {}:\n{ce}",
            ce.tape.total_steps()
        );
        // Verify portable replay token reproduces the exact shrunk failure.
        let decoded = Tape::<LeaseAction>::decode_token(&ce.token).unwrap();
        let replayed = replay(&model, &decoded, Some(bug))
            .await
            .expect_err("replayed token must reproduce the planted bug");
        assert_eq!(replayed.failure.id, expected_id);
        // And without the planted bug, the exact same shrunk tape passes!
        replay(&model, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

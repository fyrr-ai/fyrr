//! Deterministic model-based simulation tests for `CursorLease` (`sync_lease.rs`):
//! Create self-adoption under S3 retries, `Live / Failed / Lost` poisoning,
//! concurrent worker races, clock skew, crashes, and recovery.

use super::*;
use chrono::{DateTime, TimeDelta, Utc};
use fyrr_core::clock::VirtualClock;
use fyrr_core::connector::LastEnvelope;
use fyrr_reader::storage::hooked::Hooked;
use fyrr_test_support::sim::{Choice, Config as SimConfig, Failure, Model, Tape, replay, run};
use object_store::memory::InMemory;
use serde::{Deserialize, Serialize};
use std::sync::Mutex as StdMutex;

const WORKERS: u8 = 3;
const TTL_SECS: u64 = 3;
const SOURCE: &str = "src-a";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum PutFault {
    None,
    FailBefore,
    AppliedWithoutResponse,
    Precondition,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum CursorAction {
    Acquire { worker: u8, fault: PutFault },
    RaceAcquire { a: u8, b: u8 },
    WriteProgress { worker: u8, fault: PutFault },
    Renew { worker: u8, fault: PutFault },
    Release { worker: u8, fault: PutFault },
    Crash { worker: u8 },
    AdvanceBoth { secs: u64 },
    SkewWallClock { secs: u64 },
    PauseMonotonic { secs: u64 },
}

struct CursorHarness {
    _clock: VirtualClock,
    config: Config,
    raw_store: Arc<dyn ObjectStore>,
    store: Arc<dyn ObjectStore>,
    next_fault: Arc<StdMutex<PutFault>>,
    path: Path,
    ttl: Duration,
    bug: Option<String>,
    workers: Vec<Option<Arc<CursorLease>>>,
    max_observed_epoch: u64,
    max_observed_seq: u64,
    max_acknowledged_seq: u64,
}

impl CursorHarness {
    fn sim_config() -> Config {
        fyrr_core::config::parse(
            "[namespace]\nname='sim-cursor'\n[storage]\nuri='s3://sim-bucket/ns'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config
    }

    fn arm_fault(&self, fault: PutFault) {
        *self.next_fault.lock().unwrap() = fault;
    }

    fn clear_fault(&self) {
        *self.next_fault.lock().unwrap() = PutFault::None;
    }

    async fn read_cursor(&self) -> Result<Option<CursorState>, Failure> {
        CursorLease::read(
            &self.config,
            self.raw_store.as_ref(),
            &self.path,
            SOURCE,
            SyncKind::Content,
        )
        .await
        .map(|opt| opt.map(|(state, _)| state))
        .map_err(|e| Failure::new("cursor-readable", format!("failed reading cursor: {e}")))
    }

    async fn acquire_with_store(
        &self,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Arc<CursorLease>, WriterError> {
        let observed = fyrr_reader::storage::observed_durability(&self.config)?;
        let held = match CursorLease::read(
            &self.config,
            store.as_ref(),
            &self.path,
            SOURCE,
            SyncKind::Content,
        )
        .await?
        {
            Some((state, version)) => {
                CursorLease::take_cursor(
                    &self.config,
                    store.as_ref(),
                    &self.path,
                    state,
                    PutMode::Update(version),
                    self.ttl,
                )
                .await?
            }
            None => {
                let state = initial_cursor(&self.config, SOURCE, SyncKind::Content);
                CursorLease::take_cursor(
                    &self.config,
                    store.as_ref(),
                    &self.path,
                    state,
                    PutMode::Create,
                    self.ttl,
                )
                .await?
            }
        };
        Ok(Arc::new(CursorLease {
            observed,
            store,
            path: self.path.clone(),
            held: Mutex::new(HeldCursor {
                held,
                status: CursorStatus::Live,
            }),
            ttl: self.ttl,
        }))
    }
}

struct CursorModel;

impl Model for CursorModel {
    type Action = CursorAction;
    type Harness = CursorHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> CursorHarness {
        let start = DateTime::<Utc>::from_timestamp(1_770_000_000, 0).unwrap();
        let clock = VirtualClock::start(start);
        let config = CursorHarness::sim_config();
        let raw_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let next_fault = Arc::new(StdMutex::new(PutFault::None));
        let hooked = Hooked::new(raw_store.clone()).on_put({
            let next_fault = next_fault.clone();
            move |inner, path, payload, options| {
                let fault = {
                    let mut slot = next_fault.lock().unwrap();
                    let f = *slot;
                    *slot = PutFault::None;
                    f
                };
                async move {
                    match fault {
                        PutFault::None => inner.put_opts(&path, payload, options).await,
                        PutFault::FailBefore => Err(object_store::Error::Generic {
                            store: "sim",
                            source: "injected 503 before put".into(),
                        }),
                        PutFault::Precondition => Err(object_store::Error::Precondition {
                            path: path.to_string(),
                            source: "injected 412 precondition".into(),
                        }),
                        PutFault::AppliedWithoutResponse => {
                            let applied = inner.put_opts(&path, payload, options).await;
                            match applied {
                                Ok(_) => Err(object_store::Error::Generic {
                                    store: "sim",
                                    source: "injected 503 after put committed".into(),
                                }),
                                Err(err) => Err(err),
                            }
                        }
                    }
                }
            }
        });
        let store: Arc<dyn ObjectStore> = Arc::new(hooked);
        let path = cursor_path(
            &Path::from("namespaces/sim-cursor"),
            SOURCE,
            SyncKind::Content,
        );
        CursorHarness {
            _clock: clock,
            config,
            raw_store,
            store,
            next_fault,
            path,
            ttl: Duration::from_secs(TTL_SECS),
            bug: bug.map(str::to_owned),
            workers: vec![None; usize::from(WORKERS)],
            max_observed_epoch: 0,
            max_observed_seq: 0,
            max_acknowledged_seq: 0,
        }
    }

    fn choices(&self, h: &CursorHarness) -> Vec<Choice<CursorAction>> {
        let mut out = Vec::new();
        for w in 0..WORKERS {
            if h.workers[usize::from(w)].is_none() {
                out.push(Choice::weighted(
                    CursorAction::Acquire {
                        worker: w,
                        fault: PutFault::None,
                    },
                    4,
                ));
                out.push(Choice::weighted(
                    CursorAction::Acquire {
                        worker: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    2,
                ));
                out.push(Choice::weighted(
                    CursorAction::Acquire {
                        worker: w,
                        fault: PutFault::FailBefore,
                    },
                    1,
                ));
            } else {
                out.push(Choice::weighted(
                    CursorAction::WriteProgress {
                        worker: w,
                        fault: PutFault::None,
                    },
                    4,
                ));
                out.push(Choice::weighted(
                    CursorAction::WriteProgress {
                        worker: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    2,
                ));
                out.push(Choice::weighted(
                    CursorAction::WriteProgress {
                        worker: w,
                        fault: PutFault::Precondition,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    CursorAction::Renew {
                        worker: w,
                        fault: PutFault::None,
                    },
                    3,
                ));
                out.push(Choice::weighted(
                    CursorAction::Renew {
                        worker: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    CursorAction::Release {
                        worker: w,
                        fault: PutFault::None,
                    },
                    3,
                ));
                out.push(Choice::weighted(
                    CursorAction::Release {
                        worker: w,
                        fault: PutFault::AppliedWithoutResponse,
                    },
                    1,
                ));
                out.push(Choice::weighted(CursorAction::Crash { worker: w }, 2));
            }
        }
        for a in 0..WORKERS {
            for b in (a + 1)..WORKERS {
                if h.workers[usize::from(a)].is_none() && h.workers[usize::from(b)].is_none() {
                    out.push(Choice::weighted(CursorAction::RaceAcquire { a, b }, 2));
                }
            }
        }
        out.push(Choice::weighted(CursorAction::AdvanceBoth { secs: 1 }, 3));
        out.push(Choice::weighted(CursorAction::AdvanceBoth { secs: 4 }, 2));
        out.push(Choice::weighted(CursorAction::SkewWallClock { secs: 4 }, 1));
        out.push(Choice::weighted(
            CursorAction::PauseMonotonic { secs: 4 },
            1,
        ));
        out
    }

    async fn step(&self, h: &mut CursorHarness, action: &CursorAction) -> Result<(), Failure> {
        match *action {
            CursorAction::Acquire { worker, fault } => {
                let idx = usize::from(worker);
                if h.workers[idx].is_some() {
                    return Ok(());
                }
                let prev_epoch = h.max_observed_epoch;
                h.arm_fault(fault);
                let result = h.acquire_with_store(h.store.clone()).await;
                h.clear_fault();

                if let Ok(lease) = result {
                    let epoch = lease
                        .state()
                        .await
                        .ok()
                        .and_then(|s| s.lease.map(|l| l.epoch))
                        .unwrap_or(0);
                    if epoch <= prev_epoch {
                        return Err(Failure::new(
                            "cursor-epoch-strictly-increases",
                            format!("worker {worker} acquired epoch {epoch} <= {prev_epoch}"),
                        ));
                    }
                    h.workers[idx] = Some(lease);
                }
            }
            CursorAction::RaceAcquire { a, b } => {
                if a == b
                    || h.workers[usize::from(a)].is_some()
                    || h.workers[usize::from(b)].is_some()
                {
                    return Ok(());
                }
                let base_a: Arc<dyn ObjectStore> =
                    if h.bug.as_deref() == Some("cursor-double-acquire") {
                        Arc::new(Hooked::new(h.store.clone()).on_put(
                            |inner, path, payload, mut opts| async move {
                                opts.mode = PutMode::Overwrite;
                                inner.put_opts(&path, payload, opts).await
                            },
                        ))
                    } else {
                        h.store.clone()
                    };
                let entered = Arc::new(tokio::sync::Notify::new());
                let resume = Arc::new(tokio::sync::Notify::new());
                let armed = std::sync::atomic::AtomicBool::new(true);
                let store_a: Arc<dyn ObjectStore> = Arc::new(Hooked::new(base_a).on_put({
                    let (entered, resume) = (entered.clone(), resume.clone());
                    move |inner, path, payload, opts| {
                        let held = armed.swap(false, std::sync::atomic::Ordering::SeqCst);
                        let (entered, resume) = (entered.clone(), resume.clone());
                        async move {
                            if !held {
                                return inner.put_opts(&path, payload, opts).await;
                            }
                            entered.notify_one();
                            resume.notified().await;
                            inner.put_opts(&path, payload, opts).await
                        }
                    }
                }));
                let store_b: Arc<dyn ObjectStore> =
                    if h.bug.as_deref() == Some("cursor-double-acquire") {
                        Arc::new(Hooked::new(h.store.clone()).on_put(
                            |inner, path, payload, mut opts| async move {
                                opts.mode = PutMode::Overwrite;
                                inner.put_opts(&path, payload, opts).await
                            },
                        ))
                    } else {
                        h.store.clone()
                    };
                let fut_a = h.acquire_with_store(store_a);
                let fut_b = async {
                    let _ =
                        tokio::time::timeout(Duration::from_millis(5), entered.notified()).await;
                    let res = h.acquire_with_store(store_b).await;
                    resume.notify_one();
                    res
                };
                let (res_a, res_b) = tokio::join!(fut_a, fut_b);
                match (res_a, res_b) {
                    (Ok(_), Ok(_)) => {
                        return Err(Failure::new(
                            "cursor-race-exclusivity",
                            format!("both workers {a} and {b} acquired cursor concurrently"),
                        ));
                    }
                    (Ok(l), Err(_)) => h.workers[usize::from(a)] = Some(l),
                    (Err(_), Ok(l)) => h.workers[usize::from(b)] = Some(l),
                    (Err(_), Err(_)) => {}
                }
            }
            CursorAction::WriteProgress { worker, fault } => {
                let Some(lease) = h.workers[usize::from(worker)].clone() else {
                    return Ok(());
                };
                let Ok(mut state) = lease.state().await else {
                    return Ok(());
                };
                let next_seq = state.sequence.saturating_add(1);
                state.sequence = next_seq;
                state.last = Some(LastEnvelope {
                    id: fyrr_core::envelope::leased_envelope_id(
                        &state.namespace,
                        &state.source_id,
                        state.kind,
                        next_seq,
                        state.rejection_generation,
                        state.cursor.as_deref(),
                        state.lease.as_ref().unwrap().epoch,
                    ),
                    sequence: next_seq,
                });
                state.updated_at = fyrr_core::clock::now();

                h.arm_fault(fault);
                let res = lease.write(state.clone()).await;
                h.clear_fault();

                match res {
                    Ok(()) => {
                        if next_seq > h.max_acknowledged_seq {
                            h.max_acknowledged_seq = next_seq;
                        }
                    }
                    Err(WriterError::SyncLeaseLost) => {
                        if h.bug.as_deref() == Some("allow-write-after-failed") {
                            // Planted bug: reset poisoned Failed status back to Live.
                            lease.held.lock().await.status = CursorStatus::Live;
                        }
                        // Poisoned guard must fail closed on state(), write(), and renew_once().
                        if lease.state().await.is_ok()
                            || lease.write(state).await.is_ok()
                            || lease.renew_once().await
                        {
                            return Err(Failure::new(
                                "failed-write-poisons-guard",
                                "cursor lease allowed state/write/renew after failed progress write",
                            ));
                        }
                    }
                    Err(_) => {}
                }
            }
            CursorAction::Renew { worker, fault } => {
                let Some(lease) = h.workers[usize::from(worker)].clone() else {
                    return Ok(());
                };
                h.arm_fault(fault);
                let _ = lease.renew_once().await;
                h.clear_fault();
            }
            CursorAction::Release { worker, fault } => {
                let Some(lease) = h.workers[usize::from(worker)].take() else {
                    return Ok(());
                };
                if h.bug.as_deref() == Some("clobber-cursor-on-release") {
                    // Planted bug: release overwrites cursor unconditionally using cached state,
                    // clobbering an AppliedWithoutResponse progress write.
                    let mut stale = lease.held.lock().await.held.document.clone();
                    if let Some(l) = stale.lease.as_mut() {
                        l.expires_at = DateTime::UNIX_EPOCH;
                    }
                    let _ = crate::lease::cas_put(
                        h.raw_store.as_ref(),
                        &h.path,
                        &stale,
                        PutMode::Overwrite,
                    )
                    .await;
                } else {
                    h.arm_fault(fault);
                    let _ = lease.release().await;
                    h.clear_fault();
                }
            }
            CursorAction::Crash { worker } => {
                h.workers[usize::from(worker)] = None;
            }
            CursorAction::AdvanceBoth { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
                tokio::time::advance(Duration::from_secs(secs)).await;
            }
            CursorAction::SkewWallClock { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
            }
            CursorAction::PauseMonotonic { secs } => {
                tokio::time::advance(Duration::from_secs(secs)).await;
            }
        }

        if let Some(cursor) = h.read_cursor().await? {
            let stored_epoch = cursor.lease.as_ref().map_or(0, |l| l.epoch);
            if stored_epoch < h.max_observed_epoch {
                return Err(Failure::new(
                    "cursor-epoch-monotonic",
                    format!(
                        "cursor epoch {stored_epoch} regressed below {}",
                        h.max_observed_epoch
                    ),
                ));
            }
            h.max_observed_epoch = stored_epoch;
            if cursor.sequence < h.max_observed_seq {
                return Err(Failure::new(
                    "cursor-sequence-monotonic",
                    format!(
                        "cursor sequence {} regressed below {}",
                        cursor.sequence, h.max_observed_seq
                    ),
                ));
            }
            h.max_observed_seq = cursor.sequence;
        }
        Ok(())
    }

    async fn check(&self, h: &CursorHarness) -> Result<(), Failure> {
        let Some(stored) = h.read_cursor().await? else {
            return Ok(());
        };
        if stored.sequence < h.max_acknowledged_seq {
            return Err(Failure::new(
                "cursor-progress-preserved",
                format!(
                    "stored cursor sequence {} < acknowledged {}",
                    stored.sequence, h.max_acknowledged_seq
                ),
            ));
        }
        // At most one worker may hold a live cursor lease matching storage's holder + epoch.
        let mut live_matching = 0usize;
        for lease in h.workers.iter().flatten() {
            if let Ok(local) = lease.state().await
                && let (Some(l_local), Some(l_stored)) = (&local.lease, &stored.lease)
                && l_local.holder == l_stored.holder
                && l_local.epoch == l_stored.epoch
            {
                live_matching += 1;
            }
        }
        if live_matching > 1 {
            return Err(Failure::new(
                "cursor-exclusivity",
                format!("{live_matching} workers simultaneously hold the active cursor lease"),
            ));
        }
        Ok(())
    }

    async fn check_healed(&self, h: &mut CursorHarness) -> Result<(), Failure> {
        h.clear_fault();
        let drain = TTL_SECS + 1;
        h._clock.advance(TimeDelta::seconds(drain as i64));
        tokio::time::advance(Duration::from_secs(drain)).await;

        let lease = h
            .acquire_with_store(h.raw_store.clone())
            .await
            .map_err(|e| {
                Failure::new(
                    "cursor-heal-liveness",
                    format!("fresh worker failed to acquire cursor after TTL: {e}"),
                )
            })?;
        let mut state = lease.state().await.map_err(|e| {
            Failure::new(
                "cursor-heal-liveness",
                format!("fresh cursor state unavailable: {e}"),
            )
        })?;
        let target_seq = state.sequence + 1;
        state.sequence = target_seq;
        state.updated_at = fyrr_core::clock::now();
        lease.write(state).await.map_err(|e| {
            Failure::new(
                "cursor-heal-liveness",
                format!("fresh worker failed to write cursor progress: {e}"),
            )
        })?;
        lease.release().await.map_err(|e| {
            Failure::new(
                "cursor-heal-liveness",
                format!("fresh worker failed to release cursor: {e}"),
            )
        })?;
        let after = h.read_cursor().await?.ok_or_else(|| {
            Failure::new("cursor-heal-liveness", "cursor missing after heal write")
        })?;
        if after.sequence != target_seq {
            return Err(Failure::new(
                "cursor-heal-liveness",
                format!("expected sequence {target_seq}, found {}", after.sequence),
            ));
        }
        Ok(())
    }

    fn action_tag(&self, action: &CursorAction) -> Option<u8> {
        Some(match action {
            CursorAction::Acquire {
                fault: PutFault::None,
                ..
            } => 0,
            CursorAction::Acquire { .. } => 1,
            CursorAction::RaceAcquire { .. } => 2,
            CursorAction::WriteProgress {
                fault: PutFault::None,
                ..
            } => 3,
            CursorAction::WriteProgress { .. } => 4,
            CursorAction::Renew { .. } => 5,
            CursorAction::Release { .. } => 6,
            CursorAction::Crash { .. } => 7,
            CursorAction::AdvanceBoth { .. } => 8,
            CursorAction::SkewWallClock { .. } => 9,
            CursorAction::PauseMonotonic { .. } => 10,
        })
    }

    fn shrink_action(&self, action: &CursorAction) -> Vec<CursorAction> {
        let simpler_fault = |f: PutFault| match f {
            PutFault::None => Vec::new(),
            _ => vec![PutFault::None],
        };
        match *action {
            CursorAction::Acquire { worker, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| CursorAction::Acquire { worker, fault: f })
                .collect(),
            CursorAction::WriteProgress { worker, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| CursorAction::WriteProgress { worker, fault: f })
                .collect(),
            CursorAction::Renew { worker, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| CursorAction::Renew { worker, fault: f })
                .collect(),
            CursorAction::Release { worker, fault } => simpler_fault(fault)
                .into_iter()
                .map(|f| CursorAction::Release { worker, fault: f })
                .collect(),
            CursorAction::AdvanceBoth { secs } if secs > 1 => {
                vec![CursorAction::AdvanceBoth { secs: 1 }]
            }
            CursorAction::SkewWallClock { secs } if secs > 1 => {
                vec![CursorAction::SkewWallClock { secs: 1 }]
            }
            CursorAction::PauseMonotonic { secs } if secs > 1 => {
                vec![CursorAction::PauseMonotonic { secs: 1 }]
            }
            _ => Vec::new(),
        }
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn cursor_lease_simulation_passes() {
    let cfg = SimConfig::new(0xC055_0001)
        .runs(100)
        .max_steps(28)
        .from_env();
    run(&CursorModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn cursor_lease_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        ("clobber-cursor-on-release", "cursor-sequence-monotonic", 3),
        ("allow-write-after-failed", "failed-write-poisons-guard", 2),
        ("cursor-double-acquire", "cursor-race-exclusivity", 1),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = SimConfig::new(0xC055_BAD1)
            .runs(120)
            .max_steps(24)
            .plant_bug(bug);
        let outcome = run(&CursorModel, &cfg).await;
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
        let decoded = Tape::<CursorAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&CursorModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&CursorModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

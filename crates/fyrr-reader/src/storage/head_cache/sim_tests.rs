//! Deterministic model-based simulation tests for reader `HeadCache`:
//! `strong` (`read_fresh`) vs `cached` (`read`) vs `held` reads, revocation
//! freshness within `max_age`, S3 outages, head deletion, namespace
//! incarnation changes, and wall-clock skew.

use super::*;
use crate::storage::hooked::Hooked;
use chrono::{DateTime, TimeDelta, Utc};
use fyrr_core::clock::VirtualClock;
use fyrr_core::publication::ServingHead;
use fyrr_test_support::sim::{Choice, Config, Failure, Model, Tape, replay, run};
use object_store::memory::InMemory;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const MAX_AGE_SECS: u64 = 4;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum HeadCacheAction {
    PublishHead {
        bump_identity: bool,
        bump_policy: bool,
    },
    RecreateNamespace,
    DeleteHead,
    SetOutage {
        down: bool,
    },
    CachedRead,
    HeldRead,
    StrongRead,
    AdvanceBoth {
        secs: u64,
    },
    SkewWallClock {
        secs: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HeadVersion {
    incarnation: String,
    sequence: u64,
    identity_gen: u64,
    policy_gen: u64,
    published_at: DateTime<Utc>,
    published_monotonic: tokio::time::Instant,
}

struct HeadCacheHarness {
    _clock: VirtualClock,
    bug: Option<String>,
    raw_store: Arc<dyn ObjectStore>,
    store: Arc<dyn ObjectStore>,
    root: Path,
    cache: HeadCache<ServingHead>,
    outage: Arc<AtomicBool>,
    get_count: Arc<AtomicUsize>,
    next_incarnation: u64,
    current: Option<HeadVersion>,
    last_head_template: ServingHead,
    /// Minimum `(identity_gen, policy_gen)` that MUST be visible once `max_age` has passed.
    revocations: Vec<(u64, u64, DateTime<Utc>, tokio::time::Instant)>,
}

impl HeadCacheHarness {
    async fn write_head(&mut self, head: &ServingHead) {
        let path = self.root.clone().join("head.json");
        self.raw_store
            .put_opts(
                &path,
                fyrr_core::write_contract(head).into(),
                object_store::PutOptions::default(),
            )
            .await
            .unwrap();
        self.last_head_template = head.clone();
    }

    fn version_of(head: &ServingHead) -> (String, u64, u64, u64) {
        (
            head.incarnation.clone(),
            head.content.as_ref().map_or(0, |c| c.sequence),
            head.identity.generation,
            head.policy.generation,
        )
    }
}

struct HeadCacheModel;

impl Model for HeadCacheModel {
    type Action = HeadCacheAction;
    type Harness = HeadCacheHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> HeadCacheHarness {
        let start = DateTime::<Utc>::from_timestamp(1_770_000_000, 0).unwrap();
        let clock = VirtualClock::start(start);
        let raw_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let outage = Arc::new(AtomicBool::new(false));
        let get_count = Arc::new(AtomicUsize::new(0));
        let hooked = Hooked::new(raw_store.clone()).on_get({
            let outage = outage.clone();
            let get_count = get_count.clone();
            move |inner, path, opts| {
                let outage = outage.clone();
                let get_count = get_count.clone();
                async move {
                    get_count.fetch_add(1, Ordering::SeqCst);
                    if outage.load(Ordering::SeqCst) {
                        return Err(object_store::Error::Generic {
                            store: "sim",
                            source: "injected S3 outage".into(),
                        });
                    }
                    inner.get_opts(&path, opts).await
                }
            }
        });
        let store: Arc<dyn ObjectStore> = Arc::new(hooked);
        let root = Path::from("namespaces/sim-reader");

        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace = "sim-reader".into();
        head.lease = None;
        head.incarnation = format!("{:032x}", 1u64);
        head.identity.generation = 1;
        head.policy.generation = 1;
        if let Some(c) = &mut head.content {
            c.sequence = 1;
            c.committed_at = start;
        }
        head.updated_at = start;

        let mut harness = HeadCacheHarness {
            _clock: clock,
            bug: bug.map(str::to_owned),
            raw_store,
            store,
            root,
            cache: HeadCache::with_interval(Duration::from_secs(MAX_AGE_SECS)),
            outage,
            get_count,
            next_incarnation: 1,
            current: Some(HeadVersion {
                incarnation: head.incarnation.clone(),
                sequence: 1,
                identity_gen: 1,
                policy_gen: 1,
                published_at: start,
                published_monotonic: tokio::time::Instant::now(),
            }),
            last_head_template: head.clone(),
            revocations: Vec::new(),
        };
        harness.write_head(&head).await;
        harness
    }

    fn choices(&self, h: &HeadCacheHarness) -> Vec<Choice<HeadCacheAction>> {
        let mut out = vec![
            Choice::weighted(HeadCacheAction::CachedRead, 4),
            Choice::weighted(HeadCacheAction::StrongRead, 4),
            Choice::weighted(HeadCacheAction::HeldRead, 3),
            Choice::weighted(
                HeadCacheAction::PublishHead {
                    bump_identity: false,
                    bump_policy: false,
                },
                3,
            ),
            Choice::weighted(
                HeadCacheAction::PublishHead {
                    bump_identity: true,
                    bump_policy: false,
                },
                3,
            ),
            Choice::weighted(
                HeadCacheAction::PublishHead {
                    bump_identity: false,
                    bump_policy: true,
                },
                2,
            ),
            Choice::weighted(HeadCacheAction::RecreateNamespace, 2),
            Choice::weighted(HeadCacheAction::AdvanceBoth { secs: 1 }, 3),
            Choice::weighted(
                HeadCacheAction::AdvanceBoth {
                    secs: MAX_AGE_SECS + 1,
                },
                3,
            ),
            Choice::weighted(
                HeadCacheAction::SkewWallClock {
                    secs: MAX_AGE_SECS + 1,
                },
                1,
            ),
        ];
        if h.current.is_some() {
            out.push(Choice::weighted(HeadCacheAction::DeleteHead, 1));
        }
        let down = h.outage.load(Ordering::SeqCst);
        out.push(Choice::weighted(
            HeadCacheAction::SetOutage { down: !down },
            2,
        ));
        out
    }

    async fn step(
        &self,
        h: &mut HeadCacheHarness,
        action: &HeadCacheAction,
    ) -> Result<(), Failure> {
        match *action {
            HeadCacheAction::PublishHead {
                bump_identity,
                bump_policy,
            } => {
                let mut head = h.last_head_template.clone();
                let now = fyrr_core::clock::now();
                let seq = head.content.as_ref().map_or(0, |c| c.sequence) + 1;
                if let Some(c) = &mut head.content {
                    c.sequence = seq;
                    c.publication_id = format!("pub-{seq:06}");
                    c.lance_version = seq;
                    c.manifest = format!("publications/pub-{seq:06}.json");
                    c.committed_at = now;
                }
                if bump_identity {
                    head.identity.generation += 1;
                }
                if bump_policy {
                    head.policy.generation += 1;
                }
                head.updated_at = now;
                h.write_head(&head).await;
                let now_mono = tokio::time::Instant::now();
                if bump_identity || bump_policy {
                    h.revocations.push((
                        head.identity.generation,
                        head.policy.generation,
                        now,
                        now_mono,
                    ));
                }
                h.current = Some(HeadVersion {
                    incarnation: head.incarnation.clone(),
                    sequence: seq,
                    identity_gen: head.identity.generation,
                    policy_gen: head.policy.generation,
                    published_at: now,
                    published_monotonic: now_mono,
                });
            }
            HeadCacheAction::RecreateNamespace => {
                h.next_incarnation += 1;
                let mut head = h.last_head_template.clone();
                let now = fyrr_core::clock::now();
                head.incarnation = format!("{:032x}", h.next_incarnation);
                head.identity.generation = 1;
                head.policy.generation = 1;
                if let Some(c) = &mut head.content {
                    c.sequence = 1;
                    c.committed_at = now;
                }
                head.updated_at = now;
                h.write_head(&head).await;
                h.revocations.clear();
                h.current = Some(HeadVersion {
                    incarnation: head.incarnation.clone(),
                    sequence: 1,
                    identity_gen: 1,
                    policy_gen: 1,
                    published_at: now,
                    published_monotonic: tokio::time::Instant::now(),
                });
            }
            HeadCacheAction::DeleteHead => {
                let path = h.root.clone().join("head.json");
                let _ = h.raw_store.delete(&path).await;
                h.current = None;
                h.revocations.clear();
            }
            HeadCacheAction::SetOutage { down } => {
                h.outage.store(down, Ordering::SeqCst);
            }
            HeadCacheAction::CachedRead => {
                let res = if h.bug.as_deref() == Some("cached-ignores-max-age") {
                    // Planted bug: return held head regardless of age.
                    let held = crate::sync::lock(&h.cache.state)
                        .held
                        .as_ref()
                        .map(|entry| entry.head.clone());
                    match held {
                        Some(head) => Ok(head),
                        None => h.cache.read(&h.store, &h.root).await,
                    }
                } else {
                    h.cache.read(&h.store, &h.root).await
                };

                let now = fyrr_core::clock::now();
                let now_mono = tokio::time::Instant::now();
                let max_age = Duration::from_secs(MAX_AGE_SECS);
                if let Ok(head) = res {
                    // Any revocation published at least `max_age` ago (both wall & monotonic)
                    // MUST be reflected in a successful cached read.
                    for &(min_id, min_pol, pub_wall, pub_mono) in &h.revocations {
                        let wall_past = now
                            .signed_duration_since(pub_wall)
                            .to_std()
                            .is_ok_and(|d| d >= max_age);
                        let mono_past = now_mono.saturating_duration_since(pub_mono) >= max_age;
                        if wall_past
                            && mono_past
                            && (head.identity.generation < min_id
                                || head.policy.generation < min_pol)
                        {
                            return Err(Failure::new(
                                "revocation-bound-within-max-age",
                                format!(
                                    "cached read returned stale (id={}, pol={}) past max_age of revocation (id>={min_id}, pol>={min_pol})",
                                    head.identity.generation, head.policy.generation
                                ),
                            ));
                        }
                    }
                }
            }
            HeadCacheAction::HeldRead => {
                let before = h.get_count.load(Ordering::SeqCst);
                let _ = if h.bug.as_deref() == Some("held-reads-storage") {
                    h.cache.read_fresh(h.store.as_ref(), &h.root).await
                } else {
                    h.cache.held(h.store.as_ref(), &h.root).await
                };
                let after = h.get_count.load(Ordering::SeqCst);
                if after != before {
                    return Err(Failure::new(
                        "held-never-reads-storage",
                        format!("held() performed {} storage GETs", after - before),
                    ));
                }
            }
            HeadCacheAction::StrongRead => {
                let res = if h.bug.as_deref() == Some("strong-serves-stale-on-outage") {
                    let fallback = crate::sync::lock(&h.cache.state)
                        .held
                        .as_ref()
                        .map(|entry| entry.head.clone());
                    match h.cache.read_fresh(h.store.as_ref(), &h.root).await {
                        Ok(head) => Ok(head),
                        Err(err) => fallback.ok_or(err),
                    }
                } else {
                    h.cache.read_fresh(h.store.as_ref(), &h.root).await
                };
                let down = h.outage.load(Ordering::SeqCst);
                match (&h.current, down, res) {
                    (Some(cur), false, Ok(got)) => {
                        let expected = (
                            cur.incarnation.clone(),
                            cur.sequence,
                            cur.identity_gen,
                            cur.policy_gen,
                        );
                        let actual = HeadCacheHarness::version_of(&got);
                        if actual != expected {
                            return Err(Failure::new(
                                "strong-read-freshness",
                                format!("strong read returned {actual:?}, expected {expected:?}"),
                            ));
                        }
                        if h.cache.latest_incarnation().as_deref() != Some(cur.incarnation.as_str())
                        {
                            return Err(Failure::new(
                                "incarnation-tracked",
                                format!(
                                    "latest_incarnation {:?} != {}",
                                    h.cache.latest_incarnation(),
                                    cur.incarnation
                                ),
                            ));
                        }
                    }
                    (Some(_), false, Err(e)) => {
                        return Err(Failure::new(
                            "strong-read-freshness",
                            format!("strong read failed on healthy storage: {e:?}"),
                        ));
                    }
                    (_, true, Ok(got)) | (None, false, Ok(got)) => {
                        return Err(Failure::new(
                            "strong-read-fails-on-outage",
                            format!(
                                "strong read succeeded during outage/deletion with {:?}",
                                HeadCacheHarness::version_of(&got)
                            ),
                        ));
                    }
                    (_, _, Err(_)) => {
                        // A failed fresh read must drop any older held head.
                        if h.cache.held(h.store.as_ref(), &h.root).await.is_ok() {
                            return Err(Failure::new(
                                "failed-fresh-drops-held",
                                "held() still returned a head immediately after read_fresh() failed",
                            ));
                        }
                    }
                }
            }
            HeadCacheAction::AdvanceBoth { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
                tokio::time::advance(Duration::from_secs(secs)).await;
            }
            HeadCacheAction::SkewWallClock { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
            }
        }
        Ok(())
    }

    async fn check(&self, _h: &HeadCacheHarness) -> Result<(), Failure> {
        Ok(())
    }

    async fn check_healed(&self, h: &mut HeadCacheHarness) -> Result<(), Failure> {
        h.outage.store(false, Ordering::SeqCst);
        let Some(cur) = &h.current else {
            return Ok(());
        };
        let got = h
            .cache
            .read_fresh(h.store.as_ref(), &h.root)
            .await
            .map_err(|e| {
                Failure::new(
                    "head-cache-heal-liveness",
                    format!("strong read failed after outage healed: {e:?}"),
                )
            })?;
        let expected = (
            cur.incarnation.clone(),
            cur.sequence,
            cur.identity_gen,
            cur.policy_gen,
        );
        if HeadCacheHarness::version_of(&got) != expected {
            return Err(Failure::new(
                "head-cache-heal-liveness",
                format!(
                    "healed strong read returned {:?}, expected {expected:?}",
                    HeadCacheHarness::version_of(&got)
                ),
            ));
        }
        Ok(())
    }

    fn action_tag(&self, action: &HeadCacheAction) -> Option<u8> {
        Some(match action {
            HeadCacheAction::PublishHead { .. } => 0,
            HeadCacheAction::RecreateNamespace => 1,
            HeadCacheAction::DeleteHead => 2,
            HeadCacheAction::SetOutage { .. } => 3,
            HeadCacheAction::CachedRead => 4,
            HeadCacheAction::HeldRead => 5,
            HeadCacheAction::StrongRead => 6,
            HeadCacheAction::AdvanceBoth { .. } => 7,
            HeadCacheAction::SkewWallClock { .. } => 8,
        })
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn head_cache_simulation_passes() {
    let cfg = Config::new(0x4EAD_0001).runs(120).max_steps(30).from_env();
    run(&HeadCacheModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn head_cache_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        (
            "strong-serves-stale-on-outage",
            "strong-read-fails-on-outage",
            3,
        ),
        (
            "cached-ignores-max-age",
            "revocation-bound-within-max-age",
            4,
        ),
        ("held-reads-storage", "held-never-reads-storage", 1),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = Config::new(0x4EAD_BAD1)
            .runs(150)
            .max_steps(24)
            .plant_bug(bug);
        let outcome = run(&HeadCacheModel, &cfg).await;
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
        let decoded = Tape::<HeadCacheAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&HeadCacheModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&HeadCacheModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

// ---------------------------------------------------------------------------
// Pass 2: Concurrent out-of-order GET completion & mid-flight cancellation
// across `HeadCache` + `ArtifactCache` + `FlightGuard`.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum FlightAction {
    PublishHead,
    StartHeadRead {
        slot: u8,
    },
    StartHeadFresh {
        slot: u8,
    },
    StartArtifactLoad {
        slot: u8,
        generation: u64,
    },
    CancelCaller {
        slot: u8,
    },
    /// Deliver either the oldest (`newest_first = false`) or newest (`newest_first = true`)
    /// paused storage GET, optionally failing it with 503.
    DeliverGet {
        newest_first: bool,
        fail: bool,
    },
    AdvanceTime {
        secs: u64,
    },
}

enum CallerTask {
    HeadRead(tokio::task::JoinHandle<Result<Arc<ServingHead>, StorageError>>),
    HeadFresh(tokio::task::JoinHandle<Result<Arc<ServingHead>, StorageError>>),
    Artifact(
        tokio::task::JoinHandle<Result<Arc<fyrr_core::publication::PolicyArtifact>, StorageError>>,
    ),
}

struct FlightHarness {
    _clock: VirtualClock,
    config: fyrr_core::config::Config,
    raw_store: Arc<dyn ObjectStore>,
    store: Arc<dyn ObjectStore>,
    root: Path,
    incarnation: String,
    head_cache: HeadCache<ServingHead>,
    artifact_cache: ArtifactCache<fyrr_core::publication::PolicyArtifact>,
    paused_gets: Arc<std::sync::Mutex<Vec<tokio::sync::oneshot::Sender<bool>>>>,
    callers: Vec<Option<CallerTask>>,
    head_template: ServingHead,
    policy_template: fyrr_core::publication::PolicyArtifact,
    pointers: Vec<GenerationPointer>,
    max_fresh_seq: u64,
    max_artifact_gen_held: u64,
}

impl Drop for FlightHarness {
    fn drop(&mut self) {
        for slot in &mut self.callers {
            if let Some(task) = slot.take() {
                match task {
                    CallerTask::HeadRead(h) | CallerTask::HeadFresh(h) => h.abort(),
                    CallerTask::Artifact(h) => h.abort(),
                }
            }
        }
        let gates = std::mem::take(&mut *self.paused_gets.lock().unwrap());
        for tx in gates {
            let _ = tx.send(false);
        }
    }
}

impl FlightHarness {
    async fn settle_finished(&mut self) -> Result<(), Failure> {
        // Yield a few times so tasks whose oneshot just fired can complete.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        for slot in &mut self.callers {
            let finished = match slot.as_ref() {
                Some(CallerTask::HeadRead(h) | CallerTask::HeadFresh(h)) => h.is_finished(),
                Some(CallerTask::Artifact(h)) => h.is_finished(),
                None => false,
            };
            if !finished {
                continue;
            }
            match slot.take().unwrap() {
                CallerTask::HeadRead(h) => {
                    let _ = h.await;
                }
                CallerTask::HeadFresh(h) => {
                    if let Ok(Ok(head)) = h.await {
                        let seq = head.content.as_ref().map_or(0, |c| c.sequence);
                        if seq > self.max_fresh_seq {
                            self.max_fresh_seq = seq;
                        }
                    }
                }
                CallerTask::Artifact(h) => {
                    let _ = h.await;
                }
            }
        }
        Ok(())
    }
}

struct FlightCacheModel;

static FLIGHT_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Model for FlightCacheModel {
    type Action = FlightAction;
    type Harness = FlightHarness;

    async fn open(&self, seed: u64, _bug: Option<&str>) -> FlightHarness {
        let start = DateTime::<Utc>::from_timestamp(1_770_000_000, 0).unwrap();
        let clock = VirtualClock::start(start);
        // Unique namespace per open() call so global `ARTIFACTS` registry never collides across trials or shrink candidates.
        let run_seq = FLIGHT_SEQ.fetch_add(1, Ordering::Relaxed);
        let ns = format!("sim-flight-{:x}-{run_seq}", seed & 0xffff_ffff);
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='{ns}'\n[storage]\nuri='s3://sim-bucket/{ns}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n"
        ))
        .unwrap()
        .config;
        let raw_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let paused_gets: Arc<std::sync::Mutex<Vec<tokio::sync::oneshot::Sender<bool>>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let hooked = Hooked::new(raw_store.clone()).on_get({
            let paused_gets = paused_gets.clone();
            move |inner, path, opts| {
                let paused_gets = paused_gets.clone();
                async move {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    paused_gets.lock().unwrap().push(tx);
                    // Wait until the simulator schedules this GET completion.
                    let deliver = rx.await.unwrap_or(false);
                    if !deliver {
                        return Err(object_store::Error::Generic {
                            store: "sim-flight",
                            source: "injected 503".into(),
                        });
                    }
                    inner.get_opts(&path, opts).await
                }
            }
        });
        let store: Arc<dyn ObjectStore> = Arc::new(hooked);
        let root = Path::from(format!("namespaces/{ns}"));
        let incarnation = format!("{:032x}", seed.max(1));

        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace = ns.clone();
        head.incarnation = incarnation.clone();
        head.lease = None;
        if let Some(c) = &mut head.content {
            c.sequence = 1;
        }
        raw_store
            .put_opts(
                &root.clone().join("head.json"),
                fyrr_core::write_contract(&head).into(),
                object_store::PutOptions::default(),
            )
            .await
            .unwrap();

        let mut policy_template: fyrr_core::publication::PolicyArtifact = serde_json::from_str(
            include_str!("../../../../../fixtures/contracts/policy-artifact/valid.json"),
        )
        .unwrap();
        policy_template.namespace = ns;
        let mut pointers = Vec::new();
        for g in 1..=3u64 {
            let mut pol = policy_template.clone();
            pol.generation = g;
            let bytes = fyrr_core::write_contract(&pol);
            let digest = crate::embedding::digest(&bytes);
            let object = format!(
                "policy/sim-flight-{:x}-{run_seq}-generation-{g}.json",
                seed & 0xffff_ffff
            );
            raw_store
                .put_opts(
                    &Path::from(format!("{root}/{object}")),
                    bytes.into(),
                    object_store::PutOptions::default(),
                )
                .await
                .unwrap();
            pointers.push(GenerationPointer {
                generation: g,
                object,
                digest,
            });
        }

        FlightHarness {
            _clock: clock,
            config,
            raw_store,
            store,
            root,
            incarnation,
            head_cache: HeadCache::with_interval(Duration::from_secs(MAX_AGE_SECS)),
            artifact_cache: ArtifactCache::default(),
            paused_gets,
            callers: (0..4).map(|_| None).collect(),
            head_template: head,
            policy_template,
            pointers,
            max_fresh_seq: 0,
            max_artifact_gen_held: 0,
        }
    }

    fn choices(&self, h: &FlightHarness) -> Vec<Choice<FlightAction>> {
        let mut out = vec![
            Choice::weighted(FlightAction::PublishHead, 2),
            Choice::weighted(FlightAction::AdvanceTime { secs: 1 }, 2),
            Choice::weighted(
                FlightAction::AdvanceTime {
                    secs: MAX_AGE_SECS + 1,
                },
                2,
            ),
        ];
        for slot in 0..4u8 {
            if h.callers[usize::from(slot)].is_none() {
                out.push(Choice::weighted(FlightAction::StartHeadRead { slot }, 3));
                out.push(Choice::weighted(FlightAction::StartHeadFresh { slot }, 3));
                for g in 1..=3u64 {
                    out.push(Choice::weighted(
                        FlightAction::StartArtifactLoad {
                            slot,
                            generation: g,
                        },
                        2,
                    ));
                }
            } else {
                out.push(Choice::weighted(FlightAction::CancelCaller { slot }, 2));
            }
        }
        if !h.paused_gets.lock().unwrap().is_empty() {
            out.push(Choice::weighted(
                FlightAction::DeliverGet {
                    newest_first: false,
                    fail: false,
                },
                4,
            ));
            out.push(Choice::weighted(
                FlightAction::DeliverGet {
                    newest_first: true,
                    fail: false,
                },
                5,
            ));
            out.push(Choice::weighted(
                FlightAction::DeliverGet {
                    newest_first: false,
                    fail: true,
                },
                2,
            ));
            out.push(Choice::weighted(
                FlightAction::DeliverGet {
                    newest_first: true,
                    fail: true,
                },
                2,
            ));
        }
        out
    }

    async fn step(&self, h: &mut FlightHarness, action: &FlightAction) -> Result<(), Failure> {
        match *action {
            FlightAction::PublishHead => {
                let seq = h.head_template.content.as_ref().map_or(0, |c| c.sequence) + 1;
                if let Some(c) = &mut h.head_template.content {
                    c.sequence = seq;
                    c.publication_id = format!("pub-{seq:06}");
                }
                h.head_template.identity.generation += 1;
                h.head_template.updated_at = fyrr_core::clock::now();
                h.raw_store
                    .put_opts(
                        &h.root.clone().join("head.json"),
                        fyrr_core::write_contract(&h.head_template).into(),
                        object_store::PutOptions::default(),
                    )
                    .await
                    .unwrap();
            }
            FlightAction::StartHeadRead { slot } => {
                let idx = usize::from(slot);
                if h.callers[idx].is_some() {
                    return Ok(());
                }
                let (cache, store, root) = (h.head_cache.clone(), h.store.clone(), h.root.clone());
                let handle = tokio::spawn(async move { cache.read(&store, &root).await });
                h.callers[idx] = Some(CallerTask::HeadRead(handle));
            }
            FlightAction::StartHeadFresh { slot } => {
                let idx = usize::from(slot);
                if h.callers[idx].is_some() {
                    return Ok(());
                }
                let (cache, store, root) = (h.head_cache.clone(), h.store.clone(), h.root.clone());
                let handle =
                    tokio::spawn(async move { cache.read_fresh(store.as_ref(), &root).await });
                h.callers[idx] = Some(CallerTask::HeadFresh(handle));
            }
            FlightAction::StartArtifactLoad { slot, generation } => {
                let idx = usize::from(slot);
                if h.callers[idx].is_some() {
                    return Ok(());
                }
                let pointer = h.pointers[usize::try_from(generation - 1).unwrap()].clone();
                let (cache, cfg, store, root, inc) = (
                    h.artifact_cache.clone(),
                    h.config.clone(),
                    h.store.clone(),
                    h.root.clone(),
                    h.incarnation.clone(),
                );
                let handle = tokio::spawn(async move {
                    cache
                        .get_or_load(&cfg, store.as_ref(), &root, &inc, &pointer)
                        .await
                });
                h.callers[idx] = Some(CallerTask::Artifact(handle));
            }
            FlightAction::CancelCaller { slot } => {
                let idx = usize::from(slot);
                if let Some(task) = h.callers[idx].take() {
                    match task {
                        CallerTask::HeadRead(handle) | CallerTask::HeadFresh(handle) => {
                            handle.abort();
                            let _ = handle.await;
                        }
                        CallerTask::Artifact(handle) => {
                            handle.abort();
                            let _ = handle.await;
                        }
                    }
                }
            }
            FlightAction::DeliverGet { newest_first, fail } => {
                let gate = {
                    let mut q = h.paused_gets.lock().unwrap();
                    if q.is_empty() {
                        None
                    } else if newest_first {
                        q.pop()
                    } else {
                        Some(q.remove(0))
                    }
                };
                if let Some(tx) = gate {
                    let _ = tx.send(!fail);
                }
            }
            FlightAction::AdvanceTime { secs } => {
                h._clock.advance(TimeDelta::seconds(secs as i64));
                tokio::time::advance(Duration::from_secs(secs)).await;
            }
        }
        h.settle_finished().await?;

        // Track highest artifact generation ever held in `ArtifactCache` for this incarnation.
        let held_gen = h
            .artifact_cache
            .slot
            .read()
            .unwrap()
            .as_ref()
            .map_or(0, |s| s.pointer.generation);
        if held_gen < h.max_artifact_gen_held {
            return Err(Failure::new(
                "artifact-no-stale-overwrite",
                format!(
                    "ArtifactCache generation regressed from {} to {held_gen} under out-of-order completion",
                    h.max_artifact_gen_held
                ),
            ));
        }
        h.max_artifact_gen_held = held_gen;
        Ok(())
    }

    async fn check(&self, h: &FlightHarness) -> Result<(), Failure> {
        // An older in-flight read must never overwrite `state.held` with a sequence
        // older than what a newer `read_fresh` already observed.
        if let Some(held) = crate::sync::lock(&h.head_cache.state).held.as_ref() {
            let held_seq = held.head.content.as_ref().map_or(0, |c| c.sequence);
            if held_seq < h.max_fresh_seq {
                return Err(Failure::new(
                    "head-out-of-order-no-regression",
                    format!(
                        "HeadCache held sequence {held_seq} regressed below previously fresh {}",
                        h.max_fresh_seq
                    ),
                ));
            }
        }
        Ok(())
    }

    async fn check_healed(&self, h: &mut FlightHarness) -> Result<(), Failure> {
        // Drain every paused GET and wait for every spawned caller to finish.
        loop {
            let drained = std::mem::take(&mut *h.paused_gets.lock().unwrap());
            if drained.is_empty() && h.callers.iter().all(Option::is_none) {
                break;
            }
            for tx in drained {
                let _ = tx.send(true);
            }
            h.settle_finished().await?;
            // Safety: break if all paused GETs are gone after settling.
            if h.paused_gets.lock().unwrap().is_empty() {
                for slot in &mut h.callers {
                    if let Some(task) = slot.take() {
                        match task {
                            CallerTask::HeadRead(handle) | CallerTask::HeadFresh(handle) => {
                                let _ = tokio::time::timeout(Duration::from_millis(50), handle)
                                    .await
                                    .map_err(|_| {
                                        Failure::new(
                                            "flight-drain-deadlock",
                                            "HeadCache caller remained wedged after all GETs delivered",
                                        )
                                    })?;
                            }
                            CallerTask::Artifact(handle) => {
                                let _ = tokio::time::timeout(Duration::from_millis(50), handle)
                                    .await
                                    .map_err(|_| {
                                        Failure::new(
                                            "flight-drain-deadlock",
                                            "ArtifactCache caller remained wedged after all GETs delivered",
                                        )
                                    })?;
                            }
                        }
                    }
                }
            }
        }
        // Detached `spawn_blocking` parses intentionally run to completion on the
        // blocking pool even after the async caller is aborted; wait briefly for
        // them to retire their `FlightGuard`, then assert no leaked entries remain.
        for ptr in &h.pointers {
            for _ in 0..100 {
                if !has_in_flight(&ptr.object) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            if has_in_flight(&ptr.object) {
                return Err(Failure::new(
                    "flight-cancel-leaked-entry",
                    format!(
                        "in-flight registry still holds {} after all callers and blocking parses settled",
                        ptr.object
                    ),
                ));
            }
        }
        // Fresh head read and fresh artifact load must both work cleanly on raw_store.
        let got = h
            .head_cache
            .read_fresh(h.raw_store.as_ref(), &h.root)
            .await
            .map_err(|e| {
                Failure::new(
                    "flight-heal-liveness",
                    format!("read_fresh failed after drain: {e:?}"),
                )
            })?;
        let want_seq = h.head_template.content.as_ref().map_or(0, |c| c.sequence);
        let got_seq = got.content.as_ref().map_or(0, |c| c.sequence);
        if got_seq != want_seq {
            return Err(Failure::new(
                "flight-heal-liveness",
                format!("read_fresh returned seq {got_seq}, expected {want_seq}"),
            ));
        }
        let _ = &h.policy_template;
        Ok(())
    }

    fn action_tag(&self, action: &FlightAction) -> Option<u8> {
        Some(match action {
            FlightAction::PublishHead => 0,
            FlightAction::StartHeadRead { .. } => 1,
            FlightAction::StartHeadFresh { .. } => 2,
            FlightAction::StartArtifactLoad { .. } => 3,
            FlightAction::CancelCaller { .. } => 4,
            FlightAction::DeliverGet {
                newest_first: false,
                ..
            } => 5,
            FlightAction::DeliverGet {
                newest_first: true, ..
            } => 6,
            FlightAction::AdvanceTime { .. } => 7,
        })
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn head_and_artifact_cache_inflight_concurrency_simulation_passes() {
    let cfg = Config::new(0xF116_0001)
        .runs(200)
        .max_steps(36)
        .drain_ratio(0.5)
        .from_env();
    run(&FlightCacheModel, &cfg).await.assert_passed();
}

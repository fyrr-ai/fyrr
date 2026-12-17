//! Deterministic model-based simulation tests for incremental envelope chains
//! (`commit::chain::walk` and `commit::chain::classify`): cross-chain blocking
//! (broken Members / Permissions holding back Content), unconfirmed vs Dead
//! orphan envelopes, unlisted-link recovery by ID, retired sources, and
//! gap-free watermark advancement.

use super::*;
use fyrr_test_support::sim::{Choice, Config as SimConfig, Failure, Model, Tape, replay, run};
use object_store::{ObjectStoreExt, memory::InMemory};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const SOURCE: &str = "src-chain";
const NAMESPACE: &str = "sim-chain";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum SimKind {
    Members,
    Permissions,
    Content,
    Reconcile,
}

impl SimKind {
    const ALL: [Self; 4] = [
        Self::Members,
        Self::Permissions,
        Self::Content,
        Self::Reconcile,
    ];

    const fn to_sync_kind(self) -> SyncKind {
        match self {
            Self::Members => SyncKind::Members,
            Self::Permissions => SyncKind::Permissions,
            Self::Content => SyncKind::Content,
            Self::Reconcile => SyncKind::Reconcile,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum ChainAction {
    /// Worker writes a new envelope linking to current cursor `last`.
    /// When `confirm` is false, simulates a worker crashing before updating cursor.
    WriteEnvelope { kind: SimKind, confirm: bool },
    /// New worker acquires cursor lease with incremented lease_generation.
    BumpGeneration { kind: SimKind },
    /// Corrupt/delete an un-committed link in storage to break its chain.
    DropMiddleLink { kind: SimKind },
    /// Omit an envelope from S3 listing (still present in store by ID).
    HideFromListing { kind: SimKind },
    /// Walk all chains, classify envelopes, and commit Pending links in order.
    CommitPending,
    /// Retire the source in policy.
    RetireSource,
}

#[derive(Clone, Debug)]
struct ChainTracker {
    generation: u64,
    cursor_last: Option<String>,
    watermark: Option<LastEnvelope>,
    confirmed_history: Vec<String>,
    dropped_ids: BTreeSet<String>,
}

impl Default for ChainTracker {
    fn default() -> Self {
        Self {
            generation: 1,
            cursor_last: None,
            watermark: None,
            confirmed_history: Vec::new(),
            dropped_ids: BTreeSet::new(),
        }
    }
}

struct ChainHarness {
    bug: Option<String>,
    config: Config,
    store: Arc<dyn ObjectStore>,
    root: Path,
    next_id: u64,
    chains: BTreeMap<SimKind, ChainTracker>,
    /// Envelopes currently visible in S3 listing (subset of what's in store).
    listed: BTreeMap<String, PreparedEnvelope>,
    /// All un-committed envelopes (including orphans and hidden ones).
    all_uncommitted: BTreeMap<String, PreparedEnvelope>,
    retired: BTreeMap<String, RetiredSource>,
    committed_ids: BTreeSet<String>,
}

impl ChainHarness {
    fn sim_config() -> Config {
        fyrr_core::config::parse(
            "[namespace]\nname='sim-chain'\n[storage]\nuri='s3://sim-bucket/ns'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config
    }

    fn make_envelope(
        &mut self,
        kind: SimKind,
        previous: Option<String>,
        lease_generation: u64,
    ) -> PreparedEnvelope {
        self.next_id += 1;
        let raw = match kind {
            SimKind::Members => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/members.json")
            }
            SimKind::Permissions => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/permissions.json")
            }
            SimKind::Content => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/content.json")
            }
            SimKind::Reconcile => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/reconcile.json")
            }
        };
        let mut env: PreparedEnvelope = serde_json::from_str(raw).unwrap();
        env.namespace = NAMESPACE.into();
        env.source_id = SOURCE.into();
        env.sequence = self.next_id;
        env.kind = kind.to_sync_kind();
        env.lease_generation = lease_generation;
        env.previous = previous;
        env.envelope_id = leased_envelope_id(
            &env.namespace,
            &env.source_id,
            env.kind,
            env.sequence,
            env.rejection_generation,
            env.cursor.start.as_deref(),
            env.lease_generation,
        );
        env
    }

    async fn walk_all(
        &self,
    ) -> Result<(BTreeMap<(String, SyncKind), Chain>, Vec<PreparedEnvelope>), Failure> {
        let mut found = BTreeMap::new();
        let mut recovered = Vec::new();
        let src = SOURCE.to_owned();
        for kind in SimKind::ALL {
            let tracker = &self.chains[&kind];
            let sync_kind = kind.to_sync_kind();
            let (walked, _) = walk(
                &self.config,
                self.store.as_ref(),
                &self.root,
                (&src, sync_kind),
                tracker.cursor_last.clone(),
                tracker.watermark.as_ref(),
                (&self.listed, &mut Default::default()),
            )
            .await
            .map_err(|e| Failure::new("walk-error", format!("walk failed for {kind:?}: {e}")))?;
            let chain = match walked {
                Some(w) => {
                    recovered.extend(w.links);
                    Chain::Whole {
                        ids: w.ids,
                        generation: tracker.generation,
                    }
                }
                None => Chain::Broken,
            };
            found.insert((src.clone(), sync_kind), chain);
        }
        Ok((found, recovered))
    }

    fn classify_with_bug(&self, envelope: &PreparedEnvelope, facts: &Facts) -> State {
        match self.bug.as_deref() {
            Some("ignore-broken-members") => {
                // Planted bug: drop Members chain from Facts before classifying.
                let mut filtered = BTreeMap::new();
                for ((s, k), c) in facts.chains {
                    if *k != SyncKind::Members {
                        filtered.insert(
                            (s.clone(), *k),
                            match c {
                                Chain::Whole { ids, generation } => Chain::Whole {
                                    ids: ids.clone(),
                                    generation: *generation,
                                },
                                Chain::Broken => Chain::Broken,
                            },
                        );
                    }
                }
                let broken_facts = Facts {
                    retired: facts.retired,
                    chains: &filtered,
                };
                classify(envelope, &broken_facts)
            }
            Some("ignore-broken-permissions") => {
                let mut filtered = BTreeMap::new();
                for ((s, k), c) in facts.chains {
                    if *k != SyncKind::Permissions {
                        filtered.insert(
                            (s.clone(), *k),
                            match c {
                                Chain::Whole { ids, generation } => Chain::Whole {
                                    ids: ids.clone(),
                                    generation: *generation,
                                },
                                Chain::Broken => Chain::Broken,
                            },
                        );
                    }
                }
                let broken_facts = Facts {
                    retired: facts.retired,
                    chains: &filtered,
                };
                classify(envelope, &broken_facts)
            }
            Some("admit-unconfirmed") => {
                let s = classify(envelope, facts);
                if s == State::Unconfirmed {
                    State::Pending
                } else {
                    s
                }
            }
            _ => classify(envelope, facts),
        }
    }
}

struct ChainModel;

impl Model for ChainModel {
    type Action = ChainAction;
    type Harness = ChainHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> ChainHarness {
        let mut chains = BTreeMap::new();
        for kind in SimKind::ALL {
            chains.insert(kind, ChainTracker::default());
        }
        ChainHarness {
            bug: bug.map(str::to_owned),
            config: ChainHarness::sim_config(),
            store: Arc::new(InMemory::new()),
            root: Path::from(format!("namespaces/{NAMESPACE}")),
            next_id: 0,
            chains,
            listed: BTreeMap::new(),
            all_uncommitted: BTreeMap::new(),
            retired: BTreeMap::new(),
            committed_ids: BTreeSet::new(),
        }
    }

    fn choices(&self, h: &ChainHarness) -> Vec<Choice<ChainAction>> {
        let mut out = Vec::new();
        for kind in SimKind::ALL {
            out.push(Choice::weighted(
                ChainAction::WriteEnvelope {
                    kind,
                    confirm: true,
                },
                4,
            ));
            out.push(Choice::weighted(
                ChainAction::WriteEnvelope {
                    kind,
                    confirm: false,
                },
                2,
            ));
            out.push(Choice::weighted(ChainAction::BumpGeneration { kind }, 2));
            let tracker = &h.chains[&kind];
            if tracker
                .confirmed_history
                .iter()
                .any(|id| !h.committed_ids.contains(id) && !tracker.dropped_ids.contains(id))
            {
                out.push(Choice::weighted(ChainAction::DropMiddleLink { kind }, 2));
                out.push(Choice::weighted(ChainAction::HideFromListing { kind }, 2));
            }
        }
        out.push(Choice::weighted(ChainAction::CommitPending, 3));
        if h.retired.is_empty() {
            out.push(Choice::weighted(ChainAction::RetireSource, 1));
        }
        out
    }

    async fn step(&self, h: &mut ChainHarness, action: &ChainAction) -> Result<(), Failure> {
        match *action {
            ChainAction::WriteEnvelope { kind, confirm } => {
                let (prev, generation) = {
                    let t = &h.chains[&kind];
                    (t.cursor_last.clone(), t.generation)
                };
                let env = h.make_envelope(kind, prev, generation);
                let path = h
                    .root
                    .clone()
                    .join("envelopes")
                    .join(format!("{}.json", env.envelope_id));
                let bytes = fyrr_core::write_contract(&env);
                h.store
                    .put_opts(&path, bytes.into(), object_store::PutOptions::default())
                    .await
                    .unwrap();
                let id = env.envelope_id.clone();
                h.listed.insert(id.clone(), env.clone());
                h.all_uncommitted.insert(id.clone(), env);
                if confirm {
                    let t = h.chains.get_mut(&kind).unwrap();
                    t.cursor_last = Some(id.clone());
                    t.confirmed_history.push(id);
                }
            }
            ChainAction::BumpGeneration { kind } => {
                let t = h.chains.get_mut(&kind).unwrap();
                t.generation += 1;
            }
            ChainAction::DropMiddleLink { kind } => {
                let victim = h.chains[&kind]
                    .confirmed_history
                    .iter()
                    .find(|id| {
                        !h.committed_ids.contains(*id) && !h.chains[&kind].dropped_ids.contains(*id)
                    })
                    .cloned();
                if let Some(id) = victim {
                    let path = h.root.clone().join("envelopes").join(format!("{id}.json"));
                    let _ = h.store.delete(&path).await;
                    h.listed.remove(&id);
                    h.all_uncommitted.remove(&id);
                    h.chains.get_mut(&kind).unwrap().dropped_ids.insert(id);
                }
            }
            ChainAction::HideFromListing { kind } => {
                let victim = h.chains[&kind]
                    .confirmed_history
                    .iter()
                    .find(|id| h.listed.contains_key(*id))
                    .cloned();
                if let Some(id) = victim {
                    h.listed.remove(&id);
                }
            }
            ChainAction::CommitPending => {
                let (chains, recovered) = h.walk_all().await?;
                let facts = Facts {
                    retired: &h.retired,
                    chains: &chains,
                };
                // Merge listed + recovered envelopes (oldest first per chain) and commit Pending ones.
                let mut by_id: BTreeMap<String, PreparedEnvelope> = h.listed.clone();
                for env in recovered {
                    by_id.insert(env.envelope_id.clone(), env);
                }
                for kind in SimKind::ALL {
                    if !h.retired.is_empty() {
                        continue;
                    }
                    let sync_kind = kind.to_sync_kind();
                    let Some(Chain::Whole { ids, .. }) =
                        chains.get(&(SOURCE.to_owned(), sync_kind))
                    else {
                        continue;
                    };
                    // Walk confirmed history in oldest-first order for links in `ids`.
                    let order: Vec<String> = h.chains[&kind]
                        .confirmed_history
                        .iter()
                        .filter(|id| ids.contains(*id))
                        .cloned()
                        .collect();
                    for id in order {
                        let Some(env) = by_id.get(&id) else {
                            continue;
                        };
                        if h.classify_with_bug(env, &facts) != State::Pending {
                            continue;
                        }
                        let expected_prev = h.chains[&kind].watermark.as_ref().map(|w| &w.id);
                        if env.previous.as_ref() != expected_prev {
                            return Err(Failure::new(
                                "commit-chain-continuity",
                                format!(
                                    "committing {id} with prev {:?} but watermark is {:?}",
                                    env.previous, expected_prev
                                ),
                            ));
                        }
                        h.chains.get_mut(&kind).unwrap().watermark = Some(LastEnvelope {
                            id: id.clone(),
                            sequence: env.sequence,
                        });
                        h.committed_ids.insert(id.clone());
                        h.listed.remove(&id);
                        h.all_uncommitted.remove(&id);
                    }
                }
            }
            ChainAction::RetireSource => {
                h.retired.insert(
                    SOURCE.to_owned(),
                    RetiredSource {
                        retired_at: chrono::DateTime::UNIX_EPOCH,
                        purged_at: None,
                    },
                );
            }
        }
        Ok(())
    }

    async fn check(&self, h: &ChainHarness) -> Result<(), Failure> {
        let (chains, recovered) = h.walk_all().await?;
        let facts = Facts {
            retired: &h.retired,
            chains: &chains,
        };
        let is_retired = !h.retired.is_empty();
        let members_broken = matches!(
            chains.get(&(SOURCE.to_owned(), SyncKind::Members)),
            Some(Chain::Broken)
        );
        let perms_broken = matches!(
            chains.get(&(SOURCE.to_owned(), SyncKind::Permissions)),
            Some(Chain::Broken)
        );

        // Unlisted-link recovery: if no link was dropped for a kind, walk MUST find Whole
        // even when confirmed links were hidden from S3 listing.
        for kind in SimKind::ALL {
            let tracker = &h.chains[&kind];
            if tracker.dropped_ids.is_empty() {
                match chains.get(&(SOURCE.to_owned(), kind.to_sync_kind())) {
                    Some(Chain::Whole { ids, .. }) => {
                        let expected: BTreeSet<String> = tracker
                            .confirmed_history
                            .iter()
                            .filter(|id| !h.committed_ids.contains(*id))
                            .cloned()
                            .collect();
                        if *ids != expected {
                            return Err(Failure::new(
                                "unlisted-link-recovered",
                                format!("walk for {kind:?} found {ids:?}, expected {expected:?}"),
                            ));
                        }
                    }
                    other => {
                        return Err(Failure::new(
                            "unlisted-link-recovered",
                            format!(
                                "unbroken {kind:?} chain walked as Broken: {}",
                                other.is_some()
                            ),
                        ));
                    }
                }
            }
        }
        let _ = recovered;

        for env in h.all_uncommitted.values() {
            let state = h.classify_with_bug(env, &facts);
            let sim_kind = match env.kind {
                SyncKind::Members => SimKind::Members,
                SyncKind::Permissions => SimKind::Permissions,
                SyncKind::Content => SimKind::Content,
                SyncKind::Reconcile => SimKind::Reconcile,
            };
            let confirmed_on_chain = h.chains[&sim_kind]
                .confirmed_history
                .contains(&env.envelope_id);

            if is_retired {
                if state != State::Pending {
                    return Err(Failure::new(
                        "retired-is-pending",
                        format!(
                            "retired envelope {} classified as {state:?}",
                            env.envelope_id
                        ),
                    ));
                }
                continue;
            }

            // 1. Broken Members blocks Permissions, Content, and Reconcile.
            if members_broken && env.kind != SyncKind::Members && state == State::Pending {
                return Err(Failure::new(
                    "broken-members-blocks-all",
                    format!(
                        "{:?} envelope {} classified Pending while Members chain is Broken",
                        env.kind, env.envelope_id
                    ),
                ));
            }

            // 2. Broken Permissions blocks Content and Reconcile.
            if perms_broken
                && matches!(env.kind, SyncKind::Content | SyncKind::Reconcile)
                && state == State::Pending
            {
                return Err(Failure::new(
                    "broken-permissions-blocks-content",
                    format!(
                        "{:?} envelope {} classified Pending while Permissions chain is Broken",
                        env.kind, env.envelope_id
                    ),
                ));
            }

            // 3. Unconfirmed orphan envelopes must never classify as Pending.
            if !confirmed_on_chain && state == State::Pending {
                return Err(Failure::new(
                    "unconfirmed-never-pending",
                    format!(
                        "unconfirmed orphan {} classified as Pending",
                        env.envelope_id
                    ),
                ));
            }

            // 4. Older-generation unconfirmed orphan on a Whole chain must be Dead.
            if !confirmed_on_chain
                && let Some(Chain::Whole { generation, .. }) =
                    chains.get(&(SOURCE.to_owned(), env.kind))
                && env.lease_generation < *generation
                && state != State::Dead
            {
                return Err(Failure::new(
                    "older-orphan-is-dead",
                    format!(
                        "orphan {} gen {} < cursor gen {} classified as {state:?}, expected Dead",
                        env.envelope_id, env.lease_generation, generation
                    ),
                ));
            }
        }
        Ok(())
    }

    fn action_tag(&self, action: &ChainAction) -> Option<u8> {
        Some(match action {
            ChainAction::WriteEnvelope { confirm: true, .. } => 0,
            ChainAction::WriteEnvelope { confirm: false, .. } => 1,
            ChainAction::BumpGeneration { .. } => 2,
            ChainAction::DropMiddleLink { .. } => 3,
            ChainAction::HideFromListing { .. } => 4,
            ChainAction::CommitPending => 5,
            ChainAction::RetireSource => 6,
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_chain_simulation_passes() {
    let cfg = SimConfig::new(0xC4A1_0001)
        .runs(120)
        .max_steps(30)
        .from_env();
    run(&ChainModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_chain_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        ("ignore-broken-members", "broken-members-blocks-all", 3),
        (
            "ignore-broken-permissions",
            "broken-permissions-blocks-content",
            3,
        ),
        ("admit-unconfirmed", "unconfirmed-never-pending", 1),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = SimConfig::new(0xC4A1_BAD1)
            .runs(150)
            .max_steps(24)
            .plant_bug(bug);
        let outcome = run(&ChainModel, &cfg).await;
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
        let decoded = Tape::<ChainAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&ChainModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&ChainModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

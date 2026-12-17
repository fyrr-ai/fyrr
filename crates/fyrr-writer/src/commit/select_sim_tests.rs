//! Pass 2 model-based simulation for `commit::select::select_group` + `Taken`
//! (`open_rejections`, `blocked_sources`, multi-part permission reads,
//! over-age auth priority, replacement generation unblocking, first-content
//! batching, and per-source sequence ordering).

use super::*;
use crate::commit::Taken;
use chrono::{DateTime, TimeDelta, Utc};
use fyrr_core::clock::VirtualClock;
use fyrr_core::envelope::leased_envelope_id;
use fyrr_test_support::sim::{Choice, Config as SimConfig, Failure, Model, Tape, replay, run};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const SOURCES: [&str; 2] = ["src-a", "src-b"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum SelectKind {
    PermissionsPart,
    PermissionsComplete,
    Members,
    Reconcile,
    Content,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum SelectAction {
    Enqueue {
        source: u8,
        kind: SelectKind,
        over_age: bool,
    },
    /// Record an open authorization rejection for `source` in `Taken` + `PolicyArtifact`.
    InjectOpenRejection { source: u8, members: bool },
    /// Toggle whether `head.content` exists yet (first publication vs subsequent).
    ToggleFirstContent,
    /// Run `select_group` and apply the returned batch to pending / taken / head.
    RunSelectAndApply,
}

struct SelectHarness {
    _clock: VirtualClock,
    bug: Option<String>,
    config: Config,
    head: ServingHead,
    policy: PolicyArtifact,
    taken: Taken,
    pending: Vec<PreparedEnvelope>,
    next_seq: BTreeMap<(u8, SyncKind), u64>,
    rejection_gen: BTreeMap<(u8, SyncKind), u32>,
}

impl SelectHarness {
    fn sim_config() -> Config {
        fyrr_core::config::parse(
            "[namespace]\nname='sim-select'\n[storage]\nuri='s3://sim-bucket/ns'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config
    }

    fn make_env(&mut self, source_idx: u8, kind: SelectKind, over_age: bool) -> PreparedEnvelope {
        let source = SOURCES[usize::from(source_idx)];
        let sync_kind = match kind {
            SelectKind::PermissionsPart | SelectKind::PermissionsComplete => SyncKind::Permissions,
            SelectKind::Members => SyncKind::Members,
            SelectKind::Reconcile => SyncKind::Reconcile,
            SelectKind::Content => SyncKind::Content,
        };
        let raw = match sync_kind {
            SyncKind::Permissions => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/permissions.json")
            }
            SyncKind::Members => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/members.json")
            }
            SyncKind::Reconcile => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/reconcile.json")
            }
            SyncKind::Content => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/content.json")
            }
        };
        let mut env: PreparedEnvelope = serde_json::from_str(raw).unwrap();
        let seq = self.next_seq.entry((source_idx, sync_kind)).or_insert(0);
        *seq += 1;
        let seq_val = *seq;
        let rej_gen = *self
            .rejection_gen
            .get(&(source_idx, sync_kind))
            .unwrap_or(&0);
        env.namespace = "sim-select".into();
        env.source_id = source.into();
        env.kind = sync_kind;
        env.sequence = seq_val;
        env.rejection_generation = rej_gen;
        env.lease_generation = 1;
        env.previous = None;
        env.created_at = if over_age {
            fyrr_core::clock::now() - TimeDelta::seconds(MAX_ENVELOPE_AGE.as_secs() as i64 + 60)
        } else {
            fyrr_core::clock::now()
        };
        if let EnvelopePayload::Permissions(p) = &mut env.payload {
            p.complete_read = kind == SelectKind::PermissionsComplete;
        }
        if let EnvelopePayload::Content(c) = &mut env.payload {
            c.fragments.clear();
            // Keep one tiny document so `publishes(&env)` is true and weights stay small.
            c.documents.truncate(1);
        }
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
}

struct SelectModel;

impl Model for SelectModel {
    type Action = SelectAction;
    type Harness = SelectHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> SelectHarness {
        let start = DateTime::<Utc>::from_timestamp(1_770_000_000, 0).unwrap();
        let clock = VirtualClock::start(start);
        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace = "sim-select".into();
        head.lease = None;
        if let Some(c) = &mut head.content {
            c.sequence = 1;
        }
        let mut policy: PolicyArtifact = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        policy.namespace = "sim-select".into();
        policy.fixed_grants.clear();
        policy.retired_sources.clear();
        let taken = Taken::of_head(&head);
        SelectHarness {
            _clock: clock,
            bug: bug.map(str::to_owned),
            config: SelectHarness::sim_config(),
            head,
            policy,
            taken,
            pending: Vec::new(),
            next_seq: BTreeMap::new(),
            rejection_gen: BTreeMap::new(),
        }
    }

    fn choices(&self, h: &SelectHarness) -> Vec<Choice<SelectAction>> {
        let mut out = Vec::new();
        for src in 0..2u8 {
            if h.pending.len() < 12 {
                out.push(Choice::weighted(
                    SelectAction::Enqueue {
                        source: src,
                        kind: SelectKind::PermissionsPart,
                        over_age: false,
                    },
                    3,
                ));
                out.push(Choice::weighted(
                    SelectAction::Enqueue {
                        source: src,
                        kind: SelectKind::PermissionsComplete,
                        over_age: false,
                    },
                    3,
                ));
                out.push(Choice::weighted(
                    SelectAction::Enqueue {
                        source: src,
                        kind: SelectKind::PermissionsComplete,
                        over_age: true,
                    },
                    1,
                ));
                out.push(Choice::weighted(
                    SelectAction::Enqueue {
                        source: src,
                        kind: SelectKind::Members,
                        over_age: false,
                    },
                    2,
                ));
                out.push(Choice::weighted(
                    SelectAction::Enqueue {
                        source: src,
                        kind: SelectKind::Reconcile,
                        over_age: false,
                    },
                    2,
                ));
                out.push(Choice::weighted(
                    SelectAction::Enqueue {
                        source: src,
                        kind: SelectKind::Content,
                        over_age: false,
                    },
                    4,
                ));
            }
            out.push(Choice::weighted(
                SelectAction::InjectOpenRejection {
                    source: src,
                    members: false,
                },
                1,
            ));
            out.push(Choice::weighted(
                SelectAction::InjectOpenRejection {
                    source: src,
                    members: true,
                },
                1,
            ));
        }
        out.push(Choice::weighted(SelectAction::ToggleFirstContent, 1));
        if !h.pending.is_empty() {
            out.push(Choice::weighted(SelectAction::RunSelectAndApply, 5));
        }
        out
    }

    async fn step(&self, h: &mut SelectHarness, action: &SelectAction) -> Result<(), Failure> {
        match *action {
            SelectAction::Enqueue {
                source,
                kind,
                over_age,
            } => {
                let env = h.make_env(source, kind, over_age);
                h.pending.push(env);
            }
            SelectAction::InjectOpenRejection { source, members } => {
                let src = SOURCES[usize::from(source)];
                let sync_kind = if members {
                    SyncKind::Members
                } else {
                    SyncKind::Permissions
                };
                let rej_gen = *h.rejection_gen.get(&(source, sync_kind)).unwrap_or(&0);
                let id = leased_envelope_id("sim-select", src, sync_kind, 1, rej_gen, None, 1);
                if !h.taken.open_rejections.contains(&id) {
                    h.taken.open_rejections.push(id);
                }
                // Future envelopes of this source/kind advance to the next rejection generation.
                *h.rejection_gen.entry((source, sync_kind)).or_insert(0) = rej_gen + 1;
            }
            SelectAction::ToggleFirstContent => {
                if h.head.content.is_some() {
                    h.head.content = None;
                } else {
                    let mut template: ServingHead = serde_json::from_str(include_str!(
                        "../../../../fixtures/contracts/serving-head/head.json"
                    ))
                    .unwrap();
                    if let Some(c) = &mut template.content {
                        c.sequence = 1;
                    }
                    h.head.content = template.content;
                }
            }
            SelectAction::RunSelectAndApply => {
                if h.pending.is_empty() {
                    return Ok(());
                }
                let mut selected = select_group(
                    &h.config,
                    h.pending
                        .iter()
                        .cloned()
                        .map(|e| Candidate::read(&h.config, std::sync::Arc::new(e)))
                        .collect(),
                    &h.head,
                    &h.policy,
                    &h.taken,
                )
                .map_err(|e| Failure::new("select-error", format!("select_group failed: {e}")))?;

                if h.bug.as_deref() == Some("allow-blocked-content")
                    && h.head.content.is_some()
                    && !h.taken.open_rejections.is_empty()
                {
                    let blocked = blocked_sources(&h.taken.open_rejections, &h.policy);
                    if let Some(env) = h
                        .pending
                        .iter()
                        .find(|e| e.kind == SyncKind::Content && blocked.contains(&e.source_id))
                    {
                        selected.push(env.clone());
                    }
                }
                if h.bug.as_deref() == Some("split-permission-read")
                    && let Some(pos) = selected
                        .iter()
                        .rposition(|e| e.kind == SyncKind::Permissions)
                    && selected
                        .iter()
                        .filter(|e| e.kind == SyncKind::Permissions)
                        .count()
                        >= 2
                {
                    selected.remove(pos);
                }

                let has_content_head = h.head.content.is_some();
                let blocked_published = blocked_sources(&h.taken.open_rejections, &h.policy);

                // 1. After first content, Content for a blocked source is never selected.
                if has_content_head {
                    for env in &selected {
                        if env.kind == SyncKind::Content
                            && blocked_published.contains(&env.source_id)
                        {
                            return Err(Failure::new(
                                "blocked-source-content-excluded",
                                format!(
                                    "selected Content {} for source {} blocked by open rejections {:?}",
                                    env.envelope_id, env.source_id, h.taken.open_rejections
                                ),
                            ));
                        }
                    }

                    // 2. After first content, a group holds a single SyncKind.
                    if let Some(first_kind) = selected.first().map(|e| e.kind)
                        && selected.iter().any(|e| e.kind != first_kind)
                    {
                        return Err(Failure::new(
                            "single-kind-group",
                            format!(
                                "selected mixed kinds after first content: {:?}",
                                selected.iter().map(|e| e.kind).collect::<Vec<_>>()
                            ),
                        ));
                    }

                    // 3. After first content, authorization precedes Content.
                    let has_pending_auth = h.pending.iter().any(|e| e.kind.is_authorization());
                    if has_pending_auth && selected.iter().any(|e| e.kind == SyncKind::Content) {
                        return Err(Failure::new(
                            "auth-precedes-content",
                            "selected Content while authorization envelopes were pending",
                        ));
                    }
                }

                // 4. Permission reads are never split: every selected source's oldest read
                // up to complete_read is present whole.
                let selected_ids: BTreeSet<&str> =
                    selected.iter().map(|e| e.envelope_id.as_str()).collect();
                for src in SOURCES {
                    let selected_perms_for_src = selected
                        .iter()
                        .any(|e| e.kind == SyncKind::Permissions && e.source_id == src);
                    if selected_perms_for_src {
                        let expected_read = read_of(&h.pending, src);
                        for id in &expected_read {
                            if !selected_ids.contains(id.as_str()) {
                                return Err(Failure::new(
                                    "permission-read-atomic",
                                    format!(
                                        "permission read for {src} split: missing {id} from expected {expected_read:?}"
                                    ),
                                ));
                            }
                        }
                    }
                }

                // 5. Within every (source_id, kind) in selected, sequences are strictly increasing
                // and no earlier pending sequence of the same (source_id, kind) was skipped.
                let mut seen_seq: BTreeMap<(&str, SyncKind), u64> = BTreeMap::new();
                for env in &selected {
                    let key = (env.source_id.as_str(), env.kind);
                    if let Some(prev) = seen_seq.insert(key, env.sequence)
                        && env.sequence <= prev
                    {
                        return Err(Failure::new(
                            "sequence-order-in-group",
                            format!(
                                "out-of-order sequences for {key:?}: {prev} then {}",
                                env.sequence
                            ),
                        ));
                    }
                }
                for ((src, kind), max_taken_seq) in &seen_seq {
                    let skipped = h.pending.iter().any(|e| {
                        e.source_id == *src
                            && e.kind == *kind
                            && e.sequence < *max_taken_seq
                            && !selected_ids.contains(e.envelope_id.as_str())
                    });
                    if skipped {
                        return Err(Failure::new(
                            "no-sequence-skip",
                            format!(
                                "skipped earlier pending envelope for ({src}, {kind:?}) below seq {max_taken_seq}"
                            ),
                        ));
                    }
                }

                // 6. Progress: when unblocked work exists, selection must be non-empty.
                let pending_refs: Vec<&PreparedEnvelope> = h.pending.iter().collect();
                let unresolved_before = open_rejections(&h.taken.open_rejections, &pending_refs);
                let effective_blocked = if has_content_head {
                    blocked_published
                } else {
                    blocked_sources(&unresolved_before, &h.policy)
                };
                let any_unblocked = h.pending.iter().any(|e| {
                    let allowed_kind = has_content_head || e.kind != SyncKind::Reconcile;
                    allowed_kind
                        && (e.kind != SyncKind::Content
                            || !effective_blocked.contains(&e.source_id))
                });
                if any_unblocked && selected.is_empty() {
                    return Err(Failure::new(
                        "select-makes-progress",
                        "select_group returned empty despite unblocked pending envelopes",
                    ));
                }

                // Apply selected envelopes: remove from pending, resolve replaced rejections,
                // and bump head.content sequence if content was published.
                let selected_refs: Vec<&PreparedEnvelope> = selected.iter().collect();
                h.taken.open_rejections = open_rejections(&h.taken.open_rejections, &selected_refs);
                let taken_ids: BTreeSet<String> =
                    selected.iter().map(|e| e.envelope_id.clone()).collect();
                h.pending.retain(|e| !taken_ids.contains(&e.envelope_id));
                if selected.iter().any(publishes) {
                    if let Some(c) = &mut h.head.content {
                        c.sequence += 1;
                    } else {
                        let mut template: ServingHead = serde_json::from_str(include_str!(
                            "../../../../fixtures/contracts/serving-head/head.json"
                        ))
                        .unwrap();
                        if let Some(c) = &mut template.content {
                            c.sequence = 1;
                        }
                        h.head.content = template.content;
                    }
                }
            }
        }
        Ok(())
    }

    async fn check(&self, _h: &SelectHarness) -> Result<(), Failure> {
        Ok(())
    }

    fn action_tag(&self, action: &SelectAction) -> Option<u8> {
        Some(match action {
            SelectAction::Enqueue {
                kind: SelectKind::PermissionsPart,
                ..
            } => 0,
            SelectAction::Enqueue {
                kind: SelectKind::PermissionsComplete,
                ..
            } => 1,
            SelectAction::Enqueue {
                kind: SelectKind::Members,
                ..
            } => 2,
            SelectAction::Enqueue {
                kind: SelectKind::Reconcile,
                ..
            } => 3,
            SelectAction::Enqueue {
                kind: SelectKind::Content,
                ..
            } => 4,
            SelectAction::InjectOpenRejection { .. } => 5,
            SelectAction::ToggleFirstContent => 6,
            SelectAction::RunSelectAndApply => 7,
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn commit_select_simulation_passes() {
    let cfg = SimConfig::new(0x5E1E_0001)
        .runs(250)
        .max_steps(36)
        .from_env();
    run(&SelectModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread")]
async fn commit_select_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        (
            "allow-blocked-content",
            "blocked-source-content-excluded",
            3,
        ),
        ("split-permission-read", "permission-read-atomic", 3),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = SimConfig::new(0x5E1E_BAD1)
            .runs(200)
            .max_steps(24)
            .plant_bug(bug);
        let outcome = run(&SelectModel, &cfg).await;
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
        let decoded = Tape::<SelectAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&SelectModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&SelectModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

/// Oracle: the IDs of the oldest permission read of `source` in `pending`, its
/// links up to the first that ends a read.
fn read_of(pending: &[PreparedEnvelope], source: &str) -> Vec<String> {
    let mut links: Vec<_> = pending
        .iter()
        .filter(|e| e.kind == SyncKind::Permissions && e.source_id == source)
        .collect();
    links.sort_by_key(|e| e.sequence);
    let end = links
        .iter()
        .position(|e| crate::apply::complete_read(e))
        .map_or(links.len(), |i| i + 1);
    links[..end].iter().map(|e| e.envelope_id.clone()).collect()
}

//! Deterministic model-based simulation tests for nested group expansion
//! (`directory::expand`), incremental container grant merging (`membership::input::merge`),
//! transitive container propagation (`apply_container_grants`), and principal
//! revocation (`set_principals`).

use super::grants::{UserTokens, apply_container_grants, set_principals};
use super::input::{Grants, merge};
use fyrr_core::connector::ContainerGrant;
use fyrr_core::envelope::PermissionsPayload;
use fyrr_core::identity::IdentityArtifact;
use fyrr_test_support::sim::{Choice, Config as SimConfig, Failure, Model, Tape, replay, run};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const USERS: u8 = 4;
const GROUPS: u8 = 4;
const CONTAINERS: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum GroupMember {
    User(u8),
    Group(u8),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum ReaderRef {
    User(u8),
    Group(u8),
    Container(u8),
}

impl GroupMember {
    fn key(self) -> String {
        match self {
            Self::User(u) => format!("usr:u{u}"),
            Self::Group(g) => format!("grp:g{g}"),
        }
    }
}

impl ReaderRef {
    fn token(self) -> String {
        match self {
            Self::User(u) => format!("usr:u{u}"),
            Self::Group(g) => format!("grp:g{g}"),
            Self::Container(c) => format!("container:src:c{c}"),
        }
    }
}

fn user_key(u: u8) -> String {
    format!("usr:u{u}")
}

fn group_key(g: u8) -> String {
    format!("grp:g{g}")
}

fn container_id(c: u8) -> String {
    format!("c{c}")
}

fn container_token(c: u8) -> String {
    format!("container:src:c{c}")
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum MembershipAction {
    SetUserActive { user: u8, active: bool },
    AddGroupMember { group: u8, member: GroupMember },
    RemoveGroupMember { group: u8, member: GroupMember },
    GrantContainer { container: u8, reader: ReaderRef },
    RevokeContainer { container: u8 },
}

struct MembershipHarness {
    bug: Option<String>,
    active_users: BTreeSet<u8>,
    group_members: BTreeMap<u8, BTreeSet<GroupMember>>,
    grants: Grants,
    /// Used only by the planted `"ghost-grant-on-revoke"` bug.
    leaked_grants: UserTokens,
}

impl MembershipHarness {
    /// Independent brute-force BFS reachability oracle from active users
    /// through nested groups and transitive container rules.
    fn expected_tokens(&self) -> UserTokens {
        let mut expected: UserTokens = BTreeMap::new();
        for &u in &self.active_users {
            let mut owned: BTreeSet<String> = BTreeSet::new();
            owned.insert(user_key(u));

            // 1. Group reachability: a user belongs to group G if G reaches usr:uN.
            for g in 0..GROUPS {
                let mut q = VecDeque::from([g]);
                let mut visited_groups = BTreeSet::from([g]);
                let mut reached = false;
                while let Some(cur) = q.pop_front() {
                    if let Some(members) = self.group_members.get(&cur) {
                        for m in members {
                            match *m {
                                GroupMember::User(member_u) if member_u == u => {
                                    reached = true;
                                    break;
                                }
                                GroupMember::Group(nested) if visited_groups.insert(nested) => {
                                    q.push_back(nested);
                                }
                                _ => {}
                            }
                        }
                    }
                    if reached {
                        break;
                    }
                }
                if reached {
                    owned.insert(group_key(g));
                }
            }

            // 2. Transitive container grants to fixpoint.
            loop {
                let mut changed = false;
                for grant in self.grants.values() {
                    let ctok = format!("container:src:{}", grant.container_id);
                    if !owned.contains(&ctok) && grant.readers.iter().any(|r| owned.contains(r)) {
                        owned.insert(ctok);
                        changed = true;
                    }
                }
                if !changed {
                    break;
                }
            }
            expected.insert(user_key(u), owned);
        }
        expected
    }

    fn compute_real(&self) -> Result<(UserTokens, IdentityArtifact), Failure> {
        let active_user_strings: Vec<String> = if self.bug.as_deref() == Some("leak-inactive-user")
        {
            (0..USERS).map(user_key).collect()
        } else {
            self.active_users.iter().copied().map(user_key).collect()
        };
        let active_refs: BTreeSet<&str> = active_user_strings.iter().map(String::as_str).collect();

        let group_keys: Vec<(String, Vec<String>)> = (0..GROUPS)
            .map(|g| {
                let members = self
                    .group_members
                    .get(&g)
                    .into_iter()
                    .flat_map(|s| s.iter().map(|m| m.key()))
                    .collect();
                (group_key(g), members)
            })
            .collect();
        let group_map: BTreeMap<&str, &[String]> = group_keys
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();

        let expanded = crate::directory::expand(&group_map, &active_refs)
            .map_err(|e| Failure::new("expand-failed", format!("directory::expand failed: {e}")))?;

        let mut user_tokens: UserTokens = BTreeMap::new();
        for u in &active_user_strings {
            let entry = user_tokens.entry(u.clone()).or_default();
            entry.insert(u.clone());
            if let Some(groups) = expanded.get(u) {
                entry.extend(groups.iter().cloned());
            }
        }

        let rules: BTreeMap<String, Vec<String>> = self
            .grants
            .values()
            .map(|g| {
                (
                    format!("container:src:{}", g.container_id),
                    g.readers.clone(),
                )
            })
            .collect();

        if self.bug.as_deref() == Some("miss-transitive-container") {
            // Planted bug: only 1 hop of container propagation instead of fixpoint.
            let snapshot = user_tokens.clone();
            for (ctok, readers) in &rules {
                for (u, owned) in &snapshot {
                    if readers.iter().any(|r| owned.contains(r)) {
                        user_tokens
                            .entry(u.clone())
                            .or_default()
                            .insert(ctok.clone());
                    }
                }
            }
        } else {
            apply_container_grants(&rules, &mut user_tokens).map_err(|e| {
                Failure::new(
                    "container-grants-failed",
                    format!("apply_container_grants failed: {e}"),
                )
            })?;
        }

        if self.bug.as_deref() == Some("ghost-grant-on-revoke") {
            for (u, leaked) in &self.leaked_grants {
                if let Some(entry) = user_tokens.get_mut(u) {
                    entry.extend(leaked.iter().cloned());
                }
            }
        }

        let mut artifact: IdentityArtifact = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap();
        artifact.namespace = "sim-membership".into();
        artifact.subjects.clear();
        artifact.principals.clear();
        set_principals(&mut artifact, user_tokens.clone(), &BTreeMap::new());
        Ok((user_tokens, artifact))
    }
}

struct MembershipModel;

impl Model for MembershipModel {
    type Action = MembershipAction;
    type Harness = MembershipHarness;

    async fn open(&self, _seed: u64, bug: Option<&str>) -> MembershipHarness {
        MembershipHarness {
            bug: bug.map(str::to_owned),
            active_users: (0..USERS).collect(),
            group_members: BTreeMap::new(),
            grants: Grants::new(),
            leaked_grants: BTreeMap::new(),
        }
    }

    fn choices(&self, h: &MembershipHarness) -> Vec<Choice<MembershipAction>> {
        let mut out = Vec::new();
        for u in 0..USERS {
            let active = h.active_users.contains(&u);
            out.push(Choice::weighted(
                MembershipAction::SetUserActive {
                    user: u,
                    active: !active,
                },
                1,
            ));
        }
        for g in 0..GROUPS {
            let existing = h.group_members.get(&g);
            for u in 0..USERS {
                let m = GroupMember::User(u);
                if existing.is_some_and(|s| s.contains(&m)) {
                    out.push(Choice::weighted(
                        MembershipAction::RemoveGroupMember {
                            group: g,
                            member: m,
                        },
                        2,
                    ));
                } else {
                    out.push(Choice::weighted(
                        MembershipAction::AddGroupMember {
                            group: g,
                            member: m,
                        },
                        3,
                    ));
                }
            }
            for ng in 0..GROUPS {
                let m = GroupMember::Group(ng);
                if existing.is_some_and(|s| s.contains(&m)) {
                    out.push(Choice::weighted(
                        MembershipAction::RemoveGroupMember {
                            group: g,
                            member: m,
                        },
                        2,
                    ));
                } else {
                    out.push(Choice::weighted(
                        MembershipAction::AddGroupMember {
                            group: g,
                            member: m,
                        },
                        2,
                    ));
                }
            }
        }
        for c in 0..CONTAINERS {
            for u in 0..USERS {
                out.push(Choice::weighted(
                    MembershipAction::GrantContainer {
                        container: c,
                        reader: ReaderRef::User(u),
                    },
                    2,
                ));
            }
            for g in 0..GROUPS {
                out.push(Choice::weighted(
                    MembershipAction::GrantContainer {
                        container: c,
                        reader: ReaderRef::Group(g),
                    },
                    2,
                ));
            }
            for other in 0..CONTAINERS {
                out.push(Choice::weighted(
                    MembershipAction::GrantContainer {
                        container: c,
                        reader: ReaderRef::Container(other),
                    },
                    2,
                ));
            }
            out.push(Choice::weighted(
                MembershipAction::RevokeContainer { container: c },
                3,
            ));
        }
        out
    }

    async fn step(
        &self,
        h: &mut MembershipHarness,
        action: &MembershipAction,
    ) -> Result<(), Failure> {
        match *action {
            MembershipAction::SetUserActive { user, active } => {
                if active {
                    h.active_users.insert(user);
                } else {
                    h.active_users.remove(&user);
                }
            }
            MembershipAction::AddGroupMember { group, member } => {
                h.group_members.entry(group).or_default().insert(member);
            }
            MembershipAction::RemoveGroupMember { group, member } => {
                if let Some(members) = h.group_members.get_mut(&group) {
                    members.remove(&member);
                }
            }
            MembershipAction::GrantContainer { container, reader } => {
                let cid = container_id(container);
                let mut readers = h
                    .grants
                    .get(&cid)
                    .map(|g| g.readers.clone())
                    .unwrap_or_default();
                let tok = reader.token();
                if !readers.contains(&tok) {
                    readers.push(tok);
                }
                let payload = PermissionsPayload {
                    documents: Vec::new(),
                    container_grants: vec![ContainerGrant {
                        container_id: cid,
                        container_kind: "folder".into(),
                        permission_revision: "1".into(),
                        readers,
                    }],
                    complete_read: false,
                };
                merge(&mut h.grants, &payload);
            }
            MembershipAction::RevokeContainer { container } => {
                if h.bug.as_deref() == Some("ghost-grant-on-revoke") {
                    // Snapshot who had access before revoke so the planted bug leaks it.
                    let before = h.expected_tokens();
                    let ctok = container_token(container);
                    for (u, tokens) in before {
                        if tokens.contains(&ctok) {
                            h.leaked_grants.entry(u).or_default().insert(ctok.clone());
                        }
                    }
                }
                let payload = PermissionsPayload {
                    documents: Vec::new(),
                    container_grants: vec![ContainerGrant {
                        container_id: container_id(container),
                        container_kind: "folder".into(),
                        permission_revision: "2".into(),
                        readers: Vec::new(),
                    }],
                    complete_read: false,
                };
                merge(&mut h.grants, &payload);
            }
        }
        Ok(())
    }

    async fn check(&self, h: &MembershipHarness) -> Result<(), Failure> {
        let (actual, artifact) = h.compute_real()?;
        let expected = h.expected_tokens();

        // 1. Inactive users must never receive any principal entry or token.
        for u in 0..USERS {
            if !h.active_users.contains(&u) && actual.contains_key(&user_key(u)) {
                return Err(Failure::new(
                    "inactive-user-denied",
                    format!(
                        "inactive user u{u} received tokens: {:?}",
                        actual.get(&user_key(u))
                    ),
                ));
            }
        }

        // 2. Effective tokens must match independent BFS oracle exactly.
        if actual != expected {
            return Err(Failure::new(
                "exact-effective-access",
                format!(
                    "effective tokens diverged:\n  actual:   {actual:?}\n  expected: {expected:?}"
                ),
            ));
        }

        // 3. `set_principals` output (including interned `artifact.tokens`) must match active users.
        let mut from_artifact: UserTokens = BTreeMap::new();
        for p in &artifact.principals {
            let resolved: BTreeSet<String> = p
                .tokens
                .iter()
                .map(|&idx| artifact.tokens[idx as usize].clone())
                .collect();
            from_artifact.insert(p.key.clone(), resolved);
        }
        if from_artifact != expected {
            return Err(Failure::new(
                "set-principals-consistent",
                format!("IdentityArtifact principals mismatch: {from_artifact:?} != {expected:?}"),
            ));
        }
        Ok(())
    }

    fn action_tag(&self, action: &MembershipAction) -> Option<u8> {
        Some(match action {
            MembershipAction::SetUserActive { .. } => 0,
            MembershipAction::AddGroupMember { .. } => 1,
            MembershipAction::RemoveGroupMember { .. } => 2,
            MembershipAction::GrantContainer { .. } => 3,
            MembershipAction::RevokeContainer { .. } => 4,
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn membership_and_revocation_simulation_passes() {
    let cfg = SimConfig::new(0xA1C1_0001)
        .runs(120)
        .max_steps(30)
        .from_env();
    run(&MembershipModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread")]
async fn membership_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        ("leak-inactive-user", "inactive-user-denied", 1),
        ("ghost-grant-on-revoke", "exact-effective-access", 2),
        ("miss-transitive-container", "exact-effective-access", 2),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = SimConfig::new(0xA1C1_BAD1)
            .runs(150)
            .max_steps(24)
            .plant_bug(bug);
        let outcome = run(&MembershipModel, &cfg).await;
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
        let decoded = Tape::<MembershipAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&MembershipModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&MembershipModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

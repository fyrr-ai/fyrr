//! Directory input publication shares the namespace lease and head CAS.
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, SubjectBinding};
use fyrr_core::limits::{Json, json_len};
use fyrr_core::publication::ServingHead;
use fyrr_core::{Contract, write_contract};
use fyrr_reader::embedding::digest;
use fyrr_reader::storage::{Hasher, namespace_store};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// The issuer is part of the identity; equal subjects from different issuers differ.
pub fn subject_key(config: &Config, issuer: &str, subject: &str) -> Result<String> {
    subject_key_with(&Hasher::new(config), issuer, subject)
}

/// [`subject_key`] with `hasher`'s key.
pub(crate) fn subject_key_with(hasher: &Hasher<'_>, issuer: &str, subject: &str) -> Result<String> {
    hasher
        .principal("key", &format!("oidc:{}:{issuer}{subject}", issuer.len()))
        .map_err(WriterError::from)
}

/// Hashed, unambiguous directory lookups built once per snapshot. `active`
/// holds the keys of the snapshot's active users.
pub(crate) struct DirectoryResolver<'a> {
    active: &'a BTreeSet<&'a str>,
    aliases: BTreeMap<String, BTreeSet<String>>,
    links: BTreeMap<(String, String), BTreeSet<String>>,
}
impl<'a> DirectoryResolver<'a> {
    pub(crate) fn new(snapshot: &DirectorySnapshot, active: &'a BTreeSet<&'a str>) -> Self {
        let mut aliases: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for user in &snapshot.users {
            for alias in std::iter::once(&user.key).chain(&user.aliases) {
                // Inactive accounts participate in collision detection too.
                aliases
                    .entry(alias.clone())
                    .or_default()
                    .insert(user.key.clone());
            }
        }
        let mut links: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
        for link in &snapshot.links {
            links
                .entry((link.source.clone(), link.user.clone()))
                .or_default()
                .insert(link.principal.clone());
        }
        Self {
            active,
            aliases,
            links,
        }
    }
    fn unique(&self, keys: &BTreeSet<String>) -> Option<String> {
        if keys.len() != 1 {
            return None;
        }
        keys.first()
            .filter(|key| self.active.contains(key.as_str()))
            .cloned()
    }
    pub(crate) fn account(
        &self,
        hasher: &Hasher<'_>,
        source: &str,
        id: &str,
        email: Option<&str>,
        verification: fyrr_core::connector::EmailVerification,
    ) -> Result<Option<String>> {
        let user = hasher.principal("key", id)?;
        if let Some(keys) = self.links.get(&(source.to_owned(), user)) {
            return Ok(self.unique(keys));
        }
        let Some(email) = email
            .filter(|_| verification == fyrr_core::connector::EmailVerification::VerifiedCorporate)
        else {
            return Ok(None);
        };
        // Personal GitHub e-mails require an explicit operator/SSO link. The
        // directory's corporate key can link by exact unambiguous equality.
        let alias = hasher.principal("key", &email.trim().to_lowercase())?;
        Ok(self.aliases.get(&alias).and_then(|keys| self.unique(keys)))
    }
}

/// Upper bound on graph traversal work during group or container expansion.
pub(crate) const EXPANSION_LIMIT: usize = 10_000_000;

/// `instant` advanced by `skew`, saturating at the end of time.
pub(crate) fn add_skew(
    instant: chrono::DateTime<chrono::Utc>,
    skew: std::time::Duration,
) -> chrono::DateTime<chrono::Utc> {
    chrono::TimeDelta::from_std(skew)
        .ok()
        .and_then(|skew| instant.checked_add_signed(skew))
        .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC)
}

/// Expand nested memberships. Dangling/inactive members grant nothing; cycles terminate.
pub(crate) fn expand(
    groups: &BTreeMap<&str, &[String]>,
    users: &BTreeSet<&str>,
) -> Result<BTreeMap<String, BTreeSet<String>>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut work = 0usize;
    for &group in groups.keys() {
        let mut pending = vec![group];
        let mut seen = BTreeSet::new();
        while let Some(member) = pending.pop() {
            work += 1;
            if work > EXPANSION_LIMIT {
                return Err(WriterError::MembershipExpansionLimit);
            }
            if !seen.insert(member) {
                continue;
            }
            if users.contains(member) {
                out.entry(member.to_owned())
                    .or_default()
                    .insert(group.to_owned());
            } else if let Some(nested) = groups.get(member) {
                pending.extend(nested.iter().map(String::as_str));
            }
        }
    }
    Ok(out)
}

/// `users` holds the keys of the snapshot's active users.
pub(crate) fn bindings(
    snapshot: &DirectorySnapshot,
    users: &BTreeSet<&str>,
) -> Vec<SubjectBinding> {
    let mut subjects: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for u in &snapshot.users {
        for subject in &u.subjects {
            subjects
                .entry(subject.clone())
                .or_default()
                .insert(u.key.clone());
        }
    }
    subjects
        .into_iter()
        .filter_map(|(subject, keys)| {
            if keys.len() != 1 {
                return None;
            }
            let principal = keys.into_iter().next()?;
            users
                .contains(principal.as_str())
                .then_some(SubjectBinding { subject, principal })
        })
        .collect()
}

/// What a directory publication reads before it writes: the identity that the
/// head the lease holds names, and the directory snapshot that identity holds.
/// Both are immutable objects under their names, and only this holder moves the
/// head, so what was read under the lease stays what the head names.
pub(crate) struct Prior {
    /// The identity pointer of the head it was read from.
    pointer: fyrr_core::publication::GenerationPointer,
    identity: std::sync::Arc<IdentityArtifact>,
    pub(crate) snapshot: Option<DirectorySnapshot>,
}
impl Prior {
    pub(crate) async fn read(
        config: &Config,
        head: &fyrr_core::publication::ServingHead,
    ) -> Result<Self> {
        let identity = Self::identity(config, head).await?;
        let snapshot = crate::directory_pull::stored(config, &identity).await?;
        Ok(Self {
            pointer: head.identity.clone(),
            identity,
            snapshot,
        })
    }

    async fn identity(
        config: &Config,
        head: &fyrr_core::publication::ServingHead,
    ) -> Result<std::sync::Arc<IdentityArtifact>> {
        let (store, root) = namespace_store(config)?;
        Ok(fyrr_reader::storage::artifact(
            config,
            store.as_ref(),
            &root,
            &head.incarnation,
            &head.identity,
        )
        .await?)
    }
}

/// What [`publish_held`] did.
pub(crate) enum Published {
    /// The snapshot equals the one published: nothing was written.
    Unchanged { generation: u64 },
    Changed {
        generation: u64,
        identity: Box<IdentityArtifact>,
    },
}
impl Published {
    /// The report `writer sync` prints of a directory pull.
    pub(crate) fn report(&self, config: &Config) -> serde_json::Value {
        match self {
            Self::Unchanged { generation } => {
                serde_json::json!({"identity_generation": generation, "changed": false})
            }
            Self::Changed {
                generation,
                identity,
            } => {
                serde_json::json!({"identity_generation": generation, "changed": true, "principals": identity.principals.len(), "over_limit_subjects": identity.principals.iter().filter(|p| p.tokens.len() > config.identity.max_tokens_per_user as usize).count(), "artifact_bytes": json_len(identity, Json::Contract)})
            }
        }
    }
}

/// The pull and SCIM adapters publish through the same holder.
pub async fn publish_held(
    config: &Config,
    snapshot: &DirectorySnapshot,
    lease: &crate::lease::LeaseGuard,
) -> Result<serde_json::Value> {
    publish_read(config, snapshot, lease, None, None)
        .await
        .map(|published| published.report(config))
}

/// [`publish_held`], with `prior` when the caller read it under this lease: it
/// is not read again. `made_at` is when a pull's directory was read where it
/// comes from, which may clear a recovery gate's `directory` entry; a change
/// has none, and clears nothing.
pub(crate) async fn publish_read(
    config: &Config,
    snapshot: &DirectorySnapshot,
    lease: &crate::lease::LeaseGuard,
    prior: Option<Prior>,
    made_at: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<Published> {
    let (published, head) = prepare(config, snapshot, lease, prior, made_at).await?;
    if let Some(head) = head {
        lease.publish(head).await?;
    }
    Ok(published)
}

/// Everything [`publish_read`] does before its head write: the snapshot and
/// the identity are written, and the head that publishes them is returned,
/// none when the snapshot is the one published.
pub(crate) async fn prepare(
    config: &Config,
    snapshot: &DirectorySnapshot,
    lease: &crate::lease::LeaseGuard,
    prior: Option<Prior>,
    made_at: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<(Published, Option<ServingHead>)> {
    snapshot
        .validate()
        .map_err(|_| WriterError::DirectorySnapshotInvalid)?;
    let now = fyrr_core::clock::now();
    if snapshot.namespace != config.namespace.name || snapshot.built_at > now {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    if let Some(made_at) = made_at {
        let skew = match config.identity.directory.provider {
            fyrr_core::config::DirectoryProvider::Snapshot => {
                config.identity.directory.max_clock_skew.as_duration()
            }
            _ => std::time::Duration::ZERO,
        };
        if made_at > add_skew(now, skew) {
            return Err(WriterError::DirectorySnapshotInvalid);
        }
    }

    let (store, root) = namespace_store(config)?;
    let mut head = lease.head().await?;
    // Read from another head, which only a publication of this holder makes,
    // it is read again. Not read, it is read as `main` read it: the identity,
    // the hashing it names, and only then the stored snapshot.
    let (current, stored) = match prior {
        Some(prior) if prior.pointer == head.identity => (prior.identity, prior.snapshot),
        _ => {
            let identity = Prior::identity(config, &head).await?;
            if snapshot.hashing != identity.hashing {
                return Err(WriterError::DirectorySnapshotInvalid);
            }
            let stored = crate::directory_pull::stored(config, &identity).await?;
            (identity, stored)
        }
    };
    if snapshot.hashing != current.hashing {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    // Directory timestamps are not identity: compare the canonical resource
    // content at the prior instant before deriving a new immutable input. A
    // pull that a recovery gate waits for, and that would clear its directory
    // entry, is published whatever it repeats.
    let clears = crate::membership::awaited(&current, fyrr_core::identity::RECOVERY_DIRECTORY)
        && current
            .closed()
            .zip(made_at)
            .is_some_and(|(gate, made_at)| {
                crate::membership::clears_directory(config, gate, made_at)
            });
    if let Some(mut prior) = stored.filter(|_| !clears) {
        let prior_at = prior.built_at;
        prior.built_at = snapshot.built_at;
        if &prior == snapshot {
            if snapshot.built_at < prior_at {
                return Err(WriterError::DirectorySnapshotStale);
            }
            let generation = head.identity.generation;
            return Ok((Published::Unchanged { generation }, None));
        }
    }
    let bytes = write_contract(snapshot);
    if bytes.len() as u64 > config.identity.max_snapshot_bytes.as_u64() {
        return Err(WriterError::DirectoryPullLimit);
    }
    let hash = digest(&bytes);
    let mut inputs = crate::membership::inputs(&current)?.to_vec();
    if let Some(prior) = inputs
        .iter()
        .find(|i| i.kind == IdentityInputKind::Directory)
        && (snapshot.built_at < prior.read_at
            || (snapshot.built_at == prior.read_at && hash != prior.digest))
    {
        return Err(WriterError::DirectorySnapshotStale);
    }
    let epoch = lease.holder().epoch;
    let object = format!("directory/{epoch}-{}.json", &hash[7..]);
    inputs.retain(|i| i.kind != IdentityInputKind::Directory);
    inputs.push(IdentityInput {
        kind: IdentityInputKind::Directory,
        id: snapshot.provider.clone(),
        object: object.clone(),
        digest: hash.clone(),
        read_at: snapshot.built_at,
    });
    let generation = head
        .identity
        .generation
        .checked_add(1)
        .ok_or(WriterError::IdentityGenerationOverflow)?;
    let configured = crate::commit::configured_identity(config, generation)?;
    let policy = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    // Equal content returned above: `inputs` hold the new directory object, so
    // the identity differs from the current one. Build membership from the
    // in-memory snapshot before sealing it so a refused build leaves no
    // orphaned directory object.
    let next = crate::membership::build(
        config,
        &inputs,
        current.recovery.as_ref(),
        &policy,
        &[],
        configured,
        epoch,
        Some((snapshot, &hash, clears)),
    )
    .await?;
    crate::secrets::put(
        config,
        store.as_ref(),
        &Path::from(format!("{root}/{object}")),
        snapshot,
        config.identity.max_snapshot_bytes.as_u64(),
    )
    .await?;
    head.identity =
        crate::prepare::put_generation(store.as_ref(), &root, "identity", generation, &next)
            .await?;
    head.recovering = next.closed().is_some();
    head.updated_at = fyrr_core::clock::now();
    let identity = Box::new(next);
    Ok((
        Published::Changed {
            generation,
            identity,
        },
        Some(head),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::directory::{DirectoryGroup, DirectoryUser};

    #[test]
    fn nested_cycles_and_inactive_or_dangling_members_do_not_widen_grants() {
        let groups = BTreeMap::from([
            ("child".into(), vec!["active".into(), "parent".into()]),
            (
                "parent".into(),
                vec!["child".into(), "inactive".into(), "missing".into()],
            ),
        ]);
        let groups = groups
            .iter()
            .map(|(token, members): (&String, &Vec<String>)| (token.as_str(), members.as_slice()))
            .collect();
        let result = expand(&groups, &BTreeSet::from(["active"])).unwrap();
        assert_eq!(
            result,
            BTreeMap::from([(
                "active".into(),
                BTreeSet::from(["child".into(), "parent".into()])
            )])
        );
    }

    #[test]
    fn subject_collisions_include_inactive_accounts() {
        let mut snapshot = DirectorySnapshot {
            schema_version: DirectorySnapshot::VERSION,
            namespace: "test".into(),
            provider: "scim".into(),
            built_at: fyrr_core::clock::now(),
            hashing: fyrr_core::identity::HashingScheme {
                algorithm: "hmac-sha256".into(),
                key_id: "namespace-v1".into(),
            },
            users: vec![
                DirectoryUser {
                    key: "active".into(),
                    token: "token".into(),
                    active: true,
                    aliases: Vec::new(),
                    subjects: vec!["shared-subject".into(), "unique-subject".into()],
                },
                DirectoryUser {
                    key: "inactive".into(),
                    token: "token".into(),
                    active: false,
                    aliases: Vec::new(),
                    subjects: vec!["shared-subject".into()],
                },
            ],
            groups: Vec::<DirectoryGroup>::new(),
            links: Vec::new(),
            state: None,
        };
        assert_eq!(
            bindings(&snapshot, &BTreeSet::from(["active"])),
            vec![SubjectBinding {
                subject: "unique-subject".into(),
                principal: "active".into()
            }]
        );
        snapshot.users[0].active = false;
        assert!(bindings(&snapshot, &BTreeSet::new()).is_empty());
    }

    /// Groups that all contain each other cost the expansion more than its
    /// bound: it is refused by a code, though no cycle is followed twice.
    #[test]
    fn a_directory_whose_expansion_is_over_its_bound_is_refused() {
        let names: Vec<String> = (0..260).map(|n| format!("g{n}")).collect();
        let members = |count: usize| -> Vec<Vec<String>> {
            (0..count).map(|_| names[..count].to_vec()).collect()
        };
        let expand_complete = |count: usize| {
            let lists = members(count);
            let groups: BTreeMap<&str, &[String]> = names[..count]
                .iter()
                .map(String::as_str)
                .zip(lists.iter().map(Vec::as_slice))
                .collect();
            expand(&groups, &BTreeSet::new())
        };
        assert_eq!(
            expand_complete(260).unwrap_err(),
            WriterError::MembershipExpansionLimit
        );
        expand_complete(100).unwrap();
    }

    /// The groups of each active user by the rule written apart from the
    /// expansion: a user is in a group it is a member of, and in every group
    /// that has a group it is in as a member, to any depth.
    fn closure(
        groups: &BTreeMap<String, Vec<String>>,
        users: &BTreeSet<&str>,
    ) -> BTreeMap<String, BTreeSet<String>> {
        let mut held: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        loop {
            let mut grew = false;
            for (group, members) in groups {
                for member in members {
                    let mut adds: Vec<String> = Vec::new();
                    if users.contains(member.as_str()) {
                        adds.push(member.clone());
                    }
                    // The users of a nested group are this group's users too.
                    for (user, within) in &held {
                        if within.contains(member) {
                            adds.push(user.clone());
                        }
                    }
                    for user in adds {
                        grew |= held.entry(user).or_default().insert(group.clone());
                    }
                }
            }
            if !grew {
                return held;
            }
        }
    }

    /// The expansion of `groups` for the active `users`.
    fn expanded(
        groups: &BTreeMap<String, Vec<String>>,
        users: &BTreeSet<&str>,
    ) -> BTreeMap<String, BTreeSet<String>> {
        let groups = groups
            .iter()
            .map(|(token, members)| (token.as_str(), members.as_slice()))
            .collect();
        expand(&groups, users).unwrap_or_else(|error| panic!("{groups:?} {users:?}: {error}"))
    }

    /// Generated directories, with cycles, self-membership, dangling and
    /// inactive members: the expansion is the closure of the memberships,
    /// whatever order the members come in, and one membership more or one
    /// user activated never takes a group from a user.
    #[test]
    fn group_expansion_is_the_closure_of_the_memberships() {
        let mut rng = fyrr_core::testgen::Rng::new(1618);
        let names = |prefix: &str, count: usize| -> Vec<String> {
            (0..count).map(|n| format!("{prefix}{n}")).collect()
        };
        let (all_users, all_groups) = (names("key:", 6), names("grp:", 7));
        let mut members = all_users.clone();
        members.extend(all_groups.clone());
        members.push("grp:missing".into());
        for case in 0..3_000 {
            let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for group in &all_groups[..rng.between(1, 7) as usize] {
                let list = (0..rng.below(4))
                    .map(|_| rng.pick(&members).clone())
                    .collect();
                groups.insert(group.clone(), list);
            }
            let users: BTreeSet<&str> = all_users
                .iter()
                .filter(|_| rng.chance(0.7))
                .map(String::as_str)
                .collect();
            let context = format!("case {case}: {groups:?} active {users:?}");
            let result = expanded(&groups, &users);
            let mut shuffled = groups.clone();
            for list in shuffled.values_mut() {
                rng.shuffle(list);
            }
            assert_eq!(
                expanded(&shuffled, &users),
                result,
                "{context}: {shuffled:?}"
            );
            let holds_all = |wider: &BTreeMap<String, BTreeSet<String>>| {
                result.iter().all(|(user, within)| {
                    wider.get(user).is_some_and(|more| more.is_superset(within))
                })
            };
            let mut more = groups.clone();
            let group = rng.pick(&all_groups[..groups.len()]).clone();
            let member = rng.pick(&members).clone();
            more.get_mut(&group).unwrap().push(member.clone());
            let wider = expanded(&more, &users);
            assert!(
                holds_all(&wider),
                "{context}: {member} joins {group}: {wider:?}"
            );
            let mut active = users.clone();
            active.insert(rng.pick(&all_users).as_str());
            let wider = expanded(&groups, &active);
            assert!(holds_all(&wider), "{context}: active {active:?}: {wider:?}");
            assert_eq!(result, closure(&groups, &users), "{context}");
        }
    }

    /// A directory snapshot whose membership expansion is refused leaves no
    /// orphaned sealed snapshot object in storage.
    #[tokio::test]
    async fn rejected_membership_build_leaves_no_orphaned_directory_object() {
        use futures::TryStreamExt;
        crate::secrets::tests::THREAD_KEYS.with_borrow_mut(|keys| {
            keys.insert("FYRR_DIR_ORPHAN_ENC_KEY".into(), "ab".repeat(32));
        });
        let (mut config, root_dir) = crate::lease::tests::local_config("dir-no-orphan");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        config.identity.encryption_key = Some(fyrr_core::config::SecretRef {
            env: "FYRR_DIR_ORPHAN_ENC_KEY".into(),
        });
        crate::commit::create(&config).await.unwrap();
        let hasher = Hasher::new(&config);
        let tokens: Vec<String> = (0..260)
            .map(|n| hasher.principal("tok", &format!("grp:g{n}")).unwrap())
            .collect();
        let mut snapshot = crate::directory_pull::base(&config, "snapshot");
        snapshot.groups = tokens
            .iter()
            .map(|token| DirectoryGroup {
                token: token.clone(),
                members: tokens.clone(),
            })
            .collect();
        let result = crate::lease::LeaseGuard::with_unscanned(&config, |lease| {
            let config = &config;
            let snapshot = &snapshot;
            async move { prepare(config, snapshot, &lease, None, None).await }
        })
        .await;
        assert_eq!(result.err(), Some(WriterError::MembershipExpansionLimit));
        let (store, root) = namespace_store(&config).unwrap();
        let objects: Vec<_> = store
            .list(Some(&Path::from(format!("{root}/directory"))))
            .try_collect()
            .await
            .unwrap();
        assert!(
            objects.is_empty(),
            "rejected build left orphaned directory objects: {objects:?}"
        );
        std::fs::remove_dir_all(root_dir).ok();
    }
}

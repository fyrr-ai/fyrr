//! The rights the identity inputs give: each principal's tokens and groups.

use super::api_keys::api_key_bindings;
use super::input::{Verified, check_unique_principals, read_directory};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::BatchBody;
use fyrr_core::connector::PrincipalSnapshotPart;
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::envelope::EnvelopePayload;
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, Principal};
use fyrr_storage::Hasher;
use object_store::{ObjectStore, path::Path};
use std::collections::{BTreeMap, BTreeSet};

pub(super) type UserTokens = BTreeMap<String, BTreeSet<String>>;

/// Sets the rights that `inputs` give in `configured`: its principals, their
/// tokens and its subjects. `verified` are the member snapshots this build has
/// read already; `written` is as for [`super::build`].
pub(super) async fn derive(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    inputs: &[IdentityInput],
    mut verified: Verified,
    written: Option<(&DirectorySnapshot, &str)>,
    configured: &mut IdentityArtifact,
) -> Result<()> {
    let directory =
        read_directory(config, store, root, inputs, &configured.hashing, written).await?;
    // The keys of the directory's active users, read by every step below.
    let active: BTreeSet<&str> = directory
        .iter()
        .flat_map(|snapshot| &snapshot.users)
        .filter(|u| u.active)
        .map(|u| u.key.as_str())
        .collect();
    let sourced = inputs.iter().any(|input| {
        input.kind != IdentityInputKind::Directory && !input.id.starts_with("permissions:")
    });
    let resolver = directory
        .as_ref()
        .filter(|_| sourced)
        .map(|snapshot| crate::directory::DirectoryResolver::new(snapshot, &active));
    let mut grants: UserTokens = BTreeMap::new();
    let mut accounts = BTreeMap::new();
    let mut memberships = BTreeMap::new();
    if let Some(snapshot) = &directory {
        let groups = snapshot
            .groups
            .iter()
            .map(|g| (g.token.as_str(), g.members.as_slice()))
            .collect();
        memberships = crate::directory::expand(&groups, &active)?;
        for user in snapshot.users.iter().filter(|u| u.active) {
            let tokens = grants.entry(user.key.clone()).or_default();
            tokens.insert(user.token.clone());
            tokens.extend(memberships.get(&user.key).into_iter().flatten().cloned());
        }
        configured.subjects = crate::directory::bindings(snapshot, &active);
    }
    if let Some(key) = fyrr_storage::stdio_principal(config)? {
        // The stdio subject holds the configured process grants. A configured
        // directory's activity/collision decisions take precedence.
        if directory.is_none() || grants.contains_key(&key) {
            grants
                .entry(key)
                .or_default()
                .extend(operator_grants(config, &config.identity.stdio_readers)?);
        }
    }
    configured.subjects.extend(api_key_bindings(
        config,
        &mut grants,
        &|readers: &[String]| operator_grants(config, readers),
    )?);
    // One key schedule for every user and group of the source snapshots.
    let hasher = Hasher::new(config);
    for input in inputs {
        if input.kind == IdentityInputKind::Directory || input.id.starts_with("permissions:") {
            continue;
        }
        let verified =
            verified.remove(&(input.id.clone(), input.object.clone(), input.digest.clone()));
        source_grants(
            config,
            &hasher,
            store,
            root,
            input,
            verified,
            resolver.as_ref(),
            &mut grants,
            &mut memberships,
            &mut accounts,
        )
        .await?;
    }
    container_grants(config, store, root, inputs, &mut grants).await?;
    set_principals(configured, grants, &memberships, accounts);
    configured.directory = directory.is_some();
    Ok(())
}

/// The tokens of `grants` and a principal per user of it, with its groups of
/// `memberships`.
pub(super) fn set_principals(
    configured: &mut IdentityArtifact,
    grants: UserTokens,
    memberships: &UserTokens,
    mut accounts: BTreeMap<String, UserTokens>,
) {
    let tokens: BTreeSet<&String> = grants.values().flatten().collect();
    configured.tokens = tokens.into_iter().cloned().collect();
    let index = |token: &String| {
        crate::narrow_u32(
            configured
                .tokens
                .binary_search(token)
                .unwrap_or_else(|_| unreachable!("the token union contains every grant"))
                as u64,
        )
    };
    configured.principals = grants
        .into_iter()
        .map(|(key, tokens)| Principal {
            accounts: accounts
                .remove(&key)
                .unwrap_or_default()
                .into_iter()
                .map(|(source, values)| (source, values.iter().map(index).collect()))
                .collect(),
            groups: memberships
                .get(&key)
                .into_iter()
                .flatten()
                .map(index)
                .collect(),
            tokens: tokens.iter().map(index).collect(),
            key,
        })
        .collect();
}

/// The reader tokens an operator-declared subject holds for `readers`: the
/// stdio subject's `identity.stdio_readers` and an API key's `readers`. Each
/// token counts as written, and again under every `permissions = "sync"`
/// source, whose rows carry source-scoped tokens.
fn operator_grants(config: &Config, readers: &[String]) -> Result<BTreeSet<String>> {
    let hasher = Hasher::new(config);
    let mut tokens = readers
        .iter()
        .map(|token| hasher.principal("tok", token).map_err(WriterError::from))
        .collect::<Result<BTreeSet<_>>>()?;
    for source in config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Sync)
    {
        let source = crate::apply::SourceTokens::new(config, &hasher, &source.id);
        for token in readers {
            tokens.insert(source.token(token)?);
        }
    }
    Ok(tokens)
}

pub(super) async fn member_snapshot(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    input: &IdentityInput,
) -> Result<PrincipalSnapshotPart> {
    let batch = crate::io::member_batch(config, store, root, &input.object, &input.digest).await?;
    let BatchBody::PrincipalSnapshot(snapshot) = batch.body else {
        return Err(WriterError::MembershipSnapshotInvalid);
    };
    check_unique_principals(&snapshot)?;
    Ok(snapshot)
}

/// Visit each active source account with the same person, if any, as the grant builder.
pub(crate) fn resolve_accounts(
    hasher: &Hasher<'_>,
    input: &IdentityInput,
    accounts: Vec<fyrr_core::connector::SourceUser>,
    resolver: Option<&crate::directory::DirectoryResolver<'_>>,
    mut visit: impl FnMut(String, Option<String>),
) -> Result<()> {
    let mut emails: BTreeMap<String, usize> = BTreeMap::new();
    for user in &accounts {
        if let Some(email) = &user.email {
            *emails.entry(email.trim().to_lowercase()).or_default() += 1;
        }
    }
    for user in accounts {
        if !user.active {
            continue;
        }
        let key = if let Some(resolver) = resolver {
            resolver.account(
                hasher,
                &input.id,
                &user.id,
                user.email
                    .as_deref()
                    .filter(|email| emails.get(&email.trim().to_lowercase()) == Some(&1)),
                user.email_verification,
            )?
        } else {
            // Without a directory, the same corporate verification evidence is required.
            user.email
                .filter(|_| {
                    user.email_verification
                        == fyrr_core::connector::EmailVerification::VerifiedCorporate
                })
                .filter(|email| emails.get(&email.trim().to_lowercase()) == Some(&1))
                .map(|email| hasher.principal("key", &email.trim().to_lowercase()))
                .transpose()?
        };
        visit(user.id, key);
    }
    Ok(())
}

pub(crate) async fn unlinked_counts(
    config: &Config,
    identity: &IdentityArtifact,
    mut unlinked: impl FnMut(&str, String),
) -> Result<BTreeMap<String, usize>> {
    let inputs = super::inputs(identity)?;
    let (store, root) = fyrr_storage::namespace_store(config)?;
    let directory = read_directory(
        config,
        store.as_ref(),
        &root,
        inputs,
        &identity.hashing,
        None,
    )
    .await?;
    let active = directory
        .iter()
        .flat_map(|d| &d.users)
        .filter(|u| u.active)
        .map(|u| u.key.as_str())
        .collect();
    let resolver = directory
        .as_ref()
        .map(|d| crate::directory::DirectoryResolver::new(d, &active));
    let hasher = Hasher::new(config);
    let mut counts = BTreeMap::new();
    for input in inputs.iter().filter(|i| {
        i.kind == IdentityInputKind::Source
            && !i.id.starts_with("permissions:")
            && !super::unsynced(i, config)
    }) {
        let snapshot = member_snapshot(config, store.as_ref(), &root, input).await?;
        let mut count = 0;
        resolve_accounts(
            &hasher,
            input,
            snapshot.users,
            resolver.as_ref(),
            |account, key| {
                if key.is_none() {
                    count += 1;
                    unlinked(&input.id, account);
                }
            },
        )?;
        counts.insert(input.id.clone(), count);
    }
    Ok(counts)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn source_grants(
    config: &Config,
    hasher: &Hasher<'_>,
    store: &dyn ObjectStore,
    root: &Path,
    input: &IdentityInput,
    verified: Option<PrincipalSnapshotPart>,
    resolver: Option<&crate::directory::DirectoryResolver<'_>>,
    grants: &mut UserTokens,
    memberships: &mut UserTokens,
    accounts: &mut BTreeMap<String, UserTokens>,
) -> Result<()> {
    let snapshot = match verified {
        Some(snapshot) => snapshot,
        None => member_snapshot(config, store, root, input).await?,
    };
    let mut users = BTreeMap::new();
    resolve_accounts(hasher, input, snapshot.users, resolver, |id, key| {
        if let Some(key) = key {
            users.insert(id, key);
        }
    })?;
    let tokens = crate::apply::SourceTokens::new(config, hasher, &input.id);
    for (id, key) in &users {
        let token = tokens.token(&format!("usr:{id}"))?;
        accounts
            .entry(key.clone())
            .or_default()
            .entry(input.id.clone())
            .or_default()
            .insert(token.clone());
        grants.entry(key.clone()).or_default().insert(token);
    }
    let groups: BTreeMap<String, Vec<String>> = snapshot
        .groups
        .into_iter()
        .map(|g| (format!("grp:{}", g.id), g.members))
        .collect();
    let groups = groups
        .iter()
        .map(|(id, members)| (id.as_str(), members.as_slice()))
        .collect();
    let user_ids: BTreeSet<String> = users.keys().map(|id| format!("usr:{id}")).collect();
    let user_ids = user_ids.iter().map(String::as_str).collect();
    // Each group's token, hashed when a member first needs it.
    let mut group_tokens: BTreeMap<String, String> = BTreeMap::new();
    for (member, groups) in crate::directory::expand(&groups, &user_ids)? {
        let key = &users[member
            .strip_prefix("usr:")
            .ok_or(WriterError::MembershipSnapshotInvalid)?];
        for group in groups {
            let token = match group_tokens.get(&group) {
                Some(token) => token.clone(),
                None => {
                    let token = tokens.token(&group)?;
                    group_tokens.insert(group, token.clone());
                    token
                }
            };
            grants.entry(key.clone()).or_default().insert(token.clone());
            memberships.entry(key.clone()).or_default().insert(token);
        }
    }
    Ok(())
}

pub(super) async fn container_grants(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    inputs: &[IdentityInput],
    grants: &mut UserTokens,
) -> Result<()> {
    let mut rules: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let hasher = Hasher::new(config);
    for input in inputs {
        if input.kind != IdentityInputKind::Source || !input.id.starts_with("permissions:") {
            continue;
        }
        let snapshot = crate::io::permission_input(store, root, input).await?;
        let EnvelopePayload::Permissions(payload) = snapshot.payload else {
            return Err(WriterError::PermissionSnapshotInvalid);
        };
        let tokens = crate::apply::SourceTokens::new(config, &hasher, &snapshot.source_id);
        for grant in payload.container_grants {
            rules
                .entry(tokens.container(&grant.container_id)?)
                .or_default()
                .extend(grant.readers);
        }
    }
    if rules.is_empty() {
        return Ok(());
    }
    apply_container_grants(&rules, grants)
}

/// Propagates container grants linearly across principals and resolves any
/// container-to-container edges in `rules` to a fixpoint regardless of
/// container order. Cycles terminate because each principal gains a token at
/// most once; container-edge steps are bounded by [`crate::directory::EXPANSION_LIMIT`]
/// while flat `usr:`/`grp:` grants carry no artificial limit.
pub(super) fn apply_container_grants(
    rules: &BTreeMap<String, Vec<String>>,
    grants: &mut UserTokens,
) -> Result<()> {
    apply_container_grants_with_limit(rules, grants, crate::directory::EXPANSION_LIMIT)
}

fn apply_container_grants_with_limit(
    rules: &BTreeMap<String, Vec<String>>,
    grants: &mut UserTokens,
    limit: usize,
) -> Result<()> {
    let mut principals: Vec<_> = grants.values_mut().collect();
    let mut by_token: std::collections::HashMap<String, Vec<usize>> =
        std::collections::HashMap::new();
    for (n, tokens) in principals.iter().enumerate() {
        for token in tokens.iter() {
            match by_token.get_mut(token.as_str()) {
                Some(holders) => holders.push(n),
                None => {
                    by_token.insert(token.clone(), vec![n]);
                }
            }
        }
    }
    // Index container-to-container edges up front; connector contracts admit
    // only `usr:`/`grp:` readers, so `dependents` stays empty on flat grants
    // and avoids pushing anything onto `pending` or `queued`.
    let mut dependents: std::collections::HashMap<&str, Vec<&str>> =
        std::collections::HashMap::new();
    for (container, readers) in rules {
        for reader in readers {
            if reader != container && rules.contains_key(reader.as_str()) {
                dependents
                    .entry(reader.as_str())
                    .or_default()
                    .push(container.as_str());
            }
        }
    }
    let mut pending: Vec<&str> = Vec::new();
    let mut queued: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for (container, readers) in rules {
        let mut added = false;
        for reader in readers {
            if reader == container {
                continue;
            }
            if let Some(holders) = by_token.get(reader.as_str()).cloned() {
                for n in holders {
                    if principals[n].insert(container.clone()) {
                        by_token.entry(container.clone()).or_default().push(n);
                        added = true;
                    }
                }
            }
        }
        if added && dependents.contains_key(container.as_str()) && queued.insert(container.as_str())
        {
            pending.push(container.as_str());
        }
    }
    let mut work = 0usize;
    while let Some(source_container) = pending.pop() {
        queued.remove(source_container);
        let Some(targets) = dependents.get(source_container) else {
            continue;
        };
        let Some(holders) = by_token.get(source_container).cloned() else {
            continue;
        };
        for &target in targets {
            work += 1;
            if work > limit {
                return Err(WriterError::MembershipExpansionLimit);
            }
            let mut added = false;
            for &n in &holders {
                if principals[n].insert(target.to_owned()) {
                    by_token.entry(target.to_owned()).or_default().push(n);
                    added = true;
                }
            }
            if added && queued.insert(target) {
                pending.push(target);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        UserTokens, apply_container_grants, apply_container_grants_with_limit, container_grants,
    };
    use crate::WriterError;
    use crate::membership::tests::{built, hashed_config, permissions_envelope, stored_members};
    use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
    use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind};
    use fyrr_core::limits::{Json, digest_json};
    use fyrr_storage::{Hasher, namespace_store};
    use std::collections::{BTreeMap, BTreeSet};

    /// The fixpoint set comparison with every principal: the reference for
    /// [`apply_container_grants`].
    fn compared(grants: &mut UserTokens, containers: &[(Vec<String>, String)]) {
        loop {
            let mut grew = false;
            for (readers, token) in containers {
                let allowed = readers.iter().cloned().collect::<BTreeSet<_>>();
                for user in grants.values_mut() {
                    if !user.is_disjoint(&allowed) {
                        grew |= user.insert(token.clone());
                    }
                }
            }
            if !grew {
                break;
            }
        }
    }

    /// Random principals and container grants, with cycles, repeated containers
    /// and container tokens among the readers of earlier or later grants: the
    /// fixpoint expansion equals the set comparison regardless of rule order.
    #[test]
    fn container_grants_through_the_index_equal_a_comparison_with_every_principal() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n.max(1) as u64) as usize
        };
        let token = |n: usize| format!("tok:{n:064x}");
        for _ in 0..500 {
            let pool = 1 + next(30);
            let mut grants: UserTokens = (0..next(20))
                .map(|p| {
                    (
                        format!("key:{p}"),
                        // Some hold a container token before any grant.
                        (0..next(6)).map(|_| token(next(pool + 8))).collect(),
                    )
                })
                .collect();
            let containers: Vec<_> = (0..next(15))
                .map(|_| {
                    // A container token may be one a principal already holds,
                    // or the reader of an earlier or later grant.
                    let container = token(pool + next(8));
                    let readers = (0..next(5)).map(|_| token(next(pool + 8))).collect();
                    (readers, container)
                })
                .collect();
            let mut expected = grants.clone();
            compared(&mut expected, &containers);
            let mut rules: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (readers, container) in &containers {
                rules
                    .entry(container.clone())
                    .or_default()
                    .extend(readers.iter().cloned());
            }
            apply_container_grants(&rules, &mut grants).unwrap();
            assert_eq!(grants, expected);
        }
    }

    /// `<prefix>:<hex>` of `value` under `key` in `namespace`, framed as
    /// `fyrr-hmac-2` frames it and computed apart from the writer's hasher.
    fn expected_hash(key: &str, namespace: &str, prefix: &str, value: &str) -> String {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key.as_bytes());
        let mut context = ring::hmac::Context::with_key(&key);
        for part in ["fyrr-hmac-2", namespace, prefix, value] {
            context.update(&(part.len() as u64).to_be_bytes());
            context.update(part.as_bytes());
        }
        format!("{prefix}:{}", hex::encode(context.sign().as_ref()))
    }

    /// Checks every principal key, token and group of `identity`, built from
    /// [`stored_members`] of `users` users in `groups` groups, against hashes
    /// under `key` in `namespace` that this test computes itself.
    fn assert_hashed_under(
        identity: &IdentityArtifact,
        key: &str,
        namespace: &str,
        users: usize,
        groups: usize,
    ) {
        let hash = |prefix: &str, value: String| expected_hash(key, namespace, prefix, &value);
        let principals: BTreeSet<String> = (0..users)
            .map(|n| hash("key", format!("u{n:05}@example.test")))
            .collect();
        let group_tokens: BTreeSet<String> = (0..groups)
            .map(|n| hash("tok", format!("chat:grp:g{n:02}")))
            .collect();
        let tokens: BTreeSet<String> = (0..users)
            .map(|n| hash("tok", format!("chat:usr:u{n:05}")))
            .chain(group_tokens.iter().cloned())
            .collect();
        assert_eq!(
            identity
                .principals
                .iter()
                .map(|p| p.key.clone())
                .collect::<BTreeSet<_>>(),
            principals
        );
        assert_eq!(
            identity.tokens.iter().cloned().collect::<BTreeSet<_>>(),
            tokens
        );
        for principal in &identity.principals {
            let held: BTreeSet<String> = principal
                .groups
                .iter()
                .map(|&g| identity.tokens[g as usize].clone())
                .collect();
            assert_eq!(held, group_tokens);
        }
    }

    /// Two variables of this process with different, non-empty values: two
    /// hashing keys, without changing the environment.
    fn two_keys() -> [(String, String); 2] {
        let mut vars: Vec<(String, String)> = std::env::vars()
            .filter(|(name, value)| !value.is_empty() && name.is_ascii())
            .collect();
        vars.sort();
        let first = vars.first().cloned().unwrap();
        let second = vars
            .into_iter()
            .find(|(_, value)| *value != first.1)
            .unwrap();
        [first, second]
    }

    /// A hashing key changed between two builds of one process reaches the
    /// second: every key and token of it is hashed under the new key, none is
    /// kept from the first build. One `Hasher` lives for one loop only.
    #[tokio::test]
    async fn a_hashing_key_changed_between_builds_reaches_the_next_build() {
        let [first, second] = two_keys();
        let (mut config, directory) = hashed_config("rotated-hashing-key", &first.0);
        let input = stored_members(&config, 3, 2).await;
        let before = built(&config, &input).await;
        assert_hashed_under(&before, &first.1, "rotated-hashing-key", 3, 2);
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef {
            env: second.0.clone(),
        });
        let after = built(&config, &input).await;
        assert_hashed_under(&after, &second.1, "rotated-hashing-key", 3, 2);
        std::fs::remove_dir_all(directory).ok();
    }

    /// Two namespaces built by one process, with the same key, source and
    /// group names: each hashes in its own scope, none takes a token the
    /// other built.
    #[tokio::test]
    async fn two_namespaces_in_one_process_hash_in_their_own_scope() {
        let [(key, value), _] = two_keys();
        for namespace in ["scope-one", "scope-two"] {
            let (config, directory) = hashed_config(namespace, &key);
            let input = stored_members(&config, 3, 2).await;
            assert_hashed_under(&built(&config, &input).await, &value, namespace, 3, 2);
            std::fs::remove_dir_all(directory).ok();
        }
    }

    /// The wall time of [`build`] on a source snapshot of 10,000 active users,
    /// each in all of 20 groups, and the digest of what it builds: the
    /// measurement, run by hand with `source scripts/lib.sh && cargo
    /// test --locked -p fyrr-writer --features fyrr-reader/test-store --lib --
    /// --ignored --nocapture membership_build_timing`.
    #[tokio::test]
    #[ignore = "a timing run, not a check"]
    #[allow(clippy::print_stdout)]
    async fn membership_build_timing() {
        let (config, directory) = hashed_config("membership-timing", "PATH");
        let input = stored_members(&config, 10_000, 20).await;
        for run in 0..5 {
            let started = std::time::Instant::now();
            let built = built(&config, &input).await;
            println!(
                "run {run}: {:?}, {} principals, {} tokens, {}",
                started.elapsed(),
                built.principals.len(),
                built.tokens.len(),
                digest_json(&built, Json::Contract)
            );
        }
        std::fs::remove_dir_all(&directory).ok();
    }

    /// Nested container grants propagate to a fixpoint regardless of container
    /// ID alphabetical order, handle cycles cleanly, and enforce the expansion bound.
    #[tokio::test]
    async fn nested_container_grants_propagate_to_fixpoint_regardless_of_order() {
        let (config, directory) = hashed_config("nested-containers", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let hasher = Hasher::new(&config);
        let tokens = crate::apply::SourceTokens::new(&config, &hasher, "gdrive-main");
        let user_tok = tokens.token("usr:u1").unwrap();

        let eval = async |pairs: &[(&str, Vec<String>)]| -> BTreeSet<String> {
            let mut env: PreparedEnvelope = permissions_envelope();
            let EnvelopePayload::Permissions(payload) = &mut env.payload else {
                unreachable!()
            };
            payload.documents.clear();
            payload.container_grants = pairs
                .iter()
                .map(|(id, readers)| fyrr_core::connector::ContainerGrant {
                    container_id: (*id).into(),
                    container_kind: "folder".into(),
                    permission_revision: "1".into(),
                    readers: readers.clone(),
                })
                .collect();
            let ptr = crate::prepare::put_generation(store.as_ref(), &root, "grants", 1, &env)
                .await
                .unwrap();
            let input = IdentityInput {
                kind: IdentityInputKind::Source,
                id: format!("permissions:{}", env.source_id),
                object: ptr.object,
                digest: ptr.digest,
                read_at: env.created_at,
            };
            let mut grants: UserTokens =
                BTreeMap::from([("key:u1".into(), BTreeSet::from([user_tok.clone()]))]);
            container_grants(&config, store.as_ref(), &root, &[input], &mut grants)
                .await
                .unwrap();
            grants.remove("key:u1").unwrap()
        };

        // Reverse alphabetical order (`a` depends on `b`, `b` granted to `u1`)
        // must propagate identically to forward order (`z` depends on `b`).
        let tok_a = tokens.container("a").unwrap();
        let tok_b = tokens.container("b").unwrap();
        let tok_z = tokens.container("z").unwrap();
        let reverse = eval(&[("a", vec![tok_b.clone()]), ("b", vec![user_tok.clone()])]).await;
        assert!(
            reverse.contains(&tok_a) && reverse.contains(&tok_b),
            "{reverse:?}"
        );
        let forward = eval(&[("b", vec![user_tok.clone()]), ("z", vec![tok_b.clone()])]).await;
        assert!(
            forward.contains(&tok_z) && forward.contains(&tok_b),
            "{forward:?}"
        );

        // Cycle `a <-> b` terminates and grants both containers.
        let cyclic = eval(&[
            ("a", vec![tok_b.clone()]),
            ("b", vec![tok_a.clone(), user_tok.clone()]),
        ])
        .await;
        assert!(
            cyclic.contains(&tok_a) && cyclic.contains(&tok_b),
            "{cyclic:?}"
        );

        // A 260-container clique converges cleanly without blowing up, while
        // exceeding the container-edge limit returns `MembershipExpansionLimit`.
        let names: Vec<String> = (0..260).map(|n| format!("tok:c{n}")).collect();
        let clique: BTreeMap<String, Vec<String>> = names
            .iter()
            .map(|name| (name.clone(), names.clone()))
            .collect();
        let mut grants: UserTokens =
            BTreeMap::from([("key:u1".into(), BTreeSet::from(["tok:c0".into()]))]);
        apply_container_grants(&clique, &mut grants).unwrap();
        assert_eq!(grants["key:u1"].len(), 260);
        let mut limited_grants: UserTokens =
            BTreeMap::from([("key:u1".into(), BTreeSet::from(["tok:c0".into()]))]);
        assert_eq!(
            apply_container_grants_with_limit(&clique, &mut limited_grants, 10),
            Err(WriterError::MembershipExpansionLimit)
        );
        std::fs::remove_dir_all(&directory).ok();
    }
}

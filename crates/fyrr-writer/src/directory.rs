//! Directory input publication shares the namespace lease and head CAS.
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, SubjectBinding};
use fyrr_core::limits::{Json, json_len};
use fyrr_core::{Contract, write_contract};
use fyrr_reader::embedding::digest;
use fyrr_reader::storage::{hash_principal, namespace_store};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// The issuer is part of the identity; equal subjects from different issuers differ.
pub fn subject_key(config: &Config, issuer: &str, subject: &str) -> Result<String> {
    hash_principal(
        config,
        "key",
        &format!("oidc:{}:{issuer}{subject}", issuer.len()),
    )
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
        config: &Config,
        source: &str,
        id: &str,
        email: Option<&str>,
        verification: fyrr_core::connector::EmailVerification,
    ) -> Result<Option<String>> {
        let user = hash_principal(config, "key", id)?;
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
        let alias = hash_principal(config, "key", &email.trim().to_lowercase())?;
        Ok(self.aliases.get(&alias).and_then(|keys| self.unique(keys)))
    }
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
            if work > 10_000_000 {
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

/// The pull and SCIM adapters publish through the same holder.
pub async fn publish_held(
    config: &Config,
    snapshot: &DirectorySnapshot,
    lease: &crate::lease::LeaseGuard,
) -> Result<serde_json::Value> {
    snapshot
        .validate()
        .map_err(|_| WriterError::DirectorySnapshotInvalid)?;
    if snapshot.namespace != config.namespace.name || snapshot.built_at > fyrr_core::clock::now() {
        return Err(WriterError::DirectorySnapshotInvalid);
    }

    let (store, root) = namespace_store(config)?;
    let mut head = lease.head().await?;
    let current: std::sync::Arc<IdentityArtifact> = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.identity,
    )
    .await?;
    if snapshot.hashing != current.hashing {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    // Directory timestamps are not identity: compare the canonical resource
    // content at the prior instant before deriving a new immutable input.
    if let Some(mut prior) = crate::directory_pull::current(config, &head).await? {
        let prior_at = prior.built_at;
        prior.built_at = snapshot.built_at;
        if &prior == snapshot {
            if snapshot.built_at < prior_at {
                return Err(WriterError::DirectorySnapshotStale);
            }
            return Ok(
                serde_json::json!({"identity_generation":head.identity.generation,"changed":false}),
            );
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
    crate::secrets::put(
        config,
        store.as_ref(),
        &Path::from(format!("{root}/{object}")),
        snapshot,
        config.identity.max_snapshot_bytes.as_u64(),
    )
    .await?;
    inputs.retain(|i| i.kind != IdentityInputKind::Directory);
    inputs.push(IdentityInput {
        kind: IdentityInputKind::Directory,
        id: snapshot.provider.clone(),
        object,
        digest: hash,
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
    // the identity differs from the current one.
    let next = crate::membership::build(config, &inputs, &policy, &[], configured, epoch).await?;
    head.identity =
        crate::prepare::put_generation(store.as_ref(), &root, "identity", generation, &next)
            .await?;
    head.updated_at = fyrr_core::clock::now();
    lease.publish(head).await?;
    Ok(
        serde_json::json!({"identity_generation": generation, "changed": true, "principals": next.principals.len(), "over_limit_subjects": next.principals.iter().filter(|p| p.tokens.len() > config.identity.max_tokens_per_user as usize).count(), "artifact_bytes": json_len(&next, Json::Contract)}),
    )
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
}

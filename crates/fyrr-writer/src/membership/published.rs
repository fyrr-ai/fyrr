//! What a worker compares a read with: the inputs of the published identity.

use super::gate::awaited;
use super::input::inputs;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{BatchBody, ConnectorBatch};
use fyrr_core::envelope::EnvelopePayload;
use fyrr_core::identity::{IdentityArtifact, IdentityInputKind};
use fyrr_reader::storage::namespace_store;
use object_store::{ObjectStore, path::Path};
use std::collections::BTreeMap;

/// Whether the snapshot held in `parts` equals, as a set, the principal snapshot
/// that the published identity holds for `source`. Snapshot IDs, cursors and
/// read times do not count.
pub(crate) async fn published_members_equal(
    config: &Config,
    source: &str,
    parts: &[ConnectorBatch],
) -> Result<bool> {
    let Some(head) = fyrr_reader::storage::optional_head(config).await? else {
        return Ok(false);
    };
    let (store, root) = namespace_store(config)?;
    let identity = crate::io::identity_in(config, store.as_ref(), &root, &head).await?;
    // A read the recovery gate waits for is written, whatever it repeats: its
    // envelope clears the entry.
    if awaited(&identity, &format!("{source}:members")) {
        return Ok(false);
    }
    let Some(input) = inputs(&identity)?
        .iter()
        .find(|i| i.kind == IdentityInputKind::Source && i.id == source)
    else {
        return Ok(false);
    };
    let published =
        crate::io::member_batch(config, store.as_ref(), &root, &input.object, &input.digest)
            .await?;
    let BatchBody::PrincipalSnapshot(published) = published.body else {
        return Ok(false);
    };
    // Order within and between users, groups and group members is not content.
    let normalized = |users: Vec<&fyrr_core::connector::SourceUser>,
                      groups: Vec<&fyrr_core::connector::SourceGroup>| {
        let mut users: Vec<String> = users
            .into_iter()
            .filter_map(|u| serde_json::to_string(u).ok())
            .collect();
        users.sort();
        let mut groups: Vec<String> = groups
            .into_iter()
            .filter_map(|g| {
                let mut g = g.clone();
                g.members.sort();
                g.members.dedup();
                serde_json::to_string(&g).ok()
            })
            .collect();
        groups.sort();
        (users, groups)
    };
    let mut users = Vec::new();
    let mut groups = Vec::new();
    for part in parts {
        let BatchBody::PrincipalSnapshot(part) = &part.body else {
            return Ok(false);
        };
        users.extend(part.users.iter());
        groups.extend(part.groups.iter());
    }
    Ok(normalized(users, groups)
        == normalized(
            published.users.iter().collect(),
            published.groups.iter().collect(),
        ))
}

/// The container grants of `source` that the published identity holds, by
/// container ID, their readers as tokens.
pub(crate) async fn published_container_grants(
    config: &Config,
    source: &str,
) -> Result<BTreeMap<String, fyrr_core::connector::ContainerGrant>> {
    let Some(head) = fyrr_reader::storage::optional_head(config).await? else {
        return Ok(BTreeMap::new());
    };
    let (store, root) = namespace_store(config)?;
    let identity = crate::io::identity_in(config, store.as_ref(), &root, &head).await?;
    container_grants_of(store.as_ref(), &root, &identity, source).await
}

/// The container grants of `source` that `identity` holds, by container ID,
/// their readers as tokens.
pub(crate) async fn container_grants_of(
    store: &dyn ObjectStore,
    root: &Path,
    identity: &IdentityArtifact,
    source: &str,
) -> Result<BTreeMap<String, fyrr_core::connector::ContainerGrant>> {
    let id = format!("permissions:{source}");
    let Some(input) = inputs(identity)?.iter().find(|i| i.id == id) else {
        return Ok(BTreeMap::new());
    };
    let snapshot = crate::io::permission_input(store, root, input).await?;
    let EnvelopePayload::Permissions(payload) = snapshot.payload else {
        return Err(WriterError::PermissionSnapshotInvalid);
    };
    Ok(payload
        .container_grants
        .into_iter()
        .map(|mut grant| {
            grant.readers.sort();
            grant.readers.dedup();
            (grant.container_id.clone(), grant)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::published_members_equal;
    use crate::WriterError;
    use crate::membership::tests::{fixture_identity, keyed_config, principal_batch, published};
    use fyrr_core::connector::ConnectorBatch;
    use fyrr_core::identity::{IdentityInput, IdentityInputKind};
    use fyrr_reader::storage::namespace_store;
    use object_store::path::Path;

    /// An input whose object is not the one its digest names is refused where
    /// a members read is compared with the published snapshot.
    #[tokio::test]
    async fn a_published_members_input_that_does_not_match_its_digest_is_refused() {
        let config = keyed_config("mismatched-members");
        let config = &config;
        let (store, root) = namespace_store(config).unwrap();
        let (store, root) = (store.as_ref(), &root);
        let wrong = format!("sha256:{}", "0".repeat(64));
        let batch: ConnectorBatch = principal_batch();
        crate::secrets::put(
            config,
            store,
            &Path::from(format!("{root}/members/stored.json")),
            &batch,
            crate::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let mut identity = fixture_identity();
        identity.inputs = Some(vec![IdentityInput {
            kind: IdentityInputKind::Source,
            id: batch.source_id.clone(),
            object: "members/stored.json".into(),
            digest: wrong,
            read_at: chrono::DateTime::UNIX_EPOCH,
        }]);
        published(config, identity).await;
        assert_eq!(
            published_members_equal(config, &batch.source_id, &[])
                .await
                .err(),
            Some(WriterError::MembershipSnapshotInvalid)
        );
    }
}

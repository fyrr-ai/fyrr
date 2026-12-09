//! The operator's ways out of a copy's recovery gate (#312): confirming a SCIM
//! directory that is re-provisioned whole, and accepting the rights the copy
//! carried when the reads they came from cannot be made again.
use crate::lease::LeaseGuard;
use crate::{Result, WriterError};
use fyrr_core::config::{Config, DirectoryProvider};
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, Recovery};
use fyrr_core::publication::ServingHead;
use fyrr_reader::storage::namespace_store;
use std::collections::BTreeSet;
use std::sync::Arc;

/// `writer namespace recovery confirm --directory`: the SCIM directory the
/// identity holds now is the whole of what the identity provider provisioned
/// since the copy, which no SCIM change can tell. Its entry clears, and the
/// gate opens when nothing else is pending. A directory that received no
/// change since the copy holds no user: an empty one is published first.
/// Refused unless the directory is SCIM, the gate waits for it, and the
/// directory the identity holds is one SCIM wrote since the copy, or the empty
/// one a run of this command published before it stopped.
pub(crate) async fn confirm_directory(config: &Config) -> Result<serde_json::Value> {
    if config.identity.directory.provider != DirectoryProvider::Scim {
        return Err(WriterError::RecoveryNotPending);
    }
    fyrr_reader::storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    LeaseGuard::with(config, |lease| async move {
        let mut current = identity(config, &lease.head().await?).await?;
        if !crate::membership::awaited(&current, fyrr_core::identity::RECOVERY_DIRECTORY) {
            return Err(WriterError::RecoveryNotPending);
        }
        match directory_of(&current)? {
            None => {
                let empty = crate::directory_pull::base(config, "scim");
                crate::directory::publish_read(config, &empty, &lease, None, None).await?;
                current = identity(config, &lease.head().await?).await?;
            }
            // A SCIM change names SCIM and stores its state with the
            // directory, which a pulled one never holds, whatever it names.
            // An empty one is what this command publishes when no change came,
            // so a run stopped before it cleared the entry finishes here: an
            // empty directory grants nothing.
            Some(input) => {
                let copied_at = current
                    .closed()
                    .ok_or(WriterError::RecoveryNotPending)?
                    .copied_at;
                let stored = crate::directory_pull::stored(
                    config,
                    crate::membership::Holding::Fresh,
                    &current,
                )
                .await?;
                let written = |snapshot: &fyrr_core::directory::DirectorySnapshot| {
                    snapshot.state.is_some()
                        || (snapshot.users.is_empty()
                            && snapshot.groups.is_empty()
                            && snapshot.links.is_empty())
                };
                if input.id != "scim"
                    || input.read_at <= copied_at
                    || !stored.as_ref().is_some_and(written)
                {
                    return Err(WriterError::RecoveryNotPending);
                }
            }
        }
        let confirmed = directory_of(&current)?
            .cloned()
            .ok_or(WriterError::DirectorySnapshotInvalid)?;
        let mut recovery = current
            .closed()
            .cloned()
            .ok_or(WriterError::RecoveryNotPending)?;
        recovery
            .cleared
            .insert(fyrr_core::identity::RECOVERY_DIRECTORY.to_owned());
        let inputs = crate::membership::inputs(&current)?.to_vec();
        let recovering = publish(config, &lease, &inputs, &recovery).await?;
        crate::telemetry::recovery_confirmed(&confirmed.object, &confirmed.digest);
        Ok(serde_json::json!({
            "confirmed": fyrr_core::identity::RECOVERY_DIRECTORY,
            "object": confirmed.object,
            "digest": confirmed.digest,
            "recovering": recovering,
        }))
    })
    .await
}

/// `writer namespace recovery accept-backup-rights`: the copy serves the
/// rights it carried, for when the reads they came from will not come. What
/// the gate carried becomes the inputs, but not a read that followed the copy,
/// whose fresh input wins, or that found nothing. The gate keeps only when
/// the rights were read and when they were accepted, and nothing is pending.
/// Refused unless a gate is closed.
pub(crate) async fn accept_backup_rights(config: &Config) -> Result<serde_json::Value> {
    fyrr_reader::storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    LeaseGuard::with(config, |lease| async move {
        let current = identity(config, &lease.head().await?).await?;
        let gate = current.closed().ok_or(WriterError::RecoveryNotPending)?;
        let inputs = accepted_inputs(crate::membership::inputs(&current)?, gate)?;
        let accepted = Recovery {
            rights_as_of: gate.rights_as_of,
            copied_at: gate.copied_at,
            carried: None,
            required: BTreeSet::new(),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: Some(fyrr_core::clock::now()),
        };
        publish(config, &lease, &inputs, &accepted).await?;
        crate::telemetry::recovery_accepted(accepted.rights_as_of);
        Ok(serde_json::json!({
            "accepted": true,
            "rights_as_of": accepted.rights_as_of,
            "accepted_at": accepted.accepted_at,
            "inputs": inputs.len(),
        }))
    })
    .await
}

/// The inputs of an accepted gate: `inputs`, and each input `gate` carried of
/// a read that has not followed the copy (r5 R4-4). One that has is the fresh
/// input's, or, when that read found nothing, no one's.
pub(crate) fn accepted_inputs(
    inputs: &[IdentityInput],
    gate: &Recovery,
) -> Result<Vec<IdentityInput>> {
    let carried = gate
        .carried
        .as_deref()
        .ok_or(WriterError::NewerReleaseRequired)?;
    let fresh: BTreeSet<String> = inputs.iter().map(crate::membership::entry).collect();
    let kept = carried.iter().filter(|input| {
        let entry = crate::membership::entry(input);
        !gate.cleared.contains(&entry) && !fresh.contains(&entry)
    });
    Ok(inputs.iter().chain(kept).cloned().collect())
}

/// The identity `head` names.
async fn identity(config: &Config, head: &ServingHead) -> Result<Arc<IdentityArtifact>> {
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

/// The directory input of `identity`, if it holds one.
fn directory_of(identity: &IdentityArtifact) -> Result<Option<&IdentityInput>> {
    Ok(crate::membership::inputs(identity)?
        .iter()
        .find(|input| input.kind == IdentityInputKind::Directory))
}

/// Publishes the identity built from `inputs` under `recovery`, as the next
/// generation, under the namespace lease; whether its gate is still closed.
async fn publish(
    config: &Config,
    lease: &LeaseGuard,
    inputs: &[IdentityInput],
    recovery: &Recovery,
) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let mut head = lease.head().await?;
    let generation = head
        .identity
        .generation
        .checked_add(1)
        .ok_or(WriterError::IdentityGenerationOverflow)?;
    let policy = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    let next = crate::membership::build(
        config,
        inputs,
        Some(recovery),
        &policy,
        &[],
        crate::commit::configured_identity(config, generation)?,
        lease.holder().epoch,
        crate::membership::Holding::Leased(&head.incarnation),
        None,
    )
    .await?;
    head.identity =
        crate::prepare::put_generation(store.as_ref(), &root, "identity", generation, &next)
            .await?;
    head.recovering = next.closed().is_some();
    head.updated_at = fyrr_core::clock::now();
    let recovering = head.recovering;
    lease.publish(head).await?;
    Ok(recovering)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(kind: IdentityInputKind, id: &str, object: &str) -> IdentityInput {
        IdentityInput {
            kind,
            id: id.into(),
            object: object.into(),
            digest: String::new(),
            read_at: chrono::DateTime::UNIX_EPOCH,
        }
    }

    /// r5 R4-4: a carried input whose read followed the copy is not taken
    /// back, also when that read confirmed an empty grant set and left no
    /// input; a fresh input wins over a carried one; a read that never
    /// followed the copy keeps what was carried.
    #[test]
    fn an_accepted_gate_takes_back_only_the_reads_that_did_not_follow_the_copy() {
        use IdentityInputKind::{Directory, Source};
        let carried = vec![
            input(Source, "permissions:emptied", "grants/old-emptied"),
            input(Source, "permissions:waiting", "grants/old-waiting"),
            input(Source, "chat", "members/old-chat"),
            input(Source, "drive", "members/old-drive"),
            input(Directory, "scim", "directory/old"),
        ];
        let gate = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(carried),
            required: BTreeSet::from([
                "emptied:permissions".into(),
                "waiting:permissions".into(),
                "chat:members".into(),
                "drive:members".into(),
                "directory".into(),
            ]),
            cleared: BTreeSet::from(["emptied:permissions".into(), "chat:members".into()]),
            drop: BTreeSet::new(),
            accepted_at: None,
        };
        let fresh = vec![
            input(Source, "chat", "members/new-chat"),
            input(Directory, "keycloak", "directory/new"),
        ];
        let objects: Vec<String> = accepted_inputs(&fresh, &gate)
            .unwrap()
            .into_iter()
            .map(|input| input.object)
            .collect();
        assert_eq!(
            objects,
            [
                "members/new-chat",
                "directory/new",
                "grants/old-waiting",
                "members/old-drive",
            ]
        );
        // A gate whose carried inputs this build cannot read accepts nothing.
        let unread = Recovery {
            carried: None,
            ..gate
        };
        assert_eq!(
            accepted_inputs(&fresh, &unread).unwrap_err(),
            WriterError::NewerReleaseRequired
        );
    }
}

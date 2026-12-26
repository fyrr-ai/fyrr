//! The operator's ways out of a copy's recovery gate: confirming a SCIM
//! directory that is re-provisioned whole, and accepting the rights the copy
//! carried when the reads they came from cannot be made again.
use crate::lease::LeaseGuard;
use crate::{Result, WriterError};
use fyrr_core::config::{Config, DirectoryProvider};
use fyrr_core::envelope::EnvelopePayload;
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, Recovery};
use fyrr_storage::namespace_store;
use std::collections::BTreeSet;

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
    fyrr_storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    // Recovery only publishes identity (and an empty SCIM directory snapshot),
    // never content, so no background sidecar scan is needed or depended on.
    LeaseGuard::with_unscanned(config, |lease| async move {
        let mut current = crate::io::identity(config, &lease.head().await?).await?;
        if !crate::membership::awaited(&current, fyrr_core::identity::RECOVERY_DIRECTORY) {
            return Err(WriterError::RecoveryNotPending);
        }
        let input = directory_of(&current)?;
        let mut snapshot = match input {
            None => crate::directory_pull::base(config, "scim"),
            Some(input) => {
                let copied_at = current
                    .closed()
                    .ok_or(WriterError::RecoveryNotPending)?
                    .copied_at;
                let stored = crate::directory_pull::stored(config, &current)
                    .await?
                    .ok_or(WriterError::RecoveryNotPending)?;
                // Only SCIM writes state. An interrupted empty confirmation
                // can have links but still has no users or groups.
                let empty = stored.users.is_empty()
                    && stored.groups.is_empty()
                    && (stored.links.is_empty() || config.identity.directory.links_file.is_some());
                if input.id != "scim"
                    || input.read_at <= copied_at
                    || (stored.state.is_none() && !empty)
                {
                    return Err(WriterError::RecoveryNotPending);
                }
                stored
            }
        };
        let mut needs_publication = input.is_none();
        if config.identity.directory.links_file.is_some() {
            let links = crate::directory_pull::initial_links(config).await?;
            if links != snapshot.links {
                snapshot.links = links;
                needs_publication = true;
            }
        }
        if needs_publication {
            snapshot.built_at = fyrr_core::clock::now();
            crate::directory::publish_read(config, &snapshot, &lease, None, None).await?;
            current = crate::io::identity(config, &lease.head().await?).await?;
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
/// Refused unless a gate is closed, and while a finished read that the gate
/// awaits waits for a commit, which would publish it.
pub(crate) async fn accept_backup_rights(config: &Config) -> Result<serde_json::Value> {
    fyrr_storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    // Recovery only publishes identity (and an empty SCIM directory snapshot),
    // never content, so no background sidecar scan is needed or depended on.
    LeaseGuard::with_unscanned(config, |lease| async move {
        let head = lease.head().await?;
        let current = crate::io::identity(config, &head).await?;
        let gate = current.closed().ok_or(WriterError::RecoveryNotPending)?;
        // Before the first content a commit takes no envelope.
        if head.content.is_some()
            && crate::commit::pending(config, &head)
                .await?
                .iter()
                .any(|read| {
                    let entry = format!("{}:{}", read.source_id, read.kind.as_str());
                    let whole = match &read.payload {
                        // The last part of a snapshot: what clears `members`.
                        EnvelopePayload::Members(part) => part.last,
                        _ => crate::apply::complete_read(read),
                    };
                    whole && crate::membership::awaited(&current, &entry)
                })
        {
            return Err(WriterError::RecoveryCommitRequired);
        }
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
/// a read that has not followed the copy. One that has is the fresh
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
    let policy = crate::io::policy_in(config, store.as_ref(), &root, &head).await?;
    let next = crate::membership::build(
        config,
        inputs,
        Some(recovery),
        &policy,
        &[],
        crate::commit::configured_identity(config, generation)?,
        lease.holder().epoch,
        None,
    )
    .await?;
    head.identity =
        crate::prepare::put_generation(store.as_ref(), &root, "identity", generation, &next)
            .await?;
    crate::io::bind_identity(&mut head, &next);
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

    /// A carried input whose read followed the copy is not taken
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

    /// Recovery commands publish identity only (never content) and acquire the
    /// lease with `with_unscanned`, so they do not trigger background sidecar
    /// scans for published content files.
    #[tokio::test]
    async fn recovery_commands_do_not_trigger_background_sidecar_scans() {
        use object_store::ObjectStoreExt;

        crate::secrets::tests::THREAD_KEYS.with_borrow_mut(|keys| {
            keys.insert("FYRR_RECOVERY_KEY".into(), "ab".repeat(32));
        });

        for confirm in [true, false] {
            let name = if confirm {
                "recovery-confirm-unscanned"
            } else {
                "recovery-accept-unscanned"
            };
            let (mut config, root) = crate::lease::tests::created(name).await;
            config.identity.directory.provider = DirectoryProvider::Scim;
            config.identity.encryption_key = Some(fyrr_core::config::SecretRef {
                env: "FYRR_RECOVERY_KEY".into(),
            });
            let (store, ns) = namespace_store(&config).unwrap();
            let mut head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();

            // Write a published content manifest naming a file above SIDECAR_MIN_BYTES
            // without a sidecar, so `LeaseGuard::with` would scan and write one.
            let data = vec![b'x'; fyrr_core::pages::SIDECAR_MIN_BYTES as usize + 1];
            let data_rel = "data/0.lance";
            store
                .put(
                    &object_store::path::Path::from(format!("{ns}/dataset.lance/{data_rel}")),
                    data.clone().into(),
                )
                .await
                .unwrap();
            let mut manifest: fyrr_core::publication::ContentManifest = fyrr_core::parse_contract(
                include_bytes!("../../../fixtures/contracts/content-manifest/manifest.json"),
            )
            .unwrap();
            manifest.namespace = name.into();
            manifest.incarnation = head.incarnation.clone();
            manifest.files = vec![fyrr_core::envelope::FileRef {
                path: data_rel.into(),
                size_bytes: data.len() as u64,
                digest: fyrr_core::pages::digest(&data),
            }];
            let manifest_rel = "publications/pub-000042.json";
            let manifest_bytes = fyrr_core::write_contract(&manifest);
            store
                .put(
                    &object_store::path::Path::from(format!("{ns}/{manifest_rel}")),
                    manifest_bytes.into(),
                )
                .await
                .unwrap();

            // Put a closed recovery gate on identity generation 2 and point head at it.
            let mut id = crate::io::identity(&config, &head)
                .await
                .unwrap()
                .as_ref()
                .clone();
            id.generation = 2;
            id.inputs = Some(Vec::new());
            id.recovery = Some(Recovery {
                rights_as_of: chrono::DateTime::UNIX_EPOCH,
                copied_at: chrono::DateTime::UNIX_EPOCH,
                carried: Some(Vec::new()),
                required: BTreeSet::from([fyrr_core::identity::RECOVERY_DIRECTORY.into()]),
                cleared: BTreeSet::new(),
                drop: BTreeSet::new(),
                accepted_at: None,
            });
            head.identity = crate::prepare::put_generation(store.as_ref(), &ns, "identity", 2, &id)
                .await
                .unwrap();
            head.recovering = true;
            head.content = Some(fyrr_core::publication::ContentPointer {
                publication_id: manifest.publication_id.clone(),
                sequence: manifest.sequence,
                lance_version: manifest.lance_version,
                manifest: manifest_rel.into(),
                committed_at: manifest.committed_at,
            });
            store
                .put(
                    &ns.clone().join("head.json"),
                    fyrr_core::write_contract(&head).into(),
                )
                .await
                .unwrap();

            let target = crate::sidecars::Target::of(&config, &head.incarnation).unwrap();
            if confirm {
                let out = confirm_directory(&config).await.unwrap();
                assert_eq!(out["recovering"], false);
            } else {
                let out = accept_backup_rights(&config).await.unwrap();
                assert_eq!(out["accepted"], true);
            }
            // Yield once so any spawned `after_acquire` task would have registered and run.
            tokio::task::yield_now().await;
            let tally = crate::sidecars::finished(&target).await;
            assert_eq!(
                tally.written, 0,
                "recovery must not start background sidecar scans (confirm={confirm})"
            );
            assert!(
                !root.join("namespaces").join(name).join("pages").exists(),
                "no sidecar written under pages/ (confirm={confirm})"
            );
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}

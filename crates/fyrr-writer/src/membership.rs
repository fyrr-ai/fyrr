//! Immutable membership/container inputs, referenced by the published identity generation.

mod api_keys;
pub(crate) mod document;
pub(crate) mod explain;
mod gate;
pub(crate) mod grants;
mod input;
mod published;

pub(crate) use api_keys::{reads_here, unusable_api_keys, usable_api_keys};
pub(crate) use gate::{
    awaited, clears_directory, directory_bound, pending, running, whole_permission_reads,
};
pub(crate) use input::{entry, inputs, referenced, unsynced};
pub(crate) use published::{
    container_grants_of, published_container_grants, published_members_equal,
};

use crate::Result;
use fyrr_core::config::Config;
use fyrr_core::envelope::PreparedEnvelope;
use fyrr_core::identity::{IdentityArtifact, IdentityInput, Recovery};
use fyrr_core::publication::PolicyArtifact;
use fyrr_storage::namespace_store;
use gate::{advance, clearing, closed};
use input::retired;
use std::collections::BTreeMap;

/// `epoch` is that of the namespace lease the caller holds, which is in the keys
/// of the objects written here: the epoch grows with every holder, so a delete
/// that an older one sent cannot hit them, whenever it lands. The identity's own
/// generation does not: a change of the inputs alone leaves it where it is.
///
/// The inputs of a source that the configuration does not hold with
/// `permissions = "sync"` are kept and give no right ([`unsynced`]).
///
/// `written` is a directory snapshot the caller has just stored, with the digest
/// of what it stored: the directory input of that digest is taken from it, not
/// read back. With it, whether it was read where it comes from after what a
/// recovery gate carried ([`clears_directory`]).
///
/// `recovery` is the current identity's. While its gate is closed, the inputs
/// are built as always, and the identity is [`closed`]: no right comes from
/// them until every required read has followed the copy. The reads of
/// `envelopes`, and a directory pulled into `written`, that [`clearing`] names
/// have followed it; a permissions read that clears is a source's container
/// grants alone, over none stored before.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn build(
    config: &Config,
    inputs: &[IdentityInput],
    recovery: Option<&Recovery>,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
    mut configured: IdentityArtifact,
    epoch: u64,
    written: Option<(&fyrr_core::directory::DirectorySnapshot, &str, bool)>,
) -> Result<IdentityArtifact> {
    let (store, root) = namespace_store(config)?;
    let store = store.as_ref();
    let mut inputs = inputs.to_vec();
    inputs.retain(|input| !retired(input, policy));
    let gate = recovery.filter(|r| r.accepted_at.is_none());
    let running = gate.map_or_default(|_| running(config));
    // The permission reads that clear, by the index of their first envelope.
    let clearing_reads = match gate {
        Some(gate) => clearing(envelopes, &|entry| {
            !gate.cleared.contains(entry)
                && (gate.required.contains(entry) || running.contains(entry))
        }),
        None => BTreeMap::new(),
    };
    let (mut cleared, verified) = input::apply(
        config,
        store,
        &root,
        envelopes,
        &clearing_reads,
        &mut inputs,
        epoch,
        gate.is_some(),
    )
    .await?;
    if let Some(gate) = gate {
        if written.is_some_and(|(_, _, clears)| clears) {
            cleared.insert(fyrr_core::identity::RECOVERY_DIRECTORY.to_owned());
        }
        if let Some(recovery) = advance(gate, running, cleared, policy) {
            return closed(config, configured, inputs, recovery);
        }
        // Every required read followed the copy: the gate opens, with
        // rights read from the fresh inputs alone.
    } else {
        configured.recovery = recovery.cloned();
    }
    let written = written.map(|(snapshot, digest, _)| (snapshot, digest));
    // The inputs of a source that no longer syncs stay, and give no right.
    let granting: Vec<IdentityInput> = inputs
        .iter()
        .filter(|input| !unsynced(input, config))
        .cloned()
        .collect();
    grants::derive(
        config,
        store,
        &root,
        &granting,
        verified,
        written,
        &mut configured,
    )
    .await?;
    configured.inputs = Some(inputs);
    Ok(configured)
}

#[cfg(test)]
mod sim_tests;
#[cfg(test)]
mod tests;

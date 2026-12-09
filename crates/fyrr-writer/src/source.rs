//! Retiring and purging a source, under the namespace
//! lease. Retirement is one entry in the policy artifact: readers deny the
//! source on their next request, the committer rejects its envelopes and a
//! worker refuses to sync it. A
//! purge retires the source and removes its rows, envelopes and cursors; old
//! Lance versions leave within the purge window like any deleted content.
use crate::{Result, WriterError};
use crate::{apply, commit, lease::LeaseGuard, maintenance};
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::{PreparedEnvelope, chain_position};
use fyrr_core::publication::{MAX_RETIRED_SOURCES, PolicyArtifact, RetiredSource, ServingHead};
use fyrr_reader::storage::{artifact, namespace_store, optional_head, pinned, sql};
use object_store::ObjectStoreExt;

/// Whether the published policy retires `source`.
pub(crate) async fn retired(config: &Config, source: &str) -> Result<bool> {
    let Some(head) = optional_head(config).await? else {
        return Ok(false);
    };
    let (store, root) = namespace_store(config)?;
    let policy: std::sync::Arc<PolicyArtifact> = artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    Ok(policy.retired_sources.contains_key(source))
}

/// Every row of the source: its content and its document-state markers.
pub(crate) fn rows_filter(source: &str) -> String {
    format!(
        "source_id IN ({}, {})",
        sql(source),
        sql(&apply::state_source(source))
    )
}

/// What the namespace holds of a source.
struct Holdings {
    rows: usize,
    envelopes: Vec<(object_store::path::Path, PreparedEnvelope)>,
    /// Envelopes that do not parse.
    unreadable: Vec<object_store::path::Path>,
    cursors: Vec<object_store::path::Path>,
}

/// The envelopes of `unreadable` (IDs of envelopes that do not parse) that
/// are the source's: those its chains name (`named`), and those whose ID
/// states the source. A walk of a chain stops at the first envelope that does
/// not parse, so an older one of the same chain is named by its ID alone. The
/// ID is read from its end ([`chain_position`]): a source whose ID is the
/// start of another's (`a` of `a-content`) is told from it.
///
/// [`chain_position`]: fyrr_core::envelope::chain_position
fn unreadable_of<'a>(
    unreadable: &'a std::collections::BTreeSet<String>,
    named: &'a std::collections::BTreeSet<String>,
    source: &'a str,
) -> impl Iterator<Item = &'a String> {
    unreadable.iter().filter(move |id| {
        named.contains(*id)
            || fyrr_core::envelope::chain_position(id).is_some_and(|at| at.source_id == source)
    })
}

async fn holdings(config: &Config, head: &ServingHead, source: &str) -> Result<Holdings> {
    let (store, root) = namespace_store(config)?;
    let rows = if head.content.is_some() {
        pinned(config, head)
            .await?
            .count_rows(Some(rows_filter(source)))
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
    } else {
        0
    };
    let mut objects = commit::envelope_objects(config).await?;
    // An ID states its source: an envelope of another source is not read. One whose
    // name states none is read, as is any that does not parse.
    objects.retain(|object| {
        let at = commit::envelope_id_of(&object.location).and_then(chain_position);
        at.is_none_or(|at| at.source_id == source)
    });
    let (read, unreadable) = commit::read_envelopes(config, &objects).await?;
    let envelopes = read
        .into_iter()
        .filter(|(_, envelope)| envelope.source_id == source)
        .collect();
    let mut unparsed = Vec::new();
    if !unreadable.is_empty() {
        let named = commit::named_by(config, head, source).await?;
        unparsed.extend(
            unreadable_of(&unreadable, &named, source)
                .map(|id| root.clone().join("envelopes").join(format!("{id}.json"))),
        );
    }
    let mut cursors = Vec::new();
    for kind in SyncKind::ALL {
        let path = crate::sync_lease::cursor_path(&root, source, kind);
        match store.head(&path).await {
            Ok(_) => cursors.push(path),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(_) => return Err(WriterError::StorageUnavailable),
        }
    }
    Ok(Holdings {
        rows,
        envelopes,
        unreadable: unparsed,
        cursors,
    })
}

/// Write the source's policy entry and move the head to it. Returns whether
/// anything changed: a repeated call is a no-op.
async fn mark(config: &Config, lease: &LeaseGuard, source: &str, purged: bool) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let head = lease.head().await?;
    let mut policy = commit::rewritable_policy(config, store.as_ref(), &root, &head).await?;
    let known = policy.retired_sources.contains_key(source);
    if !known && policy.retired_sources.len() >= MAX_RETIRED_SOURCES {
        return Err(WriterError::RetiredSourcesFull);
    }
    let now = fyrr_core::clock::now();
    let entry = policy
        .retired_sources
        .entry(source.to_owned())
        .or_insert(RetiredSource {
            retired_at: now,
            purged_at: None,
        });
    let purge = purged && entry.purged_at.is_none();
    if purge {
        entry.purged_at = Some(now);
    }
    if known && !purge {
        return Ok(false);
    }
    commit::publish_policy(config, lease, head, policy).await?;
    Ok(true)
}

/// Whether this namespace knows a source: configured, or with rows, envelopes or
/// cursors, or one a recovery gate waits for or carried. A mistyped ID must not
/// take one of the retirement entries. A configured source is known without a
/// read.
async fn is_known(config: &Config, head: &ServingHead, source: &str) -> Result<()> {
    fyrr_core::limits::check_id("source", source).map_err(|_| WriterError::SourceInvalid)?;
    if config.sources.iter().any(|s| s.id == source) {
        return Ok(());
    }
    match known(config, head, source).await {
        Err(WriterError::SourceUnknown) => {
            let (store, root) = namespace_store(config)?;
            let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
                fyrr_reader::storage::artifact(
                    config,
                    store.as_ref(),
                    &root,
                    &head.incarnation,
                    &head.identity,
                )
                .await?;
            let named = identity.recovery.as_ref().is_some_and(|recovery| {
                recovery.drop.contains(source)
                    || recovery
                        .required
                        .iter()
                        .any(|entry| entry.split_once(':').is_some_and(|(s, _)| s == source))
            });
            if named {
                Ok(())
            } else {
                Err(WriterError::SourceUnknown)
            }
        }
        known => known.map(drop),
    }
}

/// What is held of a source this namespace knows: configured, or with rows,
/// envelopes or cursors. A mistyped ID must not take one of the retirement
/// entries.
async fn known(config: &Config, head: &ServingHead, source: &str) -> Result<Holdings> {
    fyrr_core::limits::check_id("source", source).map_err(|_| WriterError::SourceInvalid)?;
    let held = holdings(config, head, source).await?;
    if config.sources.iter().any(|s| s.id == source)
        || held.rows > 0
        || !held.envelopes.is_empty()
        || !held.unreadable.is_empty()
        || !held.cursors.is_empty()
        || retired(config, source).await?
    {
        Ok(held)
    } else {
        Err(WriterError::SourceUnknown)
    }
}

pub(crate) async fn retire(config: &Config, source: &str) -> Result<serde_json::Value> {
    LeaseGuard::with_unscanned(config, |lease| async move {
        is_known(config, &lease.head().await?, source).await?;
        let changed = mark(config, &lease, source, false).await?;
        Ok(serde_json::json!({"source_id":source,"retired":true,"changed":changed}))
    })
    .await
}

/// Without `confirm`: the plan, and nothing changes. With it: retire, delete
/// the rows in one publication, then the envelopes with the data files that only
/// they name and the cursors, then record
/// the purge. Every step is a no-op once done, so a purge that was cut short
/// is simply run again.
pub(crate) async fn purge(
    config: &Config,
    source: &str,
    confirm: bool,
) -> Result<serde_json::Value> {
    LeaseGuard::with_unscanned(config, |lease| async move {
        let head = lease.head().await?;
        let held = known(config, &head, source).await?;
        // Staging files cannot be attributed to one source. Report namespace-wide
        // abandoned uploads explicitly, rather than omitting unlisted document text.
        let staging = maintenance::local_staging::plan(config).await?;
        let plan = serde_json::json!({"source_id":source,"rows":held.rows,"envelopes":held.envelopes.len()+held.unreadable.len(),"cursors":held.cursors.len(),"namespace_staging_files":staging.len()});
        if !confirm {
            let mut plan = plan;
            plan["dry_run"] = true.into();
            return Ok(plan);
        }
        mark(config, &lease, source, false).await?;
        // Recover unpublished native versions through the committer before
        // starting a new delete lineage from the serving head.
        commit::commit_one(config, false, &lease, Vec::new(), &mut Default::default()).await?;
        if held.rows > 0 {
            let head = lease.head().await?;
            let mut dataset = pinned(config, &head).await?;
            let mut work = maintenance::lineage(&lease, &head);
            commit::apply_staged(
                config,
                &mut dataset,
                &lease,
                &mut work,
                vec![rows_filter(source)],
                Vec::new(),
            )
            .await?;
            commit::publish(
                config,
                &lease,
                &dataset,
                head,
                work,
                commit::PublishOptions {
                    acl_changed: true,
                    ..commit::PublishOptions::default()
                },
            )
            .await?;
        }
        let (store, _) = namespace_store(config)?;
        let store = store.as_ref();
        let delete = async |paths: &[object_store::path::Path]| {
            crate::io::bounded(paths.iter(), |path| {
                let lease = &lease;
                async move {
                    lease.head().await?;
                    commit::remove(store, path).await
                }
            })
            .await
        };
        // The envelopes that do not parse go first and the cursors last: a purge cut
        // short walks the chain from the cursor again to find them.
        delete(&held.unreadable).await?;
        crate::envelopes::discard(config, &lease, held.envelopes).await?;
        delete(&held.cursors).await?;
        // The identity is rebuilt without the source's principal snapshot.
        commit::commit_one(config, false, &lease, Vec::new(), &mut Default::default()).await?;
        mark(config, &lease, source, true).await?;
        let mut plan = plan;
        plan["deleted_staging_files"] =
            maintenance::local_staging::remove(config, &lease, staging).await?.into();
        plan["purged"] = true.into();
        Ok(plan)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::envelope::leased_envelope_id;
    use std::collections::BTreeSet;

    /// No source is retired past the last one a policy holds; one retired
    /// already is retired again as before.
    #[tokio::test]
    async fn a_source_past_the_last_retired_one_is_refused() {
        let (config, root) = crate::lease::tests::created("retired-limit").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let (store, namespace) = namespace_store(&config).unwrap();
        let head = lease.head().await.unwrap();
        let mut policy = commit::rewritable_policy(&config, store.as_ref(), &namespace, &head)
            .await
            .unwrap();
        let retired_at = fyrr_core::clock::now();
        policy.retired_sources = (0..MAX_RETIRED_SOURCES)
            .map(|n| {
                let retired = RetiredSource {
                    retired_at,
                    purged_at: None,
                };
                (format!("s{n}"), retired)
            })
            .collect();
        commit::publish_policy(&config, &lease, head, policy)
            .await
            .unwrap();
        assert_eq!(
            mark(&config, &lease, "one-more", false).await.unwrap_err(),
            WriterError::RetiredSourcesFull
        );
        assert!(!mark(&config, &lease, "s0", false).await.unwrap());
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// An unreadable envelope is the source's when its chain names it or its
    /// ID states the source, and never one of a source whose ID only starts or
    /// ends like it (#966).
    #[test]
    fn unreadable_envelopes_are_of_the_source_their_id_states() {
        let id = |source: &str, sequence| {
            leased_envelope_id("acme", source, SyncKind::Permissions, sequence, 0, None, 0)
        };
        let unreadable: BTreeSet<String> = [
            id("incremental", 5),
            id("incremental", 6),
            id("incremental-x", 5),
            id("inc", 5),
            id("a", 1),
            id("a-content", 1),
            id("x-incremental", 1),
            "not-an-envelope-id".to_owned(),
        ]
        .into();
        let of = |source: &str, named: &BTreeSet<String>| {
            unreadable_of(&unreadable, named, source)
                .cloned()
                .collect::<BTreeSet<_>>()
        };
        let none = BTreeSet::new();
        assert_eq!(
            of("incremental", &none),
            [id("incremental", 5), id("incremental", 6)].into()
        );
        assert_eq!(of("inc", &none), [id("inc", 5)].into());
        assert_eq!(of("a", &none), [id("a", 1)].into());
        assert_eq!(of("a-content", &none), [id("a-content", 1)].into());
        // What a chain names stays the source's, also an ID that states no
        // position.
        let named = ["not-an-envelope-id".to_owned()].into();
        assert_eq!(
            of("incremental", &named),
            [
                id("incremental", 5),
                id("incremental", 6),
                "not-an-envelope-id".to_owned()
            ]
            .into()
        );
    }
}

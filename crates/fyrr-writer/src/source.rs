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
    retired_in(config, &head, source).await
}

async fn retired_in(config: &Config, head: &ServingHead, source: &str) -> Result<bool> {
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

/// Envelopes, unreadable envelopes, and cursors of a source in storage.
struct SourceObjects {
    envelopes: Vec<(object_store::path::Path, PreparedEnvelope)>,
    /// Envelopes that do not parse.
    unreadable: Vec<object_store::path::Path>,
    cursors: Vec<object_store::path::Path>,
}

/// What the namespace holds of a source.
struct Holdings {
    rows: usize,
    objects: SourceObjects,
}

impl Holdings {
    fn is_empty(&self) -> bool {
        self.rows == 0
            && self.objects.envelopes.is_empty()
            && self.objects.unreadable.is_empty()
            && self.objects.cursors.is_empty()
    }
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

async fn source_objects(
    config: &Config,
    head: &ServingHead,
    source: &str,
) -> Result<SourceObjects> {
    let (store, root) = namespace_store(config)?;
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
    Ok(SourceObjects {
        envelopes,
        unreadable: unparsed,
        cursors,
    })
}

async fn holdings(config: &Config, head: &ServingHead, source: &str) -> Result<Holdings> {
    let rows = if head.content.is_some() {
        pinned(config, head)
            .await?
            .count_rows(Some(rows_filter(source)))
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
    } else {
        0
    };
    let objects = source_objects(config, head, source).await?;
    Ok(Holdings { rows, objects })
}

/// Fast existence check for an unconfigured, non-retired source before `mark()`:
/// stops at the first evidence (cursors, named envelopes, dataset rows, or
/// unnamed envelope bodies) so `purge` does not download the full inventory twice.
async fn has_holdings(config: &Config, head: &ServingHead, source: &str) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    for kind in SyncKind::ALL {
        let path = crate::sync_lease::cursor_path(&root, source, kind);
        match store.head(&path).await {
            Ok(_) => return Ok(true),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(_) => return Err(WriterError::StorageUnavailable),
        }
    }
    let objects = commit::envelope_objects(config).await?;
    let mut unnamed = Vec::new();
    for object in objects {
        match commit::envelope_id_of(&object.location).and_then(chain_position) {
            Some(at) if at.source_id == source => return Ok(true),
            Some(_) => {}
            None => unnamed.push(object),
        }
    }
    if head.content.is_some()
        && pinned(config, head)
            .await?
            .count_rows(Some(rows_filter(source)))
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
            > 0
    {
        return Ok(true);
    }
    if unnamed.is_empty() {
        return Ok(false);
    }
    let (read, unreadable) = commit::read_envelopes(config, &unnamed).await?;
    if read
        .iter()
        .any(|(_, envelope)| envelope.source_id == source)
    {
        return Ok(true);
    }
    if !unreadable.is_empty() {
        let named = commit::named_by(config, head, source).await?;
        if unreadable_of(&unreadable, &named, source).next().is_some() {
            return Ok(true);
        }
    }
    Ok(false)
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
        || !held.is_empty()
        || retired_in(config, head, source).await?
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
        if !confirm {
            let held = known(config, &head, source).await?;
            // Staging files cannot be attributed to one source. Report namespace-wide
            // abandoned uploads explicitly, rather than omitting unlisted document text.
            let staging = maintenance::local_staging::plan(config).await?;
            return Ok(serde_json::json!({
                "source_id": source,
                "rows": held.rows,
                "envelopes": held.objects.envelopes.len() + held.objects.unreadable.len(),
                "cursors": held.objects.cursors.len(),
                "namespace_staging_files": staging.len(),
                "dry_run": true,
            }));
        }
        fyrr_core::limits::check_id("source", source).map_err(|_| WriterError::SourceInvalid)?;
        if !config.sources.iter().any(|s| s.id == source)
            && !retired_in(config, &head, source).await?
            && !has_holdings(config, &head, source).await?
        {
            return Err(WriterError::SourceUnknown);
        }
        #[cfg(test)]
        tests::before_retire().await;
        mark(config, &lease, source, false).await?;
        // Recover unpublished native versions through the committer before
        // starting a new delete lineage from the serving head.
        commit::commit_one(config, false, &lease, Vec::new(), &mut Default::default()).await?;
        let head = lease.head().await?;
        let rows = if head.content.is_some() {
            let mut dataset = pinned(config, &head).await?;
            let rows = dataset
                .count_rows(Some(rows_filter(source)))
                .await
                .map_err(|_| WriterError::ChangedRowScanFailed)?;
            if rows > 0 {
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
            rows
        } else {
            0
        };
        // Collect envelopes and cursors after retirement is published (and rows
        // are deleted) so concurrent worker writes that landed before retirement
        // became visible are not missed before `purged_at` is stamped.
        let head = lease.head().await?;
        let objects = source_objects(config, &head, source).await?;
        // Staging files cannot be attributed to one source. Report namespace-wide
        // abandoned uploads explicitly, rather than omitting unlisted document text.
        let staging = maintenance::local_staging::plan(config).await?;
        let mut plan = serde_json::json!({
            "source_id": source,
            "rows": rows,
            "envelopes": objects.envelopes.len() + objects.unreadable.len(),
            "cursors": objects.cursors.len(),
            "namespace_staging_files": staging.len(),
        });
        let (store, _) = namespace_store(config)?;
        // The envelopes that do not parse go first and the cursors last: a purge cut
        // short walks the chain from the cursor again to find them.
        crate::io::delete_held(&lease, store.as_ref(), objects.unreadable).await?;
        crate::envelopes::discard(config, &lease, objects.envelopes).await?;
        crate::io::delete_held(&lease, store.as_ref(), objects.cursors).await?;
        // The identity is rebuilt without the source's principal snapshot.
        commit::commit_one(config, false, &lease, Vec::new(), &mut Default::default()).await?;
        mark(config, &lease, source, true).await?;
        plan["deleted_staging_files"] = maintenance::local_staging::remove(config, &lease, staging)
            .await?
            .into();
        plan["purged"] = true.into();
        Ok(plan)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::envelope::{
        ENVELOPE_CONTRACT_VERSION, EnvelopePayload, PermissionsPayload, leased_envelope_id,
    };
    use std::collections::BTreeSet;
    use std::sync::Arc;

    type BeforeRetireHook = Arc<
        dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
    >;

    tokio::task_local! {
        static BEFORE_RETIRE: BeforeRetireHook;
    }

    pub(super) async fn before_retire() {
        if let Ok(hook) = BEFORE_RETIRE.try_with(Arc::clone) {
            hook().await;
        }
    }

    /// Concurrent worker envelopes and cursors written after `purge` starts and
    /// before `mark()` publishes retirement must still be collected and deleted
    /// before `purged_at` is stamped (for both configured and unconfigured
    /// sources).
    #[tokio::test]
    async fn purge_deletes_envelopes_and_cursors_written_before_retirement_is_published() {
        for configured in [true, false] {
            let label = if configured {
                "purge-race-configured"
            } else {
                "purge-race-unconfigured"
            };
            let (mut config, root) = crate::lease::tests::created(label).await;
            let source = "docs";
            if configured {
                let extra = fyrr_core::config::parse(
                    "[namespace]\nname='x'\n[storage]\nuri='s3://x'\n\
                     [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
                     [[sources]]\nid='docs'\ntype='local-files'\npermissions='sync'\n",
                )
                .unwrap()
                .config;
                config.sources = extra.sources;
            }
            let (store, namespace) = namespace_store(&config).unwrap();

            // For an unconfigured source, seed one cursor so the source is known
            // before retirement; the concurrent worker then adds another cursor
            // and an envelope right before `mark()` publishes retirement.
            let initial_cursor_path =
                crate::sync_lease::cursor_path(&namespace, source, SyncKind::Members);
            if !configured {
                let cursor = crate::sync_lease::initial_cursor(&config, source, SyncKind::Members);
                store
                    .put(
                        &initial_cursor_path,
                        fyrr_core::write_contract(&cursor).into(),
                    )
                    .await
                    .unwrap();
            }

            let env_id = leased_envelope_id(
                &config.namespace.name,
                source,
                SyncKind::Permissions,
                1,
                0,
                None,
                0,
            );
            let envelope = PreparedEnvelope {
                schema_version: ENVELOPE_CONTRACT_VERSION,
                envelope_id: env_id.clone(),
                namespace: config.namespace.name.clone(),
                source_id: source.into(),
                kind: SyncKind::Permissions,
                sequence: 1,
                rejection_generation: 0,
                cursor: fyrr_core::connector::CursorStep {
                    start: None,
                    end: "c1".into(),
                },
                advances_cursor: true,
                base_head: None,
                created_at: fyrr_core::clock::now(),
                lease_generation: 0,
                previous: None,
                payload: EnvelopePayload::Permissions(PermissionsPayload {
                    complete_read: true,
                    documents: Vec::new(),
                    container_grants: Vec::new(),
                }),
            };
            let race_cursor =
                crate::sync_lease::initial_cursor(&config, source, SyncKind::Permissions);
            let env_bytes = fyrr_core::write_contract(&envelope);
            let cursor_bytes = fyrr_core::write_contract(&race_cursor);
            let env_path = namespace
                .clone()
                .join("envelopes")
                .join(format!("{env_id}.json"));
            let race_cursor_path =
                crate::sync_lease::cursor_path(&namespace, source, SyncKind::Permissions);

            let hook: BeforeRetireHook = {
                let store = store.clone();
                let env_path = env_path.clone();
                let race_cursor_path = race_cursor_path.clone();
                Arc::new(move || {
                    let store = store.clone();
                    let env_path = env_path.clone();
                    let race_cursor_path = race_cursor_path.clone();
                    let env_bytes = env_bytes.clone();
                    let cursor_bytes = cursor_bytes.clone();
                    Box::pin(async move {
                        store.put(&env_path, env_bytes.into()).await.unwrap();
                        store
                            .put(&race_cursor_path, cursor_bytes.into())
                            .await
                            .unwrap();
                    })
                })
            };

            let report = BEFORE_RETIRE
                .scope(hook, purge(&config, source, true))
                .await
                .unwrap();

            assert_eq!(report["purged"], true, "{label}");
            assert_eq!(report["envelopes"], 1, "{label}");
            assert_eq!(report["cursors"], if configured { 1 } else { 2 }, "{label}");

            assert!(
                matches!(
                    store.head(&env_path).await,
                    Err(object_store::Error::NotFound { .. })
                ),
                "{label}: concurrent envelope must be deleted by purge"
            );
            assert!(
                matches!(
                    store.head(&race_cursor_path).await,
                    Err(object_store::Error::NotFound { .. })
                ),
                "{label}: concurrent cursor must be deleted by purge"
            );
            if !configured {
                assert!(
                    matches!(
                        store.head(&initial_cursor_path).await,
                        Err(object_store::Error::NotFound { .. })
                    ),
                    "{label}: initial cursor must be deleted by purge"
                );
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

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

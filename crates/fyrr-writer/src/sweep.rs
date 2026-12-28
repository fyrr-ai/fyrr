//! The namespaces that nobody writes to: `writer serve` looks for those whose
//! maintenance is due, by reads alone, beside what it does.
use crate::maintenance::{Due, age, due};
use crate::{Result, WriterError};
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::limits::listing::MAX_NAMESPACES;
use fyrr_core::limits::{Json, VERSION_GRACE, json_len};
use fyrr_core::publication::{ContentManifest, PolicyArtifact, ServingHead};
use fyrr_storage::{
    NamespacePage, StorageError, namespace_store, optional_head, sweep_namespace_pages,
};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A namespace whose maintenance is due.
pub(crate) struct Found {
    pub(crate) namespace: String,
    pub(crate) due: Due,
    /// When its last maintenance was complete.
    pub(crate) completed: Option<DateTime<Utc>>,
}

/// How often the wall clock is read to know whether the next look is due.
const CHECK: std::time::Duration = std::time::Duration::from_secs(1);
/// Maximum cached immutable manifests held by the sweep task across passes,
/// kept separate from `commit`'s `TAKEN` cache so sweeping a large deployment
/// never evicts active namespaces.
const MANIFEST_CACHE_MAX: usize = 256;
const MANIFEST_CACHE_BYTES_MAX: usize = 8 * 1024 * 1024;
const MANIFEST_CACHE_ENTRY_MAX: usize = 1024 * 1024;

struct CachedManifest {
    incarnation: String,
    manifest_object: String,
    manifest: Arc<ContentManifest>,
    bytes: usize,
}

#[derive(Default)]
struct ManifestCache {
    entries: HashMap<String, CachedManifest>,
    total_bytes: usize,
}

impl ManifestCache {
    fn get(
        &self,
        namespace: &str,
        incarnation: &str,
        manifest_object: &str,
    ) -> Option<Arc<ContentManifest>> {
        let entry = self.entries.get(namespace)?;
        if entry.incarnation != incarnation || entry.manifest_object != manifest_object {
            return None;
        }
        Some(entry.manifest.clone())
    }

    fn insert(
        &mut self,
        namespace: String,
        incarnation: String,
        manifest_object: String,
        manifest: Arc<ContentManifest>,
    ) {
        if let Some(old) = self.entries.remove(&namespace) {
            self.total_bytes = self.total_bytes.saturating_sub(old.bytes);
        }
        let bytes = manifest_bytes(&manifest);
        if bytes > MANIFEST_CACHE_ENTRY_MAX {
            return;
        }
        // Keep existing live namespaces when full instead of LRU-evicting them:
        // a cyclic full-deployment scan over N > K namespaces then retains K/N
        // deterministic hits per pass instead of thrashing to 0% hit rate.
        if self.entries.len() >= MANIFEST_CACHE_MAX
            || self.total_bytes.saturating_add(bytes) > MANIFEST_CACHE_BYTES_MAX
        {
            return;
        }
        self.total_bytes += bytes;
        self.entries.insert(
            namespace,
            CachedManifest {
                incarnation,
                manifest_object,
                manifest,
                bytes,
            },
        );
    }

    fn remove_missing(&mut self, missing: &HashSet<String>) {
        self.entries.retain(|name, entry| {
            let keep = !missing.contains(name);
            if !keep {
                self.total_bytes = self.total_bytes.saturating_sub(entry.bytes);
            }
            keep
        });
    }
}

fn manifest_bytes(manifest: &ContentManifest) -> usize {
    std::mem::size_of::<ContentManifest>() + json_len(manifest, Json::Compact)
}

/// What a look at one namespace found.
enum Look {
    Due(Found),
    NotDue,
    /// It has a reranker, and this process no `[namespace.rerank]` to reach one with.
    Unreachable,
}

/// Looks at the namespaces of the deployment at the start and then once per `VERSION_GRACE` of
/// the wall clock: nothing is due by age sooner. It reads no further ahead than the committer
/// takes what it finds.
#[allow(clippy::print_stderr)]
pub(crate) async fn run(config: Config, found: mpsc::Sender<Found>) {
    let mut timer = tokio::time::interval(CHECK);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last: Option<DateTime<Utc>> = None;
    let mut cache = ManifestCache::default();
    loop {
        timer.tick().await;
        // A clock stepped back leaves the last time in the future.
        if last.is_some_and(|at| age(at).is_some_and(|age| age < VERSION_GRACE)) {
            continue;
        }
        last = Some(fyrr_core::clock::now());
        let result = match sweep_namespace_pages(&config) {
            Ok(pages) => pass(&config, &found, &mut cache, pages).await,
            Err(error) => Err(error.into()),
        };
        if let Err(error) = result {
            eprintln!(
                "writer_service event=sweep_failed code={}{}",
                error.as_str(),
                error.cause_field()
            );
        }
    }
}

/// Only the bounded cache's own keys need tracking to reclaim vanished
/// namespaces. Never evict unseen entries after an incomplete listing.
#[allow(clippy::print_stderr)]
async fn pass(
    config: &Config,
    found: &mpsc::Sender<Found>,
    cache: &mut ManifestCache,
    mut pages: impl futures::TryStream<Ok = NamespacePage, Error = StorageError> + Unpin,
) -> Result<()> {
    let mut missing: HashSet<_> = cache.entries.keys().cloned().collect();
    let (mut unread, mut unreachable) = (0_usize, 0_usize);
    let mut names = Vec::new();
    let result = loop {
        let page = match pages.try_next().await {
            Ok(Some(page)) => page,
            Ok(None) => break Ok(()),
            Err(error) => break Err(error.into()),
        };
        // Keep the old name order for every deployment that fit the public
        // listing. Larger deployments continue in bounded, sorted batches.
        names.extend(page.names);
        if !page.last && names.len() < MAX_NAMESPACES {
            continue;
        }
        names.sort_unstable();
        names.dedup();
        for name in &names {
            missing.remove(name);
        }
        if page.last {
            cache.remove_missing(&missing);
        }
        for name in names.drain(..) {
            // The timer of the committer judges the configured namespace.
            if name == config.namespace.name {
                continue;
            }
            match look(&config.named(&name), cache).await {
                Ok(Look::NotDue) => {}
                Ok(Look::Due(of)) => {
                    if found.send(of).await.is_err() {
                        return Ok(());
                    }
                }
                Ok(Look::Unreachable) => unreachable += 1,
                Err(_) => unread += 1,
            }
        }
    };
    if unread > 0 || unreachable > 0 {
        eprintln!("writer_service event=sweep_incomplete unread={unread} rerank={unreachable}");
    }
    result
}

/// Whether maintenance of the namespace of `config` is due, from its head, its
/// served manifest (reused from `cache` while the immutable publication pointer
/// is unchanged), and (when the namespace has attributes or `head.policy`
/// differs from `manifest.policy`) its policy via the immutable artifact cache
/// (1 cold `GET` per policy generation, 0 on subsequent passes while cached).
/// One that is being written is not looked at, nor is one that this process
/// cannot maintain: of connector sources, which it does not know, or of a newer
/// release.
async fn look(config: &Config, cache: &mut ManifestCache) -> Result<Look> {
    let Some(head) = optional_head(config).await? else {
        return Ok(Look::NotDue);
    };
    let (store, root) = namespace_store(config)?;
    look_in(config, store.as_ref(), &root, &head, cache).await
}

async fn look_in(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &object_store::path::Path,
    head: &ServingHead,
    cache: &mut ManifestCache,
) -> Result<Look> {
    let name = &config.namespace.name;
    let leased = head.lease.as_ref();
    if head.namespace != *name
        || crate::lease::rewritten::<ServingHead>(head.schema_version).is_err()
        || leased.is_some_and(|lease| lease.expires_at > fyrr_core::clock::now())
    {
        return Ok(Look::NotDue);
    }
    let Some(pointer) = &head.content else {
        return Ok(Look::NotDue);
    };
    let manifest = match cache.get(name, &head.incarnation, &pointer.manifest) {
        Some(manifest) => manifest,
        None => {
            let read = match crate::commit::rewritable_manifest(store, root, head).await {
                Ok(Some(manifest)) => Arc::new(manifest),
                Ok(None) | Err(WriterError::NewerReleaseRequired) => return Ok(Look::NotDue),
                Err(error) => return Err(error),
            };
            cache.insert(
                name.clone(),
                head.incarnation.clone(),
                pointer.manifest.clone(),
                read.clone(),
            );
            read
        }
    };
    if manifest.settings.namespace.write_api.is_none() || manifest.has_connector_sources() {
        return Ok(Look::NotDue);
    }
    // `manifest.settings` records only already-built `attribute_indexes`, while
    // `head.policy` holds the desired indexes and analyzers from schema changes.
    // Skip the policy read when the namespace has no attributes and its policy
    // pointer matches the served manifest (then `manifest.settings` is exact).
    let settings =
        if !manifest.settings.namespace.attributes.is_empty() || head.policy != manifest.policy {
            let policy = crate::io::policy_in(config, store, root, head).await?;
            if policy.namespace != *name || policy.generation != head.policy.generation {
                return Err(WriterError::AuthorizationUnavailable);
            }
            if crate::lease::rewritten::<PolicyArtifact>(policy.schema_version).is_err()
                || policy.settings.namespace.write_api.is_none()
                || policy.has_connector_grants()
            {
                return Ok(Look::NotDue);
            }
            Cow::Owned(policy.settings.clone())
        } else {
            Cow::Borrowed(&manifest.settings)
        };
    let Some(config) = config.with_settings(&settings) else {
        return Ok(Look::Unreachable);
    };
    let due = due(&config, &manifest);
    if !due.any() {
        return Ok(Look::NotDue);
    }
    Ok(Look::Due(Found {
        namespace: name.clone(),
        due,
        completed: manifest.maintenance_completed_at,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::attributes::AttributeIndex;
    use std::sync::atomic::AtomicBool;

    /// `sweep::look` must evaluate `due(&config, &manifest)` against `head.policy`
    /// rather than `manifest.settings`, so newly enabled attribute indexes and
    /// changed analyzers trigger maintenance on idle namespaces, while reusing
    /// cached manifests across unchanged passes.
    #[tokio::test]
    async fn look_detects_newly_enabled_attribute_index_and_changed_analyzer_from_policy() {
        let (_, root) = crate::lease::tests::local_config("sweep-policy");
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='sweep-policy'\n\
             [namespace.write_api]\nopen=true\n\
             [namespace.attributes]\ntitle='string'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            root.display()
        ))
        .unwrap()
        .config;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();

        let head = optional_head(&config).await.unwrap().unwrap();
        let (writes, mut queue) = crate::commit::Queue::new();
        let (write, reply) = crate::commit::direct::tests::write(&config, &head.incarnation);
        assert!(writes.send(write).is_ok());
        crate::commit::direct(&config, &mut queue, false, &AtomicBool::new(false), &|| {
            false
        })
        .await
        .unwrap();
        assert!(matches!(reply.await, Ok(Ok(_))));

        // Case 1: freshly maintained namespace with policy matching manifest -> NotDue.
        // Measure storage GETs on cold vs warm manifest and policy caches.
        crate::maintenance::maintain(&config).await.unwrap();
        let (store, ns_root) = namespace_store(&config).unwrap();
        let maintained_head = optional_head(&config).await.unwrap().unwrap();
        let gets = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let hooked = fyrr_storage::hooked::Hooked::new(store).on_get({
            let gets = gets.clone();
            move |inner, path, options| {
                gets.lock().unwrap().push(path.to_string());
                async move { inner.get_opts(&path, options).await }
            }
        });
        let mut cache = ManifestCache::default();
        // Cold manifest cache, warm policy cache (populated by `maintain`): 1 manifest GET, 0 policy GET.
        assert!(matches!(
            look_in(&config, &hooked, &ns_root, &maintained_head, &mut cache)
                .await
                .unwrap(),
            Look::NotDue
        ));
        let warm_policy = std::mem::take(&mut *gets.lock().unwrap());
        assert_eq!(
            warm_policy.len(),
            1,
            "cold manifest + warm policy must read manifest only: {warm_policy:?}"
        );
        assert!(warm_policy[0].contains("/publications/"));
        // Subsequent look with unchanged head hits both manifest and policy cache: 0 GETs.
        assert!(matches!(
            look_in(&config, &hooked, &ns_root, &maintained_head, &mut cache)
                .await
                .unwrap(),
            Look::NotDue
        ));
        let both_warm = std::mem::take(&mut *gets.lock().unwrap());
        assert!(
            both_warm.is_empty(),
            "subsequent pass with unchanged head must reuse cached manifest and policy: {both_warm:?}"
        );
        // Cold cache (simulated with a distinct incarnation key): 1 manifest GET + 1 policy GET.
        let mut cold_head = maintained_head.clone();
        cold_head.incarnation = format!("{}-cold", maintained_head.incarnation);
        assert!(matches!(
            look_in(&config, &hooked, &ns_root, &cold_head, &mut cache)
                .await
                .unwrap(),
            Look::NotDue
        ));
        let cold = std::mem::take(&mut *gets.lock().unwrap());
        assert_eq!(
            cold.len(),
            2,
            "cold attributed sweep reads manifest + policy once: {cold:?}"
        );
        assert!(cold.iter().any(|p| p.contains("/policy/")));
        // Second look under that same incarnation hits both caches: 0 GETs.
        assert!(matches!(
            look_in(&config, &hooked, &ns_root, &cold_head, &mut cache)
                .await
                .unwrap(),
            Look::NotDue
        ));
        let warm_again = std::mem::take(&mut *gets.lock().unwrap());
        assert!(
            warm_again.is_empty(),
            "subsequent pass uses cached manifest and policy: {warm_again:?}"
        );

        // Case 2: schema change enables `full_text = true` on `title` in `head.policy`,
        // while `manifest.settings` still records only the already-built scalar index.
        // Even with a warm manifest cache, the new policy pointer is detected.
        crate::commit::change_schema(&config, |_, current| {
            let mut next = current.clone();
            next.namespace.attribute_indexes.insert(
                "title".into(),
                AttributeIndex {
                    full_text: true,
                    ..AttributeIndex::default()
                },
            );
            Ok(next)
        })
        .await
        .unwrap();
        match look(&config, &mut cache).await.unwrap() {
            Look::Due(found) => assert!(found.due.step, "new attribute index must set due.step"),
            _ => panic!("expected Look::Due for newly enabled attribute index"),
        }

        // Case 3: maintenance builds the index, then a schema change switches its
        // analyzer to English -> sweep::look must detect the stale analyzer.
        crate::maintenance::maintain(&config).await.unwrap();
        assert!(matches!(
            look(&config, &mut cache).await.unwrap(),
            Look::NotDue
        ));
        crate::commit::change_schema(&config, |_, current| {
            let mut next = current.clone();
            next.namespace.attribute_indexes.insert(
                "title".into(),
                AttributeIndex {
                    full_text: true,
                    analyzer: Some(fyrr_core::attributes::analyzer::Analyzer {
                        language: Some(fyrr_core::attributes::analyzer::Language::English),
                        ..fyrr_core::attributes::analyzer::Analyzer::default()
                    }),
                    ..AttributeIndex::default()
                },
            );
            Ok(next)
        })
        .await
        .unwrap();
        match look(&config, &mut cache).await.unwrap() {
            Look::Due(found) => assert!(found.due.step, "changed analyzer must set due.step"),
            _ => panic!("expected Look::Due for changed attribute analyzer"),
        }

        std::fs::remove_dir_all(root).unwrap();
    }

    /// The manifest cache keeps existing entries when full, and `sweep::run`
    /// sends what it finds in listing order through main's capacity-1 channel.
    #[tokio::test]
    async fn cache_keeps_existing_entries_and_run_sends_in_listing_order() {
        // Cyclic full-deployment sweeps over more than MANIFEST_CACHE_MAX
        // namespaces keep deterministic K/N cache hits instead of thrashing to 0%.
        let sample_manifest: Arc<ContentManifest> = Arc::new(
            serde_json::from_str(include_str!(
                "../../../fixtures/contracts/content-manifest/manifest.json"
            ))
            .unwrap(),
        );
        let mut cyclic = ManifestCache::default();
        let total = MANIFEST_CACHE_MAX + 10;
        for i in 0..total {
            cyclic.insert(
                format!("ns-{i}"),
                "inc-1".into(),
                "publications/p1.json".into(),
                sample_manifest.clone(),
            );
        }
        let hits = (0..total)
            .filter(|i| {
                cyclic
                    .get(&format!("ns-{i}"), "inc-1", "publications/p1.json")
                    .is_some()
            })
            .count();
        assert_eq!(
            hits, MANIFEST_CACHE_MAX,
            "keep-existing cache must retain MANIFEST_CACHE_MAX hits across cyclic scans"
        );

        let (_, root) = crate::lease::tests::local_config("sweep-primary");
        let base = format!(
            "[namespace]\nname='sweep-primary'\n\
             [namespace.write_api]\nopen=true\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            root.display()
        );
        let mut config = fyrr_core::config::parse(&base).unwrap().config;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();

        let names = ["ns-a", "ns-b", "ns-c", "ns-d", "ns-e"];
        for name in names {
            let ns_cfg = config.named(name);
            crate::commit::create(&ns_cfg).await.unwrap();
            let head = optional_head(&ns_cfg).await.unwrap().unwrap();
            let (writes, mut queue) = crate::commit::Queue::new();
            let (write, reply) = crate::commit::direct::tests::write(&ns_cfg, &head.incarnation);
            assert!(writes.send(write).is_ok());
            crate::commit::direct(&ns_cfg, &mut queue, false, &AtomicBool::new(false), &|| {
                false
            })
            .await
            .unwrap();
            assert!(matches!(reply.await, Ok(Ok(_))));
        }

        // A failure on the next page cannot undo the first batch or evict
        // unseen manifests. A complete retry can reclaim vanished names.
        let (tx, mut rx) = mpsc::channel(names.len());
        // Pad the batch with the primary, which is skipped without storage I/O.
        let mut batch = vec![config.namespace.name.clone(); MAX_NAMESPACES - 1];
        batch.push(names[0].to_owned());
        let pages = futures::stream::iter([
            Ok(NamespacePage {
                names: batch,
                last: false,
            }),
            Err(StorageError::StorageUnavailable),
        ]);
        assert!(pass(&config, &tx, &mut cyclic, pages).await.is_err());
        assert_eq!(rx.try_recv().unwrap().namespace, names[0]);
        assert_eq!(cyclic.entries.len(), MANIFEST_CACHE_MAX);
        pass(
            &config,
            &tx,
            &mut cyclic,
            sweep_namespace_pages(&config).unwrap(),
        )
        .await
        .unwrap();
        for name in names {
            assert_eq!(rx.try_recv().unwrap().namespace, name);
            assert!(cyclic.entries.contains_key(name));
        }
        assert_eq!(cyclic.entries.len(), names.len());

        let (tx, mut rx) = mpsc::channel(1);
        let task = tokio::spawn(run(config.clone(), tx));
        let mut seen = Vec::new();
        for _ in names {
            let found = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
                .await
                .expect("sweep found all due namespaces")
                .unwrap();
            seen.push(found.namespace);
        }
        assert_eq!(seen, names);
        task.abort();

        std::fs::remove_dir_all(root).unwrap();
    }
}

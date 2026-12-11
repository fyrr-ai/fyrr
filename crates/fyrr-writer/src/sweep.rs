//! The namespaces that nobody writes to: `writer serve` looks for those whose
//! maintenance is due, by reads alone, beside what it does.
use crate::maintenance::{Due, age, due};
use crate::{Result, WriterError};
use chrono::{DateTime, Utc};
use fyrr_core::config::{Config, is_namespace_name};
use fyrr_core::limits::{Json, VERSION_GRACE, json_len};
use fyrr_core::publication::{ContentManifest, PolicyArtifact, ServingHead};
use fyrr_reader::storage::{deployment_root, head_in, list_namespaces, namespace_store};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// A namespace whose maintenance is due.
pub(crate) struct Found {
    pub(crate) namespace: String,
    pub(crate) due: Due,
    /// When its last maintenance was complete.
    pub(crate) completed: Option<DateTime<Utc>>,
}

/// Concurrent namespace looks during one sweep batch.
const CONCURRENCY: usize = 4;
/// Maximum monotonic sleep chunk in production so wall-clock jumps (NTP step
/// or VM resume) are noticed within a minute without polling every second.
const WALL_CLOCK_POLL: std::time::Duration = std::time::Duration::from_secs(60);
/// Poll interval used only in `test-clock` builds when `FYRR_TEST_CLOCK_FILE`
/// is set, where a test can jump wall time without advancing Tokio's monotonic
/// clock.
const TEST_CLOCK_POLL: std::time::Duration = std::time::Duration::from_secs(1);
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

    fn retain_namespaces(&mut self, live: &HashSet<&str>) {
        self.entries.retain(|name, entry| {
            let keep = live.contains(name.as_str());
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

fn test_clock_active() -> bool {
    fyrr_core::clock::PARKS && std::env::var_os("FYRR_TEST_CLOCK_FILE").is_some()
}

fn next_wait(last: DateTime<Utc>, poll_test_clock: bool) -> std::time::Duration {
    let remaining = match age(last) {
        // A clock stepped back leaves `last` in the future: run now.
        None => return std::time::Duration::ZERO,
        Some(elapsed) => VERSION_GRACE.saturating_sub(elapsed),
    };
    if poll_test_clock {
        remaining.min(TEST_CLOCK_POLL)
    } else {
        remaining.min(WALL_CLOCK_POLL)
    }
}

/// Looks at the namespaces of the deployment at the start and then once per `VERSION_GRACE` of
/// the wall clock: nothing is due by age sooner. Scans in small bounded batches of `CONCURRENCY`
/// namespaces so no in-flight storage read stays unpolled while `found.send()` waits on the
/// committer.
pub(crate) async fn run(config: Config, found: mpsc::Sender<Found>) {
    let cache = Mutex::new(ManifestCache::default());
    loop {
        if found.is_closed() {
            return;
        }
        let started = fyrr_core::clock::now();
        pass(&config, &found, &cache).await;
        loop {
            let wait = next_wait(started, test_clock_active());
            if wait.is_zero() {
                break;
            }
            let deadline = tokio::time::Instant::now() + wait;
            tokio::select! {
                () = found.closed() => return,
                () = tokio::time::sleep_until(deadline) => {}
            }
        }
    }
}

/// What cannot be read is looked at again the next time.
#[allow(clippy::print_stderr)]
async fn pass(config: &Config, found: &mpsc::Sender<Found>, cache: &Mutex<ManifestCache>) {
    let names = match list(config).await {
        Ok(names) => names,
        Err(error) => {
            eprintln!(
                "writer_service event=sweep_failed code={}{}",
                error.as_str(),
                error.cause_field()
            );
            return;
        }
    };
    let targets: Vec<String> = names
        .into_iter()
        // The timer of the committer judges the configured namespace.
        .filter(|name| *name != config.namespace.name && is_namespace_name(name))
        .collect();
    {
        let live: HashSet<&str> = targets.iter().map(String::as_str).collect();
        cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain_namespaces(&live);
    }
    let (mut unread, mut unreachable) = (0, 0);
    for chunk in targets.chunks(CONCURRENCY) {
        let results =
            futures::future::join_all(chunk.iter().map(|name| async move {
                look(&crate::write_api::named(config, name), cache).await
            }))
            .await;
        for result in results {
            match result {
                Ok(Look::NotDue) => {}
                Ok(Look::Due(of)) => {
                    if found.send(of).await.is_err() {
                        return;
                    }
                }
                Ok(Look::Unreachable) => unreachable += 1,
                Err(_) => unread += 1,
            }
        }
    }
    if unread > 0 || unreachable > 0 {
        eprintln!("writer_service event=sweep_incomplete unread={unread} rerank={unreachable}");
    }
}

async fn list(config: &Config) -> Result<Vec<String>> {
    let (store, root) = namespace_store(config)?;
    Ok(list_namespaces(store.as_ref(), &deployment_root(&root), &[]).await?)
}

/// Whether maintenance of the namespace of `config` is due, from its head, its
/// served manifest (reused from `cache` while the immutable publication pointer
/// is unchanged), and (when the namespace has attributes or `head.policy`
/// differs from `manifest.policy`) its policy via the immutable artifact cache
/// (1 cold `GET` per policy generation, 0 on subsequent passes while cached).
/// One that is being written is not looked at, nor is one that this process
/// cannot maintain: of connector sources, which it does not know, or of a newer
/// release.
async fn look(config: &Config, cache: &Mutex<ManifestCache>) -> Result<Look> {
    let (store, root) = namespace_store(config)?;
    let Some(head) = head_in(store.as_ref(), &root).await? else {
        return Ok(Look::NotDue);
    };
    look_in(config, store.as_ref(), &root, &head, Some(cache)).await
}

async fn look_in(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &object_store::path::Path,
    head: &ServingHead,
    cache: Option<&Mutex<ManifestCache>>,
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
    let cached = cache.and_then(|cache| {
        cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name, &head.incarnation, &pointer.manifest)
    });
    let manifest = match cached {
        Some(manifest) => manifest,
        None => {
            let read = match crate::commit::rewritable_manifest(store, root, head).await {
                Ok(Some(manifest)) => Arc::new(manifest),
                Ok(None) | Err(WriterError::NewerReleaseRequired) => return Ok(Look::NotDue),
                Err(error) => return Err(error),
            };
            if let Some(cache) = cache {
                cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(
                        name.clone(),
                        head.incarnation.clone(),
                        pointer.manifest.clone(),
                        read.clone(),
                    );
            }
            read
        }
    };
    if manifest.settings.namespace.write_api.is_none() {
        return Ok(Look::NotDue);
    }
    // `manifest.settings` records only already-built `attribute_indexes`, while
    // `head.policy` holds the desired indexes and analyzers from schema changes.
    // Skip the policy read when the namespace has no attributes and its policy
    // pointer matches the served manifest (then `manifest.settings` is exact).
    let settings = if !manifest.settings.namespace.attributes.is_empty()
        || head.policy != manifest.policy
    {
        let policy: std::sync::Arc<PolicyArtifact> =
            fyrr_reader::storage::artifact(config, store, root, &head.incarnation, &head.policy)
                .await?;
        if policy.namespace != *name || policy.generation != head.policy.generation {
            return Err(WriterError::AuthorizationUnavailable);
        }
        if crate::lease::rewritten::<PolicyArtifact>(policy.schema_version).is_err()
            || policy.settings.namespace.write_api.is_none()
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
    use fyrr_reader::storage::optional_head;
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
        let hooked = fyrr_reader::storage::hooked::Hooked::new(store).on_get({
            let gets = gets.clone();
            move |inner, path, options| {
                gets.lock().unwrap().push(path.to_string());
                async move { inner.get_opts(&path, options).await }
            }
        });
        let cache = Mutex::new(ManifestCache::default());
        // Cold manifest cache, warm policy cache (populated by `maintain`): 1 manifest GET, 0 policy GET.
        assert!(matches!(
            look_in(&config, &hooked, &ns_root, &maintained_head, Some(&cache))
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
            look_in(&config, &hooked, &ns_root, &maintained_head, Some(&cache))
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
            look_in(&config, &hooked, &ns_root, &cold_head, Some(&cache))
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
            look_in(&config, &hooked, &ns_root, &cold_head, Some(&cache))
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
        match look(&config, &cache).await.unwrap() {
            Look::Due(found) => assert!(found.due.step, "new attribute index must set due.step"),
            _ => panic!("expected Look::Due for newly enabled attribute index"),
        }

        // Case 3: maintenance builds the index, then a schema change switches its
        // analyzer to English -> sweep::look must detect the stale analyzer.
        crate::maintenance::maintain(&config).await.unwrap();
        assert!(matches!(look(&config, &cache).await.unwrap(), Look::NotDue));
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
        match look(&config, &cache).await.unwrap() {
            Look::Due(found) => assert!(found.due.step, "changed analyzer must set due.step"),
            _ => panic!("expected Look::Due for changed attribute analyzer"),
        }

        std::fs::remove_dir_all(root).unwrap();
    }

    /// `next_wait` sleeps the full remaining `VERSION_GRACE` in production, wakes
    /// immediately on backward clock step or elapsed `VERSION_GRACE`, and caps to
    /// `TEST_CLOCK_POLL` only when polling an external test clock. `sweep::run`
    /// exits promptly when the `found` receiver closes while sleeping, and
    /// `sweep::pass` scans multiple namespaces concurrently in listing order.
    #[tokio::test]
    async fn run_waits_full_grace_exits_on_shutdown_and_scans_ordered() {
        let now = fyrr_core::clock::now();
        let prod = next_wait(now, false);
        assert_eq!(
            prod, WALL_CLOCK_POLL,
            "production wait must cap at WALL_CLOCK_POLL ({WALL_CLOCK_POLL:?}), got {prod:?}"
        );
        assert_eq!(next_wait(now, true), TEST_CLOCK_POLL);
        assert_eq!(
            next_wait(now + chrono::Duration::seconds(60), false),
            std::time::Duration::ZERO
        );
        assert_eq!(
            next_wait(
                now - chrono::Duration::from_std(VERSION_GRACE).unwrap(),
                false
            ),
            std::time::Duration::ZERO
        );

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
            let ns_cfg = crate::write_api::named(&config, name);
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

        let (tx, mut rx) = mpsc::channel(8);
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
        // Dropping receiver cancels the 1-hour sleep immediately.
        drop(rx);
        tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .expect("sweep::run must exit promptly when channel closes")
            .unwrap();

        std::fs::remove_dir_all(root).unwrap();
    }
}

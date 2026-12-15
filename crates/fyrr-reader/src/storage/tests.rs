use super::*;
use fyrr_core::config::Config;
use fyrr_core::limits::digest;
use fyrr_core::parse_contract;
use fyrr_core::publication::GenerationPointer;
use object_store::{
    ObjectStore, ObjectStoreExt,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
    path::Path,
};
use std::sync::Arc;
#[test]
fn ec2_metadata_opt_out_preserves_other_credential_sources() {
    use AmazonS3ConfigKey as Key;
    let cases: &[(&[(AmazonS3ConfigKey, &str)], bool)] = &[
        (&[], true),
        (&[(Key::AccessKeyId, "key")], false),
        (&[(Key::SecretAccessKey, "secret")], false),
        (&[(Key::WebIdentityTokenFile, "/token")], true),
        (&[(Key::RoleArn, "role")], true),
        (
            &[
                (Key::WebIdentityTokenFile, "/token"),
                (Key::RoleArn, "role"),
            ],
            false,
        ),
        (&[(Key::ContainerCredentialsRelativeUri, "/task")], false),
        (
            &[(Key::ContainerCredentialsFullUri, "http://container")],
            true,
        ),
        (&[(Key::ContainerAuthorizationTokenFile, "/token")], true),
        (
            &[
                (Key::ContainerCredentialsFullUri, "http://container"),
                (Key::ContainerAuthorizationTokenFile, "/token"),
            ],
            false,
        ),
        (&[(Key::SkipSignature, "true")], false),
        (&[(Key::SkipSignature, "false")], true),
    ];
    for (options, expected) in cases {
        let mut builder = AmazonS3Builder::new().with_bucket_name("credentials");
        for (key, value) in *options {
            builder = builder.with_config(*key, *value);
        }
        assert_eq!(
            uses_instance_credentials(&builder),
            *expected,
            "{options:?}"
        );
    }
    // A malformed explicit source must retain its configuration error instead
    // of being mistaken for a disabled instance-profile fallback.
    assert!(
        AmazonS3Builder::new()
            .with_bucket_name("credentials")
            .with_access_key_id("key")
            .build()
            .is_err()
    );
}

struct Heads {
    inner: Arc<object_store::memory::InMemory>,
    reads: Arc<std::sync::atomic::AtomicU64>,
    root: Path,
    head: fyrr_core::publication::ServingHead,
}
impl Heads {
    async fn new() -> Self {
        let head: fyrr_core::publication::ServingHead = parse_contract(
            &std::fs::read(crate::repo().join("fixtures/contracts/serving-head/head.json"))
                .unwrap(),
        )
        .unwrap();
        let heads = Self {
            inner: Default::default(),
            reads: Default::default(),
            root: Path::from("namespace"),
            head,
        };
        heads.publish(0).await;
        heads
    }
    /// Publishes the head with its policy generation advanced by `step`.
    async fn publish(&self, step: u64) -> fyrr_core::publication::ServingHead {
        let mut head = self.head.clone();
        head.policy.generation += step;
        self.inner
            .put(
                &self.root.clone().join("head.json"),
                fyrr_core::write_contract(&head).into(),
            )
            .await
            .unwrap();
        head
    }
    /// The store of these heads, which counts its reads.
    fn store(&self) -> Arc<dyn ObjectStore> {
        self.slow(0)
    }
    /// The store of these heads, which answers each read with the object as
    /// it was when the read began, `seconds` later.
    fn slow(&self, seconds: u64) -> Arc<dyn ObjectStore> {
        let reads = self.reads.clone();
        Arc::new(
            hooked::Hooked::new(self.inner.clone()).on_get(move |inner, location, options| {
                reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    let result = inner.get_opts(&location, options).await;
                    if seconds > 0 {
                        tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                    }
                    result
                }
            }),
        )
    }
    fn reads(&self) -> u64 {
        self.reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[tokio::test(start_paused = true)]
async fn authorization_checks_share_one_head_read_per_interval() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let store = heads.store();
    // Concurrent checks that find no head share one read.
    let reads = futures::future::join_all((0..8).map(|_| cache.read(&store, &heads.root))).await;
    let reads: Vec<_> = reads.into_iter().map(Result::unwrap).collect();
    let first = reads[0].clone();
    // Each of them is handed the one head read, as stored.
    for read in &reads {
        assert!(Arc::ptr_eq(read, &first));
        assert_eq!(**read, heads.head);
    }
    assert_eq!(heads.reads(), 1);
    let changed = heads.publish(1).await;
    // Every check is handed the one head held, not a copy of it.
    assert!(Arc::ptr_eq(
        &cache.read(&store, &heads.root).await.unwrap(),
        &first
    ));
    tokio::time::advance(std::time::Duration::from_secs(59)).await;
    assert!(Arc::ptr_eq(
        &cache.read(&store, &heads.root).await.unwrap(),
        &first
    ));
    assert_eq!(heads.reads(), 1);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert_eq!(
        *cache.read(&store, &heads.root).await.unwrap(),
        changed,
        "the published change is seen after one interval"
    );
    assert_eq!(heads.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_zero_interval_reads_the_head_for_every_check() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::ZERO);
    let store = heads.store();
    cache.read(&store, &heads.root).await.unwrap();
    cache.read_fresh(store.as_ref(), &heads.root).await.unwrap();
    // `force_read` does not mutate `latest_incarnation` and still enforces
    // real `max_age` on pure in-memory checks.
    assert!(cache.latest_incarnation().is_none());
    assert!(cache.held_in_memory().is_some());
    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    assert!(cache.held_in_memory().is_none());
    let changed = heads.publish(1).await;
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
    assert_eq!(cache.held_in_memory().as_deref(), Some(&changed));
    assert_eq!(heads.reads(), 3);
}

#[tokio::test(start_paused = true)]
async fn read_strong_coalesces_and_preserves_young_held_copy_on_error() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let store = heads.store();
    let initial = cache.read_fresh(store.as_ref(), &heads.root).await.unwrap();
    assert_eq!(heads.reads(), 1);

    // Concurrent strong reads arriving together coalesce into one storage read
    // and update the held copy on success.
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let updated = heads.publish(1).await;
    let arrived = tokio::time::Instant::now();
    let slow = heads.slow(5);
    let (a, b) = tokio::join!(
        cache.read_strong(&slow, &heads.root, arrived),
        cache.read_strong(&slow, &heads.root, arrived),
    );
    assert_eq!(*a.unwrap(), updated);
    assert_eq!(*b.unwrap(), updated);
    assert_eq!(heads.reads(), 2, "concurrent strong reads share one GET");
    assert_eq!(*cache.held_in_memory().unwrap(), updated);
    assert_ne!(*initial, updated);

    // A failed strong read returns Err to the strong caller WITHOUT clearing
    // the otherwise-young held copy.
    let path = heads.root.clone().join("head.json");
    heads.inner.delete(&path).await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let err = cache
        .read_strong(&store, &heads.root, tokio::time::Instant::now())
        .await
        .unwrap_err();
    assert_eq!(err, StorageError::StorageUnavailable);
    assert_eq!(
        *cache.held_in_memory().unwrap(),
        updated,
        "failed strong read must preserve a young held copy"
    );

    // A failed refresh has no snapshot to contradict the strong read that
    // starts while it is in flight and sees the published keys.
    let keys = fyrr_core::identity::ApiKeysArtifact {
        schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
        keys: Vec::new(),
    };
    let cache = HeadCache::<fyrr_core::identity::ApiKeysArtifact>::with_file(
        std::time::Duration::from_secs(60),
        API_KEYS_FILE,
    );
    let before = heads.reads();
    let (failed, recovered) = tokio::join!(cache.read_fresh(slow.as_ref(), &heads.root), async {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        heads
            .inner
            .put(
                &heads.root.clone().join(API_KEYS_FILE),
                fyrr_core::write_contract(&keys).into(),
            )
            .await
            .unwrap();
        cache
            .read_strong(&slow, &heads.root, tokio::time::Instant::now())
            .await
    });
    assert!(failed.is_err());
    assert_eq!(recovered.as_deref(), Ok(&keys));
    assert_eq!(cache.held_in_memory().as_deref(), Some(&keys));
    assert_eq!(heads.reads() - before, 2);
}

#[tokio::test(start_paused = true)]
async fn a_fresh_head_read_is_what_checks_see_next() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let store = heads.store();
    cache.read(&store, &heads.root).await.unwrap();
    // A version check, a refresh or a generation being opened reads a newer
    // head: requests see it at once, never the older one they held.
    let changed = heads.publish(1).await;
    assert_eq!(
        *cache.read_fresh(store.as_ref(), &heads.root).await.unwrap(),
        changed
    );
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
    assert_eq!(heads.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_older_head_read_never_replaces_a_newer_one() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let store = heads.store();
    // A read that started first finishes last, with the older head.
    let slow = heads.slow(5);
    let older = tokio::spawn({
        let (cache, root) = (cache.clone(), heads.root.clone());
        async move { cache.read_fresh(slow.as_ref(), &root).await }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let changed = heads.publish(1).await;
    assert_eq!(
        *cache.read_fresh(store.as_ref(), &heads.root).await.unwrap(),
        changed
    );
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    assert_eq!(*older.await.unwrap().unwrap(), heads.head);
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);

    // The first GET reaches storage last. A second GET takes its snapshot
    // sooner but delivers it after the first has already observed an update.
    let before =
        hooked::Hooked::new(heads.inner.clone()).on_get(|inner, location, options| async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            inner.get_opts(&location, options).await
        });
    let expires = tokio::time::Instant::now() + cache.max_age;
    let mut first = std::pin::pin!(cache.read_fresh(&before, &heads.root));
    assert!(futures::poll!(&mut first).is_pending());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let slow = heads.slow(5);
    let mut second = std::pin::pin!(cache.read_fresh(slow.as_ref(), &heads.root));
    assert!(futures::poll!(&mut second).is_pending());
    let latest = heads.publish(2).await;
    assert_eq!(*first.await.unwrap(), latest);
    let stale = second.await;
    assert_eq!(*cache.held_in_memory().unwrap(), latest);
    assert_eq!(stale, Err(StorageError::StorageUnavailable));
    tokio::time::sleep_until(expires).await;
    assert!(cache.held_in_memory().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_failed_head_read_is_shared_and_not_kept() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let store = heads.store();
    cache.read(&store, &heads.root).await.unwrap();
    // A fresh read that fails drops the head held before it.
    let path = heads.root.clone().join("head.json");
    heads.inner.delete(&path).await.unwrap();
    assert!(cache.read_fresh(store.as_ref(), &heads.root).await.is_err());
    assert_eq!(heads.reads(), 2);
    // Waiting checks share one failed read; the next check reads again.
    let failed = futures::future::join_all((0..8).map(|_| cache.read(&store, &heads.root))).await;
    assert!(failed.iter().all(Result::is_err));
    assert_eq!(heads.reads(), 3);
    heads.publish(2).await;
    assert!(cache.read(&store, &heads.root).await.is_ok());
    assert_eq!(heads.reads(), 4);
}

#[tokio::test(start_paused = true)]
async fn an_older_read_is_not_held_after_a_newer_read_failed() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let store = heads.store();
    let slow = heads.slow(5);
    // A check shares a slow read that was answered before a publication.
    let older = tokio::spawn({
        let (cache, slow, root) = (cache.clone(), slow.clone(), heads.root.clone());
        async move { cache.read(&slow, &root).await }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    // A newer read succeeds, then one after it fails and drops the head.
    heads.publish(1).await;
    cache.read_fresh(store.as_ref(), &heads.root).await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let path = heads.root.clone().join("head.json");
    heads.inner.delete(&path).await.unwrap();
    assert!(cache.read_fresh(store.as_ref(), &heads.root).await.is_err());
    let changed = heads.publish(1).await;
    // The old read ends: its head is neither returned nor held.
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    assert!(older.await.unwrap().is_err());
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_shared_read_is_never_handed_to_a_later_check() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let slow = heads.slow(5);
    // The only check waiting for a shared read is cancelled; the read ends.
    let abandoned = tokio::spawn({
        let (cache, slow, root) = (cache.clone(), slow.clone(), heads.root.clone());
        async move { cache.read(&slow, &root).await }
    });
    tokio::task::yield_now().await;
    abandoned.abort();
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    tokio::task::yield_now().await;
    assert_eq!(heads.reads(), 1);
    // Much later the held head is gone: a check reads storage again.
    let changed = heads.publish(1).await;
    tokio::time::advance(std::time::Duration::from_secs(3600)).await;
    let store = heads.store();
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
    assert_eq!(heads.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_shared_read_that_outlasts_the_age_limit_is_not_served() {
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let slow = heads.slow(90);
    // A check starts a read that is answered with the head as it is now, but
    // only after 90 s: longer than a head may be used for.
    let first = tokio::spawn({
        let (cache, slow, root) = (cache.clone(), slow.clone(), heads.root.clone());
        async move { cache.read(&slow, &root).await }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    // A revocation is published after the read began; a second check joins it.
    let revoked = heads.publish(1).await;
    let joined = tokio::spawn({
        let (cache, slow, root) = (cache.clone(), slow.clone(), heads.root.clone());
        async move { cache.read(&slow, &root).await }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(80)).await;
    // The read ends with a head older than the limit: neither check gets it.
    for check in [first.await.unwrap(), joined.await.unwrap()] {
        assert_eq!(check, Err(StorageError::AuthorizationUnavailable));
    }
    assert_eq!(heads.reads(), 1);
    // The next check reads again and sees the revocation.
    let store = heads.store();
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), revoked);
    assert_eq!(heads.reads(), 2);
}

#[test]
fn checks_read_the_head_themselves_after_two_version_check_intervals() {
    let config = |reader: &str| {
        fyrr_core::config::parse(&format!(
            "[namespace]\nname='heads'\n[storage]\nuri='s3://heads'\n\
             [embedding]\nendpoint='https://embed.invalid'\n{reader}"
        ))
        .unwrap()
        .config
    };
    let age = |reader: &str| HeadCache::new(&config(reader)).max_age;
    assert_eq!(age(""), std::time::Duration::from_secs(60));
    assert_eq!(
        age("[reader]\nversion_check_interval='5s'"),
        std::time::Duration::from_secs(10)
    );
    // The scheduler checks at least every 30 s whatever the setting.
    assert_eq!(
        age("[reader]\nversion_check_interval='10m'"),
        std::time::Duration::from_secs(60)
    );
}

#[tokio::test]
async fn namespaces_are_listed_in_name_order_within_every_prefix_up_to_the_limit() {
    let store = object_store::memory::InMemory::new();
    let root = Path::from("fyrr");
    for name in ["beta", "alpha-2", "alpha-1", "gamma"] {
        store
            .put(
                &root.clone().join("namespaces").join(name).join("head.json"),
                "{}".into(),
            )
            .await
            .unwrap();
    }
    // An object beside the namespaces is no namespace.
    store
        .put(&root.clone().join("namespaces").join("stray"), "{}".into())
        .await
        .unwrap();
    let list = |prefixes: &'static [&'static str]| {
        let (store, root) = (&store, &root);
        async move { list_namespaces(store, root, prefixes).await }
    };
    assert_eq!(
        list(&[]).await.unwrap(),
        ["alpha-1", "alpha-2", "beta", "gamma"]
    );
    assert_eq!(list(&["alpha"]).await.unwrap(), ["alpha-1", "alpha-2"]);
    // Both prefixes apply: a name outside either is never listed.
    assert_eq!(list(&["alpha", "alpha-2"]).await.unwrap(), ["alpha-2"]);
    assert!(list(&["alpha", "b"]).await.unwrap().is_empty());
    // The limit counts the names that match, not those a prefix leaves out.
    let limit = fyrr_core::limits::listing::MAX_NAMESPACES;
    for i in 0..limit {
        store
            .put(
                &root
                    .clone()
                    .join("namespaces")
                    .join(format!("n{i}"))
                    .join("head.json"),
                "{}".into(),
            )
            .await
            .unwrap();
    }
    assert_eq!(list(&["n"]).await.unwrap().len(), limit);
    assert_eq!(
        list(&[]).await.unwrap_err(),
        StorageError::TooManyNamespaces
    );
}

/// fyrr takes the prefix of an S3 `storage.uri` as `object_store` spells it;
/// Lance takes the path of the dataset's URI as `url` parses it and
/// `object_store` decodes it (`ObjectStoreProvider::extract_path`). The
/// configuration accepts exactly the prefixes both read as the same key; its
/// pattern copies the rules of both crates, and either can change them.
#[test]
fn the_configuration_accepts_an_s3_prefix_both_parsers_read_alike() {
    let mut segments: Vec<String> = (0..=0x7f_u8)
        .map(char::from)
        .flat_map(|c| {
            [
                format!("{c}"),
                format!("{c}x"),
                format!("x{c}"),
                format!("x{c}x"),
            ]
        })
        .collect();
    for segment in [
        "", ".", "..", "...", "....", ".x", "x.", "..x", "x..", ". ", " .", "x/", "/x", "x//x",
        "%", "%2", "%2e", "%2E%2e", ".%2e", "%2f", "%41", "%20", "%zz", "%25", "%ff", "%C5%BE",
        "ü", "xžx", "中文", "e\u{301}", "\u{a0}", "\u{85}", "\u{feff}", "\u{ff0f}", "😀",
    ] {
        segments.push(segment.to_owned());
    }
    let mut loaded = fyrr_core::config::parse(concat!(
        "[namespace]\nname='acme'\n",
        "[storage]\nuri='s3://prefixes'\n",
        "[embedding]\nendpoint='https://embed.invalid'\n",
    ))
    .unwrap();
    let mut wrong = Vec::new();
    for segment in &segments {
        for prefix in [
            segment.clone(),
            format!("{segment}/x"),
            format!("x/{segment}"),
            format!("x/{segment}/x"),
            format!("{segment}/"),
            format!("{segment}//"),
            format!("x/{segment}///"),
        ] {
            loaded.config.storage.uri = format!("s3://prefixes/{prefix}");
            let accepts = !loaded
                .validate()
                .iter()
                .any(|issue| issue.to_string().starts_with("error: storage.uri"));
            let ours = Path::from(prefix.as_str())
                .join("namespaces")
                .join("acme")
                .join("dataset.lance");
            let lances = url::Url::parse(&dataset_uri(&loaded.config))
                .ok()
                .and_then(|uri| Path::from_url_path(uri.path()).ok());
            if accepts != (lances.as_ref() == Some(&ours)) {
                wrong.push(format!(
                    "{prefix:?}: accepts {accepts}, {ours:?}, {lances:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A call on a runtime other than the one `hold_stores` names keeps no S3
/// store, as no call of the reader does, which opens a namespace on one
/// runtime and serves it on another: each builds its own, so no connection
/// outlives the runtime that drives it.
#[tokio::test]
async fn a_process_that_does_not_hold_stores_keeps_none() {
    let config = fyrr_core::config::parse(concat!(
        "[namespace]\nname='unheld'\n",
        "[storage]\nuri='s3://unheld'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n",
        "[embedding]\nendpoint='https://embed.invalid'\n",
    ))
    .unwrap()
    .config;
    for _ in 0..2 {
        namespace_store(&config).unwrap();
    }
    assert!(
        !STORES
            .lock()
            .unwrap()
            .iter()
            .any(|(inputs, ..)| inputs.bucket == "unheld")
    );
}

/// A held store serves the runtime that `hold_stores` names, for the same
/// inputs, until it is older than its age limit; any other runtime builds its
/// own; and a slower build held after it does not replace it. The store of
/// unopened namespaces is held apart, per runtime. One test: a process names
/// one runtime.
#[cfg(feature = "writer-support")]
#[test]
fn a_held_store_serves_its_runtime_until_its_age_and_is_not_replaced() {
    use std::sync::atomic::Ordering;
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    };
    let (holding, other) = (runtime(), runtime());
    hold_stores(holding.handle().id());
    let config = fyrr_core::config::parse(
        "[namespace]\nname='held'\n[storage]\nuri='s3://held'\n\
         endpoint='http://127.0.0.1:9'\nallow_http=true\n\
         [embedding]\nendpoint='https://embed.invalid'\n",
    )
    .unwrap()
    .config;
    let store = |on: &tokio::runtime::Runtime| on.block_on(async { s3_store(&config).unwrap().0 });
    let first = store(&holding);
    assert!(
        Arc::ptr_eq(&first, &store(&holding)),
        "reused on its runtime"
    );
    assert!(
        !Arc::ptr_eq(&first, &store(&other)),
        "another runtime builds its own"
    );

    // Reads of unopened namespaces keep one store per runtime, not the
    // process's: on a runtime that holds none too, and an open there builds its own.
    let unopened = |on: &tokio::runtime::Runtime| {
        on.block_on(async {
            let holder = Holder::Unopened(tokio::runtime::Handle::current().id());
            unopened_store(&config).unwrap();
            let held: Vec<_> = STORES
                .lock()
                .unwrap()
                .iter()
                .filter(|(inputs, .., by)| inputs.bucket == "held" && *by == holder)
                .map(|(_, built, ..)| built.clone())
                .collect();
            assert_eq!(held.len(), 1, "one store per runtime");
            held[0].clone()
        })
    };
    let on_other = unopened(&other);
    assert!(
        Arc::ptr_eq(&on_other, &unopened(&other)),
        "reused on its runtime"
    );
    assert!(
        !Arc::ptr_eq(&on_other, &store(&other)),
        "an open builds its own"
    );
    let on_holding = unopened(&holding);
    assert!(!Arc::ptr_eq(&on_holding, &on_other), "per runtime");
    assert!(
        !Arc::ptr_eq(&on_holding, &first),
        "apart from the process's"
    );
    assert!(
        Arc::ptr_eq(&first, &store(&holding)),
        "the process's still held"
    );

    // A build that started before the held one, held after it, is let go.
    let held = STORES
        .lock()
        .unwrap()
        .iter()
        .find(|(inputs, ..)| inputs.bucket == "held")
        .map(|(inputs, ..)| StoreInputs {
            bucket: inputs.bucket.clone(),
            options: inputs.options.clone(),
            env: inputs.env.clone(),
        })
        .unwrap();
    let slower = Arc::new((*first).clone());
    let kept = hold_store(Holder::Process, held, slower, store_clock()).unwrap();
    assert!(
        Arc::ptr_eq(&first, &kept),
        "a slower build replaced a held store"
    );

    // At its age limit the store is built again, and the new one is held.
    STORE_CLOCK_SKEW.store(STORE_MAX_AGE.as_secs(), Ordering::Relaxed);
    let renewed = store(&holding);
    STORE_CLOCK_SKEW.store(0, Ordering::Relaxed);
    assert!(!Arc::ptr_eq(&first, &renewed), "an expired store served");
    STORE_CLOCK_SKEW.store(STORE_MAX_AGE.as_secs(), Ordering::Relaxed);
    assert!(
        Arc::ptr_eq(&renewed, &store(&holding)),
        "the new store is held"
    );
    STORE_CLOCK_SKEW.store(0, Ordering::Relaxed);
}

/// An API key acting in another namespace is hashed as that namespace's own
/// configuration hashes it, not as the configured one, and that is the
/// subject a caller authenticates as there.
#[test]
fn an_api_key_is_hashed_in_the_namespace_it_acts_in() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='first'\n[storage]\nuri='s3://bucket'\n\
         [embedding]\nendpoint='https://embed.invalid'\n\
         [identity]\nhashing_key={env='PATH'}\n",
    )
    .unwrap()
    .config;
    let secret = format!("{}{}", fyrr_core::config::API_KEY_PREFIX, "a".repeat(43));
    let mut other = config.clone();
    other.namespace.name = "second".into();
    let elsewhere = api_key_subject_in(&config, "second", &secret).unwrap();
    #[cfg(feature = "writer-support")]
    {
        assert_eq!(elsewhere, api_key_subject(&other, &secret).unwrap());
        assert_ne!(elsewhere, api_key_subject(&config, &secret).unwrap());
    }
    #[cfg(not(feature = "writer-support"))]
    {
        assert_eq!(
            elsewhere,
            api_key_subject_in(&other, &other.namespace.name, &secret).unwrap()
        );
        assert_ne!(
            elsewhere,
            api_key_subject_in(&config, &config.namespace.name, &secret).unwrap()
        );
    }
    assert_eq!(
        crate::auth::api_key(&config, "second", &secret)
            .unwrap()
            .key,
        elsewhere
    );
}

/// A configuration of namespace `held` at `uri`, and at `endpoint` if given.
fn located(uri: &str, endpoint: Option<&str>) -> Config {
    let endpoint = endpoint.map_or(String::new(), |endpoint| format!("endpoint='{endpoint}'\n"));
    fyrr_core::config::parse(&format!(
        "[namespace]\nname='held'\n[storage]\nuri='{uri}'\n{endpoint}\
         [embedding]\nendpoint='http://127.0.0.1:9/v1'\n"
    ))
    .unwrap()
    .config
}

/// An artifact is read once per namespace incarnation, object and digest: the
/// same names in a namespace deleted and created again are read anew.
#[tokio::test]
async fn an_artifact_is_held_for_its_incarnation_and_digest_only() {
    use fyrr_core::publication::PolicyArtifact;
    use object_store::ObjectStoreExt;
    let config = &located("s3://held-artifact", None);
    let store = object_store::memory::InMemory::new();
    let root = Path::from("namespaces/held-artifact");
    let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    let bytes = fyrr_core::write_contract(&policy);
    let pointer = GenerationPointer {
        generation: policy.generation,
        object: format!("policy/{}-held.json", policy.generation),
        digest: digest(&bytes),
    };
    let path = Path::from(format!("{root}/{}", pointer.object));
    store.put(&path, bytes.into()).await.unwrap();
    let first = artifact::<PolicyArtifact>(config, &store, &root, "first", &pointer)
        .await
        .unwrap();
    store.delete(&path).await.unwrap();
    // Held: no read of the object, which is gone.
    let again = artifact::<PolicyArtifact>(config, &store, &root, "first", &pointer)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    // The same names, another incarnation: read, and gone.
    assert_eq!(
        artifact::<PolicyArtifact>(config, &store, &root, "second", &pointer)
            .await
            .unwrap_err(),
        StorageError::StorageUnavailable
    );
    // Another digest of the same object is read too.
    let mut other = pointer.clone();
    other.digest = digest(b"another");
    assert_eq!(
        artifact::<PolicyArtifact>(config, &store, &root, "first", &other)
            .await
            .unwrap_err(),
        StorageError::StorageUnavailable
    );
}

/// What one store holds is not served for another of the same names: a bucket
/// with the same prefix reads its own.
#[tokio::test]
async fn an_artifact_held_of_one_store_is_not_served_for_another() {
    use fyrr_core::publication::PolicyArtifact;
    use object_store::ObjectStoreExt;
    let (held_at, other_at) = (
        located("s3://two-stores-held", None),
        located("s3://two-stores-other", None),
    );
    let held = object_store::memory::InMemory::new();
    let other_root = std::env::temp_dir().join(format!(
        "fyrr-other-store-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&other_root).unwrap();
    let other = object_store::local::LocalFileSystem::new_with_prefix(&other_root).unwrap();
    let root = Path::from("namespaces/two-stores");
    let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    let bytes = fyrr_core::write_contract(&policy);
    let pointer = GenerationPointer {
        generation: policy.generation,
        object: format!("policy/{}-two-stores.json", policy.generation),
        digest: digest(&bytes),
    };
    held.put(
        &Path::from(format!("{root}/{}", pointer.object)),
        bytes.into(),
    )
    .await
    .unwrap();
    artifact::<PolicyArtifact>(&held_at, &held, &root, "same", &pointer)
        .await
        .unwrap();
    // The other store has no such object.
    assert_eq!(
        artifact::<PolicyArtifact>(&other_at, &other, &root, "same", &pointer)
            .await
            .unwrap_err(),
        StorageError::StorageUnavailable
    );
    std::fs::remove_dir_all(other_root).unwrap();
}

/// Stores name themselves alike where they differ: an S3 store names only its
/// bucket, and the mirror a constant. What is held is keyed by the location
/// the configuration gives, which tells them apart.
#[test]
fn artifacts_are_keyed_by_the_configured_location() {
    use fyrr_core::publication::PolicyArtifact;
    use lance_io::object_store::WrappingObjectStore;
    let pointer = GenerationPointer {
        generation: 1,
        object: "policy/1.json".into(),
        digest: digest(b"policy"),
    };
    let key = |config: &Config| {
        let location = location_in(config, &|_: &str| None, Vec::new()).unwrap();
        ArtifactKey::of::<PolicyArtifact>(location, &Path::from("ns"), "i", &pointer)
    };
    // Two endpoints, one bucket.
    let s3 = |endpoint: &str| {
        object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("bucket")
            .with_region("us-east-1")
            .with_endpoint(endpoint)
            .build()
            .unwrap()
    };
    let (a, b) = (
        located("s3://bucket/prefix", Some("https://a.example")),
        located("s3://bucket/prefix", Some("https://b.example")),
    );
    assert_eq!(
        s3("https://a.example").to_string(),
        s3("https://b.example").to_string()
    );
    assert!(key(&a) != key(&b));
    // Two buckets behind the mirror.
    let directory = std::env::temp_dir().join(format!(
        "fyrr-located-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ));
    let mirror = crate::mirror::MirrorStore::new(directory.clone(), 1024 * 1024).unwrap();
    let (one, two) = (
        mirror.wrap("control", Arc::new(object_store::memory::InMemory::new())),
        mirror.wrap("control", Arc::new(object_store::memory::InMemory::new())),
    );
    assert_eq!(one.to_string(), two.to_string());
    assert!(key(&located("s3://one/prefix", None)) != key(&located("s3://two/prefix", None)));
    // The same location is one key.
    assert!(key(&a) == key(&located("s3://bucket/prefix", Some("https://a.example"))));
    std::fs::remove_dir_all(directory).ok();
}

/// The location is what the store client resolves, after the environment: an
/// `AWS_ENDPOINT_URL_S3` the client prefers to the configured endpoint, and the
/// account it signs as, which on a shared endpoint can select another bucket.
/// The account is digested, never named.
#[test]
fn a_location_is_the_target_and_account_the_store_client_resolves() {
    let config = located("s3://bucket/prefix", Some("https://a.example"));
    let at = |config: &Config, env: &dyn fyrr_core::config::Environment, aws: &[(&str, &str)]| {
        let aws = aws
            .iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        location_in(config, env, aws).unwrap()
    };
    let none = |_: &str| None;
    let plain = at(&config, &none, &[]);
    assert_eq!(plain, at(&config, &none, &[]));
    assert_ne!(
        plain,
        at(
            &config,
            &none,
            &[("AWS_ENDPOINT_URL_S3", "https://b.example")]
        ),
        "the endpoint the client prefers"
    );
    let signed = |id: &str, secret: &str| {
        at(
            &config,
            &none,
            &[("AWS_ACCESS_KEY_ID", id), ("AWS_SECRET_ACCESS_KEY", secret)],
        )
    };
    let (one, two) = (
        signed("AKIAKEYONE", "secret-one"),
        signed("AKIAKEYTWO", "secret-two"),
    );
    assert_ne!(one, two, "two accounts on one endpoint");
    assert_ne!(one, plain);
    // Static keys of the configuration, resolved from its environment.
    let keyed = fyrr_core::config::parse(
        "[namespace]\nname='held'\n[storage]\nuri='s3://bucket/prefix'\n\
         endpoint='https://a.example'\naccess_key_id={ env = 'KEY_ID' }\n\
         secret_access_key={ env = 'KEY_SECRET' }\n\
         [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
    )
    .unwrap()
    .config;
    let account = |id: &'static str| {
        move |name: &str| {
            Some(match name {
                "KEY_ID" => id.to_owned(),
                _ => "configured-secret".to_owned(),
            })
        }
    };
    let (three, four) = (
        at(&keyed, &account("AKIAKEYTHREE"), &[]),
        at(&keyed, &account("AKIAKEYFOUR"), &[]),
    );
    assert_ne!(three, four);
    for location in [&one, &two, &three, &four] {
        for raw in ["AKIAKEY", "secret-", "configured-secret"] {
            assert!(!location.contains(raw), "{location}");
        }
    }
    // A local store is its root directory.
    assert_ne!(
        at(&located("file:///srv/one", None), &none, &[]),
        at(&located("file:///srv/two", None), &none, &[])
    );
}

/// The location of an S3 namespace whose endpoint carries a password, with
/// these `AWS_` variables.
fn s3_location(aws: &[(&str, &str)]) -> String {
    let config = located(
        "s3://bucket/prefix",
        Some("https://user:pass-word@a.example"),
    );
    let aws = aws
        .iter()
        .map(|(key, value)| (key.into(), value.into()))
        .collect();
    location_in(&config, &|_: &str| None, aws).unwrap()
}

/// The location keeps no input: no key, secret, password or path.
fn keeps_none(location: &str) {
    for raw in [
        "AKIAKEY",
        "secret-one",
        "pass-word",
        "proxy-pass",
        "/var/run",
    ] {
        assert!(!location.contains(raw), "{location}");
    }
}

/// Signed and anonymous access with one static key, two container
/// authorization tokens, and a proxy: each pair is two locations, and neither
/// keeps an input.
#[test]
fn another_signature_token_or_proxy_is_another_location() {
    let key = [
        ("AWS_ACCESS_KEY_ID", "AKIAKEYONE"),
        ("AWS_SECRET_ACCESS_KEY", "secret-one"),
    ];
    let token = |file| {
        [
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "http://169.254.170.23/v1/credentials",
            ),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", file),
        ]
    };
    let proxy = [(
        "AWS_PROXY_URL",
        "http://proxy-user:proxy-pass@proxy.example:3128",
    )];
    for (case, one, other) in [
        (
            "anonymous",
            &key[..],
            &[key[0], key[1], ("AWS_SKIP_SIGNATURE", "true")][..],
        ),
        (
            "container token",
            &token("/var/run/one")[..],
            &token("/var/run/two")[..],
        ),
        ("proxy", &[][..], &proxy[..]),
    ] {
        let (one, other) = (s3_location(one), s3_location(other));
        assert_ne!(one, other, "{case}");
        keeps_none(&one);
        keeps_none(&other);
    }
}

/// The location of a namespace is computed once per configuration (#1072): an
/// equal configuration gets it without reading the environment again, and
/// another namespace or other storage settings are computed anew.
#[test]
fn a_namespace_location_is_computed_once_per_configuration() {
    let config = |name: &str, endpoint: &str| {
        fyrr_core::config::parse(&format!(
            "[namespace]\nname='{name}'\n[storage]\nuri='s3://located-once'\n\
             endpoint='{endpoint}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n"
        ))
        .unwrap()
        .config
    };
    let computed = || super::stores::LOCATIONS_COMPUTED.with(std::cell::Cell::get);
    let before = computed();
    let first = namespace_location(&config("located-once", "https://one.example")).unwrap();
    let again = namespace_location(&config("located-once", "https://one.example")).unwrap();
    assert_eq!(first, again);
    assert_eq!(
        computed() - before,
        1,
        "an equal configuration was computed again"
    );
    let moved = namespace_location(&config("located-once", "https://two.example")).unwrap();
    let other = namespace_location(&config("located-twice", "https://one.example")).unwrap();
    assert_eq!(computed() - before, 3);
    assert_ne!(first, moved);
    assert_ne!(first, other);
}

/// A root that is no UTF-8 is keyed by its bytes.
#[test]
fn a_root_that_is_no_utf8_has_a_location() {
    let none = |_: &str| None;
    let at = |uri| location_in(&located(uri, None), &none, Vec::new()).unwrap();
    assert_ne!(at("file:///srv/%FF"), at("file:///srv/%FE"));
}

/// The proxy variables the store's HTTP client reads are among its inputs,
/// beside the `AWS_` ones; others are not.
#[test]
fn the_proxy_variables_are_inputs_of_the_store_client() {
    let vars = [
        "PATH",
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
        "AWS_REGION",
        "HOME",
    ]
    .map(|name| (name.into(), "value".into()));
    let kept: Vec<String> = client_variables(vars.into_iter())
        .into_iter()
        .map(|(name, _)| name.into_string().unwrap())
        .collect();
    assert_eq!(
        kept,
        [
            "ALL_PROXY",
            "AWS_REGION",
            "HTTPS_PROXY",
            "HTTP_PROXY",
            "NO_PROXY",
            "all_proxy",
            "http_proxy",
            "https_proxy",
            "no_proxy",
        ]
    );
    // A proxy variable is not given to the S3 builder, which reads `AWS_` ones.
    let inputs = StoreInputs {
        bucket: "bucket".into(),
        options: Default::default(),
        env: vec![("HTTPS_PROXY".into(), "http://proxy.example:3128".into())],
    };
    assert!(s3_builder(&inputs).is_ok());
}

/// The key of an S3 store is the digest of its inputs: each field of
/// `StoreInputs` changes it, and the location follows it.
#[test]
fn the_location_is_bound_to_the_store_inputs() {
    let inputs = StoreInputs {
        bucket: "bucket".into(),
        options: [("aws_region".to_owned(), "eu-central-1".to_owned())].into(),
        env: vec![("AWS_PROFILE".into(), "one".into())],
    };
    let base = inputs.digest();
    let mut bucket = inputs.clone();
    bucket.bucket = "other".into();
    let mut options = inputs.clone();
    options.options.insert("allow_http".into(), "true".into());
    let mut env = inputs.clone();
    env.env
        .push(("HTTPS_PROXY".into(), "http://proxy.example".into()));
    for changed in [bucket, options, env] {
        assert_ne!(base, changed.digest());
    }
    // The location of a configuration is that of its store inputs.
    let config = located("s3://bucket/prefix", None);
    let none = |_: &str| None;
    let at = |aws: Vec<(std::ffi::OsString, std::ffi::OsString)>| {
        (
            location_in(&config, &none, aws.clone()).unwrap(),
            s3_inputs(&config, &none, aws).unwrap().digest(),
        )
    };
    let (one, one_inputs) = at(Vec::new());
    let (two, two_inputs) = at(vec![("HTTPS_PROXY".into(), "http://proxy.example".into())]);
    assert_ne!(one_inputs, two_inputs);
    assert_ne!(one, two);
}

/// Two namespaces of one store are two locations.
#[test]
fn the_namespace_is_part_of_the_location() {
    let none = |_: &str| None;
    let named = |name: &str| {
        let mut config = located("s3://bucket/prefix", None);
        config.namespace.name = name.into();
        location_in(&config, &none, Vec::new()).unwrap()
    };
    assert_ne!(named("one"), named("two"));
}

/// What is held is bounded: two generations of a kind of a namespace, one too
/// large is not held, and the total within its count and bytes.
#[test]
fn held_artifacts_are_bounded() {
    let entry = |root: &str, object: &str| ArtifactKey {
        kind: std::any::TypeId::of::<u8>(),
        location: "location".into(),
        root: root.into(),
        incarnation: "i".into(),
        object: object.into(),
        digest: "d".into(),
    };
    let value = || Arc::new(0u8) as Arc<dyn std::any::Any + Send + Sync>;
    let mut held = HeldArtifacts::default();
    for object in ["one", "two", "three"] {
        hold_in(&mut held, entry("ns", object), 1, value());
    }
    let objects: Vec<_> = held.iter().map(|(key, ..)| key.object.as_str()).collect();
    assert_eq!(objects, ["two", "three"]);
    assert_eq!(held.total_bytes(), 2);
    hold_in(
        &mut held,
        entry("large", "x"),
        ARTIFACT_BYTES_KEPT + 1,
        value(),
    );
    assert_eq!(held.len(), 2);
    for at in 0..ARTIFACTS_MAX + 10 {
        hold_in(&mut held, entry(&format!("ns-{at}"), "x"), 1, value());
    }
    assert_eq!(held.len(), ARTIFACTS_MAX);
    for at in 0..4 {
        hold_in(
            &mut held,
            entry(&format!("big-{at}"), "x"),
            ARTIFACT_BYTES_KEPT,
            value(),
        );
    }
    let bytes: u64 = held.iter().map(|(_, size, _)| size).sum();
    assert_eq!(held.total_bytes(), bytes);
    assert!(bytes <= ARTIFACT_BYTES_MAX, "{bytes}");
}

/// Each GET of a store: whether it was a HEAD, and its `If-None-Match`.
#[cfg(feature = "writer-support")]
type Gets = Arc<std::sync::Mutex<Vec<(bool, Option<String>)>>>;

/// A store whose e-tag is a digest of the bytes, as S3's MD5 e-tag of a plain
/// upload is: the same bytes written again have the same e-tag. It answers
/// `If-None-Match` unless `ignores`, and records the condition of every GET.
#[cfg(feature = "writer-support")]
fn content_tagged(ignores: bool) -> (Arc<dyn ObjectStore>, Gets) {
    let gets = Gets::default();
    let store = hooked::Hooked::new(Arc::new(object_store::memory::InMemory::new())).on_get({
        let gets = gets.clone();
        move |inner, location, options| {
            (gets.lock().unwrap()).push((options.head, options.if_none_match.clone()));
            async move {
                use futures::StreamExt;
                let result = inner.get(&location).await?;
                let mut meta = result.meta.clone();
                let bytes = result.bytes().await?;
                meta.e_tag = Some(format!("\"{}\"", digest(&bytes)));
                if !ignores {
                    options.check_preconditions(&meta)?;
                }
                Ok(object_store::GetResult {
                    range: 0..bytes.len() as u64,
                    payload: object_store::GetResultPayload::Stream(
                        futures::stream::once(async move { Ok(bytes) }).boxed(),
                    ),
                    meta,
                    attributes: Default::default(),
                    extensions: Default::default(),
                })
            }
        }
    });
    (Arc::new(store), gets)
}

/// A held body is read again in one GET, never a HEAD, conditional on the
/// e-tag of the response that carried it: storage's answer, not a listing's,
/// decides whether the held body is still what is stored.
#[cfg(feature = "writer-support")]
#[tokio::test]
async fn a_held_object_is_read_again_in_one_get_keyed_by_the_e_tag_of_its_read() {
    use fyrr_core::publication::ServingHead;
    let base: ServingHead = parse_contract(
        &std::fs::read(crate::repo().join("fixtures/contracts/serving-head/head.json")).unwrap(),
    )
    .unwrap();
    let version = |n: u64| {
        let mut head = base.clone();
        head.identity.generation = n;
        head
    };
    let path = Path::from("held/head.json");
    let write = async |store: &dyn ObjectStore, n: u64| {
        store
            .put(&path, fyrr_core::write_contract(&version(n)).into())
            .await
            .unwrap();
    };
    let generation = |held: &Held<ServingHead>| held.value.identity.generation;
    for ignores in [false, true] {
        let (store, gets) = content_tagged(ignores);
        let store = store.as_ref();
        write(store, 1).await;
        let mut held = Held::<ServingHead>::read(store, &path).await.unwrap();
        let first = held.e_tag.clone();
        assert!(first.is_some());
        assert_eq!(generation(&held), 1);
        // Unchanged: storage answers 304 and the held body stays, or a store that
        // ignores the condition answers with the same object.
        held.again(store, &path).await.unwrap();
        assert_eq!((generation(&held), &held.e_tag), (1, &first));
        // Replaced: the new body and its e-tag.
        write(store, 2).await;
        held.again(store, &path).await.unwrap();
        assert_eq!(generation(&held), 2);
        assert_ne!(held.e_tag, first);
        // Replaced, then back to the bytes read: the same e-tag, and the same body.
        let second = held.e_tag.clone();
        write(store, 3).await;
        write(store, 2).await;
        held.again(store, &path).await.unwrap();
        assert_eq!((generation(&held), &held.e_tag), (2, &second));
        // Deleted and created again under the same key with other bytes.
        store.delete(&path).await.unwrap();
        write(store, 4).await;
        held.again(store, &path).await.unwrap();
        assert_eq!(generation(&held), 4);
        // Deleted: it fails as a plain GET does.
        store.delete(&path).await.unwrap();
        assert_eq!(
            held.again(store, &path).await,
            Err(StorageError::StorageUnavailable)
        );
        assert_eq!(generation(&held), 4, "a failed read keeps what was held");
        // Without an e-tag, a plain GET.
        write(store, 5).await;
        let mut untagged = Held {
            value: version(1),
            e_tag: None,
        };
        untagged.again(store, &path).await.unwrap();
        assert_eq!(generation(&untagged), 5);
        assert!(untagged.e_tag.is_some());
        // One request a read, never a HEAD; each conditional on the e-tag of the
        // read before it, the first and the untagged one on none.
        let gets = gets.lock().unwrap().clone();
        let tag = |n: u64| {
            Some(format!(
                "\"{}\"",
                digest(&fyrr_core::write_contract(&version(n)))
            ))
        };
        assert_eq!(
            gets,
            [
                (false, None),
                (false, tag(1)),
                (false, tag(1)),
                (false, tag(2)),
                (false, tag(2)),
                (false, tag(4)),
                (false, None),
            ],
            "ignores: {ignores}"
        );
    }
}

/// A listing shows the object a body was read from only by the e-tag of that
/// read: not by its time, size or version, and never without an e-tag.
#[cfg(feature = "writer-support")]
#[test]
fn a_listing_shows_the_read_object_only_by_its_e_tag() {
    let listed = |e_tag: Option<&str>| object_store::ObjectMeta {
        location: Path::from("held/head.json"),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 1,
        e_tag: e_tag.map(Into::into),
        version: Some("v".into()),
    };
    let held = |e_tag: Option<&str>| Held {
        value: (),
        e_tag: e_tag.map(Into::into),
    };
    assert!(held(Some("a")).listed_as(&listed(Some("a"))));
    let mut later = listed(Some("a"));
    later.last_modified = chrono::DateTime::UNIX_EPOCH + chrono::TimeDelta::seconds(1);
    later.size = 2;
    later.version = None;
    assert!(held(Some("a")).listed_as(&later));
    assert!(!held(Some("a")).listed_as(&listed(Some("b"))));
    assert!(!held(Some("a")).listed_as(&listed(None)));
    assert!(!held(None).listed_as(&listed(None)));
    assert!(!held(None).listed_as(&listed(Some("a"))));
}

/// A read whose caller gives up after its GET, while the bytes are hashed and
/// parsed, leaves the artifact held, as on main: the next read of it makes no
/// request (review of #953).
#[tokio::test]
async fn a_read_given_up_after_its_get_is_held() {
    use fyrr_core::publication::PolicyArtifact;
    use object_store::ObjectStoreExt;
    let config = &located("s3://given-up", None);
    let store = object_store::memory::InMemory::new();
    let root = Path::from("namespaces/given-up");
    let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    let bytes = fyrr_core::write_contract(&policy);
    let pointer = GenerationPointer {
        generation: policy.generation,
        object: format!("policy/{}-given-up.json", policy.generation),
        digest: digest(&bytes),
    };
    let path = Path::from(format!("{root}/{}", pointer.object));
    store.put(&path, bytes.into()).await.unwrap();
    {
        // The in-memory GET answers at once: the first poll reaches the
        // parse, and the caller gives up there.
        let read = artifact::<PolicyArtifact>(config, &store, &root, "given-up", &pointer);
        tokio::pin!(read);
        let _ = futures::poll!(&mut read);
    }
    // The parse finishes without its caller, off the runtime. A read from a
    // store that holds nothing answers only once the artifact is held.
    let empty = object_store::memory::InMemory::new();
    crate::test_support::wait_until_async(
        "the parse the caller gave up holds the artifact",
        std::time::Duration::from_secs(30),
        std::time::Duration::from_millis(5),
        async || artifact::<PolicyArtifact>(config, &empty, &root, "given-up", &pointer).await,
    )
    .await;
    store.delete(&path).await.unwrap();
    artifact::<PolicyArtifact>(config, &store, &root, "given-up", &pointer)
        .await
        .expect("held by the read given up");
}

/// Concurrent misses for the same artifact share one storage GET; cancelling
/// the leader lets a waiter take over, and errors are never cached.
#[tokio::test]
async fn concurrent_artifact_misses_coalesce_and_recover_from_leader_cancel() {
    use fyrr_core::publication::PolicyArtifact;
    use object_store::ObjectStoreExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let config = &located("s3://single-flight", None);
    let inner = Arc::new(object_store::memory::InMemory::new());
    let root = Path::from("namespaces/single-flight");
    let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    let bytes = fyrr_core::write_contract(&policy);
    let pointer = |suffix: &str| GenerationPointer {
        generation: policy.generation,
        object: format!("policy/{}-{suffix}.json", policy.generation),
        digest: digest(&bytes),
    };

    let gets = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let store: Arc<dyn ObjectStore> = Arc::new(hooked::Hooked::new(inner.clone()).on_get({
        let (gets, entered, release) = (gets.clone(), entered.clone(), release.clone());
        move |backing, location, options| {
            gets.fetch_add(1, Ordering::SeqCst);
            let (entered, release) = (entered.clone(), release.clone());
            async move {
                entered.notify_one();
                release.notified().await;
                backing.get_opts(&location, options).await
            }
        }
    }));

    // 1. Concurrent misses coalesce into one storage GET and share the Arc.
    let shared = pointer("coalesced");
    inner
        .put(
            &Path::from(format!("{root}/{}", shared.object)),
            bytes.clone().into(),
        )
        .await
        .unwrap();
    let mut read_a = false;
    let mut read_b = false;
    let (first, second) = tokio::join!(
        artifact_for::<PolicyArtifact>(config, store.as_ref(), &root, "sf", &shared, &mut read_a),
        async {
            entered.notified().await;
            let waiter = tokio::spawn({
                let (config, store, root, shared) =
                    (config.clone(), store.clone(), root.clone(), shared.clone());
                async move {
                    let mut read = false;
                    let value = artifact_for::<PolicyArtifact>(
                        &config,
                        store.as_ref(),
                        &root,
                        "sf",
                        &shared,
                        &mut read,
                    )
                    .await;
                    (value, read)
                }
            });
            // Let the waiter register in `in_flight` before releasing the GET.
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            release.notify_waiters();
            let (value, read) = waiter.await.unwrap();
            read_b = read;
            value
        }
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    assert_eq!([read_a, read_b], [true, false]);

    // 2. Cancelling the leader during GET wakes a waiter that is already
    // registered in `in_flight` to take over.
    let takeover = pointer("takeover");
    inner
        .put(
            &Path::from(format!("{root}/{}", takeover.object)),
            bytes.clone().into(),
        )
        .await
        .unwrap();
    let gets_before_takeover = gets.load(Ordering::SeqCst);
    let leader = tokio::spawn({
        let (config, store, root, takeover) = (
            config.clone(),
            store.clone(),
            root.clone(),
            takeover.clone(),
        );
        async move { artifact::<PolicyArtifact>(&config, store.as_ref(), &root, "sf", &takeover).await }
    });
    entered.notified().await;
    let mut waiter = Box::pin(artifact::<PolicyArtifact>(
        config,
        store.as_ref(),
        &root,
        "sf",
        &takeover,
    ));
    // Deterministically poll the waiter to Pending so it is guaranteed to be
    // subscribed to `in_flight` before the leader is aborted.
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(std::future::Future::poll(waiter.as_mut(), &mut cx).is_pending());
    assert_eq!(gets.load(Ordering::SeqCst), gets_before_takeover + 1);
    leader.abort();
    let _ = leader.await;
    let (waiter_result, ()) = tokio::join!(waiter, async {
        entered.notified().await;
        release.notify_waiters();
    });
    assert!(waiter_result.is_ok());
    assert_eq!(gets.load(Ordering::SeqCst), gets_before_takeover + 2);

    // 3. Oversized (> ARTIFACT_BYTES_KEPT) artifacts publish into EVERY
    // participating ArtifactCache (leader AND distinct waiter slots) atomically
    // under ARTIFACTS before retiring `in_flight`, so a subsequent lookup on
    // either slot never triggers a second GET even before the futures resume.
    let mut huge_bytes = vec![b' '; usize::try_from(head_cache::ARTIFACT_BYTES_KEPT).unwrap() + 1];
    huge_bytes.extend_from_slice(&bytes);
    let huge_ptr = GenerationPointer {
        generation: 1,
        object: format!("policies/huge-{}.json", std::process::id()),
        digest: fyrr_core::limits::digest(&huge_bytes),
    };
    inner
        .put(
            &Path::from(format!("{root}/{}", huge_ptr.object)),
            huge_bytes.into(),
        )
        .await
        .unwrap();
    let huge_gets = Arc::new(AtomicUsize::new(0));
    let huge_entered = Arc::new(tokio::sync::Notify::new());
    let huge_release = Arc::new(tokio::sync::Notify::new());
    let huge_store: Arc<dyn ObjectStore> = Arc::new(hooked::Hooked::new(inner.clone()).on_get({
        let (huge_gets, huge_entered, huge_release) = (
            huge_gets.clone(),
            huge_entered.clone(),
            huge_release.clone(),
        );
        move |inner, location, options| {
            let (huge_gets, huge_entered, huge_release) = (
                huge_gets.clone(),
                huge_entered.clone(),
                huge_release.clone(),
            );
            async move {
                huge_gets.fetch_add(1, Ordering::SeqCst);
                huge_entered.notify_one();
                huge_release.notified().await;
                inner.get_opts(&location, options).await
            }
        }
    }));
    let cache_leader = ArtifactCache::<PolicyArtifact>::default();
    let cache_waiter = ArtifactCache::<PolicyArtifact>::default();
    let mut leader_huge = Box::pin(cache_leader.get_or_load(
        config,
        huge_store.as_ref(),
        &root,
        "sf-huge",
        &huge_ptr,
    ));
    let mut waiter_huge = Box::pin(cache_waiter.get_or_load(
        config,
        huge_store.as_ref(),
        &root,
        "sf-huge",
        &huge_ptr,
    ));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    // Leader enters GET and parks at `huge_release`; waiter joins `in_flight`
    // with its own distinct ArtifactCache slot.
    assert!(std::future::Future::poll(leader_huge.as_mut(), &mut cx).is_pending());
    huge_entered.notified().await;
    assert!(std::future::Future::poll(waiter_huge.as_mut(), &mut cx).is_pending());
    assert_eq!(huge_gets.load(Ordering::SeqCst), 1);
    // Release GET and poll leader once so it enters `spawn_blocking`, while
    // leaving `waiter_huge` completely unpolled so only `spawn_blocking` can
    // publish to `cache_waiter` before retiring `in_flight`.
    huge_release.notify_waiters();
    let _ = std::future::Future::poll(leader_huge.as_mut(), &mut cx);
    crate::test_support::wait_until_async(
        "oversized artifact published to all slots before in_flight retirement",
        std::time::Duration::from_secs(10),
        std::time::Duration::from_millis(5),
        || async {
            if !head_cache::has_in_flight(&huge_ptr.object) {
                Ok(())
            } else {
                Err(())
            }
        },
    )
    .await;
    assert!(cache_leader.held(&huge_ptr).is_some());
    assert!(cache_waiter.held(&huge_ptr).is_some());
    let second_leader = cache_leader
        .get_or_load(config, huge_store.as_ref(), &root, "sf-huge", &huge_ptr)
        .await
        .unwrap();
    let second_waiter = cache_waiter
        .get_or_load(config, huge_store.as_ref(), &root, "sf-huge", &huge_ptr)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&second_leader, &second_waiter));
    assert_eq!(
        huge_gets.load(Ordering::SeqCst),
        1,
        "oversized artifact must publish to all participating ArtifactCache slots before in_flight retires"
    );
    drop((second_leader, second_waiter, leader_huge, waiter_huge));

    // 4. Errors are never cached: a subsequent call succeeds once stored.
    let missing = pointer("missing");
    let err = artifact::<PolicyArtifact>(config, inner.as_ref(), &root, "sf", &missing).await;
    assert_eq!(err.unwrap_err(), StorageError::StorageUnavailable);
    inner
        .put(
            &Path::from(format!("{root}/{}", missing.object)),
            bytes.into(),
        )
        .await
        .unwrap();
    assert!(
        artifact::<PolicyArtifact>(config, inner.as_ref(), &root, "sf", &missing)
            .await
            .is_ok()
    );
}

/// A deletion file is named as Lance names it, by its own path when it has
/// one; a deletion vector held inline in the manifest has no file.
#[cfg(feature = "writer-support")]
#[test]
fn fragment_paths_name_deletion_files_as_lance_does() {
    use lance_table::format::{DataFile, DeletionFile, DeletionFileType, Fragment};
    let deletion = |path: Option<&str>, inline: Option<&'static [u8]>| DeletionFile {
        read_version: 7,
        id: 3,
        file_type: DeletionFileType::Array,
        num_deleted_rows: Some(1),
        base_id: None,
        path: path.map(str::to_owned),
        inline: inline.map(axum::body::Bytes::from_static),
    };
    let mut derived = Fragment::new(1);
    derived.files = vec![DataFile::new_legacy_from_fields("one.lance", vec![0], None)];
    derived.deletion_file = Some(deletion(None, None));
    let mut named = Fragment::new(2);
    named.deletion_file = Some(deletion(Some("_deletions/named.arrow"), None));
    let mut inline = Fragment::new(4);
    inline.files = vec![DataFile::new_legacy_from_fields(
        "four.lance",
        vec![0],
        None,
    )];
    inline.deletion_file = Some(deletion(None, Some(&[1, 2, 3])));
    assert_eq!(
        fragment_paths(&[derived, named, inline]),
        [
            "_deletions/1-7-3.arrow",
            "_deletions/named.arrow",
            "data/four.lance",
            "data/one.lance",
        ]
        .map(str::to_owned)
        .into(),
    );
}

/// `<prefix>:<hex>` of the HMAC-SHA256 under `key` of the scheme name, `scope`,
/// `domain` and `value`, each framed by its length as a big-endian `u64`:
/// the published hashing scheme, written apart from [`Hasher`].
fn framed(key: &str, scope: &str, prefix: &str, domain: &str, value: &str) -> String {
    use hmac::{KeyInit, Mac};
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes()).unwrap();
    for part in ["fyrr-hmac-2", scope, domain, value] {
        mac.update(&(part.len() as u64).to_be_bytes());
        mac.update(part.as_bytes());
    }
    format!("{prefix}:{}", hex::encode(mac.finalize().into_bytes()))
}

/// Generated values hashed under several keys, in several namespaces and
/// kinds, each string also split three ways into namespace, kind and value
/// (`("ab", "c")` and `("a", "bc")`): no two inputs share a MAC, whatever key,
/// scope, kind or value differs, a hash is the same from a fresh and from a
/// reused hasher, and every hash is the framed HMAC of the published scheme.
/// The API-key hashes are the same MAC in domains of their own.
#[test]
fn every_hashed_input_has_its_own_framed_mac() {
    use std::collections::HashMap;
    // Variables of this process with distinct values stand for distinct keys.
    let mut keys: Vec<(String, String)> = std::env::vars()
        .filter(|(name, value)| !value.is_empty() && fyrr_core::config::valid_env_name(name))
        .collect();
    keys.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    keys.dedup_by(|a, b| a.1 == b.1);
    keys.truncate(4);
    assert!(keys.len() >= 2, "two distinct keys: {keys:?}");
    let base = fyrr_core::config::parse(
        "[namespace]\nname='acme'\n[storage]\nuri='s3://bucket'\n\
         [embedding]\nendpoint='https://embed.invalid'\n",
    )
    .unwrap()
    .config;
    let mut rng = fyrr_test_support::testgen::Rng::new(1237);
    // The input of each MAC: key variable, scope, domain, value.
    let mut seen: HashMap<String, [String; 4]> = HashMap::new();
    for case in 0..1_500 {
        let (variable, key) = rng.pick(&keys).clone();
        let mut config = base.clone();
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef {
            env: variable.clone(),
        });
        let joined = rng.text(12);
        let mut splits: Vec<[String; 3]> = Vec::new();
        for _ in 0..3 {
            let mut at = [rng.index(joined.len() + 1), rng.index(joined.len() + 1)];
            at.sort_unstable();
            let [first, second] = at.map(|at| joined.floor_char_boundary(at));
            splits.push([
                joined[..first].to_owned(),
                joined[first..second].to_owned(),
                joined[second..].to_owned(),
            ]);
        }
        let kind = (*rng.pick(&["key", "usr", "grp", "tok", "cursor"])).to_owned();
        splits.push([
            rng.pick(&["acme", "acme2", ""]).to_string(),
            kind,
            rng.text(8),
        ]);
        for [scope, domain, value] in splits {
            config.namespace.name.clone_from(&scope);
            // A hasher that hashed another value first.
            let hasher = Hasher::new(&config);
            hasher.principal("grp", "another").unwrap();
            let mut hashes = vec![(
                domain.clone(),
                domain.clone(),
                hash_principal(&config, &domain, &value).unwrap(),
                Some(hasher.principal(&domain, &value).unwrap()),
            )];
            if domain.is_empty() {
                // An API key's hashes, with the value as its secret or name,
                // and the value as a user's key.
                #[cfg(feature = "writer-support")]
                let api_key_hashes = [
                    ("api-key-secret", api_key_subject(&config, &value)),
                    ("api-key-name", api_key_principal(&config, &value)),
                    ("key", hash_principal(&config, "key", &value)),
                ];
                #[cfg(not(feature = "writer-support"))]
                let api_key_hashes = [
                    ("api-key-secret", api_key_subject(&config, &value)),
                    ("key", hash_principal(&config, "key", &value)),
                ];
                for (domain, hash) in api_key_hashes {
                    hashes.push(("key".into(), domain.into(), hash.unwrap(), None));
                }
                assert_eq!(
                    api_key_deployment_hash(&config, &value).unwrap(),
                    api_key_subject_in(&config, "", &value).unwrap(),
                    "case {case}: {value:?}"
                );
            }
            for (prefix, domain, hash, again) in hashes {
                let input = [
                    variable.clone(),
                    scope.clone(),
                    domain.clone(),
                    value.clone(),
                ];
                let context = format!("case {case}: {input:?}");
                let mac = hash.rsplit_once(':').unwrap().1.to_owned();
                if let Some(other) = seen.insert(mac, input.clone())
                    && other != input
                {
                    panic!("{context} has the MAC of {other:?}");
                }
                if let Some(again) = again {
                    assert_eq!(again, hash, "{context}: a hasher used before");
                }
                assert_eq!(
                    hash,
                    framed(&key, &scope, &prefix, &domain, &value),
                    "{context}"
                );
            }
        }
    }
}

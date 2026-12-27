use super::*;
use fyrr_core::parse_contract;
use fyrr_storage::{API_KEYS_FILE, hooked};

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
    /// Publishes the head of a namespace created again: another incarnation.
    async fn replace(&self) -> fyrr_core::publication::ServingHead {
        self.recreate(0).await
    }
    /// [`Heads::replace`], with the new incarnation's policy generation
    /// advanced by `step`.
    async fn recreate(&self, step: u64) -> fyrr_core::publication::ServingHead {
        let mut head = self.head.clone();
        head.incarnation = "a1b2c3d4e5f60718293a4b5c6d7e8f90".into();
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
        self.lagging(0, seconds)
    }
    /// The store of these heads, which answers each read with the object as
    /// it was `before` seconds after the read began, `after` seconds later.
    fn lagging(&self, before: u64, after: u64) -> Arc<dyn ObjectStore> {
        self.scripted(&[(before, after)])
    }
    /// [`Heads::lagging`] with `(before, after)` for each read in turn; the
    /// last pair stands for every later read.
    fn scripted(&self, gets: &[(u64, u64)]) -> Arc<dyn ObjectStore> {
        self.script(gets, usize::MAX)
    }
    /// [`Heads::scripted`], whose reads from the `answered`-th on (counted
    /// from 0) fail after their `before` and `after` seconds instead.
    fn script(&self, gets: &[(u64, u64)], answered: usize) -> Arc<dyn ObjectStore> {
        let reads = self.reads.clone();
        let gets = gets.to_vec();
        let mine = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        Arc::new(
            hooked::Hooked::new(self.inner.clone()).on_get(move |inner, location, options| {
                reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let n = mine.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let (before, after) = gets[n.min(gets.len() - 1)];
                async move {
                    if before > 0 {
                        tokio::time::sleep(std::time::Duration::from_secs(before)).await;
                    }
                    let result = if n < answered {
                        inner.get_opts(&location, options).await
                    } else {
                        Err(object_store::Error::Generic {
                            store: "test",
                            source: "injected failure".into(),
                        })
                    };
                    if after > 0 {
                        tokio::time::sleep(std::time::Duration::from_secs(after)).await;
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
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let failing = heads.script(&[(0, 0)], 0);
    let err = cache
        .read_strong(&failing, &heads.root, tokio::time::Instant::now())
        .await
        .unwrap_err();
    assert_eq!(err, StorageError::StorageUnavailable);
    assert_eq!(
        *cache.held_in_memory().unwrap(),
        updated,
        "failed strong read must preserve a young held copy"
    );
    // A strong read that finds no head observes the deletion: nothing is held.
    let path = heads.root.clone().join("head.json");
    heads.inner.delete(&path).await.unwrap();
    let err = cache
        .read_strong(&store, &heads.root, tokio::time::Instant::now())
        .await
        .unwrap_err();
    assert_eq!(err, StorageError::StorageUnavailable);
    assert!(cache.held_in_memory().is_none());

    // A failed refresh has no snapshot to contradict the strong read that
    // starts while it is in flight and sees the published keys.
    let keys = fyrr_core::identity::ApiKeysArtifact {
        limited_keys: Vec::new(),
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
    let first = cache.read(&store, &heads.root).await.unwrap();
    let unchanged = cache.read_fresh(store.as_ref(), &heads.root).await.unwrap();
    assert!(Arc::ptr_eq(&first, &unchanged));
    // A version check, a refresh or a generation being opened reads a newer
    // head: requests see it at once, never the older one they held.
    let changed = heads.publish(1).await;
    assert_eq!(
        *cache.read_fresh(store.as_ref(), &heads.root).await.unwrap(),
        changed
    );
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
    heads
        .inner
        .delete(&heads.root.clone().join("head.json"))
        .await
        .unwrap();
    assert!(cache.read_fresh(store.as_ref(), &heads.root).await.is_err());
    assert!(cache.held_in_memory().is_none());
    assert_eq!(heads.reads(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_delayed_not_modified_retries_after_conflicting_keys() {
    let heads = Heads::new().await;
    let path = heads.root.clone().join(API_KEYS_FILE);
    let mut keys: ApiKeysArtifact = parse_contract(
        &std::fs::read(crate::repo().join("fixtures/contracts/api-keys-artifact/artifact.json"))
            .unwrap(),
    )
    .unwrap();
    heads
        .inner
        .put(&path, fyrr_core::write_contract(&keys).into())
        .await
        .unwrap();
    let cache = HeadCache::<ApiKeysArtifact>::with_file(secs(60), API_KEYS_FILE);
    let store = heads.store();
    let read = || cache.read_fresh(store.as_ref(), &heads.root);
    let first = read().await.unwrap();
    assert!(Arc::ptr_eq(&first, &read().await.unwrap()));

    // The slow GET captures a 304 before the revocation, then finishes last.
    let slow = heads.slow(2);
    let (late, revoked) = tokio::join!(cache.read_fresh(slow.as_ref(), &heads.root), async {
        tokio::time::sleep(secs(1)).await;
        keys.keys.clear();
        heads
            .inner
            .put(&path, fyrr_core::write_contract(&keys).into())
            .await
            .unwrap();
        read().await.unwrap()
    });
    assert_eq!(*revoked, keys);
    assert_eq!(*late.unwrap(), keys);
    assert_eq!(heads.reads(), 5);
    heads.inner.delete(&path).await.unwrap();
    assert_eq!(read().await, Err(StorageError::StorageUnavailable));
    assert!(cache.held_in_memory().is_none());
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
    // It saw an older head of the incarnation the cache holds: the call
    // returns the newer one it already processed.
    assert_eq!(*older.await.unwrap().unwrap(), changed);
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);

    // The first GET reaches storage last. A second GET takes its snapshot
    // sooner but delivers it after the first has already observed an update.
    let before = heads.lagging(2, 0);
    let expires = tokio::time::Instant::now() + cache.max_age;
    let mut first = std::pin::pin!(cache.read_fresh(before.as_ref(), &heads.root));
    assert!(futures::poll!(&mut first).is_pending());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let slow = heads.slow(5);
    let mut second = std::pin::pin!(cache.read_fresh(slow.as_ref(), &heads.root));
    assert!(futures::poll!(&mut second).is_pending());
    let latest = heads.publish(2).await;
    assert_eq!(*first.await.unwrap(), latest);
    let stale = second.await;
    assert_eq!(*cache.held_in_memory().unwrap(), latest);
    assert_eq!(*stale.unwrap(), latest);
    tokio::time::sleep_until(expires).await;
    assert!(cache.held_in_memory().is_none());

    // The first GET sees the namespace created again and the second, which
    // started later, the one it replaced; a third read is in flight across
    // that. No order of their starts tells which incarnation is current:
    // each read that leaves both seen reads once more, and a repeat that
    // started after both were processed settles it.
    for (first_snapshot_after, second_answers_after) in [(2, 5), (4, 2)] {
        let heads = Heads::new().await;
        let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
        cache
            .read_fresh(heads.store().as_ref(), &heads.root)
            .await
            .unwrap();
        let started = heads.reads();
        let first = heads.lagging(first_snapshot_after, 0);
        let mut first = std::pin::pin!(cache.read_fresh(first.as_ref(), &heads.root));
        assert!(futures::poll!(&mut first).is_pending());
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let second = heads.slow(second_answers_after);
        let mut second = std::pin::pin!(cache.read_fresh(second.as_ref(), &heads.root));
        assert!(futures::poll!(&mut second).is_pending());
        let replaced = heads.replace().await;
        let third = heads.slow(6);
        let mut third = std::pin::pin!(cache.read_fresh(third.as_ref(), &heads.root));
        assert!(futures::poll!(&mut third).is_pending());
        let (first, second, third) = tokio::join!(first, second, third);
        // In the second order the second read ends first, while nothing
        // tells it from the head it replaced, and returns what it saw.
        let second_saw = if second_answers_after < first_snapshot_after {
            &heads.head
        } else {
            &replaced
        };
        assert_eq!(*first.unwrap(), replaced);
        assert_eq!(*second.unwrap(), *second_saw);
        assert_eq!(*third.unwrap(), replaced);
        assert_eq!(*cache.held_in_memory().unwrap(), replaced);
        // Three reads, and a repeat for each of the two that ended with both
        // incarnations seen.
        assert_eq!(heads.reads() - started, 5);
    }

    // A read that saw the old incarnation is still in flight when the
    // conflict is seen, and ends during the repeat that settles it: it is
    // not held, it repeats too, and every call returns the new head.
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    cache
        .read_fresh(heads.store().as_ref(), &heads.root)
        .await
        .unwrap();
    let started = heads.reads();
    let first = heads.lagging(2, 0);
    let mut first = std::pin::pin!(cache.read_fresh(first.as_ref(), &heads.root));
    assert!(futures::poll!(&mut first).is_pending());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let second = heads.slow(5);
    let mut second = std::pin::pin!(cache.read_fresh(second.as_ref(), &heads.root));
    assert!(futures::poll!(&mut second).is_pending());
    let straggler = heads.slow(8);
    let mut straggler = std::pin::pin!(cache.read_fresh(straggler.as_ref(), &heads.root));
    assert!(futures::poll!(&mut straggler).is_pending());
    let replaced = heads.replace().await;
    let (first, second, straggler) = tokio::join!(first, second, straggler);
    assert_eq!(*first.unwrap(), replaced);
    assert_eq!(*second.unwrap(), replaced);
    assert_eq!(*straggler.unwrap(), replaced);
    assert_eq!(*cache.held_in_memory().unwrap(), replaced);
    assert_eq!(heads.reads() - started, 5);
    assert_eq!(
        *cache.read(&heads.store(), &heads.root).await.unwrap(),
        replaced
    );
    assert_eq!(heads.reads() - started, 5);
}

/// `future`, started at `instant`.
async fn at<F: std::future::Future>(instant: tokio::time::Instant, future: F) -> F::Output {
    tokio::time::sleep_until(instant).await;
    future.await
}

/// The cache of `heads` after one read, and the instant that read started.
async fn read_once(heads: &Heads) -> (HeadCache, tokio::time::Instant) {
    let cache = HeadCache::with_interval(std::time::Duration::from_secs(60));
    let now = tokio::time::Instant::now();
    cache
        .read_fresh(heads.store().as_ref(), &heads.root)
        .await
        .unwrap();
    (cache, now)
}

/// `tenths` tenths of a second: no two events of a case share an instant,
/// as `join!` does not poll in a fixed order.
fn after(tenths: u64) -> std::time::Duration {
    std::time::Duration::from_millis(100 * tenths)
}

#[tokio::test(start_paused = true)]
async fn a_head_older_than_one_processed_is_neither_held_nor_returned() {
    // The read that started first sees the publication, and ends after a
    // later one that saw the head before it: the publication supersedes that
    // head. A third read that started later still, but took its snapshot
    // before the publication, then sees an older head than one processed.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (one, two, three) = (heads.lagging(4, 0), heads.slow(2), heads.slow(4));
    let (first, second, third, published) = tokio::join!(
        at(t0, cache.read_fresh(one.as_ref(), &heads.root)),
        at(t0 + after(10), cache.read_fresh(two.as_ref(), &heads.root)),
        at(
            t0 + after(20),
            cache.read_fresh(three.as_ref(), &heads.root)
        ),
        at(t0 + after(25), heads.publish(1)),
    );
    assert_eq!(*first.unwrap(), published);
    assert_eq!(*second.unwrap(), heads.head);
    assert_eq!(*third.unwrap(), published);
    assert_eq!(*cache.held_in_memory().unwrap(), published);
    assert_eq!(heads.reads() - started, 3);
}

#[tokio::test(start_paused = true)]
async fn a_read_that_started_with_a_conflicting_one_is_not_held() {
    // Three reads start at one instant; the namespace is created again
    // before the second takes its snapshot. The third, which saw the old
    // incarnation, ends after the second saw the new one: no start time
    // orders them, so neither is held until a repeat settles it.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (one, two, three) = (heads.slow(1), heads.lagging(2, 0), heads.slow(3));
    let (first, second, third, replaced) = tokio::join!(
        cache.read_fresh(one.as_ref(), &heads.root),
        cache.read_fresh(two.as_ref(), &heads.root),
        cache.read_fresh(three.as_ref(), &heads.root),
        at(t0 + after(5), heads.replace()),
    );
    assert_eq!(*first.unwrap(), heads.head);
    assert_eq!(*second.unwrap(), replaced);
    assert_eq!(*third.unwrap(), replaced);
    assert_eq!(*cache.held_in_memory().unwrap(), replaced);
    assert_eq!(heads.reads() - started, 5);
}

#[tokio::test(start_paused = true)]
async fn a_repeat_that_saw_an_older_head_returns_the_newer_one() {
    // The second read sees the namespace created again while the first held
    // the old one, and repeats; its repeat takes its snapshot before a
    // publication of the new incarnation that the third read then sees, and
    // ends last.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (one, two, three) = (
        heads.slow(3),
        heads.scripted(&[(3, 0), (0, 3)]),
        heads.lagging(4, 0),
    );
    let (first, second, third, created, published) = tokio::join!(
        at(t0 + after(10), cache.read_fresh(one.as_ref(), &heads.root)),
        at(t0 + after(20), cache.read_fresh(two.as_ref(), &heads.root)),
        at(
            t0 + after(30),
            cache.read_fresh(three.as_ref(), &heads.root)
        ),
        at(t0 + after(45), heads.recreate(0)),
        at(t0 + after(60), heads.recreate(1)),
    );
    assert_ne!(created, published);
    assert_eq!(*first.unwrap(), heads.head);
    assert_eq!(*second.unwrap(), published);
    assert_eq!(*third.unwrap(), published);
    assert_eq!(*cache.held_in_memory().unwrap(), published);
    assert_eq!(heads.reads() - started, 5);
}

#[tokio::test(start_paused = true)]
async fn a_head_found_missing_is_not_held_again() {
    // A read that started before another finds the head deleted after that
    // other one held it: nothing orders the two observations, so the read
    // repeats, finds no head either, and nothing is held.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let path = heads.root.clone().join("head.json");
    let (one, two, three) = (heads.slow(1), heads.lagging(4, 0), heads.slow(1));
    let (first, second, third, deleted) = tokio::join!(
        at(t0 + after(10), cache.read_fresh(one.as_ref(), &heads.root)),
        at(t0 + after(25), cache.read_fresh(two.as_ref(), &heads.root)),
        at(
            t0 + after(30),
            cache.read_fresh(three.as_ref(), &heads.root)
        ),
        at(t0 + after(50), heads.inner.delete(&path)),
    );
    deleted.unwrap();
    assert_eq!(*first.unwrap(), heads.head);
    assert_eq!(second, Err(StorageError::StorageUnavailable));
    assert_eq!(*third.unwrap(), heads.head);
    assert!(cache.held_in_memory().is_none());
    assert_eq!(heads.reads() - started, 4);
}

#[tokio::test(start_paused = true)]
async fn a_newer_head_from_an_earlier_read_is_not_answered_from_memory() {
    // A version check that started first sees a publication; a read that
    // started after it saw the head before that publication and ended first.
    // The order of starts holds nothing after the version check ends, so a
    // check reads the head itself and sees the next publication, as it did
    // before, instead of the newer head from memory.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (late, early, store) = (heads.lagging(3, 0), heads.slow(1), heads.store());
    let (version, read, published, _, checked) = tokio::join!(
        at(t0 + secs(1), cache.read_fresh(late.as_ref(), &heads.root)),
        at(t0 + secs(2), cache.read_fresh(early.as_ref(), &heads.root)),
        at(t0 + after(25), heads.publish(1)),
        at(t0 + secs(5), heads.publish(2)),
        at(t0 + secs(6), cache.read(&store, &heads.root)),
    );
    assert_eq!(*version.unwrap(), published);
    assert_eq!(*read.unwrap(), heads.head);
    assert_eq!(
        checked.unwrap().policy.generation,
        heads.head.policy.generation + 2
    );
    assert_eq!(heads.reads() - started, 3);
}

#[tokio::test(start_paused = true)]
async fn a_read_whose_repeat_failed_names_the_incarnation_it_saw_first() {
    // A version check that started after another one sees the namespace
    // created again and repeats; its repeat fails. The order of starts holds
    // the new head from its first attempt, so the latest incarnation is the
    // new one, as it was before.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (one, two) = (heads.slow(3), heads.script(&[(3, 0)], 1));
    let (first, second, replaced) = tokio::join!(
        at(t0 + secs(1), cache.read_fresh(one.as_ref(), &heads.root)),
        at(t0 + secs(2), cache.read_fresh(two.as_ref(), &heads.root)),
        at(t0 + after(45), heads.replace()),
    );
    assert_ne!(replaced.incarnation, heads.head.incarnation);
    assert_eq!(*first.unwrap(), heads.head);
    assert!(second.is_err(), "{second:?}");
    assert_eq!(cache.latest_incarnation(), Some(replaced.incarnation));
    assert_eq!(heads.reads() - started, 3);
}

#[tokio::test(start_paused = true)]
async fn a_head_a_repeat_settled_ages_from_the_first_read_that_saw_it() {
    // A version check sees the namespace created again while an earlier one
    // held the old head, and repeats. The head its repeat holds ages from
    // the start of its first read, as the order of starts holds that copy:
    // a check after that copy aged out reads the head itself.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (early, late, store) = (
        heads.slow(20),
        heads.scripted(&[(13, 7), (0, 20)]),
        heads.store(),
    );
    let (old, version, created, published, checked) = tokio::join!(
        at(t0 + secs(10), cache.read_fresh(early.as_ref(), &heads.root)),
        at(t0 + secs(20), cache.read_fresh(late.as_ref(), &heads.root)),
        at(t0 + secs(31), heads.recreate(0)),
        at(t0 + secs(85), heads.recreate(1)),
        at(t0 + secs(90), cache.read(&store, &heads.root)),
    );
    assert_eq!(*old.unwrap(), heads.head);
    assert_eq!(*version.unwrap(), created);
    assert_eq!(*checked.unwrap(), published);
    assert_eq!(heads.reads() - started, 4);
}

#[tokio::test(start_paused = true)]
async fn a_check_joins_a_read_the_order_of_starts_would_not_make_only_while_it_would_not() {
    // While a version check repeats, a check starts a read where the order
    // of starts would answer it from memory. A check that arrives after
    // that copy aged out reads the head itself, as it would there, and sees
    // the publication made since the first check's read began.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let (early, late, slow, store) = (
        heads.slow(20),
        heads.scripted(&[(13, 7), (0, 20)]),
        heads.slow(40),
        heads.store(),
    );
    let (_, version, created, first, published, second) = tokio::join!(
        at(t0 + secs(10), cache.read_fresh(early.as_ref(), &heads.root)),
        at(t0 + secs(20), cache.read_fresh(late.as_ref(), &heads.root)),
        at(t0 + secs(31), heads.recreate(0)),
        at(t0 + secs(50), cache.read(&slow, &heads.root)),
        at(t0 + secs(63), heads.recreate(1)),
        at(t0 + secs(85), cache.read(&store, &heads.root)),
    );
    assert_eq!(*version.unwrap(), created);
    assert_eq!(*first.unwrap(), published);
    assert_eq!(*second.unwrap(), published);
    assert_eq!(heads.reads() - started, 5);
}

#[tokio::test(start_paused = true)]
async fn a_check_that_arrives_while_a_shared_read_repeats_reads_the_head_itself() {
    // A check's read finds the head deleted after a repeat held the head
    // created since, and repeats. A check that arrives during that repeat
    // starts its own read, as it would where the first read had ended, and
    // sees the publication made after the repeat's snapshot.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let started = heads.reads();
    let path = heads.root.clone().join("head.json");
    let (early, late, repeating, lagging) = (
        heads.slow(20),
        heads.scripted(&[(13, 7)]),
        heads.scripted(&[(0, 20)]),
        heads.lagging(33, 7),
    );
    let (old, version, deleted, first, created, second, published) = tokio::join!(
        at(t0 + secs(10), cache.read_fresh(early.as_ref(), &heads.root)),
        at(t0 + secs(20), cache.read_fresh(late.as_ref(), &heads.root)),
        at(t0 + secs(31), heads.inner.delete(&path)),
        at(t0 + secs(50), cache.read(&repeating, &heads.root)),
        at(t0 + secs(51), heads.recreate(0)),
        at(t0 + secs(80), cache.read(&lagging, &heads.root)),
        at(t0 + secs(110), heads.recreate(1)),
    );
    deleted.unwrap();
    assert_eq!(*old.unwrap(), heads.head);
    assert_eq!(*version.unwrap(), created);
    assert_eq!(*first.unwrap(), created);
    assert_eq!(*second.unwrap(), published);
    assert_eq!(heads.reads() - started, 6);
}

/// `secs` seconds.
fn secs(n: u64) -> std::time::Duration {
    std::time::Duration::from_secs(n)
}

#[tokio::test(start_paused = true)]
async fn a_newer_head_that_aged_out_is_not_served_to_a_check() {
    // A version check holds a publication it saw late in its read. A check
    // shares a read that saw the head before that publication and is
    // answered after the held head aged out; a second check joins it then.
    // Neither is handed the held head: it is older than a check may use.
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(secs(60));
    let t0 = tokio::time::Instant::now();
    let (fresh, late, store) = (heads.lagging(45, 5), heads.lagging(1, 74), heads.store());
    let (held, first, joined, published, _) = tokio::join!(
        cache.read_fresh(fresh.as_ref(), &heads.root),
        at(t0 + secs(31), cache.read(&late, &heads.root)),
        at(t0 + secs(105), cache.read(&store, &heads.root)),
        at(t0 + secs(40), heads.publish(1)),
        at(t0 + secs(46), heads.publish(2)),
    );
    assert_eq!(*held.unwrap(), published);
    assert!(first.is_err(), "{first:?}");
    assert!(joined.is_err(), "{joined:?}");
    assert_eq!(heads.reads(), 2);
    // The next check reads again.
    assert_eq!(
        cache
            .read(&store, &heads.root)
            .await
            .unwrap()
            .policy
            .generation,
        heads.head.policy.generation + 2
    );
}

#[tokio::test(start_paused = true)]
async fn a_check_sharing_a_read_of_an_unchanged_head_is_served() {
    // A version check and a check's read overlap, and the head does not
    // change: the check is handed the head, and of the two equal copies the
    // one whose read started last is held, so it ages from that start.
    let heads = Heads::new().await;
    let cache = HeadCache::with_interval(secs(60));
    let t0 = tokio::time::Instant::now();
    let slow = heads.slow(2);
    let (held, checked) = tokio::join!(
        cache.read_fresh(slow.as_ref(), &heads.root),
        at(t0 + secs(1), cache.read(&slow, &heads.root)),
    );
    assert_eq!(*held.unwrap(), heads.head);
    assert_eq!(*checked.unwrap(), heads.head);
    assert_eq!(heads.reads(), 2);
    tokio::time::sleep_until(t0 + after(605)).await;
    assert_eq!(cache.held_in_memory().as_deref(), Some(&heads.head));
    assert_eq!(*cache.read(&slow, &heads.root).await.unwrap(), heads.head);
    assert_eq!(heads.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_head_no_read_holds_is_not_served_to_a_check() {
    // Two reads see the two incarnations of a namespace created again; the
    // one that saw the old one repeats, and its repeat fails. A check whose
    // read started before that failure was processed sees the new head, but
    // that failure leaves nothing held, and its read outlasted the age
    // limit: the check is not handed the head. No read starts after 5 s, so
    // a head handed later than 65 s is older than the limit.
    let heads = Heads::new().await;
    let (cache, t0) = read_once(&heads).await;
    let (repeats, quick, slow) = (heads.script(&[(0, 3)], 1), heads.store(), heads.slow(70));
    let check = async {
        let head = cache.read(&slow, &heads.root).await;
        (head, tokio::time::Instant::now())
    };
    let (_, _, (checked, handed), replaced) = tokio::join!(
        at(
            t0 + secs(1),
            cache.read_fresh(repeats.as_ref(), &heads.root)
        ),
        at(t0 + secs(2), cache.read_fresh(quick.as_ref(), &heads.root)),
        at(t0 + secs(5), check),
        at(t0 + after(15), heads.replace()),
    );
    assert!(
        checked.is_err() || handed < t0 + secs(65),
        "{checked:?} handed {:?} after the start",
        handed - t0
    );
    // The next check reads again.
    assert_eq!(*cache.read(&quick, &heads.root).await.unwrap(), replaced);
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
    let failing = heads.script(&[(0, 0)], 0);
    assert!(
        cache
            .read_fresh(failing.as_ref(), &heads.root)
            .await
            .is_err()
    );
    let changed = heads.publish(1).await;
    // The old read ends: its head is neither returned nor held.
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    assert!(older.await.unwrap().is_err());
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
    assert_eq!(heads.reads(), 4);
}

#[tokio::test(start_paused = true)]
async fn an_older_read_after_a_deletion_returns_the_head_published_since() {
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
    // A newer read succeeds, then one after it finds the head deleted.
    heads.publish(1).await;
    cache.read_fresh(store.as_ref(), &heads.root).await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    let path = heads.root.clone().join("head.json");
    heads.inner.delete(&path).await.unwrap();
    assert!(cache.read_fresh(store.as_ref(), &heads.root).await.is_err());
    let changed = heads.publish(1).await;
    // The old read ends: nothing orders its head against the deletion, so it
    // reads once more and returns the head published since.
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    assert_eq!(*older.await.unwrap().unwrap(), changed);
    // The order of starts holds nothing after the deletion, so the next
    // check reads the head itself. GETs: the slow read, the read after the
    // publication, the read that finds no head, the slow read's repeat (the
    // one the order of starts does not make) and this check's.
    assert_eq!(*cache.read(&store, &heads.root).await.unwrap(), changed);
    assert_eq!(heads.reads(), 5);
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
        let location = namespace_location(config).unwrap();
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
    let mut huge_bytes = vec![b' '; usize::try_from(ARTIFACT_BYTES_KEPT).unwrap() + 1];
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
            if !has_in_flight(&huge_ptr.object) {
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

#[test]
fn serving_minimum_funds_two_warm_claims_and_native_caches() {
    let mib = 1024 * 1024;
    // 320 MiB startup envelope + two 56 MiB claims + 48 MiB cache.
    assert_eq!(
        PreparationReservation::minimum_bytes(320 * mib, 56 * mib, (0, 48 * mib)),
        480 * mib
    );
    assert_eq!(PreparationReservation::minimum_bytes(1, 1, (1, 1)), 16385);
    assert_eq!(
        PreparationReservation::minimum_bytes(u64::MAX, 1, (1, 1)),
        u64::MAX
    );
}
use super::*;

#[test]
fn handover_reclaims_session_cache_and_admits_a_larger_publication() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n[reader]\nconcurrency=2\n",
    )
    .unwrap()
    .config;
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.indexes.clear();
    manifest.files.clear();
    let mib = 1024 * 1024u64;
    let startup = (256 * mib / 4096) as usize;
    let pool = Arc::new(tokio::sync::Semaphore::new(startup));
    let budget = MemoryPool::new(pool.clone(), 0);
    let old = PreparationReservation::acquire(&config, &manifest, 2_796_202, pool.clone()).unwrap();
    assert_eq!(old.bytes(), 56 * mib);
    let cache = NativeSession::acquire(
        budget.clone(),
        (186 * mib * 4 / 5, 0),
        old.warm_bytes(),
        None,
        "",
    )
    .unwrap();
    assert_eq!(cache.bytes(), 144 * mib);
    let weak = Arc::downgrade(&cache);
    assert_eq!(pool.available_permits() as u64 * 4096, 56 * mib);
    assert!(PreparationReservation::acquire(&config, &manifest, 5_592_405, pool.clone()).is_err());
    // No context owns a strong session reference across the drain.
    drop(old);
    drop(cache);
    assert!(weak.upgrade().is_none());
    assert_eq!(pool.available_permits(), startup);
    let new = PreparationReservation::acquire(&config, &manifest, 5_592_405, pool.clone()).unwrap();
    assert_eq!(new.bytes(), 80 * mib);
    let cache =
        NativeSession::acquire(budget, (200 * mib, 0), new.warm_bytes(), weak.upgrade(), "")
            .unwrap();
    assert_eq!(cache.bytes(), 96 * mib);
    assert!(new.warm(), "an undersized cache does not select exact KNN");
    assert!(cache.capacity.0 < 200 * mib);
    let worker = cache.clone();
    drop(cache);
    drop(new);
    assert_eq!(pool.available_permits() as u64 * 4096, 160 * mib);
    drop(worker);
    assert_eq!(
        pool.available_permits(),
        startup,
        "all generation/session permits return"
    );
}

#[test]
fn underestimated_roots_degrade_and_do_not_retry_the_bad_estimate() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let uuid = manifest
        .indexes
        .iter()
        .find(|index| index.name == "vector_idx")
        .unwrap()
        .uuid
        .clone();
    manifest.files.push(fyrr_core::envelope::FileRef {
        path: format!("_indices/{uuid}/index.idx"),
        size_bytes: 16 * 1024 * 1024,
        digest: fyrr_core::pages::digest(b""),
    });
    let total = 1024 * 1024;
    let cold_pages =
        usize::try_from(PreparationReservation::cold_bytes(&config, &manifest, 1).div_ceil(4096))
            .unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(total));
    let reservation = PreparationReservation::acquire(&config, &manifest, 1, pool.clone()).unwrap();
    assert!(reservation.warm());
    assert!(reservation.estimate_valid());
    assert!(reservation.bytes() > cold_pages as u64 * PAGE_BYTES);
    let warm_pages = usize::try_from(reservation.bytes() / PAGE_BYTES).unwrap();
    let held = reservation.clone();
    let (warm, excess) = reservation.settle(reservation.bytes() + 1, 0).unwrap();
    assert!(!warm);
    assert!(!held.warm(), "all workers observe cold degradation");
    assert!(!held.estimate_valid());
    let excess = excess.expect("degraded settle returns excess warm permit");
    assert_eq!(
        held.bytes(),
        cold_pages as u64 * PAGE_BYTES,
        "reservation itself drops to cold_bytes"
    );
    assert_eq!(
        pool.available_permits(),
        total - warm_pages,
        "excess warm permits stay held until the caller drops them with the roots"
    );
    drop(excess);
    assert_eq!(
        pool.available_permits(),
        total - cold_pages,
        "excess warm permits return once the caller drops them"
    );
    assert!(
        held.upgrade(pool.clone()).is_err(),
        "a known bad estimate cannot allocate the same roots on a later warming retry"
    );
    drop((reservation, held));
    assert_eq!(pool.available_permits(), total);

    // An upgraded cold-to-warm reservation also returns all warm delta permits on degradation.
    let tight = Arc::new(tokio::sync::Semaphore::new(cold_pages));
    let cold = PreparationReservation::acquire(&config, &manifest, 1, tight.clone()).unwrap();
    assert!(!cold.warm());
    let additional =
        usize::try_from(cold.warm_bytes.saturating_sub(cold.bytes()).div_ceil(4096)).unwrap();
    assert!(additional > 0);
    tight.add_permits(additional);
    let upgraded = cold.upgrade(tight.clone()).unwrap();
    assert_eq!(tight.available_permits(), 0);
    let (warm, excess) = upgraded.settle(upgraded.bytes() + 1, 0).unwrap();
    assert!(!warm && !upgraded.warm() && !upgraded.estimate_valid());
    assert_eq!(upgraded.bytes(), cold_pages as u64 * PAGE_BYTES);
    assert_eq!(
        tight.available_permits(),
        0,
        "excess permits stay held until the caller drops them with the roots"
    );
    drop(excess);
    assert_eq!(tight.available_permits(), additional);
}

/// A second subject's admission settles again after searches grew the roots'
/// scratch (3,387,392 to 3,858,243 bytes at 3,000,000 rows): that must not
/// Settling returns what the claim holds beyond the opened roots: of a vector
/// index whose files outweigh its roots, the reservation keeps the row state,
/// the roots and the per-thread scratch, and the pool gets the rest back.
#[test]
fn settling_returns_the_claim_beyond_the_roots() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let uuid = manifest
        .indexes
        .iter()
        .find(|index| index.name == "vector_idx")
        .unwrap()
        .uuid
        .clone();
    manifest.files.push(fyrr_core::envelope::FileRef {
        path: format!("_indices/{uuid}/index.idx"),
        size_bytes: 32 * 1024 * 1024,
        digest: fyrr_core::pages::digest(b""),
    });
    let rows = 10_000;
    let pages = |bytes: u64| bytes.div_ceil(PAGE_BYTES);
    let total = 1024 * 1024;
    let pool = Arc::new(tokio::sync::Semaphore::new(total));
    let reservation =
        PreparationReservation::acquire(&config, &manifest, rows, pool.clone()).unwrap();
    let (warm, scratch) = PreparationReservation::warm_estimate(&config, &manifest, rows);
    assert_eq!(reservation.bytes(), pages(warm) * PAGE_BYTES);
    let cold = PreparationReservation::cold_bytes(&config, &manifest, rows);
    let roots = 1024 * 1024;
    assert!(reservation.settle(roots, 0).unwrap().0);
    assert!(reservation.warm() && !reservation.unsettled());
    let kept = pages(cold + roots + scratch);
    assert!(kept < pages(warm));
    assert_eq!(reservation.bytes(), kept * PAGE_BYTES);
    assert_eq!(pool.available_permits() as u64, total as u64 - kept);
    assert!(!reservation.table_room(), "settle keeps no table");

    // The partition table is kept out of what the claim holds beyond the
    // roots, never claimed from the pool: with room, the settlement keeps it;
    // without, the generation settles as main does and has no table. The
    // estimate, and so the admission of a generation, is main's either way.
    let settle = |roots: u64, table: u64| {
        let pool = Arc::new(tokio::sync::Semaphore::new(total));
        let reservation =
            PreparationReservation::acquire(&config, &manifest, rows, pool.clone()).unwrap();
        assert_eq!(reservation.bytes(), pages(warm) * PAGE_BYTES);
        assert!(reservation.settle(roots, table).unwrap().0);
        (reservation.table_room(), reservation.bytes() / PAGE_BYTES)
    };
    // Fragments of 2,000 and 8,000 rows and one past a container, 2 segments.
    let table = PreparationReservation::partition_table_bytes([2_000, 8_000, 70_000], 2);
    let foreign = 2 * 2_000 + 8 + 256 + 8 * 1024 + 8 + 256 + 2 * 8 * 1024 + 2 * 8 + 256;
    assert_eq!(table, 4 * 80_000 + 3 * 128 + foreign + 2 * 128);
    assert_eq!(
        settle(roots, table),
        (true, pages(cold + roots + scratch + table))
    );
    // Roots that leave less than the table: no table, main's settlement.
    let full = pages(warm) * PAGE_BYTES - cold - scratch - table + 1;
    assert_eq!(settle(full, table), (false, pages(cold + full + scratch)));
    assert_eq!(settle(roots, 0), (false, kept));
}

/// turn the serving generation cold.
#[test]
fn only_the_first_settlement_decides() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(1024 * 1024));
    let reservation = PreparationReservation::acquire(&config, &manifest, 1, pool).unwrap();
    assert!(reservation.settle(0, 0).unwrap().0);
    let settled = reservation.bytes();
    // Alone, this size degrades (see the test above).
    assert!(reservation.settle(settled + 1, 0).unwrap().0);
    assert!(reservation.warm());
    assert_eq!(
        reservation.bytes(),
        settled,
        "a later call moves no permits"
    );
}

#[test]
fn reservation_falls_back_and_stays_owned_until_last_reference() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.files.push(fyrr_core::envelope::FileRef {
        path: format!(
            "_indices/{}/index.idx",
            manifest
                .indexes
                .iter()
                .find(|index| index.name == "vector_idx")
                .unwrap()
                .uuid
        ),
        size_bytes: 32 * 1024 * 1024,
        digest: fyrr_core::pages::digest(b""),
    });
    let cold =
        usize::try_from(PreparationReservation::cold_bytes(&config, &manifest, 1).div_ceil(4096))
            .unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(cold));
    let reservation = PreparationReservation::acquire(&config, &manifest, 1, pool.clone()).unwrap();
    assert!(!reservation.warm());
    assert_eq!(pool.available_permits(), 0);
    let held = reservation.clone();
    drop(reservation);
    assert_eq!(
        pool.available_permits(),
        0,
        "held old requests keep their allocation claim"
    );
    assert!(held.upgrade(pool.clone()).is_err());
    let additional =
        usize::try_from(held.warm_bytes.saturating_sub(held.bytes()).div_ceil(4096)).unwrap();
    // Model the release of another generation's transient/held claim.
    pool.add_permits(additional);
    let warmed = held.upgrade(pool.clone()).unwrap();
    assert!(warmed.warm());
    assert_eq!(
        pool.available_permits(),
        0,
        "an upgrade charges only the delta"
    );
    drop(held);
    assert_eq!(
        pool.available_permits(),
        0,
        "warm readers retain the shared minimum"
    );
    drop(warmed);
    assert_eq!(pool.available_permits(), cold + additional);
}

/// The 3,000,000 x 128 namespace measured in #336 (60 fragments, 93.6 MiB
/// of vector index files, 447 MiB of all index files) opens with the default
/// budget. Each term of the reservation alone refuses what it does not fit:
/// ten times the rows, the index bytes in the vector index, or the rows in
/// 131,072 fragments, with the native caches unchanged.
#[test]
fn a_three_million_row_namespace_fits_the_default_budget() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='sizing'\n[storage]\nuri='s3://sizing'\n[embedding]\n\
            endpoint='https://cache.invalid'\ndimensions=128\n",
    )
    .unwrap()
    .config;
    let mib = 1024 * 1024;
    assert_eq!(config.reader.memory_max_bytes.as_u64(), 2304 * mib);
    // Headroom, two subject caches (HTTP with API keys) and the startup RSS
    // of the measured reader (46 MiB), rounded up.
    let cap = 2304 * mib - 512 * mib;
    let manifest = |vector: u64, fragments: u64| -> ContentManifest {
        let mut manifest: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        manifest["settings"]["embedding"]["dimensions"] = 128.into();
        manifest["indexes"] = serde_json::json!([
            {"name": "vector_idx", "uuid": "3f0c1d2e-5a6b-4c7d-8e9f-0a1b2c3d4e5f"},
            {"name": "fts_idx", "uuid": "11111111-2222-4333-8444-555555555555"},
        ]);
        let mut files = vec![
            serde_json::json!({"path": "_indices/3f0c1d2e-5a6b-4c7d-8e9f-0a1b2c3d4e5f/index.idx",
                "size_bytes": vector, "digest": fyrr_core::pages::digest(b"")}),
            serde_json::json!({"path": "_indices/11111111-2222-4333-8444-555555555555/index.idx",
                "size_bytes": 468_887_717 - vector, "digest": fyrr_core::pages::digest(b"")}),
        ];
        files.extend((0..fragments).map(|f| {
            serde_json::json!({"path": format!("data/{f}.lance"), "size_bytes": 1,
                    "digest": fyrr_core::pages::digest(b"")})
        }));
        manifest["files"] = files.into();
        serde_json::from_value(manifest).unwrap()
    };
    let minimum = |rows: u64, manifest: &ContentManifest| {
        let warm = PreparationReservation::warm_estimate(&config, manifest, rows).0;
        PreparationReservation::minimum_bytes(
            0,
            warm,
            PreparationReservation::cache_bytes(manifest),
        )
    };
    let measured = manifest(98_189_892, 60);
    let fits = minimum(3_000_000, &measured);
    assert!(fits <= cap, "{} MiB", fits / mib);
    for (case, rows, manifest) in [
        ("rows", 30_000_000, measured.clone()),
        ("index", 3_000_000, manifest(468_887_717, 60)),
        ("fragments", 3_000_000, manifest(98_189_892, 131_072)),
    ] {
        assert_eq!(
            PreparationReservation::cache_bytes(&manifest),
            PreparationReservation::cache_bytes(&measured)
        );
        let refused = minimum(rows, &manifest);
        assert!(refused > cap, "{case}: {} MiB", refused / mib);
    }
}

#[test]
fn default_workers_reserve_private_row_state_and_share_native_capacity() {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='sizing'\n[storage]\nuri='s3://sizing'\n[embedding]\nendpoint='https://cache.invalid'\n",
    ).unwrap().config;
    let manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    // The host's CPU threads raise the slots, never what an open has to reserve.
    let slots = PreparationReservation::execution_slots;
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    assert_eq!(slots(&config), cpus.clamp(8, 32));
    let rows = 20_000;
    // One data file: one fragment.
    let slot = rows * 3 + 1024;
    let base = 32 * 1024 * 1024;
    assert_eq!(PreparationReservation::worker_count(&config), 8);
    assert_eq!(
        PreparationReservation::cold_bytes(&config, &manifest, rows),
        base + 9 * slot
    );
    config.embedding.reader_live = true;
    assert_eq!(slots(&config), 8);
    assert_eq!(PreparationReservation::worker_count(&config), 16);
    assert_eq!(
        PreparationReservation::cold_bytes(&config, &manifest, rows),
        base + 17 * slot
    );
    config.reader.concurrency = Some(3);
    assert_eq!(slots(&config), 3);
    assert_eq!(PreparationReservation::worker_count(&config), 6);
    config.embedding.reader_live = false;
    assert_eq!(slots(&config), 3);

    // A further search that does not fit never refuses a grouped result that does.
    let pool = MemoryPool::new(Arc::new(tokio::sync::Semaphore::new(1 << 20)), 0);
    let reservation =
        PreparationReservation::acquire(&config, &manifest, rows, pool.permits.clone()).unwrap();
    let claim = u32::try_from(reservation.extra_bytes.div_ceil(PAGE_BYTES)).unwrap();
    let free = pages(RESULT_BYTES / 2) + claim - 1;
    pool.aggregate
        .forget_permits(pages(RESULT_BYTES) as usize - free as usize);
    let done = std::sync::atomic::AtomicBool::new(false);
    let refused = std::thread::scope(|threads| {
        threads.spawn(|| {
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                assert!(reservation.extra_copy(&pool).is_none());
            }
        });
        let refused = (0..100_000)
            .filter(|_| pool.aggregate.try_acquire_many(free).is_err())
            .count();
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        refused
    });
    assert_eq!(refused, 0);
}

/// A namespace created again never reads through the session of the one it
/// replaced. Without room for a session of its own, it asks for the drain
/// that releases the old one, as a restart would have.
#[test]
fn a_replaced_namespace_gets_its_own_session_or_the_handover() {
    let mib = 1024 * 1024u64;
    let pool = |cap: u64| {
        MemoryPool::new(
            Arc::new(tokio::sync::Semaphore::new((cap / PAGE_BYTES) as usize)),
            0,
        )
    };
    let needed = (64 * mib, 64 * mib);
    let tight = pool(256 * mib);
    let old = NativeSession::acquire(tight.clone(), needed, 0, None, "first").unwrap();
    assert_eq!(old.bytes(), 160 * mib);
    let same = NativeSession::acquire(tight.clone(), needed, 0, Some(old.clone()), "first");
    assert!(Arc::ptr_eq(&same.unwrap(), &old));
    let replaced = NativeSession::acquire(tight, needed, 0, Some(old.clone()), "second");
    assert_eq!(
        replaced.unwrap_err(),
        ReaderError::PreparationBudgetExhausted
    );

    let roomy = pool(512 * mib);
    let old = NativeSession::acquire(roomy.clone(), needed, 0, None, "first").unwrap();
    let new = NativeSession::acquire(roomy, needed, 0, Some(old.clone()), "second").unwrap();
    assert!(!Arc::ptr_eq(&new, &old));
    assert_eq!(new.bytes(), 160 * mib);
}

#[test]
fn native_session_retries_with_smaller_capacity_under_concurrent_claim() {
    let mib = 1024 * 1024u64;
    let pool = MemoryPool::new(
        Arc::new(tokio::sync::Semaphore::new(
            (200 * mib / PAGE_BYTES) as usize,
        )),
        0,
    );
    let mut stolen = None;
    let contender = pool.clone();
    let session = NativeSession::acquire_with(
        pool.clone(),
        (100 * mib, 60 * mib),
        40 * mib,
        None,
        "first",
        || {
            if stolen.is_none() {
                stolen = contender.try_claim(80 * mib);
            }
        },
    )
    .unwrap();
    assert!(stolen.is_some());
    // 200 MiB - 80 MiB stolen - 40 MiB warm reserve = 80 MiB valid smaller session.
    assert_eq!(session.bytes(), 80 * mib);
    assert_eq!(
        pool.permits.available_permits() as u64 * PAGE_BYTES,
        40 * mib
    );
}

#[test]
fn next_generation_admission_reclaims_cached_centroids_under_tight_budget() {
    use arrow_array::{FixedSizeListArray, types::Float16Type};
    use half::f16;

    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let (warm, scratch) = PreparationReservation::warm_estimate(&config, &manifest, 1);
    let warm_pages = usize::try_from(warm.div_ceil(PAGE_BYTES)).unwrap();
    let cold = PreparationReservation::cold_bytes(&config, &manifest, 1);
    let settled_pages = usize::try_from((cold + scratch).div_ceil(PAGE_BYTES)).unwrap();
    // Exact budget for one settled generation plus one concurrent warm reload.
    let pool = MemoryPool::new(
        Arc::new(tokio::sync::Semaphore::new(settled_pages + warm_pages)),
        0,
    );
    let first = PreparationReservation::acquire_from(&config, &manifest, 1, &pool).unwrap();
    assert!(first.settle(0, 0).unwrap().0);
    // Populate an optional centroid cache using permits from the shared pool.
    let rows = (0..16).map(|_| Some(vec![Some(f16::ONE); 512]));
    let centers = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(rows, 512);
    let key = centers.value(0);
    let cached = Arc::new(crate::routing::CachedCentroids::default());
    let cache = crate::routing::CentroidCache {
        budget: 0,
        pool: Some(&pool),
        cached: &cached,
    };
    crate::routing::centroid_order(&centers, key.as_ref(), false, Some(cache), 16).unwrap();
    assert!(cached.has_values());
    assert!(pool.permits.available_permits() < warm_pages);

    // A concurrent warm second generation reclaims the optional cache instead
    // of degrading to cold or forcing a sequential handover.
    let second = PreparationReservation::acquire_from(&config, &manifest, 1, &pool).unwrap();
    assert!(
        second.warm(),
        "second generation must stay warm after reclaim"
    );
    assert!(!cached.has_values());
}

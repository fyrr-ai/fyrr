use super::*;
use futures::{
    FutureExt, StreamExt,
    future::{BoxFuture, Shared, WeakShared},
};
use std::collections::HashMap;

/// Only a complete mask may be reused across requests or routed through
/// partition maps. A listing can hydrate its page without building that mask.
#[derive(Debug)]
pub(crate) enum RowSelection {
    Pending,
    Page(Arc<RowAddrMask>),
    Complete {
        admission: Arc<Admission>,
        // Cached maps may describe different roots or exceed this reader's budget.
        maps_enabled: bool,
    },
}

impl RowSelection {
    pub(super) fn for_request(&self) -> Self {
        match self {
            Self::Complete {
                admission,
                maps_enabled,
            } => Self::Complete {
                admission: admission.clone(),
                maps_enabled: *maps_enabled,
            },
            Self::Pending | Self::Page(_) => Self::Pending,
        }
    }

    pub(crate) fn eligible(&self) -> &Arc<RowAddrMask> {
        match self {
            Self::Pending => {
                static EMPTY: std::sync::LazyLock<Arc<RowAddrMask>> =
                    std::sync::LazyLock::new(|| Arc::new(RowAddrMask::allow_nothing()));
                &EMPTY
            }
            Self::Page(rows) => rows,
            Self::Complete { admission, .. } => &admission.eligible,
        }
    }

    pub(super) fn complete(&self) -> Option<&Arc<Admission>> {
        match self {
            Self::Complete { admission, .. } => Some(admission),
            Self::Pending | Self::Page(_) => None,
        }
    }

    pub(super) fn maps_enabled(&self) -> bool {
        matches!(
            self,
            Self::Complete {
                maps_enabled: true,
                ..
            }
        )
    }

    pub(super) fn disable_maps(&mut self) {
        if let Self::Complete { maps_enabled, .. } = self {
            *maps_enabled = false;
        }
    }
}

impl PreparedReader {
    #[cfg(test)]
    pub(crate) fn admission(&self) -> &Arc<Admission> {
        self.rows.complete().expect("expected a complete row mask")
    }

    /// `rows`: whether the request takes the row mask of its grant. A count and
    /// a listing read under the permission predicate alone.
    pub(crate) async fn request_prologue(
        &mut self,
        rows: bool,
    ) -> Result<(Instant, crate::mirror::IoSnapshot, Telemetry, MirrorRequest)> {
        self.current.filter = None;
        let pin = self.shared.mirror_pin.request();
        let start = Instant::now();
        let before = self.mirror.counters();
        let stage = Instant::now();
        let mut telemetry = Telemetry::default();
        self.refresh_authorization().await?;
        // An HTTP request has no rights before its subject is bound.
        if self.config.reader.http.is_some() && self.scope.principal().is_none() {
            return Err(AuthorizationUnavailable);
        }
        if rows && self.rows.complete().is_none() {
            self.rebuild_admission()
                .await
                .map_err(|_| AuthorizationUnavailable)?;
        }
        let pin = pin?;
        self.stage(&mut telemetry, "admission", stage, before);
        Ok((start, before, telemetry, pin))
    }

    /// Certifies the caller's grant without reading a row. Until
    /// `rebuild_admission` completes for it, no row is selected.
    fn grant(&mut self) -> Result<()> {
        self.scope.refuse();
        self.current.filter = None;
        self.current.admission_build_us = 0;
        self.rows = RowSelection::Pending;
        self.admission_predicate()?;
        self.scope.admitted(self.head.identity.clone());
        Ok(())
    }

    /// Certifies the caller's grant and builds its row mask.
    /// Concurrent cold misses for the same cache key share one scan; errors
    /// are never cached, and cancelling one caller leaves sibling waiters
    /// running while cancelling the last waiter aborts the scan.
    pub(crate) async fn rebuild_admission(&mut self) -> Result<()> {
        // `grant` drops the previous mask: a cancelled build leaves no row
        // selected, and the next request that takes rows builds the mask again.
        self.grant()?;
        let build_started = Instant::now();
        let key = self.cache_key()?;
        let mut stale = None;
        let existing = {
            let mut cache = self
                .namespace
                .admission_cache
                .lock()
                .map_err(|_| AuthorizationUnavailable)?;
            if let Some(entry) = cache.get(&key) {
                ExistingFlight::Cached(entry.admission.clone())
            } else if let Some(shared) =
                cache
                    .admission_flights
                    .join(&key, Result::is_err, &mut stale)
            {
                ExistingFlight::Wait(shared)
            } else {
                ExistingFlight::Miss
            }
        };
        drop(stale);
        let shared = match existing {
            ExistingFlight::Cached(admission) => {
                self.bind(admission);
                self.settle_once().await;
                return Ok(());
            }
            ExistingFlight::Wait(shared) => shared,
            ExistingFlight::Miss => {
                let predicate = Self::predicate(
                    &self.config,
                    &self.identity,
                    &self.policy,
                    self.scope.principal(),
                )?;
                let flight_mirror = self.mirror.for_current_request();
                let mut stale = None;
                let plan = {
                    let mut cache = self
                        .namespace
                        .admission_cache
                        .lock()
                        .map_err(|_| AuthorizationUnavailable)?;
                    if let Some(entry) = cache.get(&key) {
                        Ok(entry.admission.clone())
                    } else {
                        let (
                            unmirrored,
                            mirror_pin,
                            indexes,
                            policy,
                            fallback_probes,
                            admission_cache,
                            flight_key,
                        ) = (
                            self.shared.unmirrored.clone(),
                            self.shared.mirror_pin.clone(),
                            self.shared.indexes.clone(),
                            self.policy.clone(),
                            self.fallback_probes,
                            self.namespace.admission_cache.clone(),
                            key.clone(),
                        );
                        #[cfg(test)]
                        let test_hooks = self.test_hooks.clone();
                        Err(cache.admission_flights.join_or_start(
                            &key,
                            Result::is_err,
                            &mut stale,
                            move |flight_id| {
                                let guard = FlightGuard::new(
                                    admission_cache.clone(),
                                    flight_key.clone(),
                                    flight_id,
                                    FlightKind::Admission,
                                );
                                Self::build_admission_flight(
                                    unmirrored,
                                    flight_mirror,
                                    mirror_pin,
                                    indexes,
                                    policy,
                                    predicate,
                                    fallback_probes,
                                    admission_cache,
                                    flight_key,
                                    flight_id,
                                    guard,
                                    #[cfg(test)]
                                    test_hooks,
                                )
                                .boxed()
                            },
                        ))
                    }
                };
                drop(stale);
                match plan {
                    Ok(admission) => {
                        self.bind(admission);
                        self.settle_once().await;
                        return Ok(());
                    }
                    Err(shared) => shared,
                }
            }
        };
        let admission = shared.await?;
        self.bind(admission);
        self.settle_once().await;
        self.current.admission_build_us = micros(build_started.elapsed());
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_admission_flight(
        unmirrored: Arc<Dataset>,
        flight_mirror: crate::mirror::MirrorStore,
        _mirror_pin: Arc<MirrorLease>,
        indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
        policy: Arc<PolicyArtifact>,
        predicate: String,
        fallback_probes: usize,
        admission_cache: Arc<std::sync::Mutex<AuthorizationCache>>,
        key: AuthorizationCacheKey,
        flight_id: u64,
        mut guard: FlightGuard,
        #[cfg(test)] test_hooks: Arc<crate::serve::TestHooks>,
    ) -> Result<Arc<Admission>> {
        let dataset = unmirrored
            .with_object_store_wrappers([Arc::new(flight_mirror) as Arc<dyn WrappingObjectStore>]);
        let started = Instant::now();
        let mut admitted = 0u64;
        let retired = if policy.retired_sources.is_empty() {
            "0"
        } else {
            "1"
        };
        let mut eligible = {
            let mut eligible = RowAddrTreeMap::new();
            let mut scan = dataset.scan();
            // The source column only tells retired sources apart; without
            // any, the rows the predicate selects are the eligible ones, and
            // an index-served predicate needs no data file at all.
            let by_source = !policy.retired_sources.is_empty();
            let columns: &[&str] = if by_source { &["source_id"] } else { &[] };
            scan.project(columns).map_err(|_| PublicationInvalid)?;
            scan.filter(&predicate)
                .map_err(|_| AuthorizationUnavailable)?
                .with_row_id();
            #[cfg(test)]
            test_hooks.admission_scan.wait_once().await;
            let mut stream = scan
                .try_into_stream()
                .await
                .map_err(|_| StorageUnavailable)?;
            while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
                let sources = if by_source {
                    Some(strings(&batch, "source_id")?)
                } else {
                    None
                };
                admitted += row_masks::admit(
                    &mut eligible,
                    ids(&batch)?.values(),
                    sources,
                    &policy.retired_sources,
                );
            }
            eligible
        };
        // Converts containers to runs where that is smaller; the rows are unchanged.
        eligible.optimize();
        let unindexed = Self::unindexed_rows(&eligible, |fragment| {
            indexes
                .iter()
                .filter(|i| i.name == Layout::VECTOR_INDEX)
                .any(|i| {
                    i.fragment_bitmap
                        .as_ref()
                        .is_some_and(|b| b.contains(fragment))
                })
        })?;
        let eligible = Arc::new(RowAddrMask::from_allowed(eligible));
        let admission = Arc::new(Admission {
            eligible,
            admitted,
            unindexed,
            maps: None,
            fallback_probes,
        });
        let incoming = key.memory_bound() + admission.memory_bound();
        let estimated = entry_estimated_bytes(&key, &admission);
        let (kept, deferred) = {
            let mut cache = admission_cache
                .lock()
                .map_err(|_| AuthorizationUnavailable)?;
            let (kept, deferred) = cache.keep_sized(key.clone(), admission, incoming, estimated);
            cache.remove_flight(FlightKind::Admission, &key, flight_id);
            (kept, deferred)
        };
        guard.disarm();
        drop(deferred);
        let labels = [("retired", retired)];
        crate::metrics::observe(&crate::metrics::ADMISSION_BUILD, &labels, started.elapsed());
        crate::metrics::add(
            &crate::metrics::ADMISSION_ROWS,
            &labels,
            i64::try_from(admitted).unwrap_or(i64::MAX),
        );
        Ok(kept)
    }

    /// Builds the partition maps of the admission, for a request that is about
    /// to probe the index of the built-in vector, unless this reader has them.
    /// Concurrent cold routes for the same cache key share one walk; a walk
    /// that fails or is cancelled leaves none, so Lance's own search under the
    /// permission predicate answers and the next such request walks again.
    pub(super) async fn route(&mut self, telemetry: &mut Telemetry) -> Result<()> {
        if self.rows.complete().is_none()
            || self.rows.maps_enabled()
            || !self.preparation_reservation.warm()
        {
            return Ok(());
        }
        let (stage, before) = (Instant::now(), self.mirror.counters());
        let key = self.cache_key()?;
        // Another worker may have walked for this grant meanwhile.
        if let Some(admission) = self.cached(&key)?
            && self.maps_match(&admission)
        {
            self.bind(admission);
            return Ok(());
        }
        let roots_started = Instant::now();
        if !matches!(self.settle_roots().await, Ok(true))
            || self.vector_roots.get().and_then(Option::as_ref).is_none()
        {
            self.stage(telemetry, "admission", stage, before);
            return Ok(());
        }
        let roots_elapsed = roots_started.elapsed();
        let mut stale = None;
        let plan = {
            let mut cache = self
                .namespace
                .admission_cache
                .lock()
                .map_err(|_| AuthorizationUnavailable)?;
            if let Some(entry) = cache.get(&key)
                && self.maps_match(&entry.admission)
            {
                Ok(entry.admission.clone())
            } else {
                let (
                    unmirrored,
                    flight_mirror,
                    mirror_pin,
                    indexes,
                    vector_roots,
                    preparation_reservation,
                    admission,
                ) = (
                    self.shared.unmirrored.clone(),
                    self.mirror.for_current_request(),
                    self.shared.mirror_pin.clone(),
                    self.shared.indexes.clone(),
                    self.vector_roots.clone(),
                    self.preparation_reservation.clone(),
                    self.rows
                        .complete()
                        .ok_or(AuthorizationUnavailable)?
                        .clone(),
                );
                let (fallback_probes, admission_cache, flight_key) = (
                    self.fallback_probes,
                    self.namespace.admission_cache.clone(),
                    key.clone(),
                );
                #[cfg(test)]
                let test_hooks = self.test_hooks.clone();
                Err(cache.route_flights.join_or_start(
                    &key,
                    |result| result.outcome.is_err(),
                    &mut stale,
                    move |flight_id| {
                        let guard = FlightGuard::new(
                            admission_cache.clone(),
                            flight_key.clone(),
                            flight_id,
                            FlightKind::Route,
                        );
                        Self::build_route_flight(
                            unmirrored,
                            flight_mirror,
                            mirror_pin,
                            indexes,
                            vector_roots,
                            preparation_reservation,
                            admission,
                            fallback_probes,
                            admission_cache,
                            flight_key,
                            flight_id,
                            guard,
                            roots_elapsed,
                            #[cfg(test)]
                            test_hooks,
                        )
                        .boxed()
                    },
                ))
            }
        };
        drop(stale);
        match plan {
            Ok(admission) => {
                self.bind(admission);
                self.stage(telemetry, "admission", stage, before);
            }
            Err(shared) => {
                let result = shared.await;
                self.fallback_probes = self.fallback_probes.max(result.fallback_probes);
                self.stage(telemetry, "admission", stage, before);
                if result.cache_unavailable {
                    return Err(AuthorizationUnavailable);
                }
                if let Ok(Some(admission)) = result.outcome {
                    self.bind(admission);
                }
            }
        }
        Ok(())
    }

    /// What stdio builds before it serves: its one subject is known then, so
    /// its walk is outside every request.
    pub(crate) async fn prepare_admission(&mut self) -> Result<()> {
        self.rebuild_admission().await?;
        self.route(&mut Telemetry::default()).await
    }

    /// The first binding of a warm generation settles its reservation; a
    /// failure leaves it unsettled, as a failed walk did, for the next one.
    async fn settle_once(&mut self) {
        if self.preparation_reservation.unsettled() {
            let _ = self.settle_roots().await;
        }
    }

    /// Opens the roots of the vector index and returns to the pool what the
    /// reservation holds beyond them. Whether the generation is warm: roots
    /// above their estimate leave it cold.
    pub(super) async fn settle_roots(&mut self) -> Result<bool> {
        use lance::cache::DeepSizeOf;
        if !self.preparation_reservation.warm() {
            self.generation_state = GenerationState::Cold;
            self.rows.disable_maps();
            return Ok(false);
        }
        // The files are copied whole first: the roots are opened from them, and
        // the walk reads every partition of every vector segment, which paged
        // costs several small ranged requests per partition (tens of thousands
        // at 3,000,000 rows); whole, one request a file. A file the mirror has
        // no room for, or that does not match the manifest, is not kept and
        // both read pages as before.
        let _ = self
            .mirror
            .prewarm_if_room(
                self.namespace.control_backend.clone(),
                &PreparationReservation::vector_index_files(&self.manifest)
                    .cloned()
                    .collect::<Vec<_>>(),
            )
            .await;
        let roots = self.vector_roots.clone();
        let roots = roots
            .get_or_try_init(|| async {
                // Open shared vector roots on their own dedicated mirror handle
                // (sharing `shared.totals` and the disk mirror, with private
                // `IoCounters`) so no worker's live request counters are ever
                // pinned to shared roots; credit the open-time delta once to
                // the initiating request.
                let roots_mirror = self.mirror.worker();
                let dataset = self
                    .shared
                    .unmirrored
                    .with_object_store_wrappers([
                        Arc::new(roots_mirror.clone()) as Arc<dyn WrappingObjectStore>
                    ]);
                let mut segments = Vec::new();
                for metadata in self
                    .shared
                    .indexes
                    .iter()
                    .filter(|i| i.name == Layout::VECTOR_INDEX)
                {
                    match dataset
                        .open_vector_index("vector", &metadata.uuid, &NoOpMetricsCollector)
                        .await
                    {
                        Ok(segment) => segments.push(segment),
                        Err(_) => {
                            self.mirror.add_request_counters(roots_mirror.counters());
                            return Err(PartitionMapUnavailable);
                        }
                    }
                }
                self.mirror.add_request_counters(roots_mirror.counters());
                // The partition table is read by the first walk, after the settlement:
                // the settlement keeps its bound, if the claim has room for it.
                let table = if segments.is_empty() {
                    0
                } else {
                    self.partition_table_bytes()?
                };
                let bytes = segments.iter().map(|root| root.deep_size_of() as u64).sum();
                let (warm, excess) = self.preparation_reservation.settle(bytes, table)?;
                if !warm {
                    // Drop over-budget roots before returning their excess warm
                    // permits and store `None` so no sibling ever pins them.
                    drop(segments);
                    drop(excess);
                    return Ok(None);
                }
                Ok::<_, ReaderError>(Some(VectorRoots {
                    segments,
                    mirror: roots_mirror,
                    table: tokio::sync::OnceCell::new(),
                }))
            })
            .await?;
        let warm = roots.is_some() && self.preparation_reservation.warm();
        if !warm {
            if self.vector_roots.get().and_then(Option::as_ref).is_some() {
                self.vector_roots = Arc::default();
            }
            self.generation_state = GenerationState::Cold;
            self.rows.disable_maps();
        }
        Ok(warm)
    }

    /// The cache key of the certified grant on the pinned publication.
    fn cache_key(&self) -> Result<AuthorizationCacheKey> {
        Ok(AuthorizationCacheKey {
            namespace: self.config.namespace.name.clone(),
            incarnation: self.manifest.incarnation.clone(),
            subject: self.scope.http_key().cloned().unwrap_or(self.principal()?),
            identity: self.head.identity.digest.clone(),
            identity_generation: self.head.identity.generation,
            policy: self.head.policy.digest.clone(),
            policy_generation: self.head.policy.generation,
            content: self.manifest.lance_version,
        })
    }

    /// Whether the certified grant admits every live row that holds a document:
    /// a check of near words against it can set none aside (`FuzzyRights`). No
    /// predicate admits a state marker, so such a grant admits exactly the live
    /// rows less the markers. The rows are counted on the first fuzzy query of a
    /// content version, not when a subject binds; a count that failed admits no
    /// grant as every document.
    pub(super) async fn every_content_row(&self) -> bool {
        match self.rows.complete() {
            Some(admission) => self.content_rows().await == Some(admission.admitted),
            None => false,
        }
    }

    /// The live rows of this content version that hold a document, not a state
    /// marker: counted once per version for every subject and worker, `None` if
    /// the count failed (no grant is then taken to admit every document).
    /// Queries that need it at once await the one count.
    async fn content_rows(&self) -> Option<u64> {
        // The publication's own cell first: its workers count at most once,
        // whatever the cache keeps meanwhile; within it the cache's cell, shared
        // with another publication of the same version.
        let rows = self.shared.content_rows.clone();
        *rows
            .get_or_init(|| async {
                let (incarnation, version) =
                    (&self.manifest.incarnation, self.manifest.lance_version);
                let kept = self
                    .namespace
                    .admission_cache
                    .lock()
                    .ok()
                    .map(|mut cache| cache.content_rows(incarnation, version));
                match kept {
                    Some(rows) => *rows.get_or_init(|| content_rows(&self.dataset)).await,
                    None => content_rows(&self.dataset).await,
                }
            })
            .await
    }

    fn cached(&self, key: &AuthorizationCacheKey) -> Result<Option<Arc<Admission>>> {
        Ok(self
            .namespace
            .admission_cache
            .lock()
            .map_err(|_| AuthorizationUnavailable)?
            .get(key)
            .map(|entry| entry.admission.clone()))
    }

    fn bind(&mut self, admission: Arc<Admission>) {
        let maps_enabled = self.preparation_reservation.warm() && self.maps_match(&admission);
        self.fallback_probes = self.fallback_probes.max(admission.fallback_probes);
        self.rows = RowSelection::Complete {
            admission,
            maps_enabled,
        };
    }

    /// Admits the rows of a listing's page, which its scan selected under the
    /// permission predicate, unless the mask of the grant is complete: then the
    /// page is checked against it.
    pub(crate) fn admit_page(&mut self, page: impl Iterator<Item = u64>) {
        if self.rows.complete().is_none() {
            self.rows = RowSelection::Page(Arc::new(RowAddrMask::from_allowed(page.collect())));
        }
    }

    /// Eligible rows in fragments that no vector segment covers. Equal to
    /// filtering every eligible row by fragment coverage, without visiting rows.
    pub(super) fn unindexed_rows(
        eligible: &RowAddrTreeMap,
        covered: impl Fn(u32) -> bool,
    ) -> Result<RowAddrTreeMap> {
        let mut tail = RowAddrTreeMap::new();
        for (fragment, _) in eligible.iter() {
            // The scan inserts rows only, never whole fragments.
            let rows = eligible
                .get_fragment_bitmap(*fragment)
                .ok_or(AuthorizationUnavailable)?;
            if !covered(*fragment) {
                tail.insert_bitmap(*fragment, rows.clone());
            }
        }
        Ok(tail)
    }

    /// Whether a cached admission's partition maps describe this reader's
    /// vector roots: same segments in the same order with the same partitions.
    fn maps_match(&self, admission: &Admission) -> bool {
        let segments = || {
            self.shared
                .indexes
                .iter()
                .filter(|i| i.name == Layout::VECTOR_INDEX)
        };
        admission.maps.as_ref().is_some_and(|maps| {
            self.vector_roots
                .get()
                .and_then(Option::as_ref)
                .is_some_and(|roots| {
                    let mut uuid_buf = [0u8; 36];
                    roots.len() == maps.len()
                        && segments().count() == maps.len()
                        && segments()
                            .zip(roots.iter())
                            .zip(maps)
                            .all(|((meta, root), map)| {
                                &*meta.uuid.hyphenated().encode_lower(&mut uuid_buf)
                                    == map.segment.as_str()
                                    && map.admitted.len() == root.total_partitions()
                            })
                })
        })
    }

    /// The partition maps of `admission.eligible`, shared across concurrent
    /// cold routes for the same cache key.
    #[allow(clippy::too_many_arguments)]
    async fn build_route_flight(
        dataset: Arc<Dataset>,
        flight_mirror: crate::mirror::MirrorStore,
        _mirror_pin: Arc<MirrorLease>,
        indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
        vector_roots: Arc<tokio::sync::OnceCell<Option<VectorRoots>>>,
        preparation_reservation: Arc<PreparationReservation>,
        admission: Arc<Admission>,
        mut fallback_probes: usize,
        admission_cache: Arc<std::sync::Mutex<AuthorizationCache>>,
        key: AuthorizationCacheKey,
        flight_id: u64,
        mut guard: FlightGuard,
        roots_elapsed: std::time::Duration,
        #[cfg(test)] test_hooks: Arc<crate::serve::TestHooks>,
    ) -> RouteResult {
        let Some(roots) = vector_roots.get().and_then(Option::as_ref) else {
            return RouteResult {
                outcome: Err(PartitionMapUnavailable),
                fallback_probes,
                cache_unavailable: false,
            };
        };
        crate::metrics::observe(
            &crate::metrics::PARTITION_WALK,
            &[("phase", "roots")],
            roots_elapsed,
        );
        // The fallback search probes as many partitions as the largest segment
        // the walk reached, as when every grant walked by row.
        let reached = std::sync::atomic::AtomicUsize::new(0);
        let table = roots
            .table
            .get_or_try_init(|| {
                Self::partition_table(
                    &dataset,
                    &flight_mirror,
                    &indexes,
                    &preparation_reservation,
                    roots,
                    &reached,
                    #[cfg(test)]
                    &test_hooks,
                )
            })
            .await;
        let reached = match table {
            Ok(Some(_)) => roots.len(),
            // The walk by row below raises them itself.
            Ok(None) => 0,
            Err(_) => reached.into_inner(),
        };
        for index in roots.iter().take(reached) {
            fallback_probes = fallback_probes.max(index.total_partitions());
        }
        let table = match table {
            Ok(table) => table,
            Err(error) => {
                return RouteResult {
                    outcome: Err(error),
                    fallback_probes,
                    cache_unavailable: false,
                };
            }
        };
        let started = Instant::now();
        let segments = indexes.iter().filter(|i| i.name == Layout::VECTOR_INDEX);
        let maps = table.as_ref().and_then(|table| {
            segments
                .zip(table.iter())
                .map(|(metadata, table)| {
                    let (admitted, foreign) = table.count(&admission.eligible)?;
                    Some(PartitionMap {
                        segment: metadata.uuid.to_string(),
                        admitted,
                        indexed_rows: table.indexed_rows(),
                        foreign,
                    })
                })
                .collect::<Option<Vec<_>>>()
        });
        let maps = if let Some(maps) = maps {
            crate::metrics::observe(
                &crate::metrics::PARTITION_WALK,
                &[("phase", "count")],
                started.elapsed(),
            );
            maps
        } else {
            match Self::walk_by_row(
                &flight_mirror,
                &indexes,
                &admission.eligible,
                roots,
                &mut fallback_probes,
                #[cfg(test)]
                &test_hooks,
            )
            .await
            {
                Ok(maps) => maps,
                Err(error) => {
                    return RouteResult {
                        outcome: Err(error),
                        fallback_probes,
                        cache_unavailable: false,
                    };
                }
            }
        };
        if maps.is_empty() {
            return RouteResult {
                outcome: Ok(None),
                fallback_probes,
                cache_unavailable: false,
            };
        }
        let routed = Arc::new(Admission {
            eligible: Arc::clone(&admission.eligible),
            admitted: admission.admitted,
            unindexed: admission.unindexed.clone(),
            maps: Some(maps),
            fallback_probes,
        });
        let incoming = key.memory_bound() + routed.memory_bound();
        let estimated = entry_estimated_bytes(&key, &routed);
        let (kept, deferred) = {
            let Ok(mut cache) = admission_cache.lock() else {
                return RouteResult {
                    outcome: Err(AuthorizationUnavailable),
                    fallback_probes,
                    cache_unavailable: true,
                };
            };
            let (kept, deferred) = cache.keep_sized(key.clone(), routed, incoming, estimated);
            cache.remove_flight(FlightKind::Route, &key, flight_id);
            (kept, deferred)
        };
        guard.disarm();
        drop(deferred);
        RouteResult {
            outcome: Ok(Some(kept)),
            fallback_probes,
            cache_unavailable: false,
        }
    }

    /// Reads every partition of every vector segment once, for the
    /// generation's partition table. `None` when it cannot stand for the walk
    /// by row ([`row_masks::SegmentTable::add`]).
    async fn partition_table(
        dataset: &Dataset,
        flight_mirror: &crate::mirror::MirrorStore,
        indexes: &[lance_table::format::IndexMetadata],
        preparation_reservation: &PreparationReservation,
        roots: &VectorRoots,
        reached: &std::sync::atomic::AtomicUsize,
        #[cfg(test)] test_hooks: &Arc<crate::serve::TestHooks>,
    ) -> Result<Option<Arc<Vec<row_masks::SegmentTable>>>> {
        // Without room kept at the settlement, no table: every grant walks by
        // row, as on main, and nothing is read here.
        if !preparation_reservation.table_room() {
            return Ok(None);
        }
        let started = Instant::now();
        let mut physical = BTreeMap::new();
        for fragment in dataset.manifest().fragments.iter() {
            let (Ok(id), Some(rows)) = (u32::try_from(fragment.id), fragment.physical_rows) else {
                return Ok(None);
            };
            physical.insert(id, rows as u64);
        }
        let mut budget = Self::partition_table_bytes_of(dataset, indexes)?;
        let (mut tables, mut partitions, mut read) = (Vec::new(), 0u64, 0u64);
        let mut complete = true;
        let metrics = DenseSearchMetrics::new();
        let roots_before = roots.mirror.counters();
        for (metadata, index) in indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .zip(roots.iter())
        {
            reached.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // Held before the segment's partitions are read, so leader-cancel
            // tests observe real partition I/O after the leader resets.
            #[cfg(test)]
            test_hooks.partition_walk.wait_once().await;
            let mut table = row_masks::SegmentTable::new(index.total_partitions());
            let covered = |fragment: u32| {
                metadata
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|b| b.contains(fragment))
            };
            let metrics = &metrics;
            // A partition is a few local reads, and an index of the size its rows ask for has
            // thousands of them in every segment: read them INDEX_OPEN_CONCURRENCY at a time.
            let mut files = futures::stream::iter(0..index.total_partitions())
                .map(|partition| async move {
                    let mut stream = index
                        .partition_reader(partition, false, metrics)
                        .await
                        .map_err(|_| PartitionMapUnavailable)?;
                    let mut rows = Vec::new();
                    while let Some(batch) = stream
                        .try_next()
                        .await
                        .map_err(|_| PartitionMapUnavailable)?
                    {
                        rows.extend_from_slice(ids(&batch)?.values());
                    }
                    Ok::<_, ReaderError>((partition, rows))
                })
                .buffered(INDEX_OPEN_CONCURRENCY);
            while let Some((partition, rows)) = match files.try_next().await {
                Ok(next) => next,
                Err(error) => {
                    if metrics.read_iops() > 0 {
                        flight_mirror.add_request_counters(
                            roots.mirror.counters().saturating_sub(roots_before),
                        );
                    }
                    return Err(error);
                }
            } {
                partitions += 1;
                read += rows.len() as u64;
                if !table.add(
                    partition,
                    &rows,
                    covered,
                    |fragment| physical.get(&fragment).copied(),
                    &mut budget,
                ) {
                    complete = false;
                    break;
                }
            }
            if !complete || !table.finish(&mut budget) {
                complete = false;
                break;
            }
            tables.push(table);
        }
        if metrics.read_iops() > 0 {
            flight_mirror
                .add_request_counters(roots.mirror.counters().saturating_sub(roots_before));
        }
        crate::metrics::observe(
            &crate::metrics::PARTITION_WALK,
            &[("phase", "table")],
            started.elapsed(),
        );
        crate::metrics::add(
            &crate::metrics::PARTITION_WALK_PARTITIONS,
            &[],
            i64::try_from(partitions).unwrap_or(i64::MAX),
        );
        crate::metrics::add(
            &crate::metrics::PARTITION_WALK_ROWS,
            &[],
            i64::try_from(read).unwrap_or(i64::MAX),
        );
        Ok(complete.then(|| Arc::new(tables)))
    }

    /// The bound of the generation's partition table, which its settlement keeps.
    fn partition_table_bytes(&self) -> Result<u64> {
        Self::partition_table_bytes_of(&self.dataset, &self.shared.indexes)
    }

    fn partition_table_bytes_of(
        dataset: &Dataset,
        indexes: &[lance_table::format::IndexMetadata],
    ) -> Result<u64> {
        let manifest = dataset.manifest();
        let segments = indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .count();
        // A fragment of unknown rows refuses the table (`partition_table`).
        Ok(PreparationReservation::partition_table_bytes(
            manifest
                .fragments
                .iter()
                .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64),
            segments as u64,
        ))
    }

    /// The partition maps of `eligible` from a read of every partition, row
    /// by row: for a generation whose partition table cannot stand for it.
    async fn walk_by_row(
        flight_mirror: &crate::mirror::MirrorStore,
        indexes: &[lance_table::format::IndexMetadata],
        eligible: &RowAddrMask,
        roots: &VectorRoots,
        fallback_probes: &mut usize,
        #[cfg(test)] test_hooks: &Arc<crate::serve::TestHooks>,
    ) -> Result<Vec<PartitionMap>> {
        let mut maps = Vec::new();
        let (started, mut partitions, mut read) = (Instant::now(), 0u64, 0u64);
        let metrics = DenseSearchMetrics::new();
        let roots_before = roots.mirror.counters();
        for (metadata, index) in indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .zip(roots.iter())
        {
            *fallback_probes = (*fallback_probes).max(index.total_partitions());
            // Held before the segment's partitions are read.
            #[cfg(test)]
            test_hooks.partition_walk.wait_once().await;
            let covered = |fragment: u32| {
                metadata
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|b| b.contains(fragment))
            };
            let metrics = &metrics;
            let counts: Vec<(row_masks::PartitionCount, u64)> =
                match futures::stream::iter(0..index.total_partitions())
                    .map(|partition| async move {
                        let mut stream = index
                            .partition_reader(partition, false, metrics)
                            .await
                            .map_err(|_| PartitionMapUnavailable)?;
                        let (mut count, mut read) = (row_masks::PartitionCount::default(), 0u64);
                        while let Some(batch) = stream
                            .try_next()
                            .await
                            .map_err(|_| PartitionMapUnavailable)?
                        {
                            let batch_ids = ids(&batch)?;
                            read += batch_ids.len() as u64;
                            row_masks::count_partition(
                                &mut count,
                                batch_ids.values(),
                                covered,
                                eligible,
                            );
                        }
                        Ok::<_, ReaderError>((count, read))
                    })
                    .buffered(INDEX_OPEN_CONCURRENCY)
                    .try_collect()
                    .await
                {
                    Ok(counts) => counts,
                    Err(error) => {
                        if metrics.read_iops() > 0 {
                            flight_mirror.add_request_counters(
                                roots.mirror.counters().saturating_sub(roots_before),
                            );
                        }
                        return Err(error);
                    }
                };
            partitions += counts.len() as u64;
            read += counts.iter().map(|count| count.1).sum::<u64>();
            let admitted = counts.iter().map(|count| count.0.admitted).collect();
            let indexed_rows = counts.iter().map(|count| count.0.indexed).sum();
            maps.push(PartitionMap {
                segment: metadata.uuid.to_string(),
                admitted,
                indexed_rows,
                foreign: counts.iter().any(|count| count.0.foreign),
            });
        }
        if metrics.read_iops() > 0 {
            flight_mirror
                .add_request_counters(roots.mirror.counters().saturating_sub(roots_before));
        }
        crate::metrics::observe(
            &crate::metrics::PARTITION_WALK,
            &[("phase", "partitions")],
            started.elapsed(),
        );
        crate::metrics::add(
            &crate::metrics::PARTITION_WALK_PARTITIONS,
            &[],
            i64::try_from(partitions).unwrap_or(i64::MAX),
        );
        crate::metrics::add(
            &crate::metrics::PARTITION_WALK_ROWS,
            &[],
            i64::try_from(read).unwrap_or(i64::MAX),
        );
        Ok::<_, ReaderError>(maps)
    }

    /// Resolves `config.identity.stdio_user` against `identity`.
    ///
    /// For rolling-upgrade compatibility, if the raw `stdio_user` differs from
    /// its trimmed/lowercased form and an older writer's raw key is still
    /// present in `identity` (including on a closed recovery gate or alongside
    /// a connector-created normalized principal), keep using that legacy key
    /// until the upgraded writer republishes under `stdio_principal`.
    fn resolve_stdio_principal<'a>(
        config: &Config,
        identity: &'a IndexedIdentity,
    ) -> Result<(String, &'a fyrr_core::identity::Principal)> {
        let raw = config
            .identity
            .stdio_user
            .as_deref()
            .ok_or(AuthorizationUnavailable)?;
        let normalized =
            crate::storage::stdio_principal(config)?.ok_or(AuthorizationUnavailable)?;
        if raw.trim().to_lowercase() != raw {
            let legacy = hash_principal(config, "key", raw)?;
            if let Some(principal) = identity.principal(&legacy) {
                return Ok((legacy, principal));
            }
        }
        if let Some(principal) = identity.principal(&normalized) {
            return Ok((normalized, principal));
        }
        Err(AuthorizationUnavailable)
    }

    pub(crate) fn principal(&self) -> Result<String> {
        if let Some(principal) = self.scope.principal() {
            Ok(principal.to_owned())
        } else {
            Ok(Self::resolve_stdio_principal(&self.config, &self.identity)?.0)
        }
    }
    /// `rows`: as for `request_prologue`.
    pub(crate) async fn bind_subject(
        &mut self,
        subject: &crate::auth::AuthenticatedSubject,
        rows: bool,
    ) -> Result<()> {
        self.scope.begin(subject);
        self.refresh_authorization().await?;
        // Admission bound the subject to the identity of the head it held. A
        // check since, such as the one a strong read waits for, may serve a
        // newer identity: that one alone decides below (the principal, its
        // tokens and its rows). An identity newer than the one served is
        // refused, as this reader cannot answer for it.
        if !subject.identity.as_ref().is_some_and(|admitted| {
            *admitted == self.head.identity || admitted.generation < self.head.identity.generation
        }) {
            return Err(AuthorizationUnavailable);
        }
        if !crate::auth::unexpired(subject.expires, fyrr_core::clock::now().timestamp()) {
            return Err(AuthorizationUnavailable);
        }
        let principal = self
            .identity
            .principal_for_subject(&subject.key)
            .ok_or(AuthorizationUnavailable)?;
        if principal.tokens.len() > self.config.identity.max_tokens_per_user as usize {
            return Err(AuthorizationUnavailable);
        }
        self.scope.resolve(principal.key.clone());
        if rows {
            self.rebuild_admission().await
        } else {
            self.grant()
        }
    }
    /// How long until [`Self::expire_pin`] releases a retired pin; `None`
    /// for a pin that is not retired or is released already.
    pub(crate) fn pin_expires_in(&self) -> Option<std::time::Duration> {
        if !self.shared.mirror_pin.retired() || self.shared.mirror_pin.expired() {
            return None;
        }
        let age = (fyrr_core::clock::now() - self.manifest.committed_at)
            .to_std()
            .unwrap_or_default();
        Some(
            self.config
                .writer
                .purge_window
                .as_duration()
                .saturating_sub(age),
        )
    }
    pub(crate) fn expire_pin(&self) {
        self.shared.mirror_pin.expire(
            (fyrr_core::clock::now() - self.manifest.committed_at)
                .to_std()
                .unwrap_or_default(),
            self.config.writer.purge_window.as_duration(),
        );
    }

    /// Whether the live head names the pinned publication or a later one of
    /// the same namespace incarnation. A namespace deleted and created again
    /// at the same URI has another incarnation and restarts its sequence.
    pub(crate) fn same_lineage(
        head: &ServingHead,
        publication_id: &str,
        sequence: u64,
        incarnation: &str,
    ) -> bool {
        head.incarnation == incarnation
            && head.content.as_ref().is_some_and(|live| {
                live.sequence > sequence || live.publication_id == publication_id
            })
    }

    pub(crate) fn authorization(&self) -> Result<()> {
        if !Self::same_lineage(
            &self.head,
            &self.manifest.publication_id,
            self.manifest.sequence,
            &self.manifest.incarnation,
        ) {
            // A head of this incarnation with a lower sequence is an older
            // read of the head, not another namespace: sequences only grow
            // within an incarnation. Refuse the request and keep the pin; if
            // the head really went back, the next version check sees it
            // replaced and retires the pin.
            let older_read = self.head.incarnation == self.manifest.incarnation
                && self
                    .head
                    .content
                    .as_ref()
                    .is_some_and(|live| live.sequence < self.manifest.sequence);
            if !older_read {
                // Never serve a namespace that no longer exists at this URI.
                self.shared.mirror_pin.retire();
            }
            return Err(AuthorizationUnavailable);
        }
        if self
            .head
            .content
            .as_ref()
            .is_some_and(|p| p.sequence > self.manifest.sequence)
        {
            self.shared.mirror_pin.retire();
        }
        self.expire_pin();
        let expired = self.shared.mirror_pin.expired();
        if self.policy.namespace != self.config.namespace.name
            || self.identity.namespace != self.config.namespace.name
            || self.policy.generation != self.head.policy.generation
            || self.identity.generation != self.head.identity.generation
            || !crate::storage::directory_published(&self.config, &self.identity)
            || self
                .policy
                .row_acl_sequence
                .is_some_and(|sequence| self.manifest.sequence < sequence)
        {
            return Err(AuthorizationUnavailable);
        }
        if expired {
            return Err(StorageUnavailable);
        }
        if self.config.reader.http.is_none() || self.scope.principal().is_some() {
            Self::principal_tokens(
                &self.config,
                &self.identity,
                &self.policy,
                self.scope.principal(),
            )?;
        }
        Ok(())
    }
    pub(crate) fn admission_predicate(&self) -> Result<String> {
        let predicate = Self::predicate(
            &self.config,
            &self.identity,
            &self.policy,
            self.scope.principal(),
        )?;
        if self.policy.retired_sources.is_empty() {
            return Ok(predicate);
        }
        Ok(format!(
            "({predicate}) AND source_id NOT IN ({})",
            self.policy
                .retired_sources
                .keys()
                .map(|s| sql(s))
                .collect::<Vec<_>>()
                .join(",")
        ))
    }

    /// The token indexes of the principal a predicate is built for, checked
    /// as [`Self::predicate`] needs them; none in a namespace written open.
    /// A check of a grant needs no more: it builds no predicate.
    pub(super) fn principal_tokens<'a>(
        config: &Config,
        identity: &'a IndexedIdentity,
        policy: &PolicyArtifact,
        principal_key: Option<&str>,
    ) -> Result<Option<&'a [u32]>> {
        let principal = if let Some(key) = principal_key {
            identity.principal(key).ok_or(AuthorizationUnavailable)?
        } else {
            Self::resolve_stdio_principal(config, identity)?.1
        };
        // A namespace written open lets every admitted subject read every row of
        // the API's source; the principal and its checks above stay.
        if policy
            .settings
            .namespace
            .write_api
            .as_ref()
            .is_some_and(|api| api.open)
        {
            return Ok(None);
        }
        // A closed recovery gate's identity holds a subject only with readers
        // of its own: one without a token there had every reader withheld,
        // and reads nothing until the gate opens. Elsewhere one without a
        // token is an identity this reader cannot use.
        if principal.tokens.len() > config.identity.max_tokens_per_user as usize
            || (principal.tokens.is_empty() && identity.closed().is_none())
            || principal
                .tokens
                .iter()
                .any(|id| identity.tokens.get(*id as usize).is_none())
        {
            return Err(AuthorizationUnavailable);
        }
        Ok(Some(&principal.tokens))
    }

    pub(super) fn predicate(
        config: &Config,
        identity: &IndexedIdentity,
        policy: &PolicyArtifact,
        principal_key: Option<&str>,
    ) -> Result<String> {
        let Some(ids) = Self::principal_tokens(config, identity, policy, principal_key)? else {
            return Ok(format!(
                "source_id = {}",
                sql(fyrr_core::connector::API_SOURCE_ID)
            ));
        };
        let tokens = ids
            .iter()
            .map(|id| sql(&identity.tokens[*id as usize]))
            .collect::<Vec<_>>();
        let row_acl = if tokens.is_empty() {
            "false".to_owned()
        } else {
            format!("array_has_any(readers, [{}])", tokens.join(","))
        };
        let fixed = &policy.fixed_grants;
        // While a copy's rights are read again, the readers of a withheld
        // source's rows admit no one: they are the rights the copy carried.
        let withheld = identity.closed().map(|r| r.withheld()).unwrap_or_default();
        if fixed.is_empty() && withheld.is_empty() {
            return Ok(row_acl);
        }
        let sources = fixed
            .keys()
            .map(String::as_str)
            .chain(withheld)
            .map(sql)
            .collect::<Vec<_>>()
            .join(",");
        let allowed = fixed
            .iter()
            .filter(|(_, readers)| readers.iter().any(|t| tokens.contains(&sql(t))))
            .map(|(s, _)| sql(s))
            .collect::<Vec<_>>();
        let source_grants = if allowed.is_empty() {
            "false".into()
        } else {
            format!("source_id IN ({})", allowed.join(","))
        };
        Ok(format!(
            "((({row_acl}) AND source_id NOT IN ({sources})) OR ({source_grants}))"
        ))
    }

    pub(crate) async fn interrupted(&mut self) -> Result<bool> {
        self.interrupted_reading(&mut None).await
    }
    /// `interrupted`, keeping in `read` the head it checked against as soon
    /// as it is read, also when the check then fails or does not end.
    pub(crate) async fn interrupted_reading(
        &mut self,
        read: &mut Option<Arc<ServingHead>>,
    ) -> Result<bool> {
        self.current.filter = None;
        let rebuild = self
            .current
            .execution_slot
            .as_ref()
            .is_none_or(|slot| slot.held());
        self.refresh_authorization_inner(rebuild, read).await
    }

    pub(crate) async fn refresh_authorization(&mut self) -> Result<bool> {
        self.refresh_authorization_inner(true, &mut None).await
    }
    pub(super) async fn refresh_authorization_inner(
        &mut self,
        rebuild: bool,
        read: &mut Option<Arc<ServingHead>>,
    ) -> Result<bool> {
        let root = &self.namespace.control_root;
        let store = self.control_store.clone();
        let current = self
            .namespace
            .head_cache
            .read(&store, root)
            .await
            .map_err(|code| {
                if code == crate::storage::StorageError::StorageUnavailable {
                    StorageUnavailable
                } else {
                    AuthorizationUnavailable
                }
            })?;
        *read = Some(current.clone());
        if current.namespace != self.config.namespace.name {
            return Err(AuthorizationUnavailable);
        }
        let policy_changed = current.policy != self.head.policy;
        let changed =
            self.scope.identity_for_refresh() != Some(&current.identity) || policy_changed;
        if changed && !rebuild {
            // An already-materialized answer can only use its original grant.
            // Refuse it without performing native admission work off the slot.
            return Err(AuthorizationUnavailable);
        }
        if policy_changed {
            self.policy = self
                .namespace
                .policy_cache
                .get_or_load(
                    &self.config,
                    store.as_ref(),
                    root,
                    &current.incarnation,
                    &current.policy,
                )
                .await
                .map_err(|_| AuthorizationUnavailable)?;
        }
        let identity_changed = current.identity != self.head.identity;
        // A principal resolved under the older identity is refused; a binding
        // still to resolve one does so from the newer identity (bind_subject).
        let refuse_binding = identity_changed
            && self.scope.http_key().is_some()
            && !self.scope.binding()
            && self.scope.identity_for_refresh() != Some(&current.identity);
        if identity_changed {
            self.scope.invalidate_principal();
            if let Some(subject) = self.scope.http_key() {
                // A principal belongs to the artifact that resolved it. A fresh
                // request resolves its binding again in bind_subject; an older
                // admission must never rebuild under the newer generation.
                let removed = {
                    let mut cache = self
                        .namespace
                        .admission_cache
                        .lock()
                        .map_err(|_| AuthorizationUnavailable)?;
                    cache.remove_subject(subject)
                };
                drop(removed);
            }
            self.identity = self
                .namespace
                .identity_cache
                .get_or_load(
                    &self.config,
                    store.as_ref(),
                    root,
                    &current.incarnation,
                    &current.identity,
                )
                .await
                .map_err(|_| AuthorizationUnavailable)?;
        }
        // Changed inputs cannot certify the old mask if validation fails.
        if changed {
            self.scope.refuse();
        }
        self.head.policy.clone_from(&current.policy);
        self.head.identity.clone_from(&current.identity);
        self.head.content.clone_from(&current.content);
        self.head.incarnation.clone_from(&current.incarnation);
        if refuse_binding {
            self.scope.refuse();
            return Err(AuthorizationUnavailable);
        }
        self.authorization()?;
        if changed && (self.config.reader.http.is_none() || self.scope.principal().is_some()) {
            self.grant()?;
        }
        Ok(changed)
    }
}

#[cfg(test)]
thread_local! {
    /// The content-row counts this thread made.
    pub(super) static CONTENT_COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The live rows of `dataset` that hold a document: all live rows less the
/// state markers the writer keeps beside deleted documents.
pub(super) async fn content_rows(dataset: &lance::Dataset) -> Option<u64> {
    #[cfg(test)]
    CONTENT_COUNTS.with(|count| count.set(count.get() + 1));
    let live = dataset.count_rows(None).await.ok()?;
    let markers = dataset
        // `starts_with`, not `LIKE`, whose `_` would match any character of a
        // source id such as `abfyrr-state-x`.
        .count_rows(Some(format!(
            "starts_with(source_id, '{}')",
            fyrr_core::connector::STATE_SOURCE_PREFIX
        )))
        .await
        .ok()?;
    u64::try_from(live.checked_sub(markers)?).ok()
}

pub(crate) const AUTHORIZATION_CACHE_MAX_BYTES: usize = 128 * 1024 * 1024;
pub(super) const AUTHORIZATION_CACHE_SUBJECTS: usize = 1024;

/// Per-partition admitted row counts of one vector segment. The map names its
/// segment but does not own the root: a cached admission must not keep a
/// generation's native index (and the memory its reservation pays for) alive.
#[derive(Debug)]
pub(crate) struct PartitionMap {
    pub(super) segment: String,
    /// Rows the subject may read in each partition; zero means the partition
    /// is never probed for this subject.
    pub(super) admitted: Vec<u32>,
    /// Rows of the segment's partitions that belong to covered fragments.
    pub(super) indexed_rows: u64,
    /// Whether the segment's files hold admitted rows of fragments it no longer answers for: a
    /// maintenance step that encoded part of a segment again leaves them, and another segment
    /// answers for those rows. A search of the segment then admits only its own fragments.
    pub(crate) foreign: bool,
}

impl PartitionMap {
    pub(crate) fn segment(&self) -> &str {
        &self.segment
    }

    pub(crate) fn admitted_rows(&self) -> u64 {
        self.admitted.iter().map(|rows| u64::from(*rows)).sum()
    }

    /// Indexed rows of the partitions that hold an admitted row, estimated
    /// from the average partition size.
    pub(crate) fn rows_in_allowed_partitions(&self) -> u128 {
        let allowed = self.admitted.iter().filter(|rows| **rows > 0).count() as u128;
        u128::from(self.indexed_rows) * allowed / (self.admitted.len().max(1) as u128)
    }

    /// Admitted rows a query should inspect: as many as `nprobes` partitions
    /// of average size hold, which is what an unrestricted query inspects.
    pub(crate) fn probe_target(&self, nprobes: usize) -> u64 {
        let partitions = self.admitted.len().max(1) as u128;
        u64::try_from(u128::from(self.indexed_rows) * nprobes as u128 / partitions)
            .unwrap_or(u64::MAX)
    }

    /// Indexed rows an unrestricted query inspects: its `nprobes` partitions
    /// of average size, never more than the segment holds.
    pub(crate) fn inspected_rows(&self, nprobes: usize) -> u64 {
        self.probe_target(nprobes).min(self.indexed_rows)
    }
}

/// Authorized data never crosses a subject or publication boundary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct AuthorizationCacheKey {
    pub(super) namespace: String,
    pub(super) incarnation: String,
    pub(super) subject: String,
    pub(super) identity: String,
    pub(super) identity_generation: u64,
    pub(super) policy: String,
    pub(super) policy_generation: u64,
    pub(super) content: u64,
}
impl AuthorizationCacheKey {
    pub(super) fn memory_bound(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.namespace.capacity()
            + self.incarnation.capacity()
            + self.subject.capacity()
            + self.identity.capacity()
            + self.policy.capacity()
    }
}
/// One completed admission: the rows a caller may read and the routing hints
/// derived from them. It is immutable once built. The subject cache and every
/// prepared reader that binds the subject share one `Arc` of it, so a request
/// can neither alter what another request sees nor pay for a private copy.
#[derive(Debug)]
pub(crate) struct Admission {
    pub(crate) eligible: Arc<RowAddrMask>,
    /// Number of live document rows the certified grant admits.
    pub(super) admitted: u64,
    /// Eligible rows of fragments outside the vector index coverage.
    pub(super) unindexed: RowAddrTreeMap,
    pub(super) maps: Option<Vec<PartitionMap>>,
    pub(super) fallback_probes: usize,
}
impl Admission {
    /// Charged per roaring container on top of the serialized bitmap size.
    pub(super) const CONTAINER_OVERHEAD_BYTES: usize = 128;

    #[cfg(test)]
    pub(super) fn nothing() -> Self {
        Self {
            eligible: Arc::new(RowAddrMask::allow_nothing()),
            admitted: 0,
            unindexed: RowAddrTreeMap::new(),
            maps: None,
            fallback_probes: 0,
        }
    }
    pub(super) fn bitmap_bytes(&self) -> usize {
        use lance::cache::DeepSizeOf;
        self.eligible.as_ref().deep_size_of() + self.unindexed.deep_size_of()
    }
    pub(super) fn partition_bytes(&self) -> usize {
        self.maps.as_ref().map_or(0, |m| {
            std::mem::size_of_val(m.as_slice())
                + m.iter()
                    .map(|p| p.admitted.capacity() * 4 + p.segment.capacity())
                    .sum::<usize>()
        })
    }
    /// Lance bitmap accounting and owned buffers, excluding shared native indexes.
    pub(super) fn estimated_private_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.bitmap_bytes() + self.partition_bytes()
    }
    /// Roaring containers of both bitmaps. Each costs a container struct, its
    /// own allocation and allocator slack that the serialized size omits; a
    /// sparse mask (a few rows per 65,536-row chunk) is mostly that overhead.
    pub(super) fn bitmap_containers(&self) -> usize {
        let containers = |rows: &RowAddrTreeMap| {
            rows.iter()
                .map(|(fragment, _)| {
                    rows.get_fragment_bitmap(*fragment)
                        .map_or(1, |bitmap| bitmap.statistics().n_containers as usize)
                })
                .sum::<usize>()
        };
        self.eligible.allow_list().map_or(0, containers) + containers(&self.unindexed)
    }
    /// What the subject cache charges for retaining this admission: an
    /// estimate above its own size. The bitmaps are counted twice because
    /// Lance's serialized size omits the spare capacity of array containers,
    /// plus a fixed charge per container for the overhead it also omits.
    pub(crate) fn memory_bound(&self) -> usize {
        1024 + 2 * self.bitmap_bytes()
            + Self::CONTAINER_OVERHEAD_BYTES * self.bitmap_containers()
            + self.partition_bytes()
            + self.maps.as_ref().map_or(0, |m| m.len() * 128)
    }
}
#[derive(Debug)]
pub(crate) struct CachedAdmission {
    pub(super) _cache_claim: Arc<tokio::sync::OwnedSemaphorePermit>,
    pub(super) admission: Arc<Admission>,
}
#[cfg(test)]
impl CachedAdmission {
    pub(super) fn estimated_private_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.admission.estimated_private_bytes()
    }
}

/// The content-row count of one content version, set by its first count.
pub(crate) type ContentRows = Arc<tokio::sync::OnceCell<Option<u64>>>;

pub(super) type SharedFlight<T> = Shared<BoxFuture<'static, T>>;

pub(super) struct FlightTable<T: Clone + Send + 'static> {
    entries: HashMap<AuthorizationCacheKey, (u64, WeakShared<BoxFuture<'static, T>>)>,
    next_id: u64,
    #[cfg(test)]
    starts: u64,
    #[cfg(test)]
    joins: u64,
}
impl<T: Clone + Send + 'static> Default for FlightTable<T> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            next_id: 0,
            #[cfg(test)]
            starts: 0,
            #[cfg(test)]
            joins: 0,
        }
    }
}
impl<T: Clone + Send + 'static> FlightTable<T> {
    pub(super) fn join(
        &mut self,
        key: &AuthorizationCacheKey,
        is_err: impl Fn(&T) -> bool,
        stale: &mut Option<SharedFlight<T>>,
    ) -> Option<SharedFlight<T>> {
        let (_, weak) = self.entries.get(key)?;
        let shared = weak.upgrade()?;
        if !shared.peek().is_some_and(&is_err) {
            #[cfg(test)]
            {
                self.joins += 1;
            }
            return Some(shared);
        }
        // Drop any completed/errored handle outside the cache mutex.
        *stale = Some(shared);
        None
    }

    pub(super) fn join_or_start(
        &mut self,
        key: &AuthorizationCacheKey,
        is_err: impl Fn(&T) -> bool,
        stale: &mut Option<SharedFlight<T>>,
        start: impl FnOnce(u64) -> BoxFuture<'static, T>,
    ) -> SharedFlight<T> {
        if let Some(shared) = self.join(key, is_err, stale) {
            return shared;
        }
        self.next_id = self.next_id.wrapping_add(1);
        #[cfg(test)]
        {
            self.starts += 1;
        }
        let id = self.next_id;
        let shared = start(id).shared();
        let weak = shared.downgrade().expect("unpolled flight future");
        self.entries.insert(key.clone(), (id, weak));
        shared
    }

    pub(super) fn remove(&mut self, key: &AuthorizationCacheKey, id: u64) {
        if self.entries.get(key).is_some_and(|(cur, _)| *cur == id) {
            self.entries.remove(key);
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

enum ExistingFlight<T> {
    Cached(Arc<Admission>),
    Wait(SharedFlight<T>),
    Miss,
}

#[derive(Clone, Copy)]
pub(super) enum FlightKind {
    Admission,
    Route,
}

#[derive(Clone)]
pub(super) struct RouteResult {
    pub(super) outcome: Result<Option<Arc<Admission>>>,
    pub(super) fallback_probes: usize,
    pub(super) cache_unavailable: bool,
}

/// Removes an in-flight entry if its shared future finishes with an error or is
/// cancelled when its last waiter drops.
pub(super) struct FlightGuard {
    cache: Arc<std::sync::Mutex<AuthorizationCache>>,
    key: Option<AuthorizationCacheKey>,
    id: u64,
    kind: FlightKind,
}
impl FlightGuard {
    pub(super) fn new(
        cache: Arc<std::sync::Mutex<AuthorizationCache>>,
        key: AuthorizationCacheKey,
        id: u64,
        kind: FlightKind,
    ) -> Self {
        Self {
            cache,
            key: Some(key),
            id,
            kind,
        }
    }
    pub(super) fn disarm(&mut self) {
        self.key = None;
    }
}
impl Drop for FlightGuard {
    fn drop(&mut self) {
        if let Some(key) = self.key.take()
            && let Ok(mut cache) = self.cache.lock()
        {
            cache.remove_flight(self.kind, &key, self.id);
        }
    }
}

fn entry_estimated_bytes(key: &AuthorizationCacheKey, admission: &Admission) -> usize {
    key.memory_bound()
        + std::mem::size_of::<CachedAdmission>()
        + admission.estimated_private_bytes()
}

#[derive(Debug)]
struct CacheNode {
    key: Arc<AuthorizationCacheKey>,
    entry: Arc<CachedAdmission>,
    permits: usize,
    estimated_bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

pub(crate) struct AuthorizationCache {
    index: HashMap<Arc<AuthorizationCacheKey>, usize>,
    nodes: Vec<Option<CacheNode>>,
    free: Vec<usize>,
    /// Oldest (LRU) entry; `next` walks toward MRU (`tail`).
    head: Option<usize>,
    /// Newest (MRU) entry; `prev` walks toward LRU (`head`).
    tail: Option<usize>,
    /// Running sum of `entry_estimated_bytes` over all resident entries.
    total_estimated_bytes: usize,
    pub(super) admission_flights: FlightTable<Result<Arc<Admission>>>,
    pub(super) route_flights: FlightTable<RouteResult>,
    /// The live rows of one content version of one namespace incarnation that
    /// hold a document, not a state marker; counted once per version
    /// (`content_rows`), unknown if that failed. Every worker shares the cell,
    /// so queries that need the count at once await one count. A namespace
    /// created again restarts its versions, so the incarnation is part of the key.
    pub(super) content_rows: Option<(String, u64, ContentRows)>,
    pub(super) budget: Arc<tokio::sync::Semaphore>,
    pub(super) max_bytes: usize,
}
impl std::fmt::Debug for AuthorizationCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthorizationCache")
            .field("len", &self.index.len())
            .field("total_estimated_bytes", &self.total_estimated_bytes)
            .field("max_bytes", &self.max_bytes)
            .field("in_flight_admissions", &self.admission_flights.len())
            .field("in_flight_routes", &self.route_flights.len())
            .finish_non_exhaustive()
    }
}
impl Default for AuthorizationCache {
    fn default() -> Self {
        Self::with_max_bytes(AUTHORIZATION_CACHE_MAX_BYTES)
    }
}
impl AuthorizationCache {
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            total_estimated_bytes: 0,
            admission_flights: FlightTable::default(),
            route_flights: FlightTable::default(),
            content_rows: None,
            budget: Arc::new(tokio::sync::Semaphore::new(max_bytes)),
            max_bytes,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.index.len()
    }
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.index.is_empty()
    }
    #[cfg(test)]
    pub(super) fn total_estimated_bytes(&self) -> usize {
        self.total_estimated_bytes
    }
    #[cfg(test)]
    pub(super) fn backing_capacity(&self) -> usize {
        self.nodes.capacity() + self.free.capacity() + self.index.capacity()
    }
    #[cfg(test)]
    pub(super) fn clear(&mut self) {
        self.release_empty_storage();
    }
    /// Resident entries in LRU (`head`) -> MRU (`tail`) order.
    #[cfg(test)]
    pub(super) fn iter(&self) -> Vec<(&AuthorizationCacheKey, &Arc<CachedAdmission>)> {
        let mut out = Vec::with_capacity(self.index.len());
        let mut cursor = self.head;
        while let Some(slot) = cursor {
            let Some(node) = self.nodes[slot].as_ref() else {
                break;
            };
            out.push((node.key.as_ref(), &node.entry));
            cursor = node.next;
        }
        out
    }
    #[cfg(test)]
    pub(super) fn subjects(&self) -> Vec<String> {
        self.iter()
            .into_iter()
            .map(|(k, _)| k.subject.clone())
            .collect()
    }
    #[cfg(test)]
    pub(super) fn in_flight_counts(&self) -> (usize, usize) {
        (self.admission_flights.len(), self.route_flights.len())
    }
    #[cfg(test)]
    pub(super) fn flight_metrics(&self) -> ((u64, u64), (u64, u64)) {
        (
            (self.admission_flights.starts, self.admission_flights.joins),
            (self.route_flights.starts, self.route_flights.joins),
        )
    }

    fn release_empty_storage(&mut self) {
        self.index = HashMap::new();
        self.nodes = Vec::new();
        self.free = Vec::new();
        self.head = None;
        self.tail = None;
        self.total_estimated_bytes = 0;
    }

    fn unlink(&mut self, slot: usize) {
        let Some(node) = self.nodes[slot].as_mut() else {
            return;
        };
        let (prev, next) = (node.prev.take(), node.next.take());
        match prev {
            Some(p) => {
                if let Some(n) = self.nodes[p].as_mut() {
                    n.next = next;
                }
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                if let Some(node) = self.nodes[n].as_mut() {
                    node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
    }

    fn link_mru(&mut self, slot: usize) {
        let old_tail = self.tail.replace(slot);
        if let Some(t) = old_tail {
            if let Some(node) = self.nodes[t].as_mut() {
                node.next = Some(slot);
            }
        } else {
            self.head = Some(slot);
        }
        if let Some(node) = self.nodes[slot].as_mut() {
            node.prev = old_tail;
            node.next = None;
        }
    }

    fn touch(&mut self, slot: usize) {
        if self.tail != Some(slot) {
            self.unlink(slot);
            self.link_mru(slot);
        }
    }

    fn remove_slot(&mut self, slot: usize) -> Option<CacheNode> {
        self.unlink(slot);
        let node = self.nodes[slot].take()?;
        self.index.remove(node.key.as_ref());
        self.total_estimated_bytes = self
            .total_estimated_bytes
            .saturating_sub(node.estimated_bytes);
        self.free.push(slot);
        Some(node)
    }

    fn slot_reclaimable_permits(&self, slot: usize) -> usize {
        self.nodes[slot].as_ref().map_or(0, |node| {
            if Arc::strong_count(&node.entry) == 1
                && Arc::strong_count(&node.entry._cache_claim) == 1
            {
                node.permits
            } else {
                0
            }
        })
    }

    fn evict_slot_deferred(
        &mut self,
        slot: usize,
        deferred: &mut Vec<Arc<Admission>>,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        let node = self.remove_slot(slot)?;
        match Arc::try_unwrap(node.entry) {
            Ok(unwrapped) => {
                deferred.push(unwrapped.admission);
                Some(unwrapped._cache_claim)
            }
            Err(_) => None,
        }
    }

    fn retain_nodes(
        &mut self,
        mut keep: impl FnMut(&AuthorizationCacheKey) -> bool,
    ) -> Vec<Arc<CachedAdmission>> {
        let mut removed = Vec::new();
        let mut cursor = self.head;
        while let Some(slot) = cursor {
            let Some(node) = self.nodes[slot].as_ref() else {
                break;
            };
            let (next, should_keep) = (node.next, keep(node.key.as_ref()));
            if !should_keep && let Some(node) = self.remove_slot(slot) {
                removed.push(node.entry);
            }
            cursor = next;
        }
        if self.index.is_empty() {
            self.release_empty_storage();
        }
        removed
    }

    /// Drops cached entries from other content versions, returning them so the
    /// caller can drop the displaced `Arc<CachedAdmission>` values after
    /// releasing the cache mutex.
    pub(crate) fn retain_content(&mut self, version: u64) -> Vec<Arc<CachedAdmission>> {
        let removed = self.retain_nodes(|key| key.content == version);
        if self
            .content_rows
            .as_ref()
            .is_some_and(|(_, kept, _)| *kept != version)
        {
            self.content_rows = None;
        }
        removed
    }

    pub(super) fn remove_subject(&mut self, subject: &str) -> Vec<Arc<CachedAdmission>> {
        self.retain_nodes(|key| key.subject != subject)
    }

    /// The cell of the content rows of `version` of `incarnation`: the one kept
    /// for them, or a new empty one that replaces the cell of another version.
    pub(crate) fn content_rows(&mut self, incarnation: &str, version: u64) -> ContentRows {
        match &self.content_rows {
            Some((of, kept, rows)) if of == incarnation && *kept == version => rows.clone(),
            _ => {
                let rows = ContentRows::default();
                self.content_rows = Some((incarnation.to_owned(), version, rows.clone()));
                rows
            }
        }
    }

    pub(super) fn remove_flight(&mut self, kind: FlightKind, key: &AuthorizationCacheKey, id: u64) {
        match kind {
            FlightKind::Admission => self.admission_flights.remove(key, id),
            FlightKind::Route => self.route_flights.remove(key, id),
        }
    }

    pub(super) fn get(&mut self, key: &AuthorizationCacheKey) -> Option<Arc<CachedAdmission>> {
        let slot = *self.index.get(key)?;
        self.touch(slot);
        self.nodes[slot]
            .as_ref()
            .map(|node| Arc::clone(&node.entry))
    }

    /// Evict before reserving; held entries keep their permits after eviction.
    /// Verifies enough unpinned permits exist before evicting any entry so an
    /// unsatisfiable reservation never wipes the cache.
    #[cfg(test)]
    pub(super) fn reserve(
        &mut self,
        key: &AuthorizationCacheKey,
        incoming: usize,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        let mut deferred = Vec::new();
        let claim = self.reserve_deferred(key, incoming, &mut deferred);
        drop(deferred);
        claim
    }

    fn reserve_deferred(
        &mut self,
        key: &AuthorizationCacheKey,
        incoming: usize,
        deferred: &mut Vec<Arc<Admission>>,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        if incoming > self.max_bytes {
            return None;
        }
        let incoming_u32 = u32::try_from(incoming).ok()?;
        let existing_slot = self.index.get(key).copied();
        if existing_slot.is_none()
            && self.index.len() < AUTHORIZATION_CACHE_SUBJECTS
            && let Ok(claim) = self.budget.clone().try_acquire_many_owned(incoming_u32)
        {
            return Some(Arc::new(claim));
        }

        // Pre-flight check: ensure available permits plus unpinned entries
        // suffice before evicting anything.
        let available = self.budget.available_permits();
        let existing_reclaimable =
            existing_slot.map_or(0, |slot| self.slot_reclaimable_permits(slot));
        let mut reclaimable = available.saturating_add(existing_reclaimable);
        if reclaimable < incoming {
            let mut cursor = self.head;
            while let Some(slot) = cursor {
                if Some(slot) != existing_slot {
                    reclaimable = reclaimable.saturating_add(self.slot_reclaimable_permits(slot));
                    if reclaimable >= incoming {
                        break;
                    }
                }
                cursor = self.nodes[slot].as_ref().and_then(|node| node.next);
            }
            if reclaimable < incoming {
                return None;
            }
        }

        if let Some(slot) = existing_slot
            && let Some(claim) = self.evict_slot_deferred(slot, deferred)
        {
            if claim.num_permits() == incoming && Arc::strong_count(&claim) == 1 {
                return Some(claim);
            }
            drop(claim);
        }

        let mut cursor = self.head;
        loop {
            if self.index.len() < AUTHORIZATION_CACHE_SUBJECTS
                && let Ok(claim) = self.budget.clone().try_acquire_many_owned(incoming_u32)
            {
                return Some(Arc::new(claim));
            }
            let need_permits = self.budget.available_permits() < incoming;
            let mut victim = None;
            while let Some(slot) = cursor {
                let next = self.nodes[slot].as_ref().and_then(|node| node.next);
                cursor = next;
                if !need_permits || self.slot_reclaimable_permits(slot) > 0 {
                    victim = Some(slot);
                    break;
                }
            }
            let Some(slot) = victim else {
                if self.index.len() >= AUTHORIZATION_CACHE_SUBJECTS
                    && let Some(oldest) = self.head
                {
                    let _ = self.evict_slot_deferred(oldest, deferred);
                    if let Ok(claim) = self.budget.clone().try_acquire_many_owned(incoming_u32) {
                        return Some(Arc::new(claim));
                    }
                }
                return None;
            };
            let _ = self.evict_slot_deferred(slot, deferred);
        }
    }

    /// Retains a complete admission and returns the one of its key to bind: an
    /// entry with partition maps, which another worker made meanwhile, is not
    /// replaced by one without. The caller holds the cache's lock throughout.
    #[cfg(test)]
    pub(super) fn keep(
        &mut self,
        key: AuthorizationCacheKey,
        admission: Arc<Admission>,
    ) -> Arc<Admission> {
        let incoming = key.memory_bound() + admission.memory_bound();
        let estimated = entry_estimated_bytes(&key, &admission);
        let (kept, deferred) = self.keep_sized(key, admission, incoming, estimated);
        drop(deferred);
        kept
    }

    /// Retains a complete admission using `incoming` and `estimated` sizes
    /// precomputed outside the cache mutex, returning any displaced admissions
    /// so the caller drops them after unlocking.
    fn keep_sized(
        &mut self,
        key: AuthorizationCacheKey,
        admission: Arc<Admission>,
        incoming: usize,
        estimated: usize,
    ) -> (Arc<Admission>, Vec<Arc<Admission>>) {
        if admission.maps.is_none()
            && let Some(routed) = self.get(&key)
            && routed.admission.maps.is_some()
        {
            return (routed.admission.clone(), vec![admission]);
        }
        // The cache pays for the one shared admission. Workers that bind it
        // hold the same allocation, so no per-worker copy exists to charge.
        let mut deferred = Vec::new();
        if let Some(claim) = self.reserve_deferred(&key, incoming, &mut deferred) {
            self.insert_sized(
                key,
                CachedAdmission {
                    _cache_claim: claim,
                    admission: admission.clone(),
                },
                estimated,
                &mut deferred,
            );
        }
        (admission, deferred)
    }

    #[cfg(test)]
    pub(super) fn insert(&mut self, key: AuthorizationCacheKey, value: CachedAdmission) {
        let estimated = key.memory_bound() + value.estimated_private_bytes();
        let mut deferred = Vec::new();
        self.insert_sized(key, value, estimated, &mut deferred);
        drop(deferred);
    }

    fn insert_sized(
        &mut self,
        key: AuthorizationCacheKey,
        value: CachedAdmission,
        estimated_bytes: usize,
        deferred: &mut Vec<Arc<Admission>>,
    ) {
        if let Some(&existing) = self.index.get(&key) {
            let _ = self.evict_slot_deferred(existing, deferred);
        }
        let slot = self.free.pop().unwrap_or_else(|| {
            self.nodes.push(None);
            self.nodes.len() - 1
        });
        let key = Arc::new(key);
        let permits = value._cache_claim.num_permits();
        self.nodes[slot] = Some(CacheNode {
            key: Arc::clone(&key),
            entry: Arc::new(value),
            permits,
            estimated_bytes,
            prev: None,
            next: None,
        });
        self.index.insert(key, slot);
        self.link_mru(slot);
        self.total_estimated_bytes = self.total_estimated_bytes.saturating_add(estimated_bytes);
        let estimated = self.total_estimated_bytes;
        let accounted = self.max_bytes - self.budget.available_permits();
        // Fixed numeric operator metrics; no identity labels.
        crate::telemetry::emit(format_args!(
            "authorization_cache subjects={} estimated_private_bytes={estimated} \
                accounted_bytes={accounted} capacity_subjects={AUTHORIZATION_CACHE_SUBJECTS} capacity_bytes={}",
            self.index.len(),
            self.max_bytes
        ));
    }
}

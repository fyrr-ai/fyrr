use super::*;
use futures::StreamExt;

impl PreparedReader {
    /// `rows`: whether the request takes the row mask of its grant. A count and
    /// a listing read under the permission predicate alone.
    pub(crate) async fn request_prologue(
        &mut self,
        rows: bool,
    ) -> Result<(Instant, crate::mirror::IoSnapshot, Telemetry, MirrorRequest)> {
        self.filter_selection = None;
        let pin = self.mirror_pin.request();
        let start = Instant::now();
        let before = self.mirror.counters();
        let stage = Instant::now();
        let mut telemetry = Telemetry::default();
        self.refresh_authorization().await?;
        // An HTTP request has no rights before its subject is bound.
        if self.config.reader.http.is_some() && self.scope.principal().is_none() {
            return Err(AuthorizationUnavailable);
        }
        if rows && !self.rows_admitted {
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
        self.filter_selection = None;
        self.admission_build_us = 0;
        self.admission = Arc::new(Admission::nothing());
        self.rows_admitted = false;
        self.maps_enabled = false;
        self.admission_predicate()?;
        self.scope.admitted(self.head.identity.clone());
        Ok(())
    }

    /// Certifies the caller's grant and builds its row mask.
    pub(crate) async fn rebuild_admission(&mut self) -> Result<()> {
        // `grant` drops the previous mask: a cancelled build leaves no row
        // selected, and the next request that takes rows builds the mask again.
        self.grant()?;
        let build_started = Instant::now();
        let key = self.cache_key()?;
        if let Some(admission) = self.cached(&key)? {
            self.bind(admission);
            self.settle_once().await;
            return Ok(());
        }
        let mut admitted = 0u64;
        let retired = if self.policy.retired_sources.is_empty() {
            "0"
        } else {
            "1"
        };
        let mut eligible = {
            let predicate = Self::predicate(
                &self.config,
                &self.identity,
                &self.policy,
                self.scope.principal(),
            )?;
            let mut eligible = RowAddrTreeMap::new();
            let mut scan = self.dataset.scan();
            // The source column only tells retired sources apart; without
            // any, the rows the predicate selects are the eligible ones, and
            // an index-served predicate needs no data file at all.
            let by_source = !self.policy.retired_sources.is_empty();
            let columns: &[&str] = if by_source { &["source_id"] } else { &[] };
            scan.project(columns).map_err(|_| PublicationInvalid)?;
            scan.filter(&predicate)
                .map_err(|_| AuthorizationUnavailable)?
                .with_row_id();
            #[cfg(test)]
            self.test_hooks.admission_scan.wait_once().await;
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
                    &self.policy.retired_sources,
                );
            }
            eligible
        };
        // Converts containers to runs where that is smaller; the rows are unchanged.
        eligible.optimize();
        let unindexed = Self::unindexed_rows(&eligible, |fragment| {
            self.indexes
                .iter()
                .filter(|i| i.name == Layout::VECTOR_INDEX)
                .any(|i| {
                    i.fragment_bitmap
                        .as_ref()
                        .is_some_and(|b| b.contains(fragment))
                })
        })?;
        let eligible = RowAddrMask::from_allowed(eligible);
        self.keep(
            key,
            Admission {
                eligible,
                admitted: Some(admitted),
                unindexed,
                maps: None,
                fallback_probes: self.fallback_probes,
            },
        )?;
        let labels = [("retired", retired)];
        crate::metrics::observe(
            &crate::metrics::ADMISSION_BUILD,
            &labels,
            build_started.elapsed(),
        );
        crate::metrics::add(
            &crate::metrics::ADMISSION_ROWS,
            &labels,
            i64::try_from(admitted).unwrap_or(i64::MAX),
        );
        self.settle_once().await;
        self.admission_build_us = micros(build_started.elapsed());
        Ok(())
    }

    /// Builds the partition maps of the admission, for a request that is about
    /// to probe the index of the built-in vector, unless this reader has them.
    /// A walk that fails or is cancelled leaves none: Lance's own search under
    /// the permission predicate answers, and the next such request walks again.
    /// Two workers may walk for one grant at once; the later one's maps stay.
    pub(super) async fn route(&mut self, telemetry: &mut Telemetry) -> Result<()> {
        if !self.rows_admitted || self.maps_enabled || !self.preparation_reservation.warm() {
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
        let admission = self.admission.clone();
        let maps = self.partition_admission(&admission.eligible).await;
        self.stage(telemetry, "admission", stage, before);
        let Ok(maps) = maps else { return Ok(()) };
        if maps.is_empty() {
            return Ok(());
        }
        self.keep(
            key,
            Admission {
                eligible: admission.eligible.clone(),
                admitted: admission.admitted,
                unindexed: admission.unindexed.clone(),
                maps: Some(maps),
                fallback_probes: self.fallback_probes,
            },
        )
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
    async fn settle_roots(&mut self) -> Result<bool> {
        use lance::cache::DeepSizeOf;
        if !self.preparation_reservation.warm() {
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
                self.control_backend.clone(),
                &PreparationReservation::vector_index_files(&self.manifest)
                    .cloned()
                    .collect::<Vec<_>>(),
            )
            .await;
        let roots = self.vector_roots.clone();
        let roots = roots
            .get_or_try_init(|| async {
                let mut roots = Vec::new();
                for metadata in self
                    .indexes
                    .iter()
                    .filter(|i| i.name == Layout::VECTOR_INDEX)
                {
                    roots.push(
                        self.dataset
                            .open_vector_index("vector", &metadata.uuid, &NoOpMetricsCollector)
                            .await
                            .map_err(|_| PartitionMapUnavailable)?,
                    );
                }
                Ok::<_, ReaderError>(VectorRoots {
                    segments: roots,
                    table: tokio::sync::OnceCell::new(),
                    degraded_permit: std::sync::OnceLock::new(),
                })
            })
            .await?;
        // The partition table is read by the first walk, after the settlement:
        // the settlement keeps its bound, if the claim has room for it.
        let table = if roots.is_empty() {
            0
        } else {
            self.partition_table_bytes()?
        };
        let bytes = roots.iter().map(|root| root.deep_size_of() as u64).sum();
        let (warm, excess) = self.preparation_reservation.settle(bytes, table)?;
        if !warm {
            if let Some(permit) = excess {
                let _ = roots.degraded_permit.set(permit);
            }
            self.vector_roots = Arc::default();
            self.generation_state = GenerationState::Cold;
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
        match self.admission.admitted {
            Some(admitted) => self.content_rows().await == Some(admitted),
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
        let rows = self.content_rows.clone();
        *rows
            .get_or_init(|| async {
                let (incarnation, version) =
                    (&self.manifest.incarnation, self.manifest.lance_version);
                let kept = self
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
            .admission_cache
            .lock()
            .map_err(|_| AuthorizationUnavailable)?
            .get(key)
            .map(|entry| entry.admission.clone()))
    }

    fn bind(&mut self, admission: Arc<Admission>) {
        self.maps_enabled = self.preparation_reservation.warm() && self.maps_match(&admission);
        self.fallback_probes = self.fallback_probes.max(admission.fallback_probes);
        self.admission = admission;
        self.rows_admitted = true;
    }

    /// Gives a complete admission to the cache and binds the one it keeps.
    fn keep(&mut self, key: AuthorizationCacheKey, admission: Admission) -> Result<()> {
        let kept = self
            .admission_cache
            .lock()
            .map_err(|_| AuthorizationUnavailable)?
            .keep(key, Arc::new(admission));
        self.bind(kept);
        Ok(())
    }

    /// Admits the rows of a listing's page, which its scan selected under the
    /// permission predicate, unless the mask of the grant is complete: then the
    /// page is checked against it. The page stays until the next listing, mask
    /// build or grant; no request that takes the mask reads it (`rows_admitted`).
    pub(crate) fn admit_page(&mut self, page: RowAddrTreeMap) {
        if !self.rows_admitted {
            self.admission = Arc::new(Admission {
                eligible: RowAddrMask::from_allowed(page),
                ..Admission::nothing()
            });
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
            self.indexes
                .iter()
                .filter(|i| i.name == Layout::VECTOR_INDEX)
        };
        admission.maps.as_ref().is_some_and(|maps| {
            self.vector_roots.get().is_some_and(|roots| {
                roots.len() == maps.len()
                    && segments().count() == maps.len()
                    && segments()
                        .zip(roots.iter())
                        .zip(maps)
                        .all(|((meta, root), map)| {
                            map.segment == meta.uuid.to_string()
                                && map.admitted.len() == root.total_partitions()
                        })
            })
        })
    }

    /// The partition maps of the grant `eligible`: from the generation's
    /// partition table, which the first walk of the generation reads, or, where
    /// the table cannot stand for it, from a walk of every partition by row.
    async fn partition_admission(&mut self, eligible: &RowAddrMask) -> Result<Vec<PartitionMap>> {
        let started = Instant::now();
        if !self.settle_roots().await? {
            return Err(PreparationBudgetExhausted);
        }
        let roots = self.vector_roots.clone();
        let roots = roots.get().ok_or(PartitionMapUnavailable)?;
        crate::metrics::observe(
            &crate::metrics::PARTITION_WALK,
            &[("phase", "roots")],
            started.elapsed(),
        );
        // The fallback search probes as many partitions as the largest segment
        // the walk reached, as when every grant walked by row.
        let reached = std::sync::atomic::AtomicUsize::new(0);
        let table = roots
            .table
            .get_or_try_init(|| self.partition_table(roots, &reached))
            .await;
        let reached = match table {
            Ok(Some(_)) => roots.len(),
            // The walk by row below raises them itself.
            Ok(None) => 0,
            Err(_) => reached.into_inner(),
        };
        for index in roots.iter().take(reached) {
            self.fallback_probes = self.fallback_probes.max(index.total_partitions());
        }
        let table = table?;
        let started = Instant::now();
        let segments = self
            .indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX);
        let maps = table.as_ref().and_then(|table| {
            segments
                .zip(table.iter())
                .map(|(metadata, table)| {
                    let (admitted, foreign) = table.count(eligible)?;
                    Some(PartitionMap {
                        segment: metadata.uuid.to_string(),
                        admitted,
                        indexed_rows: table.indexed_rows(),
                        foreign,
                    })
                })
                .collect::<Option<Vec<_>>>()
        });
        if let Some(maps) = maps {
            crate::metrics::observe(
                &crate::metrics::PARTITION_WALK,
                &[("phase", "count")],
                started.elapsed(),
            );
            return Ok(maps);
        }
        self.walk_by_row(eligible, roots).await
    }

    /// Reads every partition of every vector segment once, for the
    /// generation's partition table. `None` when it cannot stand for the walk
    /// by row ([`row_masks::SegmentTable::add`]).
    async fn partition_table(
        &self,
        roots: &VectorRoots,
        reached: &std::sync::atomic::AtomicUsize,
    ) -> Result<Option<Arc<Vec<row_masks::SegmentTable>>>> {
        // Without room kept at the settlement, no table: every grant walks by
        // row, as on main, and nothing is read here.
        if !self.preparation_reservation.table_room() {
            return Ok(None);
        }
        let started = Instant::now();
        let mut physical = BTreeMap::new();
        for fragment in self.dataset.manifest().fragments.iter() {
            let (Ok(id), Some(rows)) = (u32::try_from(fragment.id), fragment.physical_rows) else {
                return Ok(None);
            };
            physical.insert(id, rows as u64);
        }
        let mut budget = self.partition_table_bytes()?;
        let (mut tables, mut partitions, mut read) = (Vec::new(), 0u64, 0u64);
        let mut complete = true;
        for (metadata, index) in self
            .indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .zip(roots.iter())
        {
            reached.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut table = row_masks::SegmentTable::new(index.total_partitions());
            let covered = |fragment: u32| {
                metadata
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|b| b.contains(fragment))
            };
            #[cfg(test)]
            let hooks = &self.test_hooks.clone();
            // A partition is a few local reads, and an index of the size its rows ask for has
            // thousands of them in every segment: read them INDEX_OPEN_CONCURRENCY at a time.
            let mut files = futures::stream::iter(0..index.total_partitions())
                .map(|partition| async move {
                    let mut stream = index
                        .partition_reader(partition, false, &NoOpMetricsCollector)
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
                    // Held after the first partition, while the others are not read.
                    #[cfg(test)]
                    if partition == 0 {
                        hooks.partition_walk.wait_once().await;
                    }
                    Ok::<_, ReaderError>((partition, rows))
                })
                .buffered(INDEX_OPEN_CONCURRENCY);
            while let Some((partition, rows)) = files.try_next().await? {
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
        let manifest = self.dataset.manifest();
        let segments = self
            .indexes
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
        &mut self,
        eligible: &RowAddrMask,
        roots: &VectorRoots,
    ) -> Result<Vec<PartitionMap>> {
        let (indexes, mut maps) = (self.indexes.clone(), Vec::new());
        let (started, mut partitions, mut read) = (Instant::now(), 0u64, 0u64);
        for (metadata, index) in indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .zip(roots.iter())
        {
            self.fallback_probes = self.fallback_probes.max(index.total_partitions());
            #[cfg(test)]
            let hooks = &self.test_hooks.clone();
            let covered = |fragment: u32| {
                metadata
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|b| b.contains(fragment))
            };
            let counts: Vec<(row_masks::PartitionCount, u64)> =
                futures::stream::iter(0..index.total_partitions())
                    .map(|partition| async move {
                        let mut stream = index
                            .partition_reader(partition, false, &NoOpMetricsCollector)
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
                        // Held after the first partition, while the others are not counted.
                        #[cfg(test)]
                        if partition == 0 {
                            hooks.partition_walk.wait_once().await;
                        }
                        Ok::<_, ReaderError>((count, read))
                    })
                    .buffered(INDEX_OPEN_CONCURRENCY)
                    .try_collect()
                    .await?;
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

    pub(crate) fn principal(&self) -> Result<String> {
        if let Some(principal) = self.scope.principal() {
            Ok(principal.to_owned())
        } else {
            hash_principal(
                &self.config,
                "key",
                self.config
                    .identity
                    .stdio_user
                    .as_deref()
                    .ok_or(AuthorizationUnavailable)?,
            )
            .map_err(ReaderError::from)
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
        if subject.identity.as_ref() != Some(&self.head.identity) {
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
        if !self.mirror_pin.retired() || self.mirror_pin.expired() {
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
        self.mirror_pin.expire(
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
                self.mirror_pin.retire();
            }
            return Err(AuthorizationUnavailable);
        }
        if self
            .head
            .content
            .as_ref()
            .is_some_and(|p| p.sequence > self.manifest.sequence)
        {
            self.mirror_pin.retire();
        }
        self.expire_pin();
        let expired = self.mirror_pin.expired();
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
        let key = if let Some(key) = principal_key {
            key.to_owned()
        } else {
            hash_principal(
                config,
                "key",
                config
                    .identity
                    .stdio_user
                    .as_deref()
                    .ok_or(AuthorizationUnavailable)?,
            )?
        };
        let Some(principal) = identity.principal(&key) else {
            return Err(AuthorizationUnavailable);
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
        self.filter_selection = None;
        let rebuild = self.execution_slot.as_ref().is_none_or(|slot| slot.held());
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
        let root = &self.control_root;
        let store = self.control_store.clone();
        let current = self.head_cache.read(&store, root).await.map_err(|code| {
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
            let mut cached = self.policy_cache.lock().await;
            if cached
                .as_ref()
                .is_none_or(|(pointer, _)| pointer != &current.policy)
            {
                let policy = artifact(
                    &self.config,
                    store.as_ref(),
                    root,
                    &current.incarnation,
                    &current.policy,
                )
                .await
                .map_err(|_| AuthorizationUnavailable)?;
                *cached = Some((current.policy.clone(), policy));
            }
            self.policy = cached.as_ref().ok_or(AuthorizationUnavailable)?.1.clone();
        }
        let identity_changed = current.identity != self.head.identity;
        let refuse_binding = identity_changed
            && self.scope.http_key().is_some()
            && self.scope.identity_for_refresh() != Some(&current.identity);
        if identity_changed {
            self.scope.invalidate_principal();
            if let Some(subject) = self.scope.http_key() {
                // A principal belongs to the artifact that resolved it. A fresh
                // request resolves its binding again in bind_subject; an older
                // admission must never rebuild under the newer generation.
                let mut cache = self
                    .admission_cache
                    .lock()
                    .map_err(|_| AuthorizationUnavailable)?;
                cache.entries.retain(|(key, _)| &key.subject != subject);
                cache.entries.shrink_to_fit();
            }
            let mut cached = self.identity_cache.lock().await;
            if cached
                .as_ref()
                .is_none_or(|(pointer, _)| pointer != &current.identity)
            {
                let identity = artifact(
                    &self.config,
                    store.as_ref(),
                    root,
                    &current.incarnation,
                    &current.identity,
                )
                .await
                .map_err(|_| AuthorizationUnavailable)?;
                *cached = Some((current.identity.clone(), identity));
            }
            self.identity = cached.as_ref().ok_or(AuthorizationUnavailable)?.1.clone();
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
#[derive(Debug, Clone, PartialEq, Eq)]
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
    pub(crate) eligible: RowAddrMask,
    /// The rows the certified grant admits; none for a listing's page and
    /// before a binding. Equal to the live rows that hold a document, the grant
    /// admits every document (`PreparedReader::every_content_row`).
    pub(crate) admitted: Option<u64>,
    /// Eligible rows of fragments outside the vector index coverage.
    pub(super) unindexed: RowAddrTreeMap,
    pub(super) maps: Option<Vec<PartitionMap>>,
    pub(super) fallback_probes: usize,
}
impl Admission {
    /// Charged per roaring container on top of the serialized bitmap size.
    pub(super) const CONTAINER_OVERHEAD_BYTES: usize = 128;

    /// Admits nothing; the state of a reader before its first binding.
    pub(crate) fn nothing() -> Self {
        Self {
            eligible: RowAddrMask::allow_nothing(),
            admitted: None,
            unindexed: RowAddrTreeMap::new(),
            maps: None,
            fallback_probes: 0,
        }
    }
    pub(super) fn bitmap_bytes(&self) -> usize {
        use lance::cache::DeepSizeOf;
        self.eligible.deep_size_of() + self.unindexed.deep_size_of()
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
pub(super) struct CachedAdmission {
    pub(super) _cache_claim: Arc<tokio::sync::OwnedSemaphorePermit>,
    pub(super) admission: Arc<Admission>,
}
impl CachedAdmission {
    pub(super) fn estimated_private_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.admission.estimated_private_bytes()
    }
}

/// The content-row count of one content version, set by its first count.
pub(crate) type ContentRows = Arc<tokio::sync::OnceCell<Option<u64>>>;

#[derive(Debug)]
pub(crate) struct AuthorizationCache {
    pub(super) entries: std::collections::VecDeque<(AuthorizationCacheKey, Arc<CachedAdmission>)>,
    /// The live rows of one content version of one namespace incarnation that
    /// hold a document, not a state marker; counted once per version
    /// (`content_rows`), unknown if that failed. Every worker shares the cell,
    /// so queries that need the count at once await one count. A namespace
    /// created again restarts its versions, so the incarnation is part of the key.
    pub(super) content_rows: Option<(String, u64, ContentRows)>,
    pub(super) budget: Arc<tokio::sync::Semaphore>,
    pub(super) max_bytes: usize,
}
impl Default for AuthorizationCache {
    fn default() -> Self {
        Self::with_max_bytes(AUTHORIZATION_CACHE_MAX_BYTES)
    }
}
impl AuthorizationCache {
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            entries: Default::default(),
            content_rows: None,
            budget: Arc::new(tokio::sync::Semaphore::new(max_bytes)),
            max_bytes,
        }
    }
    pub(crate) fn retain_content(&mut self, version: u64) {
        self.entries.retain(|(key, _)| key.content == version);
        self.entries.shrink_to_fit();
        if self
            .content_rows
            .as_ref()
            .is_some_and(|(_, kept, _)| *kept != version)
        {
            self.content_rows = None;
        }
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
    pub(super) fn get(&mut self, key: &AuthorizationCacheKey) -> Option<Arc<CachedAdmission>> {
        let i = self.entries.iter().position(|(k, _)| k == key)?;
        let entry = self.entries.remove(i)?;
        let result = entry.1.clone();
        self.entries.push_back(entry);
        Some(result)
    }
    /// Evict before reserving; held entries keep their permits after eviction.
    /// The caller must not insert the entry until this succeeds.
    pub(super) fn reserve(
        &mut self,
        key: &AuthorizationCacheKey,
        incoming: usize,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        if incoming > self.max_bytes {
            return None;
        }
        self.entries.retain(|(k, _)| k != key);
        self.entries.shrink_to_fit();
        loop {
            if self.entries.len() < AUTHORIZATION_CACHE_SUBJECTS
                && let Ok(claim) = self
                    .budget
                    .clone()
                    .try_acquire_many_owned(u32::try_from(incoming).ok()?)
            {
                return Some(Arc::new(claim));
            }
            self.entries.pop_front()?;
            self.entries.shrink_to_fit();
        }
    }
    /// Retains a complete admission and returns the one of its key to bind: an
    /// entry with partition maps, which another worker made meanwhile, is not
    /// replaced by one without. The caller holds the cache's lock throughout.
    pub(super) fn keep(
        &mut self,
        key: AuthorizationCacheKey,
        admission: Arc<Admission>,
    ) -> Arc<Admission> {
        if admission.maps.is_none()
            && let Some(routed) = self.get(&key)
            && routed.admission.maps.is_some()
        {
            return routed.admission.clone();
        }
        // The cache pays for the one shared admission. Workers that bind it
        // hold the same allocation, so no per-worker copy exists to charge.
        let incoming = key.memory_bound() + admission.memory_bound();
        if let Some(claim) = self.reserve(&key, incoming) {
            self.insert(
                key,
                CachedAdmission {
                    _cache_claim: claim,
                    admission: admission.clone(),
                },
            );
        }
        admission
    }
    pub(super) fn insert(&mut self, key: AuthorizationCacheKey, value: CachedAdmission) {
        self.entries.push_back((key, Arc::new(value)));
        let estimated = self
            .entries
            .iter()
            .map(|(k, e)| k.memory_bound() + e.estimated_private_bytes())
            .sum::<usize>();
        let accounted = self.max_bytes - self.budget.available_permits();
        // Fixed numeric operator metrics; no identity labels.
        crate::telemetry::emit(format_args!(
            "authorization_cache subjects={} estimated_private_bytes={estimated} \
                accounted_bytes={accounted} capacity_subjects={AUTHORIZATION_CACHE_SUBJECTS} capacity_bytes={}",
            self.entries.len(),
            self.max_bytes
        ));
    }
}

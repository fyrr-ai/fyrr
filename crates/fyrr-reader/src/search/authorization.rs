use super::authorization_cache::{AdmissionPlan, AdmissionResult, FlightGuard, RouteResult};
use super::*;
use futures::{FutureExt, StreamExt};

/// Only a complete mask may be reused across requests or routed through
/// partition maps. A listing can hydrate its page without building that mask.
#[derive(Debug)]
pub(crate) enum RowSelection {
    Pending,
    Page(Arc<RowAddrMask>),
    Filtered(Arc<Admission>),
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
            Self::Pending | Self::Page(_) | Self::Filtered(_) => Self::Pending,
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
            Self::Complete { admission, .. } | Self::Filtered(admission) => &admission.eligible,
        }
    }

    pub(crate) fn request_only(&self) -> bool {
        matches!(self, Self::Page(_) | Self::Filtered(_))
    }

    pub(super) fn dense_admission(&self) -> Option<&Arc<Admission>> {
        match self {
            Self::Filtered(admission) => Some(admission),
            _ => self.complete(),
        }
    }

    pub(super) fn complete(&self) -> Option<&Arc<Admission>> {
        match self {
            Self::Complete { admission, .. } => Some(admission),
            Self::Pending | Self::Page(_) | Self::Filtered(_) => None,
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
    pub(super) fn unrestricted(&self) -> bool {
        self.current.filter.is_none()
            && self
                .rows
                .complete()
                .is_some_and(|a| a.all_physical_rows_admitted)
    }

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
        let pin = self.generation.publication.mirror_pin.request();
        let start = Instant::now();
        let before = self.mirror.counters();
        let stage = Instant::now();
        let mut telemetry = Telemetry::default();
        self.refresh_authorization().await?;
        self.current.granted = true;
        // An HTTP request has no rights before its subject is bound.
        if self.current.public {
            self.public_admission(rows).await?;
        } else if self.namespace.config.reader.http.is_some() && self.scope.principal().is_none() {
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

    /// Public requests never resolve a principal. Both the writer's policy and
    /// the pinned data must describe the one open API source.
    fn check_public(&self, head: &ServingHead) -> Result<()> {
        let config = &self.namespace.config;
        self.check_publication(head)?;
        self.check_pin(head)?;
        if !config
            .reader
            .http
            .as_ref()
            .is_some_and(|http| http.public_read)
            || config.namespace.name != head.namespace
            || head.policy != self.head.policy
            || head
                .content
                .as_ref()
                .is_none_or(|p| p.publication_id != self.manifest.publication_id)
            || self.policy.namespace != head.namespace
            || self.policy.generation != head.policy.generation
            || !self
                .policy
                .settings
                .namespace
                .write_api
                .as_ref()
                .is_some_and(|api| api.open)
            || !self
                .manifest
                .settings
                .namespace
                .write_api
                .as_ref()
                .is_some_and(|api| api.open)
            || !self.policy.fixed_grants.is_empty()
            || !self.policy.retired_sources.is_empty()
            || self
                .policy
                .row_acl_sequence
                .is_some_and(|seq| self.manifest.sequence < seq)
            || self
                .manifest
                .chains
                .keys()
                .any(|id| id != fyrr_core::connector::API_SOURCE_ID)
        {
            return Err(AuthorizationUnavailable);
        }
        Ok(())
    }

    async fn public_admission(&mut self, rows: bool) -> Result<()> {
        let admission = self
            .generation
            .public_rows
            .get_or_try_init(|| async {
                let admission = self
                    .flight(None, self.mirror.for_current_request())
                    .admit(self.policy.clone(), Self::api_predicate(), false)
                    .await?;
                // Chains alone cannot prove the contents of a copied dataset.
                if content_rows(&self.dataset).await != Some(admission.admitted) {
                    return Err(AuthorizationUnavailable);
                }
                Ok(admission)
            })
            .await?
            .clone();
        // The generation-wide mask proves that every content row belongs to
        // the open API source. A withdrawal needs a mask keyed by policy too.
        if !self.policy.hidden_documents.is_empty() {
            self.rows = RowSelection::Pending;
            return if rows {
                self.build_rows().await
            } else {
                Ok(())
            };
        }
        self.bind(admission);
        self.settle_once().await;
        Ok(())
    }

    /// Certifies the caller's grant without reading a row. Until
    /// `rebuild_admission` completes for it, no row is selected.
    fn grant(&mut self) -> Result<()> {
        self.scope.refuse();
        self.current.filter = None;
        self.current.admission_build_us = 0;
        self.rows = RowSelection::Pending;
        // Certify the principal even on a cache hit. Only a scan needs SQL.
        self.check_principal()?;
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
        self.build_rows().await
    }

    async fn build_rows(&mut self) -> Result<()> {
        let build_started = Instant::now();
        let (admission, built) = match self.admission_plan()? {
            AdmissionPlan::Cached(admission) => (admission, false),
            AdmissionPlan::Wait(shared) => (shared.await?, true),
        };
        self.bind(admission);
        self.settle_once().await;
        if built {
            self.current.admission_build_us = micros(build_started.elapsed());
        }
        Ok(())
    }

    fn admission_plan(&self) -> Result<AdmissionPlan<AdmissionResult>> {
        let key = self.cache_key()?;
        {
            let mut cache = self.lock_admissions()?;
            if let Some(admission) = cache.lookup(&key) {
                return Ok(AdmissionPlan::Cached(admission));
            }
            if let Some(shared) = cache.admission_flights.join(&key) {
                return Ok(AdmissionPlan::Wait(shared));
            }
        }

        // Prepare the scan outside the mutex, then recheck for a worker
        // that finished or started one in the meantime.
        let predicate = self.row_predicate()?;
        let flight_mirror = self.mirror.for_current_request();
        let mut cache = self.lock_admissions()?;
        if let Some(admission) = cache.lookup(&key) {
            return Ok(AdmissionPlan::Cached(admission));
        }
        let shared =
            cache
                .admission_flights
                .join_or_start(key, &self.namespace.admission_cache, |guard| {
                    self.flight(Some(guard), flight_mirror)
                        .admit(self.policy.clone(), predicate, true)
                        .boxed()
                });
        Ok(AdmissionPlan::Wait(shared))
    }

    /// A query can use a partial mask only for the lifetime of this request.
    /// No row outside the complete set of text matches can win a lexical slot.
    pub(super) async fn admit_matches(&mut self, args: &QueryRequest) -> Result<()> {
        let search = &args.search;
        let lexical = |retrieval| match retrieval {
            Some(Retrieval::Lexical) => true,
            Some(Retrieval::Vector) => false,
            None => !self.published().embedding().reader_live,
        };
        let subs = args.members.sub_queries.as_deref().unwrap_or_default();
        let mut predicate = self.row_predicate()?;
        let filter = search.filter_tree();
        if let Some(tree) = &filter {
            let sql = crate::filter::published_filter(tree.tree(), &self.manifest)?;
            predicate = format!("({predicate}) AND ({sql})");
        }
        if search.exact == Some(true)
            || search.vector.is_some()
            || search.vectors.is_some()
            || search.vector_attribute.is_some()
            || args.members.query_attributes.is_some()
            || args.members.query_fuzziness.is_some()
            || (subs.is_empty() && !lexical(args.members.retrieval))
            || subs.iter().any(|sub| {
                sub.has_dense() || sub.vector_attribute.is_some() || !lexical(sub.retrieval)
            })
        {
            if filter.is_some() {
                // A filtered dense request needs tail counts, but cannot share
                // its narrower admission or partition maps with another query.
                let admission = self
                    .flight(None, self.mirror.for_current_request())
                    .admit(self.policy.clone(), predicate, true)
                    .await?;
                self.rows = RowSelection::Filtered(admission);
                self.settle_once().await;
            } else {
                self.build_rows()
                    .await
                    .map_err(|_| AuthorizationUnavailable)?;
            }
            return Ok(());
        }
        if let Some(query) = search.query.as_deref()
            && self.lexical_miss(query).await
        {
            self.rows = RowSelection::Page(Arc::new(RowAddrMask::allow_nothing()));
            return Ok(());
        }
        let queries = search
            .query
            .iter()
            .chain(search.queries.iter().flatten())
            .chain(subs.iter().filter_map(|sub| sub.query.as_ref()));
        // Use the ordinary index-only grant. Never publish or cache it as an
        // admission: it still includes withdrawals.
        let (grant, _) = Self::admission_rows(
            &self.dataset,
            &predicate,
            &self.policy.retired_sources,
            &BTreeSet::new(),
        )
        .await?;
        let grant = RowAddrMask::from_allowed(grant);
        let manifest = self.manifest.clone();
        let layout = manifest.document_layout();
        if let Some(source) = self.page_source(args, &layout)
            && let Some(query) = search.query.as_deref()
            && search.me.is_none()
            && search.phrase.is_none()
            && args.members.contains.is_none()
        {
            let retrieval = self.effective_retrieval(args);
            let weighted = self.manifest.settings.embedding.is_some()
                && args.members.retrieval != Some(Retrieval::Lexical);
            if !weighted || retrieval.fusion == fyrr_core::config::HybridFusion::L2 {
                return self
                    .admit_lexical_page(
                        args,
                        query,
                        source,
                        grant,
                        weighted.then_some(1.0 - retrieval.dense_weight),
                    )
                    .await;
            }
        }
        let mut allowed = RowAddrTreeMap::new();
        let hidden = self
            .policy
            .hidden_documents
            .iter()
            .map(|key| (key.source_id.as_str(), key.root_id.as_str()))
            .collect();
        for query in queries {
            let matches = self
                .document_matches(
                    query,
                    args.members.query_match == Some(TermMatch::All),
                    &grant,
                    &hidden,
                )
                .await?;
            allowed |= matches.allow_list().ok_or(AuthorizationUnavailable)?;
        }
        self.rows = RowSelection::Page(Arc::new(RowAddrMask::from_allowed(allowed)));
        self.settle_once().await;
        Ok(())
    }

    /// A single-source page has a unique key for each row. Probe the normal
    /// score window and its boundary ties, then exclude any withdrawn winners
    /// and repeat. Only checked rows can enter ranking and its counters.
    async fn admit_lexical_page(
        &mut self,
        args: &QueryRequest,
        query: &str,
        source: &str,
        mut grant: RowAddrMask,
        weight: Option<f64>,
    ) -> Result<()> {
        let text = self.text_match(args, &[query])?;
        let limit = args.effective_limit() as usize;
        let hidden: BTreeSet<_> = self
            .policy
            .hidden_documents
            .iter()
            .filter(|key| key.source_id == source)
            .map(|key| key.root_id.as_str())
            .collect();
        if hidden.is_empty() {
            self.rows = RowSelection::Page(Arc::new(grant));
            self.settle_once().await;
            return Ok(());
        }
        loop {
            let (rows, fetched, ..) = Self::lexical_lane(
                &self.dataset,
                (&grant, false),
                None,
                query,
                &text,
                None,
                LexicalTarget::Page {
                    source,
                    limit,
                    probe: false,
                    warm_indexes: None,
                    weight,
                    defer_keys: false,
                },
            )
            .await?
            .keys()?;
            // The hybrid fallback normalizes over the entire lane. A hidden
            // row below the page can change every score. Use the root index
            // instead of warming vector files this lexical request cannot use.
            if weight.is_some() && fetched > limit as u64 {
                let roots = hidden.iter().map(|s| sql(s)).collect::<Vec<_>>().join(",");
                let (blocked, _) = Self::admission_rows(
                    &self.dataset,
                    &format!("root_id IN ({roots})"),
                    &BTreeMap::new(),
                    &BTreeSet::new(),
                )
                .await?;
                self.rows = RowSelection::Page(Arc::new(grant.also_block(blocked)));
                return Ok(());
            }
            let blocked: RowAddrTreeMap = rows
                .iter()
                .filter(|row| hidden.contains(row.root.as_str()))
                .map(|row| row.row_id)
                .collect();
            if blocked.iter().next().is_none() {
                self.admit_page(rows.iter().map(|row| row.row_id));
                self.settle_once().await;
                return Ok(());
            }
            grant = grant.also_block(blocked);
        }
    }

    /// Keep a complete index result as bitmaps unless there are withdrawals.
    /// Check hidden keys in the same scan as retired sources. A SQL exclusion
    /// here would open the root index of each segment just to build the mask.
    pub(super) async fn admission_rows(
        dataset: &Dataset,
        predicate: &str,
        retired: &BTreeMap<String, RetiredSource>,
        hidden: &BTreeSet<(&str, &str)>,
    ) -> Result<(RowAddrTreeMap, u64)> {
        let columns: &[&str] = if !hidden.is_empty() {
            &["source_id", "root_id"]
        } else if !retired.is_empty() {
            &["source_id"]
        } else {
            &[]
        };
        let mut scan = dataset.scan();
        scan.project(columns).map_err(|_| PublicationInvalid)?;
        scan.filter(predicate)
            .map_err(|_| AuthorizationUnavailable)?
            .with_row_id();
        let mut plan = scan.create_plan().await.map_err(|_| StorageUnavailable)?;
        if columns.is_empty()
            && let Some(rows) = Self::exact_index_rows(dataset, &mut plan).await?
        {
            return Ok(rows);
        }
        let mut stream = lance_datafusion::exec::execute_plan(plan, Default::default())
            .map_err(|_| StorageUnavailable)?;
        let mut eligible = RowAddrTreeMap::new();
        let mut admitted = 0;
        while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            let sources = (!columns.is_empty())
                .then(|| strings(&batch, "source_id"))
                .transpose()?;
            let roots = (!hidden.is_empty())
                .then(|| strings(&batch, "root_id"))
                .transpose()?;
            admitted += row_masks::admit(
                &mut eligible,
                ids(&batch)?.values(),
                sources,
                |row, source| {
                    retired.contains_key(source)
                        || roots.is_some_and(|roots| hidden.contains(&(source, roots.value(row))))
                },
            );
        }
        Ok((eligible, admitted))
    }

    /// Builds the partition maps of the admission, for a request that is about
    /// to probe the index of the built-in vector, unless this reader has them.
    /// Concurrent cold routes for the same cache key share one walk; a walk
    /// that fails or is cancelled leaves none, so Lance's own search under the
    /// permission predicate answers and the next such request walks again.
    pub(super) async fn route(&mut self) -> Result<()> {
        if self.rows.complete().is_none()
            || self.rows.maps_enabled()
            || !self.generation.reservation.warm()
        {
            return Ok(());
        }
        if self.current.public && self.policy.hidden_documents.is_empty() {
            let started = Instant::now();
            if !matches!(self.settle_roots().await, Ok(true)) {
                return Ok(());
            }
            let generation = self.generation.clone();
            let routed = generation
                .public_route
                .get_or_try_init(|| async {
                    let admission = self.rows.complete().ok_or(AuthorizationUnavailable)?;
                    let result = self
                        .flight(None, self.mirror.for_current_request())
                        .route(
                            admission.clone(),
                            generation.roots.clone(),
                            generation.reservation.clone(),
                            started.elapsed(),
                        )
                        .await;
                    self.fallback_probes = self.fallback_probes.max(result.fallback_probes);
                    result.outcome?.ok_or(PartitionMapUnavailable)
                })
                .await;
            match routed {
                Ok(admission) => self.bind(admission.clone()),
                Err(AuthorizationUnavailable) => return Err(AuthorizationUnavailable),
                Err(_) => {}
            }
            return Ok(());
        }
        let key = self.cache_key()?;
        // Another worker may have walked for this grant meanwhile.
        if let Some(admission) = self.cached(&key)?
            && self.maps_match(&admission)
        {
            self.bind(admission);
            return Ok(());
        }
        let roots_started = Instant::now();
        if !matches!(self.settle_roots().await, Ok(true)) || self.generation.roots().is_none() {
            return Ok(());
        }
        let roots_elapsed = roots_started.elapsed();
        let plan = {
            let mut cache = self.lock_admissions()?;
            if let Some(admission) = cache.lookup(&key)
                && self.maps_match(&admission)
            {
                AdmissionPlan::Cached(admission)
            } else {
                let admission = self.rows.complete().ok_or(AuthorizationUnavailable)?;
                AdmissionPlan::Wait(cache.route_flights.join_or_start(
                    key,
                    &self.namespace.admission_cache,
                    |guard| {
                        self.flight(Some(guard), self.mirror.for_current_request())
                            .route(
                                admission.clone(),
                                self.generation.roots.clone(),
                                self.generation.reservation.clone(),
                                roots_elapsed,
                            )
                            .boxed()
                    },
                ))
            }
        };
        match plan {
            AdmissionPlan::Cached(admission) => self.bind(admission),
            AdmissionPlan::Wait(shared) => {
                let result = shared.await;
                self.fallback_probes = self.fallback_probes.max(result.fallback_probes);
                match result.outcome {
                    Ok(Some(admission)) => self.bind(admission),
                    Err(AuthorizationUnavailable) => return Err(AuthorizationUnavailable),
                    // A missing or unreadable map leaves the row grant intact.
                    Ok(None) | Err(_) => {}
                }
            }
        }
        Ok(())
    }

    /// Wait for the request before choosing between a complete withdrawal
    /// mask and one restricted to the rows matching its scoring terms.
    pub(super) fn defer_document_keys(&self) -> bool {
        !self.policy.hidden_documents.is_empty()
    }

    /// What stdio builds before it serves: its one subject is known then, so
    /// its walk is outside every request.
    pub(crate) async fn prepare_admission(&mut self) -> Result<()> {
        if self.defer_document_keys() {
            return self.grant();
        }
        self.rebuild_admission().await?;
        self.route().await
    }

    /// The first binding of a warm generation settles its reservation; a
    /// failure leaves it unsettled, as a failed walk did, for the next one.
    async fn settle_once(&mut self) {
        if self.generation.reservation.unsettled() {
            let _ = self.settle_roots().await;
        }
    }

    /// Opens the roots of the vector index and returns to the pool what the
    /// reservation holds beyond them. Whether the generation is warm: roots
    /// above their estimate leave it cold.
    pub(super) async fn settle_roots(&mut self) -> Result<bool> {
        use lance::cache::DeepSizeOf;
        if !self.generation.reservation.warm() {
            self.mark_cold();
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
        let roots = self.generation.roots.clone();
        let roots = roots
            .get_or_try_init(|| async {
                // Open shared vector roots on their own dedicated mirror handle
                // (sharing `shared.totals` and the disk mirror, with private
                // `IoCounters`) so no worker's live request counters are ever
                // pinned to shared roots; credit the open-time delta once to
                // the initiating request.
                let roots_mirror = self.mirror.worker();
                let dataset = self
                    .generation
                    .publication
                    .unmirrored
                    .with_object_store_wrappers([
                        Arc::new(roots_mirror.clone()) as Arc<dyn WrappingObjectStore>
                    ]);
                let mut segments = Vec::new();
                for metadata in self
                    .generation
                    .publication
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
                    partition_table_bytes(&self.dataset, &self.generation.publication.indexes)
                };
                let bytes = segments.iter().map(|root| root.deep_size_of() as u64).sum();
                let (warm, excess) = self.generation.reservation.settle(bytes, table)?;
                if !warm {
                    // Drop over-budget roots before returning their excess warm
                    // permits and store `None` so no sibling ever pins them.
                    drop(segments);
                    drop(excess);
                    return Ok(None);
                }
                Ok::<_, ReaderError>(Some(VectorRoots {
                    segments,
                    cache_fits: self
                        .generation
                        .publication
                        .native_session
                        .fits(PreparationReservation::cache_bytes(&self.manifest)),
                    same_routing: Default::default(),
                    centroid_budget: Default::default(),
                    centroids: Default::default(),
                    mirror: roots_mirror,
                    table: tokio::sync::OnceCell::new(),
                }))
            })
            .await?;
        let warm = roots.is_some() && self.generation.reservation.warm();
        if !warm {
            self.mark_cold();
        }
        Ok(warm)
    }

    /// The cache key of the certified grant on the pinned publication.
    fn cache_key(&self) -> Result<AuthorizationCacheKey> {
        Ok(AuthorizationCacheKey {
            namespace: self.published().name().to_owned(),
            incarnation: self.manifest.incarnation.clone(),
            // Authenticated subjects always have a nonempty key.
            subject: if self.current.public {
                String::new()
            } else {
                self.scope.http_key().cloned().unwrap_or(self.principal()?)
            },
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
        let rows = self.generation.publication.content_rows.clone();
        *rows
            .get_or_init(|| async {
                let (incarnation, version) =
                    (&self.manifest.incarnation, self.manifest.lance_version);
                let kept = self
                    .lock_admissions()
                    .ok()
                    .map(|mut cache| cache.content_rows(incarnation, version));
                match kept {
                    Some(rows) => *rows.get_or_init(|| content_rows(&self.dataset)).await,
                    None => content_rows(&self.dataset).await,
                }
            })
            .await
    }

    fn lock_admissions(&self) -> Result<std::sync::MutexGuard<'_, AuthorizationCache>> {
        self.namespace
            .admission_cache
            .lock()
            .map_err(|_| AuthorizationUnavailable)
    }

    fn cached(&self, key: &AuthorizationCacheKey) -> Result<Option<Arc<Admission>>> {
        Ok(self.lock_admissions()?.lookup(key))
    }

    fn bind(&mut self, admission: Arc<Admission>) {
        let maps_enabled = self.generation.reservation.warm() && self.maps_match(&admission);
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
            self.generation
                .publication
                .indexes
                .iter()
                .filter(|i| i.name == Layout::VECTOR_INDEX)
        };
        admission.maps.as_ref().is_some_and(|maps| {
            self.generation.roots().is_some_and(|roots| {
                let mut uuid_buf = [0u8; 36];
                roots.len() == maps.len()
                    && segments().count() == maps.len()
                    && segments()
                        .zip(roots.iter())
                        .zip(maps)
                        .all(|((meta, root), map)| {
                            &*meta.uuid.hyphenated().encode_lower(&mut uuid_buf)
                                == map.segment.as_ref()
                                && map.admitted.len() == root.total_partitions()
                        })
            })
        })
    }

    fn flight(
        &self,
        guard: Option<FlightGuard>,
        mirror: crate::mirror::MirrorStore,
    ) -> AdmissionFlight {
        let publication = &self.generation.publication;
        AdmissionFlight {
            guard,
            unmirrored: publication.unmirrored.clone(),
            mirror,
            indexes: publication.indexes.clone(),
            _pin: publication.mirror_pin.clone(),
            fallback_probes: self.fallback_probes,
            #[cfg(test)]
            test_hooks: self.test_hooks.clone(),
        }
    }
}

/// A shared scan or partition walk can outlive the request that starts it.
/// Retain the scan inputs and mirror pin without keeping the request, its
/// execution slot or the publication's native-session reservation alive.
struct AdmissionFlight {
    guard: Option<FlightGuard>,
    unmirrored: Arc<Dataset>,
    mirror: crate::mirror::MirrorStore,
    indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
    _pin: Arc<MirrorLease>,
    fallback_probes: usize,
    #[cfg(test)]
    test_hooks: Arc<crate::serve::TestHooks>,
}

impl AdmissionFlight {
    async fn admit(
        self,
        policy: Arc<PolicyArtifact>,
        predicate: String,
        apply_hidden: bool,
    ) -> AdmissionResult {
        let dataset = self
            .unmirrored
            .with_object_store_wrappers([Arc::new(self.mirror) as Arc<dyn WrappingObjectStore>]);
        let started = Instant::now();
        let retired = if policy.retired_sources.is_empty() {
            "0"
        } else {
            "1"
        };
        #[cfg(test)]
        self.test_hooks.admission_scan.wait_once().await;
        let hidden = policy
            .hidden_documents
            .iter()
            .filter(|_| apply_hidden)
            .map(|key| (key.source_id.as_str(), key.root_id.as_str()))
            .collect();
        let (mut eligible, admitted) =
            PreparedReader::admission_rows(&dataset, &predicate, &policy.retired_sources, &hidden)
                .await?;
        // Converts containers to runs where that is smaller; the rows are unchanged.
        eligible.optimize();
        let unindexed = PreparedReader::unindexed_rows(&eligible, |fragment| {
            self.indexes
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
            all_physical_rows_admitted: dense::all_physical_rows_admitted(
                dataset.manifest(),
                &eligible,
            ),
            eligible,
            admitted,
            unindexed,
            maps: None,
            fallback_probes: self.fallback_probes,
        });
        let kept = match self.guard {
            Some(guard) => guard.keep(admission)?,
            None => admission,
        };
        let labels = [("retired", retired)];
        crate::metrics::observe(&crate::metrics::ADMISSION_BUILD, &labels, started.elapsed());
        crate::metrics::add(
            &crate::metrics::ADMISSION_ROWS,
            &labels,
            i64::try_from(admitted).unwrap_or(i64::MAX),
        );
        Ok(kept)
    }

    async fn route(
        mut self,
        admission: Arc<Admission>,
        vector_roots: Arc<tokio::sync::OnceCell<Option<VectorRoots>>>,
        reservation: Arc<PreparationReservation>,
        roots_elapsed: std::time::Duration,
    ) -> RouteResult {
        let maps = self
            .partition_maps(
                &admission.eligible,
                &vector_roots,
                &reservation,
                roots_elapsed,
            )
            .await;
        let fallback_probes = self.fallback_probes;
        let outcome = maps.and_then(|maps| {
            if maps.is_empty() {
                return Ok(None);
            }
            let routed = Arc::new(Admission {
                all_physical_rows_admitted: admission.all_physical_rows_admitted,
                eligible: Arc::clone(&admission.eligible),
                admitted: admission.admitted,
                unindexed: admission.unindexed.clone(),
                maps: Some(maps.into_boxed_slice()),
                fallback_probes,
            });
            match self.guard {
                Some(guard) => guard.keep(routed).map(Some),
                None => Ok(Some(routed)),
            }
        });
        RouteResult {
            outcome,
            fallback_probes,
        }
    }

    async fn partition_maps(
        &mut self,
        eligible: &RowAddrMask,
        vector_roots: &tokio::sync::OnceCell<Option<VectorRoots>>,
        reservation: &PreparationReservation,
        roots_elapsed: std::time::Duration,
    ) -> Result<Vec<PartitionMap>> {
        let roots = vector_roots
            .get()
            .and_then(Option::as_ref)
            .ok_or(PartitionMapUnavailable)?;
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
            .get_or_try_init(|| self.partition_table(reservation, roots, &reached))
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
                        total: Default::default(),
                        segment: metadata.uuid.to_string().into_boxed_str(),
                        admitted: admitted.into_boxed_slice(),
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
            Ok(maps)
        } else {
            self.walk_by_row(eligible, roots).await
        }
    }

    /// Reads every partition of every vector segment once, for the
    /// generation's partition table. `None` when it cannot stand for the walk
    /// by row ([`row_masks::SegmentTable::add`]).
    async fn partition_table(
        &self,
        preparation_reservation: &PreparationReservation,
        roots: &VectorRoots,
        reached: &std::sync::atomic::AtomicUsize,
    ) -> Result<Option<Arc<Vec<row_masks::SegmentTable>>>> {
        // Without room for a table, walk by row instead.
        if !preparation_reservation.table_room() {
            return Ok(None);
        }
        let started = Instant::now();
        let mut physical = BTreeMap::new();
        for fragment in self.unmirrored.manifest().fragments.iter() {
            let (Ok(id), Some(rows)) = (u32::try_from(fragment.id), fragment.physical_rows) else {
                return Ok(None);
            };
            physical.insert(id, rows as u64);
        }
        let mut budget = partition_table_bytes(&self.unmirrored, &self.indexes);
        let (mut tables, mut partitions, mut read) = (Vec::new(), 0u64, 0u64);
        let mut complete = true;
        let mut prewarmed = false;
        let metrics = DenseSearchMetrics::new();
        let roots_before = roots.mirror.counters();
        for (metadata, index) in self
            .indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .zip(roots.iter())
        {
            reached.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // Held before the segment's partitions are read, so leader-cancel
            // tests observe real partition I/O after the leader resets.
            #[cfg(test)]
            self.test_hooks.partition_walk.wait_once().await;
            // This first walk needs every partition. Beyond one wave of reads,
            // let Lance fill its cache in contiguous windows instead of reading
            // each partition separately and fetching it again for the search.
            // A failed fill still leaves partition_reader to validate every ID.
            if roots.cache_fits && index.total_partitions() > INDEX_OPEN_CONCURRENCY {
                prewarmed = true;
                let _ = index.prewarm().await;
            }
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
                    if prewarmed || metrics.read_iops() > 0 {
                        self.mirror.add_request_counters(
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
        // Lance's prewarm has no metrics argument. Its reads are visible only
        // through the shared mirror, even when every partition_reader hits.
        if prewarmed || metrics.read_iops() > 0 {
            self.mirror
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
        // An incomplete table is discarded in full. No further walk builds one.
        let spare = if complete {
            budget
        } else {
            partition_table_bytes(&self.unmirrored, &self.indexes)
        };
        let _ = roots.centroid_budget.set(spare);
        Ok(complete.then(|| Arc::new(tables)))
    }

    /// The partition maps of `eligible` from a read of every partition, row
    /// by row: for a generation whose partition table cannot stand for it.
    async fn walk_by_row(
        &mut self,
        eligible: &RowAddrMask,
        roots: &VectorRoots,
    ) -> Result<Vec<PartitionMap>> {
        let mut maps = Vec::new();
        let (started, mut partitions, mut read) = (Instant::now(), 0u64, 0u64);
        let metrics = DenseSearchMetrics::new();
        let roots_before = roots.mirror.counters();
        for (metadata, index) in self
            .indexes
            .iter()
            .filter(|i| i.name == Layout::VECTOR_INDEX)
            .zip(roots.iter())
        {
            self.fallback_probes = self.fallback_probes.max(index.total_partitions());
            // Held before the segment's partitions are read.
            #[cfg(test)]
            self.test_hooks.partition_walk.wait_once().await;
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
                            self.mirror.add_request_counters(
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
                total: Default::default(),
                segment: metadata.uuid.to_string().into_boxed_str(),
                admitted,
                indexed_rows,
                foreign: counts.iter().any(|count| count.0.foreign),
            });
        }
        if metrics.read_iops() > 0 {
            self.mirror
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
        Ok(maps)
    }
}

fn partition_table_bytes(dataset: &Dataset, indexes: &[lance_table::format::IndexMetadata]) -> u64 {
    let manifest = dataset.manifest();
    let segments = indexes
        .iter()
        .filter(|i| i.name == Layout::VECTOR_INDEX)
        .count();
    // A fragment of unknown rows refuses the table (`partition_table`).
    PreparationReservation::partition_table_bytes(
        manifest
            .fragments
            .iter()
            .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64),
        segments as u64,
    )
}

impl PreparedReader {
    /// Use the same principal, limits and row predicate for a writer's pinned scan.
    #[cfg(feature = "writer-support")]
    pub fn stdio_access(
        config: &Config,
        identity: &IndexedIdentity,
        policy: &PolicyArtifact,
    ) -> Result<(String, String)> {
        let (key, _) = Self::resolve_stdio_principal(config, identity)?;
        let predicate = Self::predicate(config, identity, policy, Some(&key))?;
        Ok((key, predicate))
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
        let normalized = fyrr_storage::stdio_principal(config)?.ok_or(AuthorizationUnavailable)?;
        if raw.trim().to_lowercase() != raw {
            let legacy = hash_principal(config, "key", raw)?;
            if let Some(principal) = identity.principal(&legacy) {
                return Ok((legacy, principal));
            }
        }
        if let Some(principal) = identity.principal(&normalized) {
            return Ok((normalized, principal));
        }
        Err(if identity.closed().is_some() {
            RecoveryGateClosed
        } else {
            AuthorizationUnavailable
        })
    }

    /// The HTTP subject key, or `None` over stdio.
    pub(crate) fn http_subject(&self) -> Option<&str> {
        self.scope.http_key().map(String::as_str)
    }
    pub(crate) fn principal(&self) -> Result<String> {
        if let Some(principal) = self.scope.principal() {
            Ok(principal.to_owned())
        } else {
            Ok(Self::resolve_stdio_principal(&self.namespace.config, &self.identity)?.0)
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
        if principal.tokens.len() > self.namespace.config.identity.max_tokens_per_user as usize {
            return Err(AuthorizationUnavailable);
        }
        self.scope.resolve(principal.key.clone());
        if rows && !self.defer_document_keys() {
            self.rebuild_admission().await
        } else {
            self.grant()
        }
    }
    /// How long until [`Self::expire_pin`] releases a retired pin; `None`
    /// for a pin that is not retired or is released already.
    pub(crate) fn pin_expires_in(&self) -> Option<std::time::Duration> {
        let pin = &self.generation.publication.mirror_pin;
        if !pin.retired() || pin.expired() {
            return None;
        }
        let age = (fyrr_core::clock::now() - self.manifest.committed_at)
            .to_std()
            .unwrap_or_default();
        Some(
            self.namespace
                .config
                .writer
                .purge_window
                .as_duration()
                .saturating_sub(age),
        )
    }
    pub(crate) fn expire_pin(&self) {
        self.generation.publication.mirror_pin.expire(
            (fyrr_core::clock::now() - self.manifest.committed_at)
                .to_std()
                .unwrap_or_default(),
            self.namespace.config.writer.purge_window.as_duration(),
        );
    }

    /// Whether the live head names the pinned publication or a later one of
    /// the same namespace incarnation. A namespace deleted and created again
    /// at the same URI has another incarnation and restarts its sequence.
    pub(crate) fn same_lineage(head: &ServingHead, manifest: &ContentManifest) -> bool {
        head.incarnation == manifest.incarnation
            && head.content.as_ref().is_some_and(|live| {
                live.sequence > manifest.sequence || live.publication_id == manifest.publication_id
            })
    }

    /// Both namespace reports and row-authorized answers describe a pinned
    /// publication. The same name can now refer to a different namespace.
    pub(super) fn check_publication(&self, head: &ServingHead) -> Result<()> {
        if head.namespace != self.published().name() || !Self::same_lineage(head, &self.manifest) {
            return Err(AuthorizationUnavailable);
        }
        Ok(())
    }

    /// Encoding can outlast a grant or a retired publication. Reports have
    /// no row grant, but follow the same publication lifetime as tool results.
    pub(crate) fn check_answer(&self, require_row_grant: bool) -> Result<()> {
        let head = self
            .namespace
            .head_cache
            .held_in_memory()
            .ok_or(StorageUnavailable)?;
        if self.current.public {
            return self.check_public(&head);
        }
        self.check_publication(&head)?;
        if require_row_grant
            && (head.policy != self.head.policy || head.identity != self.head.identity)
        {
            return Err(AuthorizationUnavailable);
        }
        self.check_pin(&head)
    }

    /// The latest observation can precede the scheduler retiring the pin.
    /// Only a superseded publication has an age limit.
    fn check_pin(&self, head: &ServingHead) -> Result<()> {
        let pin = &self.generation.publication.mirror_pin;
        if head
            .content
            .as_ref()
            .is_some_and(|p| p.sequence > self.manifest.sequence)
        {
            pin.retire();
        }
        if pin.retired() {
            self.expire_pin();
            if pin.expired() {
                return Err(StorageUnavailable);
            }
        }
        Ok(())
    }

    pub(crate) fn authorization(&self) -> Result<()> {
        if !Self::same_lineage(&self.head, &self.manifest) {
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
                self.generation.publication.mirror_pin.retire();
            }
            return Err(AuthorizationUnavailable);
        }
        let pin = self.check_pin(&self.head);
        if self.policy.namespace != self.published().name()
            || self.identity.namespace != self.published().name()
            || self.policy.generation != self.head.policy.generation
            || self.identity.generation != self.head.identity.generation
            || !fyrr_storage::directory_published(&self.namespace.config, &self.identity)
            || self
                .policy
                .row_acl_sequence
                .is_some_and(|sequence| self.manifest.sequence < sequence)
        {
            return Err(AuthorizationUnavailable);
        }
        pin?;
        if self.current.public
            || self.namespace.config.reader.http.is_none()
            || self.scope.principal().is_some()
        {
            self.check_principal()?;
        }
        Ok(())
    }

    pub(super) fn check_principal(&self) -> Result<()> {
        if self.current.public {
            return self.check_public(&self.head);
        }
        Self::principal_tokens(
            &self.namespace.config,
            &self.identity,
            &self.policy,
            self.scope.principal(),
        )
        .map(|_| ())
    }

    fn api_predicate() -> String {
        format!("source_id = {}", sql(fyrr_core::connector::API_SOURCE_ID))
    }

    fn row_predicate(&self) -> Result<String> {
        if self.current.public {
            self.check_public(&self.head)?;
            return Ok(Self::api_predicate());
        }
        Self::predicate(
            &self.namespace.config,
            &self.identity,
            &self.policy,
            self.scope.principal(),
        )
    }

    pub(crate) fn admission_predicate(&self) -> Result<String> {
        let mut predicate = self.row_predicate()?;
        if !self.policy.hidden_documents.is_empty() {
            let hidden = self
                .policy
                .hidden_documents
                .iter()
                .map(|key| {
                    format!(
                        "(source_id={} AND root_id={})",
                        sql(&key.source_id),
                        sql(&key.root_id)
                    )
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            predicate = format!("({predicate}) AND NOT ({hidden})");
        }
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
        // of its own, so it writes none without a token; such a subject reads
        // nothing until the gate opens. Elsewhere one without a token is an
        // identity this reader cannot use.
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
            return Ok(Self::api_predicate());
        };
        let tokens = ids.iter().map(|&id| identity.tokens[id as usize].as_str());
        let row_acl = if ids.is_empty() {
            "false".to_owned()
        } else {
            let list = tokens.clone().map(sql).collect::<Vec<_>>().join(",");
            format!("array_has_any(readers, [{list}])")
        };
        let fixed = &policy.fixed_grants;
        // While a copy's rights are read again, the readers of a withheld
        // source's rows admit no one: they are the rights the copy carried.
        let withheld = identity.closed().map_or_default(|r| r.withheld());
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
        // Preserve the predicate order and sort only the borrowed names for grant lookups.
        let mut held = tokens.collect::<Vec<_>>();
        held.sort_unstable();
        let allowed = fixed
            .iter()
            .filter(|(_, readers)| {
                readers
                    .iter()
                    .any(|t| held.binary_search(&t.as_str()).is_ok())
            })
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

    /// A policy can change grants and settings while this publication is
    /// pinned, but only a new namespace can change its embedding profile.
    pub(super) async fn refreshed_policy(
        &self,
        head: &ServingHead,
        load_error: ReaderError,
    ) -> Result<Arc<PolicyArtifact>> {
        let policy = self
            .namespace
            .policy_cache
            .get_or_load(
                &self.namespace.config,
                self.control_store.as_ref(),
                &self.namespace.control_root,
                &head.incarnation,
                &head.policy,
            )
            .await
            .map_err(|_| load_error)?;
        if policy.settings.embedding != self.manifest.settings.embedding {
            return Err(AuthorizationUnavailable);
        }
        Ok(policy)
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
        let current = if self.current.public {
            // Cached content must never extend the lifetime of public access.
            self.namespace
                .head_cache
                .read_fresh(store.as_ref(), root)
                .await
        } else if self.current.early {
            // The read of a later head, or of the rights it names, belongs to
            // the check that runs and to the search that follows it.
            (self.namespace.head_cache.held_in_memory())
                .filter(|h| h.policy == self.head.policy && h.identity == self.head.identity)
                .ok_or(fyrr_storage::StorageError::AuthorizationUnavailable)
        } else {
            self.namespace.head_cache.read(&store, root).await
        }
        .map_err(|code| {
            if code == fyrr_storage::StorageError::StorageUnavailable {
                StorageUnavailable
            } else {
                AuthorizationUnavailable
            }
        })?;
        *read = Some(current.clone());
        if current.namespace != self.published().name() {
            return Err(AuthorizationUnavailable);
        }
        let policy_changed = current.policy != self.head.policy;
        // Cached content must never extend the lifetime of public access, while
        // policy-only updates (such as freezing a namespace) still advance on admission.
        if self.current.public {
            if policy_changed {
                if !rebuild {
                    return Err(AuthorizationUnavailable);
                }
                self.policy = self
                    .refreshed_policy(&current, AuthorizationUnavailable)
                    .await?;
                if current.identity != self.head.identity {
                    self.identity = self
                        .namespace
                        .identity_cache
                        .get_or_load(
                            &self.namespace.config,
                            store.as_ref(),
                            root,
                            &current.incarnation,
                            &current.identity,
                        )
                        .await
                        .map_err(|_| AuthorizationUnavailable)?;
                }
                self.head = current;
                self.check_public(&self.head)?;
                return Ok(true);
            }
            self.check_public(&current)?;
            if current.identity != self.head.identity {
                self.identity = self
                    .namespace
                    .identity_cache
                    .get_or_load(
                        &self.namespace.config,
                        store.as_ref(),
                        root,
                        &current.incarnation,
                        &current.identity,
                    )
                    .await
                    .map_err(|_| AuthorizationUnavailable)?;
                self.head = current;
            }
            return Ok(false);
        }
        let changed =
            self.scope.identity_for_refresh() != Some(&current.identity) || policy_changed;
        if changed && !rebuild {
            // An already-materialized answer can only use its original grant.
            // Refuse it without performing native admission work off the slot.
            return Err(AuthorizationUnavailable);
        }
        if policy_changed {
            self.policy = self
                .refreshed_policy(&current, AuthorizationUnavailable)
                .await?;
        }
        let identity_changed = current.identity != self.head.identity;
        // A principal resolved under the older identity is refused; a binding
        // still to resolve one does so from the newer identity (bind_subject).
        let refuse_binding = identity_changed && self.scope.must_rebind(&current.identity);
        if identity_changed {
            self.scope.invalidate_principal();
            if let Some(subject) = self.scope.http_key() {
                // Another request may already have built the new mask before
                // the scheduler learned of the change. Retire only old masks.
                let removed = self.lock_admissions()?.retire_subject_through(
                    subject,
                    &self.head.incarnation,
                    self.head.identity.generation,
                );
                drop(removed);
            }
            self.identity = self
                .namespace
                .identity_cache
                .get_or_load(
                    &self.namespace.config,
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
        self.head = current;
        if refuse_binding {
            return Err(AuthorizationUnavailable);
        }
        self.authorization()?;
        if changed
            && (self.namespace.config.reader.http.is_none() || self.scope.principal().is_some())
        {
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

/// Per-partition admitted row counts of one vector segment. The map names its
/// segment but does not own the root: a cached admission must not keep a
/// generation's native index (and the memory its reservation pays for) alive.
#[derive(Debug)]
pub(crate) struct PartitionMap {
    pub(super) total: std::sync::OnceLock<u64>,
    pub(super) segment: Box<str>,
    /// Rows the subject may read in each partition; zero means the partition
    /// is never probed for this subject.
    pub(super) admitted: Box<[u32]>,
    /// Rows of the segment's partitions that belong to covered fragments.
    pub(super) indexed_rows: u64,
    /// Whether the segment's files hold admitted rows of fragments it no longer answers for: a
    /// maintenance step that encoded part of a segment again leaves them, and another segment
    /// answers for those rows. A search of the segment then admits only its own fragments.
    pub(crate) foreign: bool,
}

impl PartitionMap {
    pub(super) fn all_codes_admitted(&self, codes: u64) -> bool {
        !self.foreign && self.admitted_rows() == codes
    }

    pub(crate) fn admitted_rows(&self) -> u64 {
        *self
            .total
            .get_or_init(|| self.admitted.iter().map(|rows| u64::from(*rows)).sum())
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

    /// The earlier stop of a subject who may read the share `s` of the
    /// segment's rows: `ceil(nprobes × (1 ÷ s)^widening)` partitions that hold
    /// `min(admitted, shortlist)` admitted rows. None for a subject who may read
    /// every row, one who may read none, and `widening` 1, which leaves the walk
    /// to [`Self::probe_target`] alone.
    pub(crate) fn widened(
        &self,
        nprobes: usize,
        shortlist: usize,
        widening: f64,
    ) -> Option<(usize, u64)> {
        let admitted = self.admitted_rows();
        if admitted == 0 || admitted >= self.indexed_rows || widening >= 1.0 {
            return None;
        }
        let inverse_share = self.indexed_rows as f64 / admitted as f64;
        // The cast saturates: a limit beyond `usize` is no stop at all.
        #[allow(clippy::cast_possible_truncation)]
        let limit = (nprobes as f64 * inverse_share.powf(widening)).ceil() as usize;
        Some((limit, admitted.min(shortlist as u64)))
    }
}

/// One completed admission: the rows a caller may read and the routing hints
/// derived from them. It is immutable once built. The subject cache and every
/// prepared reader that binds the subject share one `Arc` of it, so a request
/// can neither alter what another request sees nor pay for a private copy.
#[derive(Debug)]
pub(crate) struct Admission {
    pub(super) all_physical_rows_admitted: bool,
    pub(crate) eligible: Arc<RowAddrMask>,
    /// Number of live document rows the certified grant admits.
    pub(super) admitted: u64,
    /// Eligible rows of fragments outside the vector index coverage.
    pub(super) unindexed: RowAddrTreeMap,
    pub(super) maps: Option<Box<[PartitionMap]>>,
    pub(super) fallback_probes: usize,
}
impl Admission {
    /// Charged per roaring container on top of the serialized bitmap size.
    pub(super) const CONTAINER_OVERHEAD_BYTES: usize = 128;

    #[cfg(test)]
    pub(super) fn nothing() -> Self {
        Self {
            all_physical_rows_admitted: false,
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
            std::mem::size_of_val(m.as_ref())
                + m.iter()
                    .map(|p| std::mem::size_of_val(p.admitted.as_ref()) + p.segment.len())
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
        use super::row_masks::containers;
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

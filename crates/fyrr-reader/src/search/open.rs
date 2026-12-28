use super::*;

impl NamespaceResources {
    pub(crate) async fn fresh_head(&self) -> Result<Arc<ServingHead>> {
        Ok(self
            .head_cache
            .read_fresh(self.control_store.as_ref(), &self.control_root)
            .await?)
    }
}

impl PreparedReader {
    /// Charge the read to this worker, including a background warming copy.
    pub(crate) async fn fresh_head(&self) -> Result<Arc<ServingHead>> {
        Ok(self
            .namespace
            .head_cache
            .read_fresh(self.control_store.as_ref(), &self.namespace.control_root)
            .await?)
    }

    pub async fn open(config: &Config) -> Result<Self> {
        let budget = PreparationReservation::pool(config)?;
        Self::open_in(
            Arc::new(config.clone()),
            budget,
            AUTHORIZATION_CACHE_MAX_BYTES,
            None,
        )
        .await
    }
    /// The directory of the mirror of the namespace `config` names.
    pub(crate) fn mirror_dataset_directory(config: &Config) -> Result<std::path::PathBuf> {
        let mirror_path = config
            .mirror_directory(&ProcessEnvironment)
            .ok_or(StorageConfigurationInvalid)?;
        Ok(mirror_path.join(digest(
            format!(
                "{}:{}",
                config.storage.endpoint.as_deref().unwrap_or(""),
                dataset_uri(config)
            )
            .as_bytes(),
        )))
    }
    /// Opens a namespace inside the memory envelope of a reader that is already
    /// running, with `authorization_bytes` for its subject cache. With
    /// `mirror`, its files go to that directory, to share its budget with the
    /// other mirrors there; without it, to a directory of the namespace.
    pub(crate) async fn open_in(
        config: Arc<Config>,
        budget: MemoryPool,
        authorization_bytes: usize,
        mirror: Option<std::path::PathBuf>,
    ) -> Result<Self> {
        let options = Self::storage_options(&config)?;
        let NamespaceStore {
            store: control_backend,
            root: control_root,
            listing,
        } = reader_namespace_store(&config)?;
        let directory = match mirror {
            Some(directory) => directory,
            None => {
                let directory = Self::mirror_dataset_directory(&config)?;
                if let Some(root) = directory.parent() {
                    fyrr_storage::private_directory(root).map_err(|_| StorageUnavailable)?;
                }
                directory
            }
        };
        let mirror = MirrorStore::new(directory, config.reader.mirror_max_bytes)?;
        mirror.bind_dataset(&dataset_uri(&config))?;
        let cache = AuthorizationCache::with_max_bytes(authorization_bytes);
        let namespace = Arc::new(NamespaceResources {
            budget,
            control_store: mirror.wrap("control", control_backend.clone()),
            mirror,
            control_backend,
            control_root,
            listing: Some(listing),
            vector_slot: Arc::downgrade(&cache.vectors),
            vector_capacity: cache.max_bytes / 2,
            vector_fill: Arc::default(),
            scans: Arc::new(tokio::sync::Semaphore::new(
                PreparationReservation::worker_count(&config),
            )),
            admission_cache: Arc::new(std::sync::Mutex::new(cache)),
            policy_cache: Default::default(),
            identity_cache: Default::default(),
            head_cache: HeadCache::new(&config),
            config,
        });
        let head = namespace.fresh_head().await.map_err(|code| {
            if namespace.head_cache.absent() {
                NamespaceUnavailable
            } else {
                code
            }
        })?;
        let reader = Self::open_publication(namespace, options, head, None, None).await?;
        reader.report_cache_degradation(false);
        Ok(reader)
    }
    // Numeric resource telemetry at actual activation only.
    pub(crate) fn report_cache_degradation(&self, previously_degraded: bool) {
        let needed = PreparationReservation::cache_bytes(&self.manifest);
        if !previously_degraded && !self.generation.publication.native_session.fits(needed) {
            emit(format_args!(
                "telemetry native_cache=degraded reason=cache_budget needed_bytes={} \
                    available_bytes={}",
                needed.0.saturating_add(needed.1),
                self.generation.publication.native_session.bytes()
            ));
        }
    }
    fn storage_options(config: &Config) -> Result<fyrr_core::config::StorageOptions> {
        config
            .storage
            .reader_options(&ProcessEnvironment)
            .map_err(|_| StorageConfigurationInvalid)
    }

    /// Use the exact head the version check decided on, even if a replacement
    /// has appeared since. A drained generation need not keep its session alive.
    pub(crate) async fn reopen(
        namespace: Arc<NamespaceResources>,
        head: Arc<ServingHead>,
        session: std::sync::Weak<NativeSession>,
        providers: Providers,
    ) -> Result<Self> {
        let options = Self::storage_options(&namespace.config)?;
        Self::open_publication(namespace, options, head, session.upgrade(), Some(providers)).await
    }

    async fn open_publication(
        namespace: Arc<NamespaceResources>,
        options: fyrr_core::config::StorageOptions,
        head: Arc<ServingHead>,
        shared_session: Option<Arc<NativeSession>>,
        previous: Option<Providers>,
    ) -> Result<Self> {
        let config = &namespace.config;
        let store = &namespace.control_store;
        let root = &namespace.control_root;
        let preparation_budget = &namespace.budget;
        if head.namespace != config.namespace.name {
            return Err(AuthorizationUnavailable);
        }
        let pointer = head.content.as_ref().ok_or(PublicationUnavailable)?;
        let (manifest, policy, identity) = Self::read_publication(
            store.as_ref(),
            root,
            &head,
            pointer,
            config,
            (&namespace.policy_cache, &namespace.identity_cache),
        )
        .await?;
        // The publication was built with the settings the namespace records.
        if !manifest.built_with(&policy.settings) {
            return Err(IncompatibleIndex);
        }
        // The namespace's own settings, not this process's file, define how it is read.
        // A namespace with a reranker needs this file's `[namespace.rerank]`.
        let published = Namespace::new(
            config.clone(),
            &head.namespace,
            Arc::new(policy.settings.clone()),
        )
        .ok_or(IncompatibleIndex)?;
        let (queries, mut reranker) =
            previous.map_or_default(|providers| (providers.query_embeddings, providers.reranker));
        let query_embeddings = match queries {
            _ if policy.settings.embedding.is_none() => None,
            Some(shared) if shared.serves(published.embedding()) => Some(shared),
            // The first open, or a namespace recreated with another profile.
            _ => Some(embedding::QueryEmbeddings::charging(
                published.embedding(),
                preparation_budget.clone(),
                &preparation_budget.spent,
            )?),
        };
        // Binding checks which identical index files are already on disk.
        let mirror = namespace.mirror.clone();
        let (mirror, manifest) = tokio::task::spawn_blocking(move || {
            (Arc::new(mirror.for_publication(&manifest)), manifest)
        })
        .await
        .map_err(|_| StorageUnavailable)?;
        if config.reader.http.is_none() {
            Self::principal_tokens(
                config,
                &identity,
                &policy,
                manifest.has_connector_sources(),
                None,
            )?;
        }
        // A namespace replaced under the open changes its files under the
        // names the open reads: the mirror refuses them, and the open is
        // superseded rather than storage unavailable.
        let superseded = async |code| {
            if code != StorageUnavailable {
                return code;
            }
            match namespace.fresh_head().await {
                Ok(latest) if !Self::same_lineage(&latest, &manifest) => PreparationSuperseded,
                _ => code,
            }
        };
        let (dataset, mirror_pin, native_session, preparation_reservation) =
            match Self::open_generation(
                config,
                &manifest,
                &mirror,
                shared_session,
                preparation_budget,
                options.clone(),
            )
            .await
            {
                Ok(opened) => opened,
                Err(code) => return Err(superseded(code).await),
            };
        let unmirrored = Arc::new(
            fyrr_storage::unmirrored(&dataset, options)
                .await
                .map_err(|_| StorageUnavailable)?,
        );
        let indexes = match verify_indices(&dataset, &manifest, published.settings()).await {
            Ok(indexes) => indexes,
            Err(code) => return Err(superseded(code.into()).await),
        };
        // A disabled policy bypasses reranking but keeps the client available
        // if a later policy re-enables it.
        if published.rerank().is_some() && reranker.is_none() {
            reranker = Some(preparation_budget.spent.reranker()?);
        }
        let mut reader = Self {
            #[cfg(test)]
            test_hooks: Arc::default(),
            current: RequestState::default(),
            generation_state: if preparation_reservation.warm() {
                GenerationState::Serving
            } else {
                GenerationState::Cold
            },
            generation: Generation::new(
                PublicationResources::new(
                    published,
                    Providers {
                        query_embeddings,
                        reranker,
                    },
                    unmirrored,
                    indexes,
                    mirror_pin,
                    native_session,
                ),
                preparation_reservation,
            ),
            control_store: store.clone(),
            dataset,
            manifest: Arc::new(manifest),
            head,
            policy,
            identity,
            scope: scope::RequestScope::new(config.reader.http.is_some()),
            rows: RowSelection::Pending,
            fallback_probes: config.vector_nprobes().saturating_mul(2),
            namespace,
            mirror,
        };
        reader.authorization()?;
        if reader.namespace.config.reader.http.is_none() {
            reader.prepare_admission().await?;
        }
        // The dataset is opened by URI and version, which a namespace created
        // again in its place reuses: its rows are never served under the policy
        // of the namespace it replaced. A newer publication of the same namespace
        // is for the next version check; the requests check their grants against
        // the head read here.
        let latest = reader.fresh_head().await?;
        if !Self::same_lineage(&latest, &reader.manifest) {
            return Err(PreparationSuperseded);
        }
        reader
            .mirror
            .evict_unpinned()
            .await
            .map_err(|_| StorageUnavailable)?;
        Ok(reader)
    }

    /// Read the pinned manifest, policy and identity. All three locations are
    /// known from the head, so the reads run together instead of one after
    /// another. Their results are then judged in the order the sequential code
    /// judged them (manifest read, manifest checks, policy, identity), so every
    /// failure reports the error it reported before.
    pub(super) async fn read_publication(
        store: &dyn object_store::ObjectStore,
        root: &object_store::path::Path,
        head: &ServingHead,
        pointer: &fyrr_core::publication::ContentPointer,
        config: &fyrr_core::config::Config,
        (policy_cache, identity_cache): (
            &ArtifactCache<PolicyArtifact>,
            &ArtifactCache<IndexedIdentity>,
        ),
    ) -> Result<(ContentManifest, Arc<PolicyArtifact>, Arc<IndexedIdentity>)> {
        let manifest_path = fyrr_storage::object_path(root, &pointer.manifest);
        let map_artifact_error = |error| match error {
            fyrr_storage::StorageError::NamespaceLayoutOld => NamespaceLayoutOld,
            _ => AuthorizationUnavailable,
        };
        let (manifest, policy, identity) = tokio::join!(
            read_contract::<ContentManifest>(store, &manifest_path),
            async {
                policy_cache
                    .get_or_load(config, store, root, &head.incarnation, &head.policy)
                    .await
                    .map_err(map_artifact_error)
            },
            async {
                identity_cache
                    .get_or_load(config, store, root, &head.incarnation, &head.identity)
                    .await
                    .map_err(map_artifact_error)
            },
        );
        let manifest = manifest?;
        if manifest.namespace != config.namespace.name
            || manifest.publication_id != pointer.publication_id
            || manifest.lance_version != pointer.lance_version
        {
            return Err(PublicationInvalid);
        }
        Ok((manifest, policy?, identity?))
    }

    async fn open_generation(
        config: &Config,
        manifest: &ContentManifest,
        mirror: &Arc<MirrorStore>,
        shared_session: Option<Arc<NativeSession>>,
        preparation_budget: &MemoryPool,
        options: fyrr_core::config::StorageOptions,
    ) -> Result<(
        Arc<Dataset>,
        Arc<MirrorLease>,
        Arc<NativeSession>,
        Arc<PreparationReservation>,
    )> {
        let mirror_pin = mirror.pin().await.map_err(|_| StorageUnavailable)?;
        let needed = PreparationReservation::cache_bytes(manifest);
        // Read the pinned manifest's row count without constructing index roots
        // or charging a native cache before serving-generation admission.
        let dataset = open_version(
            &dataset_uri(config),
            options.clone(),
            manifest.lance_version,
            Some((
                Arc::new(lance::session::Session::new(0, 0, Arc::default())),
                Some(mirror.clone()),
            )),
        )
        .await
        .map_err(|_| StorageUnavailable)?;
        let rows = physical_rows(dataset.manifest())?;
        let warm = PreparationReservation::warm_estimate(config, manifest, rows).0;
        let required = PreparationReservation::minimum_bytes(0, warm, needed);
        // The fixed pool already excludes headroom, shared tables and startup
        // RSS (including page rounding). Fund both warm claims and the native
        // cache minimum before constructing any serving generation.
        if required > preparation_budget.cap {
            let minimum = config
                .reader
                .memory_max_bytes
                .as_u64()
                .saturating_sub(preparation_budget.cap)
                .saturating_add(required);
            emit(format_args!(
                "telemetry generation_preparation=admission minimum_bytes={minimum} \
                    budget_bytes={}",
                config.reader.memory_max_bytes.as_u64()
            ));
            return Err(PreparationBudgetImpossible);
        }
        let preparation_reservation =
            PreparationReservation::acquire_from(config, manifest, rows, preparation_budget)?;
        // A paid old cache must not force a generation cold when a handover
        // could release it and admit the roots first. The dispatcher owns that drain.
        if !preparation_reservation.warm()
            && shared_session.is_some()
            && preparation_reservation.warm_bytes() <= preparation_budget.cap
        {
            return Err(PreparationBudgetExhausted);
        }
        let native_session = NativeSession::acquire(
            preparation_budget.clone(),
            needed,
            preparation_reservation.warm_bytes(),
            shared_session,
            &manifest.incarnation,
        )?;
        let dataset = Arc::new(
            open_version(
                &dataset_uri(config),
                options,
                manifest.lance_version,
                Some((native_session.session.clone(), Some(mirror.clone()))),
            )
            .await
            .map_err(|_| StorageUnavailable)?,
        );
        Ok((dataset, mirror_pin, native_session, preparation_reservation))
    }
    /// The reader of one request: the generation's state, with I/O counters
    /// of its own over the generation's one Lance store.
    pub(crate) fn request(&self) -> Self {
        let mirror = Arc::new(self.mirror.worker());
        Self {
            current: RequestState::default(),
            generation: self.generation.clone(),
            dataset: Arc::new(
                self.generation
                    .publication
                    .unmirrored
                    .with_object_store_wrappers([mirror.clone() as Arc<dyn WrappingObjectStore>]),
            ),
            control_store: mirror.wrap("control", self.namespace.control_backend.clone()),
            mirror,
            #[cfg(test)]
            test_hooks: self.test_hooks.clone(),
            namespace: self.namespace.clone(),
            manifest: self.manifest.clone(),
            head: self.head.clone(),
            policy: self.policy.clone(),
            identity: self.identity.clone(),
            scope: self.scope.clone(),
            rows: self.rows.for_request(),
            fallback_probes: self.fallback_probes,
            generation_state: self.generation_state,
        }
    }
    /// Warm a distinct copy. Reuse opened roots only when the old
    /// reservation already paid for them.
    pub(crate) fn upgrade_generation(&mut self) -> Result<()> {
        let old = &self.generation;
        let reservation = old.reservation.upgrade_from(&self.namespace.budget)?;
        self.generation = Arc::new(Generation {
            public_rows: Default::default(),
            public_route: Default::default(),
            roots: if old.reservation.warm() {
                old.roots.clone()
            } else {
                Arc::default()
            },
            publication: old.publication.clone(),
            reservation,
        });
        self.generation_state = GenerationState::Serving;
        Ok(())
    }

    /// Learn fallback probes only from this generation. Keep the latest policy
    /// and identity so subsequent requests do not reload them on every bind.
    ///
    /// A stdio template has one fixed subject. It takes the request's mask
    /// when the request certified it for the head it ends with, as a worker
    /// kept it, since the subject cache may not hold it. Any other template
    /// never takes a request's mask: a listing's page or a bound subject's mask
    /// stays with its request. A template that takes a newer head without a
    /// mask certified for it drops its own, certified with the older head; the
    /// next request binds its mask again.
    pub(crate) fn learn(&mut self, finished: Self) {
        if !Arc::ptr_eq(&self.generation, &finished.generation) {
            return;
        }
        self.fallback_probes = self.fallback_probes.max(finished.fallback_probes);
        let head = &finished.head;
        if head.incarnation != self.head.incarnation
            || head.policy.generation < self.head.policy.generation
            || head.identity.generation < self.head.identity.generation
        {
            return;
        }
        let newer = head.policy != self.head.policy || head.identity != self.head.identity;
        let certified = self.namespace.config.reader.http.is_none()
            && finished.scope.admitted_stdio(&head.identity)
            && finished.rows.complete().is_some();
        if !certified && !newer {
            return;
        }
        self.head = finished.head;
        self.policy = finished.policy;
        self.identity = finished.identity;
        if !certified {
            self.scope.refuse();
            self.rows = RowSelection::Pending;
        } else if newer
            || self.rows.complete().is_none()
            || (finished.rows.maps_enabled() && !self.rows.maps_enabled())
        {
            self.scope = finished.scope;
            self.rows = finished.rows;
        }
    }
    /// Verify all immutable mirror inputs before advertising warm readiness.
    pub async fn prewarm(&mut self) -> Result<()> {
        self.refresh_authorization().await?;
        let result = self.prewarm_files().await;
        self.refresh_authorization().await?;
        result
    }
    /// Background physical-cache preparation has no caller or result rows.
    /// Activation and every subsequent request retain their live head checks.
    pub(crate) async fn prewarm_files(&mut self) -> Result<()> {
        self.authorization()?;
        if !self.generation.reservation.warm() {
            return Ok(());
        }
        // The first binding of a subject reads the vector index files whole to
        // open its roots, and waits for a fill already in flight.
        // They are filled first, on their own, so that they do not share the
        // bandwidth with the rest of the generation's files.
        let vector = PreparationReservation::vector_index_files(&self.manifest)
            .cloned()
            .collect::<Vec<_>>();
        let warmed = async {
            self.mirror
                .prewarm(self.namespace.control_backend.clone(), &vector)
                .await?;
            self.mirror
                .prewarm(self.namespace.control_backend.clone(), &self.manifest.files)
                .await
        };
        tokio::select! {
            biased;
            () = self.generation.publication.mirror_pin.expiry.cancelled() => return Err(StorageUnavailable),
            warmed = warmed => warmed?,
        }
        self.authorization()?;
        let needed = PreparationReservation::cache_bytes(&self.manifest);
        if self.generation.publication.native_session.fits(needed) {
            self.prewarm_fts_index().await?;
            self.generation_state = GenerationState::WarmReady;
        }
        Ok(())
    }

    /// Best-effort prewarm of locally mirrored FTS segments into Lance's index
    /// cache when reserved headroom fits, without blocking warm readiness on
    /// optional cache-fill errors.
    pub(super) async fn prewarm_fts_index(&self) -> Result<()> {
        if !self.has_local_fts_index() || !self.fts_prewarm_fits() {
            return Ok(());
        }
        // BM25 never reads token positions; keep positions out of the index
        // cache even when `fts_positions` is enabled.
        let options = lance_index::PrewarmOptions::Fts(
            lance_index::FtsPrewarmOptions::new()
                .with_position(false)
                .best_effort(),
        );
        let prewarm = self
            .dataset
            .prewarm_index_with_options_result(Layout::FTS_INDEX, &options);
        let prewarmed = tokio::select! {
            biased;
            () = self.generation.publication.mirror_pin.expiry.cancelled() => {
                return Err(StorageUnavailable);
            }
            result = prewarm => result,
        };
        if prewarmed.is_err() {
            emit(format_args!(
                "telemetry fts_prewarm=degraded reason=warming_failed"
            ));
        }
        self.authorization()
    }

    /// A prewarmed full-text index occupies roughly 2.1–2.6x its on-disk file
    /// size in Lance's index cache. Only prewarm FTS when the reserved index
    /// cache holds non-FTS indexes at `cache_bytes`'s 1.08x factor plus 3x the
    /// FTS index files, so vector index pages are never evicted.
    pub(super) fn fts_prewarm_fits(&self) -> bool {
        let fts_prefixes: Vec<String> = self
            .generation
            .publication
            .indexes
            .iter()
            .filter(|index| index.name == Layout::FTS_INDEX)
            .map(|index| format!("_indices/{}/", index.uuid))
            .collect();
        if fts_prefixes.is_empty() {
            return false;
        }
        let mut fts_bytes = 0u64;
        let mut other_index_bytes = 0u64;
        for file in &self.manifest.files {
            if !file.path.starts_with("_indices/") {
                continue;
            }
            if fts_prefixes
                .iter()
                .any(|prefix| file.path.starts_with(prefix))
            {
                fts_bytes = fts_bytes.saturating_add(file.size_bytes);
            } else {
                other_index_bytes = other_index_bytes.saturating_add(file.size_bytes);
            }
        }
        let required = other_index_bytes
            .saturating_mul(108)
            .div_ceil(100)
            .saturating_add(fts_bytes.saturating_mul(3));
        required
            <= self
                .generation
                .publication
                .native_session
                .index_cache_bytes()
    }
    /// Report a lost reservation once per worker, even when a sibling
    /// settled the roots and observed the transition first.
    pub(crate) fn observe_reservation(&mut self) -> bool {
        if self.generation.reservation.warm() {
            return false;
        }
        let changed = self.generation_state != GenerationState::Cold;
        self.mark_cold();
        changed
    }
    pub(super) fn mark_cold(&mut self) {
        self.generation_state = GenerationState::Cold;
        self.rows.disable_maps();
        // Settlement happens once. An over-budget open drops the segments
        // before publishing None, so no worker can hold unreserved roots.
        debug_assert!(self.generation.roots().is_none());
    }
    pub fn readiness(&self) -> serde_json::Value {
        self.readiness_state().into_wire()
    }
    pub(crate) fn readiness_state(&self) -> crate::readiness::Readiness {
        let io = self.mirror.totals();
        let state = if self.generation.reservation.warm() {
            self.generation_state
        } else {
            GenerationState::Cold
        };
        let needed = PreparationReservation::cache_bytes(&self.manifest);
        crate::readiness::Readiness {
            check_failed: false,
            ready: true,
            vectorless: self.manifest.settings.embedding.is_none(),
            state,
            publication_id: self.manifest.publication_id.clone(),
            io,
            preparation_reserved_bytes: self.generation.reservation.bytes(),
            minimum_memory_bytes: PreparationReservation::minimum_bytes(
                self.namespace
                    .config
                    .reader
                    .memory_max_bytes
                    .as_u64()
                    .saturating_sub(self.namespace.budget.cap),
                self.generation.reservation.warm_bytes(),
                needed,
            ),
            native_cache_needed_bytes: needed.0.saturating_add(needed.1),
            native_cache_available_bytes: self.generation.publication.native_session.bytes(),
            cache_degraded: !self.generation.publication.native_session.fits(needed),
            rss_bytes: PreparationReservation::rss().ok(),
        }
    }
}

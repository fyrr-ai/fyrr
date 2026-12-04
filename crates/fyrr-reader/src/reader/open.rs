use super::*;

impl PreparedReader {
    pub async fn open(config: &Config) -> Result<Self> {
        let budget = PreparationReservation::pool(config)?;
        Self::open_in(config, budget, AUTHORIZATION_CACHE_MAX_BYTES, None).await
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
        config: &Config,
        budget: MemoryPool,
        authorization_bytes: usize,
        mirror: Option<std::path::PathBuf>,
    ) -> Result<Self> {
        let mut reader = Self::open_shared(config, None, budget, mirror).await?;
        // Nothing has used the cache yet: an HTTP reader builds no admission at open.
        reader.admission_cache = Arc::new(std::sync::Mutex::new(
            AuthorizationCache::with_max_bytes(authorization_bytes),
        ));
        reader.report_cache_degradation(false);
        Ok(reader)
    }
    // Numeric resource telemetry at actual activation only.
    pub(crate) fn report_cache_degradation(&self, previously_degraded: bool) {
        let needed = PreparationReservation::cache_bytes(&self.manifest);
        if (self.native_session.capacity.0 < needed.0 || self.native_session.capacity.1 < needed.1)
            && !previously_degraded
        {
            emit(format_args!(
                "telemetry native_cache=degraded reason=cache_budget needed_bytes={} \
                    available_bytes={}",
                needed.0.saturating_add(needed.1),
                self.native_session.bytes()
            ));
        }
    }
    pub(crate) async fn open_shared(
        config: &Config,
        shared: Option<SharedReaderResources>,
        preparation_budget: MemoryPool,
        mirror_directory: Option<std::path::PathBuf>,
    ) -> Result<Self> {
        let (store, root) = namespace_store(config)?;
        let options = config
            .storage
            .object_store_options(&ProcessEnvironment)
            .map_err(|_| StorageConfigurationInvalid)?;
        let (
            shared_session,
            mirror,
            admission_cache,
            query_embeddings,
            policy_cache,
            identity_cache,
            head_cache,
            head,
        ) = if let Some((session, mirror, cache, queries, policies, identities, heads, head)) =
            shared
        {
            (
                session.upgrade(),
                mirror,
                cache,
                Some(queries),
                policies,
                identities,
                heads,
                Some(head),
            )
        } else {
            (
                None,
                Arc::new(MirrorStore::new(
                    match mirror_directory {
                        Some(directory) => directory,
                        // A directory of the namespace, in a private root.
                        None => {
                            let directory = Self::mirror_dataset_directory(config)?;
                            if let Some(root) = directory.parent() {
                                MirrorStore::private_directory(root)
                                    .map_err(|_| StorageUnavailable)?;
                            }
                            directory
                        }
                    },
                    config.reader.mirror_max_bytes,
                )?),
                Arc::new(std::sync::Mutex::new(AuthorizationCache::default())),
                None,
                Arc::default(),
                Arc::default(),
                crate::storage::HeadCache::new(config),
                None,
            )
        };
        mirror.bind_dataset(&dataset_uri(config))?;
        let control_backend = store;
        let store = mirror.wrap("control", control_backend.clone());
        // The generation's own head: requests of it never check an older one.
        // A version check passes the head it decided on, so the open cannot
        // read a namespace that replaced it since.
        let head: ServingHead = match head {
            Some(head) => head,
            None => head_cache.read_fresh(store.as_ref(), &root).await?,
        };
        if head.namespace != config.namespace.name {
            return Err(AuthorizationUnavailable);
        }
        let pointer = head.content.as_ref().ok_or(PublicationUnavailable)?;
        let (manifest, policy, identity) = Self::read_publication(
            store.as_ref(),
            &root,
            &head,
            pointer,
            config,
            (&policy_cache, &identity_cache),
        )
        .await?;
        // The publication was built with the settings the namespace records.
        if !manifest.built_with(&policy.settings) {
            return Err(IncompatibleIndex);
        }
        // The namespace's own settings, not this process's file, define how it is read.
        // A namespace with a reranker needs this file's `[namespace.rerank]`.
        let process_config = Arc::new(config.clone());
        let config = Arc::new(
            config
                .with_settings(&policy.settings)
                .ok_or(IncompatibleIndex)?,
        );
        let query_embeddings = match query_embeddings {
            Some(shared) if shared.serves(&config.embedding) => shared,
            // The first open, or a namespace recreated with another profile.
            _ => embedding::QueryEmbeddings::charging(
                &config.embedding,
                preparation_budget.permits.clone(),
                preparation_budget.spent.embedding.clone(),
            )?,
        };
        let mirror = Arc::new(mirror.for_publication(&manifest));
        if config.reader.http.is_none() {
            Self::principal_tokens(&config, &identity, &policy, None)?;
        }
        // A namespace replaced under the open changes its files under the
        // names the open reads: the mirror refuses them, and the open is
        // superseded rather than storage unavailable.
        let superseded = async |code| {
            if code != StorageUnavailable {
                return code;
            }
            match head_cache.read_fresh(store.as_ref(), &root).await {
                Ok(latest)
                    if !Self::same_lineage(
                        &latest,
                        &manifest.publication_id,
                        manifest.sequence,
                        &manifest.incarnation,
                    ) =>
                {
                    PreparationSuperseded
                }
                _ => code,
            }
        };
        let (dataset, mirror_pin, generation_state, native_session, preparation_reservation) =
            match Self::open_generation(
                &config,
                &manifest,
                &mirror,
                shared_session,
                &preparation_budget,
                options,
            )
            .await
            {
                Ok(opened) => opened,
                Err(code) => return Err(superseded(code).await),
            };
        let indexes = match verify_indices(&dataset, &manifest, &config).await {
            Ok(indexes) => indexes,
            Err(code) => return Err(superseded(code.into()).await),
        };
        let reranker = config
            .namespace
            .rerank
            .as_ref()
            .map(|_| {
                crate::rerank::Reranker::charging(preparation_budget.spent.rerank.clone())
                    .map(Arc::new)
            })
            .transpose()?;
        let mut reader = Self {
            #[cfg(test)]
            test_hooks: Arc::default(),
            #[cfg(test)]
            stage_trace: None,
            config: config.clone(),
            process_config,
            dataset,
            manifest: Arc::new(manifest),
            head,
            policy,
            identity,
            policy_cache,
            identity_cache,
            head_cache,
            scope: scope::RequestScope::new(config.reader.http.is_some()),
            admission_cache,
            admission_build_us: 0,
            admission: Arc::new(Admission::nothing()),
            rows_admitted: false,
            maps_enabled: false,
            indexes,
            fallback_probes: config.reader.nprobes.saturating_mul(2),
            vector_roots: Arc::default(),
            tokenizers: Arc::default(),
            mirror,
            mirror_pin,
            generation_state,
            generation_id: Arc::new(()),
            native_session,
            preparation_budget,
            preparation_reservation,
            query_embeddings,
            reranker,
            control_store: store,
            control_backend,
            control_root: root,
            filter_selection: None,
            response_claim: None,
            execution_slot: None,
        };
        reader.authorization()?;
        if reader.config.reader.http.is_none() {
            reader.prepare_admission().await?;
        }
        // The dataset is opened by URI and version, which a namespace created
        // again in its place reuses: its rows are never served under the policy
        // of the namespace it replaced. A newer publication of the same namespace
        // is for the next version check; the requests check their grants against
        // the head read here.
        let latest = reader
            .head_cache
            .read_fresh(reader.control_store.as_ref(), &reader.control_root)
            .await?;
        if !Self::same_lineage(
            &latest,
            &reader.manifest.publication_id,
            reader.manifest.sequence,
            &reader.manifest.incarnation,
        ) {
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
            &ArtifactCache<IdentityArtifact>,
        ),
    ) -> Result<(ContentManifest, Arc<PolicyArtifact>, Arc<IdentityArtifact>)> {
        let manifest_path = object_store::path::Path::from(format!("{root}/{}", pointer.manifest));
        let (manifest, policy, identity) = tokio::join!(
            read_contract::<ContentManifest>(store, &manifest_path),
            async {
                let mut cached = policy_cache.lock().await;
                if cached
                    .as_ref()
                    .is_none_or(|(pointer, _)| pointer != &head.policy)
                {
                    let policy = artifact::<PolicyArtifact>(
                        config,
                        store,
                        root,
                        &head.incarnation,
                        &head.policy,
                    )
                    .await
                    .map_err(|error| match error {
                        crate::storage::StorageError::NamespaceLayoutOld => NamespaceLayoutOld,
                        _ => AuthorizationUnavailable,
                    })?;
                    *cached = Some((head.policy.clone(), policy));
                }
                Ok::<_, ReaderError>(cached.as_ref().ok_or(AuthorizationUnavailable)?.1.clone())
            },
            async {
                let mut cached = identity_cache.lock().await;
                if cached
                    .as_ref()
                    .is_none_or(|(pointer, _)| pointer != &head.identity)
                {
                    let identity = artifact::<IdentityArtifact>(
                        config,
                        store,
                        root,
                        &head.incarnation,
                        &head.identity,
                    )
                    .await
                    .map_err(|error| match error {
                        crate::storage::StorageError::NamespaceLayoutOld => NamespaceLayoutOld,
                        _ => AuthorizationUnavailable,
                    })?;
                    *cached = Some((head.identity.clone(), identity));
                }
                Ok::<_, ReaderError>(cached.as_ref().ok_or(AuthorizationUnavailable)?.1.clone())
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
        GenerationState,
        Arc<NativeSession>,
        Arc<PreparationReservation>,
    )> {
        let mirror_pin = mirror
            .pin(&manifest.files)
            .await
            .map_err(|_| StorageUnavailable)?;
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
        let rows = dataset
            .manifest()
            .fragments
            .iter()
            .try_fold(0u64, |sum, fragment| {
                fragment
                    .physical_rows
                    .and_then(|n| sum.checked_add(n as u64))
                    .ok_or(PublicationInvalid)
            })?;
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
        let preparation_reservation = PreparationReservation::acquire(
            config,
            manifest,
            rows,
            preparation_budget.permits.clone(),
        )?;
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
        let generation_state = if preparation_reservation.warm() {
            GenerationState::Serving
        } else {
            GenerationState::Cold
        };
        Ok((
            dataset,
            mirror_pin,
            generation_state,
            native_session,
            preparation_reservation,
        ))
    }
    pub(crate) fn worker(
        &self,
    ) -> impl std::future::Future<Output = Result<Self>> + Send + 'static {
        let config = self.config.clone();
        let process_config = self.process_config.clone();
        let manifest = self.manifest.clone();
        let head = self.head.clone();
        let policy = self.policy.clone();
        let policy_cache = self.policy_cache.clone();
        let identity_cache = self.identity_cache.clone();
        let head_cache = self.head_cache.clone();
        let identity = self.identity.clone();
        let scope = self.scope.without_admission();
        let admission_cache = self.admission_cache.clone();
        let indexes = self.indexes.clone();
        let vector_roots = self.vector_roots.clone();
        let tokenizers = self.tokenizers.clone();
        let mirror_pin = self.mirror_pin.clone();
        let generation_id = self.generation_id.clone();
        let native_session = self.native_session.clone();
        let preparation_budget = self.preparation_budget.clone();
        let preparation_reservation = self.preparation_reservation.clone();
        let control_backend = self.control_backend.clone();
        let control_root = self.control_root.clone();
        let generation = self.dataset.clone();
        let mirror = Arc::new(self.mirror.worker());
        let generation_state = self.generation_state;
        let fallback_probes = self.fallback_probes;
        let reranker = self.reranker.clone();
        let query_embeddings = self.query_embeddings.clone();
        #[cfg(test)]
        let test_hooks = self.test_hooks.clone();
        async move {
            let options = config
                .storage
                .object_store_options(&ProcessEnvironment)
                .map_err(|_| StorageUnavailable)?;
            // The generation's one opened version, with this worker's I/O counters.
            let dataset = Arc::new(
                crate::storage::read_through(&generation, options, mirror.clone())
                    .await
                    .map_err(|_| StorageUnavailable)?,
            );
            let control_store = mirror.wrap("control", control_backend.clone());
            let mut worker = Self {
                #[cfg(test)]
                test_hooks,
                #[cfg(test)]
                stage_trace: None,
                config,
                process_config,
                dataset,
                manifest,
                head,
                policy_cache,
                identity_cache,
                head_cache,
                policy,
                identity,
                scope,
                admission_cache,
                admission_build_us: 0,
                admission: Arc::new(Admission::nothing()),
                rows_admitted: false,
                maps_enabled: false,
                indexes,
                fallback_probes,
                vector_roots,
                tokenizers,
                mirror,
                mirror_pin,
                generation_state,
                generation_id,
                native_session,
                preparation_budget,
                preparation_reservation,
                query_embeddings,
                reranker,
                control_store,
                control_backend,
                control_root,
                filter_selection: None,
                response_claim: None,
                execution_slot: None,
            };
            if worker.config.reader.http.is_none() {
                worker.prepare_admission().await?;
            } else if worker.scope.principal().is_some() {
                worker.rebuild_admission().await?;
            }
            Ok(worker)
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
        if !self.preparation_reservation.warm() {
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
                .prewarm(self.control_backend.clone(), &vector)
                .await?;
            self.mirror
                .prewarm(self.control_backend.clone(), &self.manifest.files)
                .await
        };
        tokio::select! {
            biased;
            () = self.mirror_pin.expiry.cancelled() => return Err(StorageUnavailable),
            warmed = warmed => warmed?,
        }
        self.authorization()?;
        let needed = PreparationReservation::cache_bytes(&self.manifest);
        if self.native_session.capacity.0 >= needed.0 && self.native_session.capacity.1 >= needed.1
        {
            self.generation_state = GenerationState::WarmReady;
        }
        Ok(())
    }
    pub(crate) fn release_unreserved_roots(&mut self) -> bool {
        if self.preparation_reservation.warm() {
            return false;
        }
        let changed = self.generation_state != GenerationState::Cold;
        self.generation_state = GenerationState::Cold;
        self.maps_enabled = false;
        if self.vector_roots.get().is_some() {
            self.vector_roots = Arc::default();
        }
        changed
    }
    pub fn readiness(&self) -> serde_json::Value {
        self.readiness_state().into_wire()
    }
    pub(crate) fn readiness_state(&self) -> crate::readiness::Readiness {
        let io = self.mirror.totals();
        let state = if self.preparation_reservation.warm() {
            self.generation_state
        } else {
            GenerationState::Cold
        };
        let needed = PreparationReservation::cache_bytes(&self.manifest);
        let cache_degraded =
            needed.0 > self.native_session.capacity.0 || needed.1 > self.native_session.capacity.1;
        crate::readiness::Readiness {
            check_failed: false,
            ready: true,
            state,
            publication_id: self.manifest.publication_id.clone(),
            io,
            preparation_reserved_bytes: self.preparation_reservation.bytes(),
            minimum_memory_bytes: PreparationReservation::minimum_bytes(
                self.config
                    .reader
                    .memory_max_bytes
                    .as_u64()
                    .saturating_sub(self.preparation_budget.cap),
                self.preparation_reservation.warm_bytes(),
                needed,
            ),
            native_cache_needed_bytes: needed.0.saturating_add(needed.1),
            native_cache_available_bytes: self
                .native_session
                .capacity
                .0
                .saturating_add(self.native_session.capacity.1),
            cache_degraded,
            rss_bytes: PreparationReservation::rss().ok(),
        }
    }
}

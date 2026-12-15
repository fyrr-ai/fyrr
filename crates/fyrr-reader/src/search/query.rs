use super::dense::RESCORED_ROWS;
use super::*;
use lance::cache::DeepSizeOf;

pub(super) const BATCH_HIT_BYTES: u64 = 1 << 20;

type LexicalRows = (Vec<Candidate>, u64, u64);
type DenseQuery = Result<(Vec<Candidate>, Option<Arc<[f32]>>)>;

fn record_lexical(
    telemetry: &mut Telemetry,
    (rows, fetched, bound_hits): LexicalRows,
) -> Vec<Candidate> {
    telemetry.lexical_candidates_fetched += fetched;
    telemetry.lexical_tie_bound_hits += bound_hits;
    rows
}

impl PreparedReader {
    /// Runs one search, as `fyrr reader search` and the MCP `search` tool do.
    pub async fn search(&mut self, args: &QueryRequest) -> Result<SearchOutput> {
        self.search_input(args, None, None).await
    }
    /// Records the stage keys of the next search for `take_stages`: the
    /// dense and lexical candidates (`[source, root, record, score]`) and
    /// the composed order (`[source, root, record]`) for tests.
    #[cfg(test)]
    pub(crate) fn record_stages(&mut self) {
        self.current.stage_trace = Some(serde_json::Value::Null);
    }
    /// The stage keys recorded since `record_stages`; stops recording.
    #[cfg(test)]
    pub(crate) fn take_stages(&mut self) -> Option<serde_json::Value> {
        self.current.stage_trace.take()
    }
    #[cfg(test)]
    fn trace_stages(&mut self, trace: impl FnOnce(&mut serde_json::Value)) {
        if let Some(stages) = &mut self.current.stage_trace {
            trace(stages);
        }
    }
    pub(crate) fn selected_rows(&self) -> &Arc<RowAddrMask> {
        match &self.current.filter {
            None => self.rows.eligible(),
            Some(
                FilterSelection::Sql { eligible, .. } | FilterSelection::Masked { eligible, .. },
            ) => eligible,
        }
    }

    /// Retain the scalar part without copying it. The intersection with the
    /// text matches now also has to be enforced by row address.
    pub(crate) fn restrict_to_matches(&mut self, eligible: Arc<RowAddrMask>) {
        let predicate = match self.current.filter.take() {
            None => None,
            Some(FilterSelection::Sql { predicate, .. }) => Some(predicate),
            Some(FilterSelection::Masked { predicate, .. }) => predicate,
        };
        self.current.filter = Some(FilterSelection::Masked {
            predicate,
            eligible,
        });
    }

    pub(super) fn required_mask(&self) -> Option<&RowAddrMask> {
        match &self.current.filter {
            Some(FilterSelection::Masked { eligible, .. }) => Some(eligible),
            _ => None,
        }
    }

    pub(crate) fn request_predicate(&self) -> Result<String> {
        let grant = self.admission_predicate()?;
        Ok(self.with_request_filter(&grant).unwrap_or(grant))
    }
    fn with_request_filter(&self, grant: &str) -> Option<String> {
        let predicate = match self.current.filter.as_ref()? {
            FilterSelection::Sql { predicate, .. } => predicate,
            FilterSelection::Masked { predicate, .. } => predicate.as_ref()?,
        };
        Some(format!("({grant}) AND ({predicate})"))
    }
    fn lexical_needs_sql(&self, text: &TextMatch) -> bool {
        Self::fts_requires_sql_prefilter(&self.dataset, &self.generation.publication.indexes, text)
    }
    pub(crate) async fn search_input(
        &mut self,
        args: &QueryRequest,
        completion: Option<(&mut Option<DenseCompletion>, usize)>,
        deadline: Option<Instant>,
    ) -> Result<SearchOutput> {
        args.validate().map_err(|_| InvalidArgument)?;
        let (total, before, telemetry, _pin) = self.request_prologue(!args.is_listing()).await?;
        // An unknown included attribute is refused even when nothing matches.
        self.returned_columns(args.members.fields.as_ref())?;
        rerank::scored_column(self, args.members.rerank.as_ref())?;
        ranking::check(&self.manifest.settings.namespace.attributes, args)?;
        let deadline = deadline.unwrap_or_else(|| {
            total
                + std::time::Duration::from_millis(u64::from(
                    args.search
                        .deadline_ms
                        .unwrap_or(fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS),
                ))
        });
        // Leave some request time for lexical fusion, hydration and the final
        // authorization check after a provider timeout. The request's absolute
        // deadline remains authoritative, including time spent in its queue.
        let embedding_deadline = deadline
            - std::time::Duration::from_millis(50)
                .min(deadline.saturating_duration_since(Instant::now()) / 10);
        self.current.response_claim = None;
        let outcome = self
            .search_admitted(args, embedding_deadline, telemetry, completion)
            .await;
        let stage = Instant::now();
        let counters = self.mirror.counters();
        #[cfg(test)]
        {
            self.test_hooks.observe_admission(self, true);
            self.test_hooks.authorization_output.wait_once().await;
        }
        #[cfg(feature = "test-store")]
        crate::storage::test_store::boundary::request_boundary("AUTHORIZE", "authorization-output")
            .await
            .map_err(|_| StorageUnavailable)?;
        if self.interrupted().await? {
            return Err(AuthorizationUnavailable);
        }
        let mut result = outcome?;
        self.stage(
            &mut result.metadata.telemetry,
            "output_authorization",
            stage,
            counters,
        );
        self.finish_metadata(&mut result.metadata, total, before);
        if self.selected_rows().max_len().unwrap_or(0) == 0 {
            // An empty selection has no retrieval work or cache-dependent telemetry.
            result.metadata.telemetry = Telemetry::default();
        }
        // Explicit search durations reveal whether shared embeddings needed a
        // provider call. Internal stage accounting remains available to execution.
        result.metadata.telemetry.stage_us.clear();
        result.metadata.telemetry.rerank_us = None;
        result.metadata.telemetry.queue_wait_ms = 0;
        // A listing already comes in the order that selected its page, and sorting
        // it again by the finer metadata time would break paging on ties.
        if args.search.order == Some(SearchOrder::UpdatedAt)
            && !args.is_listing()
            && args.search.text_hits.is_none()
        {
            result.hits.sort_by(|a, b| {
                b.updated_at.cmp(&a.updated_at).then(
                    (&a.source_id, &a.root_id, &a.record_id).cmp(&(
                        &b.source_id,
                        &b.root_id,
                        &b.record_id,
                    )),
                )
            });
        }
        Ok(result)
    }

    async fn search_admitted(
        &mut self,
        args: &QueryRequest,
        embedding_deadline: Instant,
        mut telemetry: Telemetry,
        mut completion: Option<(&mut Option<DenseCompletion>, usize)>,
    ) -> Result<SearchOutput> {
        if let Some(subs) = &args.members.sub_queries {
            return self
                .search_sub_queries(args, subs, embedding_deadline, telemetry)
                .await;
        }
        if args.is_listing() {
            return self.listing(args, telemetry).await;
        }
        let single = [args.search.query.as_deref().unwrap_or("")];
        let batch = args
            .search
            .queries
            .as_ref()
            .map(|queries| queries.iter().map(String::as_str).collect::<Vec<_>>());
        let queries = batch.as_deref().unwrap_or(&single);
        let k = args.effective_limit() as usize;

        let stage = Instant::now();
        let filter_counters = self.mirror.counters();
        let present =
            self.present_vector(args.search.vector_attribute.as_deref(), args.has_text())?;
        self.apply_filters(
            args.search.filter_tree().as_ref().map(ComposedFilter::tree),
            present,
        )
        .await?;
        // Keep filter validation ahead of any text error.
        let text = self.text_match(args, queries);
        if let Ok(text) = &text
            && let Some(eligible) = self.lexical_selection(args, text).await?
        {
            self.restrict_to_matches(Arc::new(eligible));
        } else {
            self.apply_contains(
                args.members.contains.as_deref(),
                args.search.phrase.as_ref(),
            )
            .await?;
        }
        let text = text?;
        let authorization = self.admission_predicate()?;
        let filtered = self.with_request_filter(&authorization);
        let predicate = filtered.as_deref().unwrap_or(&authorization);
        // The request's SQL and the grant's, where the text lane needs SQL.
        let lexical_predicates = (args.has_text() && self.lexical_needs_sql(&text))
            .then_some((predicate, authorization.as_str()));
        self.stage(&mut telemetry, "predicate", stage, filter_counters);
        // Determine participation before preparing query vectors or consulting
        // the process cache. Refused arms cannot observe shared cache membership.
        self.authorization()?;
        self.check_vector_attribute(
            args.search.vector_attribute.as_deref(),
            args.search.vector.as_deref(),
            args.search.vectors.as_deref(),
        )?;
        if args.search.exact == Some(true) {
            super::dense::exact_scan_bound(self.selected_rows().max_len().unwrap_or(0))?;
        }
        if self.selected_rows().max_len().unwrap_or(0) == 0 {
            return Ok(self.nothing_admitted());
        }
        // Reserve added batch scratch from the same pool as serving generations.
        // Default requests retain their existing claims and executable path.
        self.current.response_claim = if batch.is_some() {
            let attribute = args.search.vector_attribute.as_deref();
            Some(self.batch_claim(
                queries.len(),
                queries.len() * k,
                self.decoded_numbers(attribute, RESCORED_ROWS)?,
            )?)
        } else {
            None
        };
        let mut vectors = match args.search.dense_key() {
            Some(key) => embedding::QueryWork::supplied(key.as_ref()),
            None => self.providers().query_embeddings.prepare(queries)?,
        };
        // A missing vector fails the dense lane unless it is fetched below.
        if args.search.vector_attribute.is_none()
            && args.search.exact != Some(true)
            && (self.published().embedding().reader_live
                || vectors.vectors.iter().all(Result::is_ok))
        {
            // Routing precedes both lanes here, so its reads belong to admission.
            let (start, before) = (Instant::now(), self.mirror.counters());
            self.route_dense(DENSE_CANDIDATES).await?;
            self.stage(&mut telemetry, "admission", start, before);
        }
        let start = Instant::now();
        let counters = self.mirror.counters();
        // A request that waits for the provider gives its slot up once its
        // lexical lane has finished, and takes one back before it reads: one
        // not back by the request's deadline answers `DeadlineExceeded`.
        let waiting = self.published().embedding().reader_live
            && self.selected_rows().max_len().unwrap_or(0) != 0
            && vectors.vectors.iter().any(Result::is_err);
        // A single source and unique roots suffice to order ties. A plain
        // lane can read the remaining identity columns with the winning rows.
        let layout = self.manifest.document_layout();
        let page_source = layout.single_source.as_deref().filter(|_| {
            layout.one_record_per_document
                && args.members.boosts.is_none()
                && args.members.caps.is_none()
                && rerank::configured(self, args.members.rerank.as_ref()).is_none()
        });
        // On a warm mirror both lanes can match documents by root alone.
        // On a cold one the second take can fetch extra identity pages.
        let dense_requested = self.published().embedding().reader_live
            || args.search.vector.is_some()
            || args.search.vectors.is_some();
        let dense_source = page_source.filter(|_| {
            dense_requested
                && self.generation_state == GenerationState::WarmReady
                && k < DENSE_CANDIDATES
                && self.selected_rows().max_len().unwrap_or(0) > k as u64
        });
        // A single string field scores each document once, just as the
        // default text does. A tie below the page needs no document keys.
        let single_string = self.generation_state == GenerationState::WarmReady
            && matches!(text.attributes.as_slice(), [(name, 1.0)]
            if matches!(self.manifest.settings.namespace.attributes.get(name),
                Some(fyrr_core::attributes::AttributeType::String)));
        let target = if let Some(source) = page_source
            && !dense_requested
            && (text.attributes.is_empty() || single_string)
        {
            LexicalTarget::Page {
                source,
                limit: k,
                weight: 1.0 - self.published().settings().retrieval.dense_weight,
            }
        } else if let Some(source) = dense_source {
            LexicalTarget::Hybrid(source)
        } else {
            LexicalTarget::Candidates(LEXICAL_CANDIDATES)
        };
        let (lexical, dense) = {
            let slot = self.current.execution_slot.as_deref().filter(|_| waiting);
            let mut lexical = std::pin::pin!(self.lexical_batch(
                args,
                queries,
                lexical_predicates,
                &text,
                target
            ));
            let embed = self.embed_batch(args, queries, embedding_deadline, &mut vectors);
            let (ended, embedded) =
                crate::sync::ExecutionSlot::wait_beside(slot, &mut lexical, embed).await?;
            let dense = async {
                embedded?;
                self.dense_batch(args, &mut vectors, dense_source, &mut telemetry)
                    .await
            };
            match ended {
                Some(lexical) => (lexical, dense.await),
                None => tokio::join!(lexical, dense),
            }
        };
        let (dense, embedding_failed) = dense?;
        self.stage(&mut telemetry, "retrieval_concurrent", start, counters);
        let ranked_queries = if matches!(target, LexicalTarget::Page { .. }) {
            let (start, counters) = (Instant::now(), self.mirror.counters());
            let ranked = lexical
                .into_iter()
                .map(|rows| Ok(record_lexical(&mut telemetry, rows?)))
                .collect::<Result<_>>()?;
            self.stage(&mut telemetry, "fusion", start, counters);
            ranked
        } else {
            self.compose_queries(
                args,
                predicate,
                lexical,
                dense,
                &mut completion,
                &mut telemetry,
            )
            .await?
        };
        self.finish_search_batch(args, queries, ranked_queries, embedding_failed, telemetry)
            .await
    }

    /// What a request answers when the caller may read nothing it selects.
    fn nothing_admitted(&self) -> SearchOutput {
        let mut metadata = self.metadata(Telemetry::default());
        metadata.degraded = vec![Lane::Dense];
        SearchOutput {
            hits: Vec::new(),
            truncated: None,
            metadata,
        }
    }

    /// The claim for a batch of `queries` retrievals that answer with at most
    /// `documents` documents. Each keeps the rows it rescores, whose vectors are
    /// `rescored` numbers ([`Self::decoded_numbers`]). A flat scan claims what
    /// it holds while it runs ([`Self::flat_scan`]).
    fn batch_claim(
        &self,
        queries: usize,
        documents: usize,
        rescored: u64,
    ) -> Result<Arc<tokio::sync::OwnedSemaphorePermit>> {
        let max_documents = self.published().settings().retrieval.max_documents;
        let candidate_bytes =
            (std::mem::size_of::<Candidate>() + 3 * fyrr_core::limits::MAX_ID_BYTES) as u64;
        // A selection masks rows after Lance decodes them: it does not bound them.
        // Expanded tie sets, decoded vectors and distance-kernel scratch.
        let bytes = (queries as u64)
            .saturating_mul(
                RESCORED_ROWS
                    .saturating_mul(candidate_bytes)
                    .saturating_add(rescored.saturating_mul(8))
                    .saturating_add(
                        LEXICAL_CANDIDATES as u64 * 1024u64.div_ceil(50) * candidate_bytes,
                    ),
            )
            // Includes hydrated metadata/text, typed/JSON copies and escaped
            // structured + textual MCP output through transport buffering.
            .saturating_add(documents.min(max_documents) as u64 * BATCH_HIT_BYTES);
        Ok(Arc::new(
            self.namespace.budget.try_claim(bytes).ok_or(Busy)?,
        ))
    }

    /// The `sub_queries` of a JSON `query` request, read from one pinned
    /// publication: each is filtered, searched and ranked on its own, then
    /// their answers follow one another in request order, or `fusion` ranks
    /// the documents of all of them. One claim, one deadline, one reranking
    /// and one hydration serve the whole request, and a sub-query's rows pass
    /// the same admission as a single query's.
    async fn search_sub_queries(
        &mut self,
        args: &QueryRequest,
        subs: &[SubQuery],
        embedding_deadline: Instant,
        mut telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        self.authorization()?;
        self.current.filter = None;
        // An unknown field or a mistyped value is refused even when nothing
        // matches, before any scan. Each filter is compiled once.
        let compile = |tree: &_| {
            crate::filter::filter_sql(tree, &self.manifest.settings.namespace.attributes)
        };
        let request_filter = args
            .search
            .filter_tree()
            .as_ref()
            .map(ComposedFilter::tree)
            .map(compile)
            .transpose()?;
        let filters = subs
            .iter()
            .map(|sub| {
                let own = sub.filter.as_ref().map(compile).transpose()?;
                let sql = match (&request_filter, own) {
                    (Some(shared), Some(own)) => Some(format!("({shared}) AND ({own})")),
                    (Some(shared), None) => Some(shared.clone()),
                    (None, own) => own,
                };
                self.check_vector_attribute(
                    sub.vector_attribute.as_deref(),
                    sub.vector.as_deref(),
                    sub.vectors.as_deref(),
                )?;
                let present =
                    self.present_vector(sub.vector_attribute.as_deref(), sub.query.is_some())?;
                Ok(crate::filter::selection_filter(sql, present))
            })
            .collect::<Result<Vec<_>>>()?;
        let limit_sum: usize = subs.iter().map(|sub| sub.limit as usize).sum();
        let max_documents = self.published().settings().retrieval.max_documents;
        if args.members.fusion.is_none() && limit_sum > max_documents {
            return Err(InvalidArgument);
        }
        if self.selected_rows().max_len().unwrap_or(0) == 0 {
            return Ok(self.nothing_admitted());
        }
        // Plan each distinct filter once. One mask fits the native request scratch;
        // charge the others while they are retained across the provider wait.
        let (start, counters) = (Instant::now(), self.mirror.counters());
        let mut masks = BTreeMap::new();
        let mut mask_claims = Vec::new();
        let mut retained_bytes = 0;
        let mut arms = Vec::new();
        let mut documents = 0;
        let mut rescored = 0;
        for (index, (filter, sub)) in filters.into_iter().zip(subs).enumerate() {
            let selection = if let Some(predicate) = filter {
                let retained = if let Some(rows) = masks.get(&predicate) {
                    rows
                } else {
                    if retained_bytes > 0 {
                        mask_claims.push(
                            self.namespace
                                .budget
                                .try_claim(retained_bytes)
                                .ok_or(Busy)?,
                        );
                    }
                    let rows = self.scan_filter(&predicate).await?;
                    let rows = (rows.max_len().unwrap_or(0) != 0).then_some(rows);
                    retained_bytes = rows.as_ref().map_or(0, |mask| mask.deep_size_of() as u64);
                    masks.entry(predicate.clone()).or_insert(rows)
                };
                let Some(eligible) = retained.clone() else {
                    continue;
                };
                Some(FilterSelection::Sql {
                    predicate,
                    eligible,
                })
            } else {
                None
            };
            documents += sub.limit as usize;
            rescored =
                rescored.max(self.decoded_numbers(sub.vector_attribute.as_deref(), RESCORED_ROWS)?);
            arms.push((index, sub, selection));
        }
        self.stage(&mut telemetry, "predicate", start, counters);
        drop(masks);
        if arms.is_empty() {
            return Ok(self.nothing_admitted());
        }
        if args.members.fusion.is_some() {
            documents = documents.min(args.effective_limit() as usize);
        }
        self.current.response_claim = Some(self.batch_claim(arms.len(), documents, rescored)?);
        let runtime = &self.providers().query_embeddings;
        let texts: Vec<&str> = arms
            .iter()
            .filter(|(_, sub, _)| !sub.has_dense())
            .filter_map(|(_, sub, _)| sub.query.as_deref())
            .collect();
        let mut work = runtime.prepare(&texts)?;
        // A request waiting for the provider gives its slot to another and keeps
        // its publication pin and its claim.
        let slot = self
            .current
            .execution_slot
            .clone()
            .filter(|_| self.published().embedding().reader_live)
            .filter(|_| work.vectors.iter().any(Result::is_err));
        if let Some(slot) = &slot {
            slot.release();
        }
        runtime
            .complete(
                &mut work,
                &texts,
                true,
                embedding_deadline,
                self.published().settings().dense_element,
            )
            .await;
        if let Some(slot) = &slot {
            slot.reacquire().await?;
        }
        let mut embedded = work.vectors.iter_mut();
        let mut ranked = vec![Vec::new(); subs.len()];
        let mut embedding_failed = false;
        // All arms read the same pinned indexes with the same text options.
        // Only their selected rows and any request SQL vary by arm.
        let dataset = self.dataset.clone();
        let text = TextMatch::default();
        let prefilter =
            arms.iter().any(|(_, sub, _)| sub.query.is_some()) && self.lexical_needs_sql(&text);
        for (index, sub, selection) in arms {
            self.current.filter = selection;
            let vector = match sub.dense_key() {
                Some(key) => Ok(Arc::<[f32]>::from(key.as_ref())),
                None => embedded
                    .next()
                    .map_or(Err(EmbeddingUnavailable), |vector| {
                        std::mem::replace(vector, Err(EmbeddingUnavailable))
                    })
                    .and_then(|vector| {
                        self.validate_query(sub.vector_attribute.as_deref(), &vector)?;
                        Ok(vector)
                    }),
            };
            embedding_failed |= vector.is_err();
            let predicate = if prefilter && sub.query.is_some() {
                Some(self.request_predicate()?)
            } else {
                self.check_principal()?;
                None
            };
            let (dense, lexical) = {
                // Both lanes run at once, under the claim the request holds for
                // both lanes of every sub-query; the dense lane routes first.
                // The lexical lane holds its own handles of the dataset and of
                // the selection, whose rows routing does not change.
                let selected = Arc::clone(self.selected_rows());
                let lexical_lane = async {
                    let Some(query) = &sub.query else {
                        return Ok(None);
                    };
                    Self::lexical(
                        &dataset,
                        &selected,
                        predicate.as_deref(),
                        query,
                        &text,
                        None,
                        LexicalTarget::Candidates(LEXICAL_CANDIDATES),
                    )
                    .await
                    .map(Some)
                };
                let (start, counters) = (Instant::now(), self.mirror.counters());
                let dense_lane = async {
                    let Ok(vector) = &vector else {
                        return Ok(Vec::new());
                    };
                    if sub.vector_attribute.is_none() {
                        // Here routing overlaps the lexical lane.
                        let route_start = Instant::now();
                        self.route_dense(DENSE_CANDIDATES).await?;
                        Self::stage_time(&mut telemetry, "admission", route_start);
                    }
                    self.dense_attribute(
                        sub.vector_attribute.as_deref(),
                        vector,
                        false,
                        None,
                        &mut telemetry,
                    )
                    .await
                };
                // A failed lexical lane answers first, as when it ran alone
                // first, and stops the dense lane, a stalled walk included.
                let (lexical_rows, dense_rows) = tokio::try_join!(lexical_lane, async {
                    Ok::<_, ReaderError>(dense_lane.await)
                })?;
                self.stage(&mut telemetry, "retrieval_concurrent", start, counters);
                let lexical = lexical_rows.map(|rows| record_lexical(&mut telemetry, rows));
                (dense_rows?, lexical)
            };
            let (stage, counters) = (Instant::now(), self.mirror.counters());
            ranked[index] =
                self.rank_candidates(args, sub.limit as usize, dense, lexical, Default::default())?;
            self.stage(&mut telemetry, "fusion", stage, counters);
        }
        // Every row was admitted by the caller's permissions and its own
        // sub-query's filter; reranking and hydration check the permissions again.
        self.current.filter = None;
        drop(mask_claims);
        let queries: Vec<&str> = subs
            .iter()
            .map(|sub| sub.query.as_deref().unwrap_or(""))
            .collect();
        self.finish_search_batch(args, &queries, ranked, embedding_failed, telemetry)
            .await
    }

    async fn lexical_batch(
        &self,
        args: &QueryRequest,
        queries: &[&str],
        lexical_predicates: Option<(&str, &str)>,
        text: &TextMatch,
        target: LexicalTarget<'_>,
    ) -> Vec<Result<LexicalRows>> {
        let lexical_predicate = lexical_predicates.map(|(request, _)| request);
        // What full windows of near words are checked against, over all the
        // queries of the request: the grant's rows, and its SQL where the text
        // lane needs SQL.
        // A grant of every document has no window of near words to check, and
        // a request without text has no lexical lane to check them for.
        let fuzzy = text.fuzzy.is_some() && args.has_text();
        let rights = (fuzzy && !self.every_content_row().await).then(|| FuzzyRights {
            rows: self.rows.eligible(),
            predicate: lexical_predicates.map(|(_, grant)| grant),
            checks: std::sync::atomic::AtomicUsize::new(FUZZY_CHECKS),
        });
        let mut results = Vec::with_capacity(queries.len());
        for query in queries {
            // A vector without text has no lexical lane.
            let result = if !args.has_text() {
                Ok((Vec::new(), 0, 0))
            } else if let LexicalTarget::Hybrid(source) = target
                && args.search.vector.is_some()
                && !fuzzy
                && lexical_predicate.is_none()
            {
                // Both lanes are ready now. A join on the caller's task makes
                // synchronous vector work stall the text scan and key reads.
                let dataset = self.dataset.clone();
                let selected = self.selected_rows().clone();
                let query = query.to_string();
                let text = text.clone();
                let source = source.to_owned();
                // Dropping the set aborts the scan, but a synchronous poll can
                // outlive the request. Keep its claims until the task exits.
                let pin = self.generation.publication.mirror_pin.request();
                let reservation = self.generation.reservation.clone();
                let slot = self.current.execution_slot.clone();
                let mut scan = tokio::task::JoinSet::new();
                #[cfg(test)]
                let hooks = self.test_hooks.clone();
                scan.spawn(async move {
                    let _claims = (pin?, reservation, slot);
                    #[cfg(test)]
                    hooks.hybrid_scan.block_once();
                    Self::lexical(
                        &dataset,
                        &selected,
                        None,
                        &query,
                        &text,
                        None,
                        LexicalTarget::Hybrid(&source),
                    )
                    .await
                });
                match scan.join_next().await {
                    Some(Ok(rows)) => rows,
                    _ => Err(StorageUnavailable),
                }
            } else {
                Self::lexical(
                    &self.dataset,
                    self.selected_rows(),
                    lexical_predicate,
                    query,
                    text,
                    rights.as_ref(),
                    target,
                )
                .await
            };
            results.push(result);
        }
        results
    }

    /// Refuses a vector attribute the namespace does not declare, a supplied
    /// vector that does not fit it, `vectors` of an attribute that holds one
    /// vector in a row, a `vector` of one that holds a list, and a text query
    /// of an attribute that is not embedded from text: the namespace's model
    /// does not make its vectors. Each of the `vectors` is checked alone, before
    /// they are put in one list that cannot tell where one ends.
    fn check_vector_attribute(
        &self,
        attribute: Option<&str>,
        vector: Option<&[f32]>,
        vectors: Option<&[Vec<f32>]>,
    ) -> Result<()> {
        let dimensions = self.vector_dimensions(attribute)? as usize;
        let invalid = |result: Result<()>| result.map_err(|_| InvalidArgument);
        match (vector, vectors, attribute) {
            (_, Some(_), _) | (Some(_), _, _) if vectors.is_some() != self.is_multi(attribute) => {
                Err(InvalidArgument)
            }
            (_, Some(vectors), _) => vectors.iter().try_for_each(|each| {
                if each.len() == dimensions {
                    invalid(self.validate_query(attribute, each))
                } else {
                    Err(InvalidArgument)
                }
            }),
            (Some(vector), None, _) => invalid(self.validate_query(attribute, vector)),
            (None, None, Some(name))
                if self
                    .published()
                    .settings()
                    .vectors
                    .get(name)
                    .is_none_or(|spec| spec.from.is_none()) =>
            {
                Err(InvalidArgument)
            }
            (None, None, _) => Ok(()),
        }
    }

    async fn embed_batch(
        &self,
        args: &QueryRequest,
        queries: &[&str],
        embedding_deadline: Instant,
        vectors: &mut embedding::QueryWork,
    ) -> Result<()> {
        self.authorization()?;
        self.vector_dimensions(args.search.vector_attribute.as_deref())?;
        self.providers()
            .query_embeddings
            .complete(
                vectors,
                queries,
                self.selected_rows().max_len().unwrap_or(0) != 0,
                embedding_deadline,
                self.published().settings().dense_element,
            )
            .await;
        Ok(())
    }

    async fn dense_batch(
        &self,
        args: &QueryRequest,
        vectors: &mut embedding::QueryWork,
        single_source: Option<&str>,
        telemetry: &mut Telemetry,
    ) -> Result<(Vec<DenseQuery>, bool)> {
        let attribute = args.search.vector_attribute.as_deref();
        // A prepared vector may come from a reader with another element type.
        for vector in &mut vectors.vectors {
            if let Ok(key) = vector
                && let Err(code) = self.validate_query(attribute, key)
            {
                *vector = Err(code);
            }
        }
        let failed = vectors.vectors.iter().any(Result::is_err);
        // An exact search never settles for the lexical lane alone. A provider
        // that refused the text is named: asking again does not help. Otherwise
        // the first failure is, for the operator's log: a timeout is not a
        // missing credential or a spent limit.
        if failed && args.search.exact == Some(true) {
            let codes = || {
                vectors
                    .vectors
                    .iter()
                    .filter_map(|v| v.as_ref().err().copied())
            };
            return Err(match codes().any(|code| code == EmbeddingProviderRefused) {
                true => EmbeddingProviderRefused,
                false => codes().next().unwrap_or(EmbeddingUnavailable),
            });
        }
        // Every successful vector is searched, even if a sibling failed.
        let mut results = Vec::with_capacity(vectors.vectors.len());
        for vector in vectors.vectors.drain(..) {
            let result = match vector {
                Ok(vector) => self
                    .dense_attribute(
                        attribute,
                        &vector,
                        args.search.exact == Some(true),
                        single_source,
                        telemetry,
                    )
                    .await
                    .map(|mut rows| {
                        // Named vectors and exact or fallback scans return full keys.
                        // Match the lexical lane's key before combining raw scores.
                        if single_source.is_some() && args.has_text() {
                            for row in &mut rows {
                                row.record = None;
                            }
                        }
                        (rows, Some(vector))
                    }),
                Err(_) => Ok((Vec::new(), None)),
            };
            results.push(result);
        }
        Ok::<_, ReaderError>((results, failed))
    }

    /// An empty text lane still participates in hybrid scoring. Only a
    /// vector-only query keeps the original distance order.
    fn rank_candidates(
        &self,
        args: &QueryRequest,
        limit: usize,
        dense: Vec<Candidate>,
        lexical: Option<Vec<Candidate>>,
        (bonus, selection): (Bonus, Selection),
    ) -> Result<Vec<Candidate>> {
        let depth = rerank::configured(self, args.members.rerank.as_ref())
            .map_or(limit, |rerank| limit.max(rerank.settings.candidates));
        match lexical {
            Some(rows) => compose(
                dense,
                rows,
                depth,
                &self.published().settings().retrieval,
                &bonus,
                &selection,
            ),
            None => crate::retrieval::dense_only(dense, depth, &bonus, &selection),
        }
    }

    async fn compose_queries(
        &mut self,
        args: &QueryRequest,
        predicate: &str,
        lexical: Vec<Result<LexicalRows>>,
        dense: Vec<DenseQuery>,
        completion: &mut Option<(&mut Option<DenseCompletion>, usize)>,
        telemetry: &mut Telemetry,
    ) -> Result<Vec<Vec<Candidate>>> {
        let k = args.effective_limit() as usize;
        let mut ranked_queries = Vec::new();
        for (query_index, (lexical, dense)) in lexical.into_iter().zip(dense).enumerate() {
            let (dense, vector) = dense?;
            let (stage, counters) = (Instant::now(), self.mirror.counters());
            let lexical = record_lexical(telemetry, lexical?);
            #[cfg(test)]
            self.trace_stages(|stages| {
                let keys = |rows: &[Candidate]| {
                    rows.iter()
                        .map(|row| serde_json::json!([row.source, row.root, row.record, row.score]))
                        .collect::<Vec<_>>()
                };
                *stages = serde_json::json!({"dense":keys(&dense),"lexical":keys(&lexical)});
            });
            if let (Some((completion, completion_query)), Some(vector)) =
                (completion.as_mut(), vector)
                && query_index == *completion_query
                && completion.is_none()
                // The recall reference scans by SQL, which `contains` is not.
                && self.required_mask().is_none()
                // The recall reference searches the built-in vector.
                && args.search.vector_attribute.is_none()
            {
                **completion = Some(DenseCompletion::new(
                    vector.to_vec(),
                    &dense,
                    predicate.to_owned(),
                ));
            }
            let inputs = ranking::inputs(self, args, [&dense, &lexical]).await?;
            let selected =
                self.rank_candidates(args, k, dense, args.has_text().then_some(lexical), inputs)?;
            #[cfg(test)]
            self.trace_stages(|stages| {
                stages["composition"] = serde_json::json!(
                    selected
                        .iter()
                        .map(|row| serde_json::json!([row.source, row.root, row.record]))
                        .collect::<Vec<_>>()
                );
            });
            self.stage(telemetry, "fusion", stage, counters);
            ranked_queries.push(selected);
        }

        Ok(ranked_queries)
    }

    async fn finish_search_batch(
        &mut self,
        args: &QueryRequest,
        queries: &[&str],
        mut ranked_queries: Vec<Vec<Candidate>>,
        embedding_failed: bool,
        mut telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        let k = args.effective_limit() as usize;
        let output = args.search.output.unwrap_or(OutputMode::Excerpt);
        let max_documents = if args.search.queries.is_some() || args.members.sub_queries.is_some() {
            self.published().settings().retrieval.max_documents
        } else {
            k
        };
        let mut degraded = if embedding_failed {
            vec![Lane::Dense]
        } else {
            vec![]
        };
        let choice = args.members.rerank.as_ref();
        if (args.has_text() || choice.is_some_and(|r| r.query.is_some()))
            && rerank::apply(self, queries, &mut ranked_queries, choice, &mut telemetry).await?
        {
            degraded.push(Lane::Rerank);
        }
        let selected = select_hits(ranked_queries, queries, args, output, k, max_documents);
        self.hydrate_selected(
            selected,
            degraded,
            telemetry,
            args.search
                .text_hits
                .filter(|_| args.search.order == Some(SearchOrder::UpdatedAt))
                .map(|count| (count, output)),
            args.members.fields.as_ref(),
        )
        .await
    }

    /// Nested stages share mirror counters with the other lane. Keep their
    /// timers and charge all overlapping reads once to `retrieval_concurrent`.
    pub(super) fn stage_time(telemetry: &mut Telemetry, name: &str, start: Instant) {
        *telemetry.stage_us.entry(name.into()).or_default() += micros(start.elapsed());
    }

    pub(crate) fn stage(
        &self,
        telemetry: &mut Telemetry,
        name: &str,
        start: Instant,
        before: crate::mirror::IoSnapshot,
    ) {
        let after = self.mirror.counters();
        Self::stage_time(telemetry, name, start);
        *telemetry.stage_s3_requests.entry(name.into()).or_default() +=
            after.requests - before.requests;
        *telemetry.stage_s3_bytes.entry(name.into()).or_default() += after.bytes - before.bytes;
    }
}

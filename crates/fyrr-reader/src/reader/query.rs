use super::dense::RESCORED_ROWS;
use super::*;
use lance::cache::DeepSizeOf;

type LexicalQuery = Result<(Vec<Candidate>, u64, u64)>;
type DenseQuery = Result<(Vec<Candidate>, Option<Arc<[f32]>>)>;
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
        self.stage_trace = Some(serde_json::Value::Null);
    }
    /// The stage keys recorded since `record_stages`; stops recording.
    #[cfg(test)]
    pub(crate) fn take_stages(&mut self) -> Option<serde_json::Value> {
        self.stage_trace.take()
    }
    #[cfg(test)]
    fn trace_stages(&mut self, trace: impl FnOnce(&mut serde_json::Value)) {
        if let Some(stages) = &mut self.stage_trace {
            trace(stages);
        }
    }
    pub(crate) fn selected_rows(&self) -> &RowAddrMask {
        self.filter_selection
            .as_ref()
            .map_or(&self.admission.eligible, |filter| &*filter.eligible)
    }
    pub(crate) fn request_predicate(&self) -> Result<String> {
        Ok(self.with_request_filter(&self.admission_predicate()?))
    }
    /// The SQL of the request: the grant's `authorization` and the filter.
    fn with_request_filter(&self, authorization: &str) -> String {
        self.filter_selection
            .as_ref()
            .map_or(authorization.to_owned(), |filter| {
                format!("({authorization}) AND ({})", filter.predicate)
            })
    }
    pub(crate) async fn search_input(
        &mut self,
        args: &QueryRequest,
        completion: Option<(&mut Option<DenseCompletion>, usize)>,
        deadline: Option<Instant>,
    ) -> Result<SearchOutput> {
        args.validate().map_err(|_| InvalidArgument)?;
        let queries: Vec<&str> = args.search.queries.as_ref().map_or_else(
            || vec![args.search.query.as_deref().unwrap_or("")],
            |queries| queries.iter().map(String::as_str).collect(),
        );
        let (total, before, telemetry, _pin) = self.request_prologue(!args.is_listing()).await?;
        // An unknown included attribute is refused even when nothing matches.
        self.returned_columns(args.members.fields.as_ref())?;
        crate::rerank::scored_column(self, args.members.rerank.as_ref())?;
        crate::boost::check(self, args.members.boosts.as_deref())?;
        crate::cap::check(self, args.members.caps.as_deref())?;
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
        self.response_claim = None;
        let outcome = self
            .search_admitted(args, &queries, embedding_deadline, telemetry, completion)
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
        queries: &[&str],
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
        let k = args.effective_limit() as usize;

        let stage = Instant::now();
        let filter_counters = self.mirror.counters();
        let present =
            self.present_vector(args.search.vector_attribute.as_deref(), args.has_text())?;
        self.apply_filters(args.search.filter_tree().as_ref(), present)
            .await?;
        self.apply_contains(
            args.members.contains.as_deref(),
            args.search.phrase.as_ref(),
        )
        .await?;
        let text = self.text_match(args, queries)?;
        let authorization = self.admission_predicate()?;
        let predicate = self.with_request_filter(&authorization);
        // The request's SQL and the grant's, where the text lane needs SQL.
        let lexical_predicates =
            Self::fts_requires_sql_prefilter(&self.dataset, &self.indexes, &text)
                .then_some((predicate.as_str(), authorization.as_str()));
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
        self.response_claim =
            if args.search.queries.is_some() && self.selected_rows().max_len().unwrap_or(0) != 0 {
                let attribute = args.search.vector_attribute.as_deref();
                Some(self.batch_claim(
                    queries.len(),
                    queries.len() * k,
                    self.decoded_numbers(attribute, RESCORED_ROWS)?,
                )?)
            } else {
                None
            };
        let runtime = self.query_embeddings.clone();
        let mut vectors = match args.search.dense_key() {
            Some(key) => embedding::QueryWork::supplied(key.into_owned()),
            None => runtime.prepare(queries)?,
        };
        // A missing vector fails the dense lane unless it is fetched below.
        if args.search.vector_attribute.is_none()
            && args.search.exact != Some(true)
            && (self.config.embedding.reader_live || vectors.vectors.iter().all(Result::is_ok))
        {
            self.route(&mut telemetry).await?;
        }
        let fallback_wanted = self.execution_slot.is_some()
            && self.config.embedding.reader_live
            && self.selected_rows().max_len().unwrap_or(0) != 0
            && vectors.vectors.iter().any(Result::is_err);
        let max_documents = if args.search.queries.is_some() {
            self.config.namespace.settings.retrieval.max_documents
        } else {
            k
        };
        // Extra retained output and candidate copies share the serving budget.
        // Cache-only and process-cache hits keep their original path and claims.
        // The lexical answer is what a request answers with when it gives its
        // slot up for the provider and cannot take one back. Without room for
        // its copies the request keeps its slot through the provider wait
        // instead, and needs no such answer.
        let fallback_claim = if fallback_wanted {
            let bytes = (max_documents.min(queries.len() * k)) as u64 * 1024 * 1024
                + queries.len() as u64
                    * LEXICAL_CANDIDATES as u64
                    * (std::mem::size_of::<Candidate>() + 3 * fyrr_core::limits::MAX_ID_BYTES)
                        as u64;
            self.preparation_budget.try_claim(bytes)
        } else {
            None
        };
        let fallback_needed = fallback_claim.is_some();
        let fallback_telemetry = telemetry.clone();
        let start = Instant::now();
        let counters = self.mirror.counters();
        let ((lexical, fallback), dense) = tokio::join!(
            self.lexical_batch(
                args,
                queries,
                lexical_predicates,
                &text,
                fallback_needed,
                fallback_telemetry
            ),
            self.dense_batch(
                args,
                queries,
                embedding_deadline,
                &runtime,
                &mut vectors,
                fallback_needed,
                &mut telemetry
            ),
        );
        let (dense, embedding_failed) = dense?;
        // Shared mirror counters cannot attribute overlapping reads to a lane.
        // Keep lane timers, but charge concurrent I/O exactly once to this stage.
        telemetry
            .stage_s3_requests
            .retain(|name, _| !name.starts_with("dense_") && name != "float16_rescore");
        telemetry
            .stage_s3_bytes
            .retain(|name, _| !name.starts_with("dense_") && name != "float16_rescore");
        self.stage(&mut telemetry, "retrieval_concurrent", start, counters);
        let ranked_queries = self
            .compose_queries(
                args,
                &predicate,
                lexical,
                dense,
                &mut completion,
                &mut telemetry,
            )
            .await?;
        self.finish_search_batch(
            args,
            queries,
            ranked_queries,
            embedding_failed,
            fallback,
            telemetry,
        )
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
        let max_documents = self.config.namespace.settings.retrieval.max_documents;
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
            .saturating_add(documents.min(max_documents) as u64 * 1024 * 1024);
        Ok(Arc::new(
            self.preparation_budget.try_claim(bytes).ok_or(Busy)?,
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
        self.filter_selection = None;
        // An unknown field or a mistyped value is refused even when nothing
        // matches, before any scan. Each filter is compiled once.
        let compile =
            |tree: &_| crate::filter_sql(tree, &self.manifest.settings.namespace.attributes);
        let request_filter = args
            .search
            .filter_tree()
            .as_ref()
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
                Ok(crate::tools::selection_filter(sql, present))
            })
            .collect::<Result<Vec<_>>>()?;
        let limit_sum: usize = subs.iter().map(|sub| sub.limit as usize).sum();
        let max_documents = self.config.namespace.settings.retrieval.max_documents;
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
        for (index, (filter, sub)) in filters.iter().zip(subs).enumerate() {
            if let Some(sql) = filter {
                if let std::collections::btree_map::Entry::Vacant(slot) = masks.entry(sql) {
                    if retained_bytes > 0 {
                        mask_claims.push(
                            self.preparation_budget
                                .try_claim(retained_bytes)
                                .ok_or(Busy)?,
                        );
                    }
                    let selection = self.scan_filter(sql.clone()).await?;
                    let selection =
                        (selection.eligible.max_len().unwrap_or(0) != 0).then_some(selection);
                    retained_bytes = selection
                        .as_ref()
                        .map_or(0, |f| f.eligible.deep_size_of() as u64);
                    slot.insert(selection);
                }
                if masks[sql].is_none() {
                    continue;
                }
            }
            documents += sub.limit as usize;
            rescored =
                rescored.max(self.decoded_numbers(sub.vector_attribute.as_deref(), RESCORED_ROWS)?);
            arms.push((index, sub));
        }
        self.stage(&mut telemetry, "predicate", start, counters);
        if arms.is_empty() {
            return Ok(self.nothing_admitted());
        }
        if args.members.fusion.is_some() {
            documents = documents.min(args.effective_limit() as usize);
        }
        self.response_claim = Some(self.batch_claim(arms.len(), documents, rescored)?);
        let runtime = self.query_embeddings.clone();
        let texts: Vec<&str> = arms
            .iter()
            .filter(|(_, sub)| !sub.has_dense())
            .filter_map(|(_, sub)| sub.query.as_deref())
            .collect();
        let mut work = runtime.prepare(&texts)?;
        // A request waiting for the provider gives its slot to another and keeps
        // its publication pin and its claim.
        let slot = self
            .execution_slot
            .clone()
            .filter(|_| self.config.embedding.reader_live)
            .filter(|_| work.vectors.iter().any(Result::is_err));
        if let Some(slot) = &slot {
            slot.park();
            #[cfg(test)]
            self.test_hooks.embedding_parked.notify_one();
        }
        runtime
            .complete(
                &mut work,
                &texts,
                true,
                embedding_deadline,
                self.config.namespace.settings.dense_element,
            )
            .await;
        if let Some(slot) = &slot {
            slot.resume().await?;
        }
        let mut embedded = work.vectors.iter_mut();
        let mut ranked = vec![Vec::new(); subs.len()];
        let mut embedding_failed = false;
        for (index, sub) in arms {
            self.filter_selection = filters[index].as_ref().and_then(|sql| masks[sql].clone());
            let vector = match sub.dense_key() {
                Some(key) => Ok(Arc::<[f32]>::from(key.into_owned())),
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
            let predicate = self.request_predicate()?;
            let limit = sub.limit as usize;
            let mut lexical = Vec::new();
            let dense = {
                // Both lanes run at once, under the claim the request holds for
                // both lanes of every sub-query; the dense lane routes first.
                // The lexical lane holds its own handles of the dataset and of
                // the selection, whose rows routing does not change.
                let (dataset, admission) = (self.dataset.clone(), self.admission.clone());
                let filtered = self.filter_selection.as_ref().map(|f| f.eligible.clone());
                let prefilter = Self::fts_requires_sql_prefilter(
                    &self.dataset,
                    &self.indexes,
                    &TextMatch::default(),
                );
                let lexical_lane = async {
                    let Some(text) = &sub.query else {
                        return Ok(None);
                    };
                    Self::lexical(
                        &dataset,
                        filtered.as_deref().unwrap_or(&admission.eligible),
                        prefilter.then_some(predicate.as_str()),
                        text,
                        &TextMatch::default(),
                        None,
                        LEXICAL_CANDIDATES,
                    )
                    .await
                    .map(Some)
                };
                let stages = (
                    telemetry.stage_s3_requests.clone(),
                    telemetry.stage_s3_bytes.clone(),
                );
                let (start, counters) = (Instant::now(), self.mirror.counters());
                let dense_lane = async {
                    let Ok(vector) = &vector else {
                        return Ok(Vec::new());
                    };
                    if sub.vector_attribute.is_none() {
                        self.route(&mut telemetry).await?;
                    }
                    self.dense_attribute(
                        sub.vector_attribute.as_deref(),
                        vector,
                        false,
                        &mut telemetry,
                    )
                    .await
                };
                // A failed lexical lane answers first, as when it ran alone
                // first, and stops the dense lane, a stalled walk included.
                let (lexical_rows, dense_rows) = tokio::try_join!(lexical_lane, async {
                    Ok::<_, ReaderError>(dense_lane.await)
                })?;
                // Shared mirror counters cannot attribute overlapping reads to a
                // lane, and the dense stages nest. Charge the lanes' I/O once,
                // to this stage, as a batch does.
                (telemetry.stage_s3_requests, telemetry.stage_s3_bytes) = stages;
                self.stage(&mut telemetry, "retrieval_concurrent", start, counters);
                if let Some((rows, fetched, bound_hits)) = lexical_rows {
                    lexical = rows;
                    telemetry.lexical_candidates_fetched += fetched;
                    telemetry.lexical_tie_bound_hits += bound_hits;
                }
                dense_rows?
            };
            let (stage, counters) = (Instant::now(), self.mirror.counters());
            let depth = crate::rerank::configured(self, args.members.rerank.as_ref())
                .map_or(limit, |rerank| limit.max(rerank.settings.candidates));
            ranked[index] = if sub.query.is_some() {
                compose(
                    dense,
                    lexical,
                    depth,
                    &self.config.namespace.settings.retrieval,
                    &Bonus::new(),
                    &Selection::default(),
                )?
            } else {
                crate::retrieval::dense_only(dense, depth, &Bonus::new(), &Selection::default())?
            };
            self.stage(&mut telemetry, "fusion", stage, counters);
        }
        // Every row was admitted by the caller's permissions and its own
        // sub-query's filter; reranking and hydration check the permissions again.
        self.filter_selection = None;
        drop(masks);
        drop(mask_claims);
        let mut degraded = if embedding_failed {
            vec![Lane::Dense]
        } else {
            vec![]
        };
        // Nothing to rerank against without text; a request may supply it.
        let scored_text = args
            .members
            .rerank
            .as_ref()
            .and_then(|r| r.query.as_deref());
        let texts: Vec<&str> = subs
            .iter()
            .map(|sub| scored_text.or(sub.query.as_deref()).unwrap_or(""))
            .collect();
        let unscored: Vec<_> = (0..subs.len())
            .filter(|index| texts[*index].is_empty())
            .map(|index| (index, std::mem::take(&mut ranked[index])))
            .collect();
        if crate::rerank::rerank(
            self,
            &texts,
            &mut ranked,
            args.members.rerank.as_ref(),
            &mut telemetry,
        )
        .await?
        {
            degraded.push(Lane::Rerank);
        }
        for (index, rows) in unscored {
            ranked[index] = rows;
        }
        // Rows past a sub-query's limit, kept for the reranker, never reach the fusion.
        for (sub, rows) in subs.iter().zip(&mut ranked) {
            rows.truncate(sub.limit as usize);
        }
        let queries: Vec<&str> = subs
            .iter()
            .map(|sub| sub.query.as_deref().unwrap_or(""))
            .collect();
        let selected = select_hits(
            ranked,
            &queries,
            args,
            args.search.output.unwrap_or(OutputMode::Excerpt),
            args.effective_limit() as usize,
            max_documents,
        );
        self.hydrate_selected(
            selected,
            degraded,
            telemetry,
            None,
            args.members.fields.as_ref(),
        )
        .await
    }

    async fn lexical_batch(
        &self,
        args: &QueryRequest,
        queries: &[&str],
        lexical_predicates: Option<(&str, &str)>,
        text: &TextMatch,
        fallback_needed: bool,
        fallback_telemetry: Telemetry,
    ) -> (Vec<LexicalQuery>, Option<Result<SearchOutput>>) {
        let k = args.effective_limit() as usize;
        let output = args.search.output.unwrap_or(OutputMode::Excerpt);
        let max_documents = if args.search.queries.is_some() {
            self.config.namespace.settings.retrieval.max_documents
        } else {
            k
        };
        let lexical_predicate = lexical_predicates.map(|(request, _)| request);
        // What full windows of near words are checked against, over all the
        // queries of the request: the grant's rows, and its SQL where the text
        // lane needs SQL.
        // A grant of every document has no window of near words to check, and
        // a request without text has no lexical lane to check them for.
        let fuzzy = text.fuzzy.is_some() && args.has_text();
        let rights = (fuzzy && !self.every_content_row().await).then(|| FuzzyRights {
            rows: &self.admission.eligible,
            predicate: lexical_predicates.map(|(_, grant)| grant),
            checks: std::sync::atomic::AtomicUsize::new(FUZZY_CHECKS),
        });
        let mut results = Vec::with_capacity(queries.len());
        for query in queries {
            // A vector without text has no lexical lane.
            let result = if !args.has_text() {
                Ok((Vec::new(), 0, 0))
            } else {
                Self::lexical(
                    &self.dataset,
                    self.selected_rows(),
                    lexical_predicate,
                    query,
                    text,
                    rights.as_ref(),
                    LEXICAL_CANDIDATES,
                )
                .await
            };
            results.push(result);
        }
        // The lexical answer is kept only for a request that ends parked, as
        // one does whose provider has not answered while its lexical lane
        // still holds the slot. One that has answered keeps the slot, and the
        // fused answer is hydrated instead.
        let fallback_needed = fallback_needed
            && !self
                .execution_slot
                .as_ref()
                .is_some_and(|slot| slot.provider_answered());
        let fallback = if fallback_needed {
            Some(
                async {
                    let mut ranked = Vec::with_capacity(results.len());
                    for result in &results {
                        let (rows, _, _) = result.as_ref().map_err(|code| *code)?;
                        let (bonus, selection) =
                            crate::cap::ranking_inputs(self, args, [&[], rows]).await?;
                        ranked.push(compose(
                            Vec::new(),
                            rows.clone(),
                            k,
                            &self.config.namespace.settings.retrieval,
                            &bonus,
                            &selection,
                        )?);
                    }
                    let selected = select_hits(ranked, queries, args, output, k, max_documents);
                    self.hydrate_selected(
                        selected,
                        vec![Lane::Dense],
                        fallback_telemetry,
                        args.search
                            .text_hits
                            .filter(|_| args.search.order == Some(SearchOrder::UpdatedAt))
                            .map(|count| (count, output)),
                        args.members.fields.as_ref(),
                    )
                    .await
                }
                .await,
            )
        } else {
            None
        };
        if let Some(slot) = &self.execution_slot {
            slot.lexical_finished();
            #[cfg(test)]
            if !slot.held() {
                self.test_hooks.embedding_parked.notify_one();
            }
        }
        (results, fallback)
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
                    .config
                    .namespace
                    .settings
                    .vectors
                    .get(name)
                    .is_none_or(|spec| spec.from.is_none()) =>
            {
                Err(InvalidArgument)
            }
            (None, None, _) => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dense_batch(
        &self,
        args: &QueryRequest,
        queries: &[&str],
        embedding_deadline: Instant,
        runtime: &embedding::QueryEmbeddings,
        vectors: &mut embedding::QueryWork,
        park: bool,
        telemetry: &mut Telemetry,
    ) -> Result<(Vec<DenseQuery>, bool)> {
        self.authorization()?;
        let attribute = args.search.vector_attribute.as_deref();
        self.vector_dimensions(attribute)?;
        // Only a request with a lexical answer to fall back to gives its slot up.
        let waiting = park
            && self.config.embedding.reader_live
            && self.selected_rows().max_len().unwrap_or(0) != 0
            && vectors.vectors.iter().any(Result::is_err);
        if waiting && let Some(slot) = &self.execution_slot {
            slot.begin_provider_wait();
        }
        runtime
            .complete(
                vectors,
                queries,
                self.selected_rows().max_len().unwrap_or(0) != 0,
                embedding_deadline,
                self.config.namespace.settings.dense_element,
            )
            .await;
        // A prepared vector may come from a reader with another element type.
        for vector in &mut vectors.vectors {
            if let Ok(key) = vector
                && let Err(code) = self.validate_query(attribute, key)
            {
                *vector = Err(code);
            }
        }
        let mut failed = vectors.vectors.iter().any(Result::is_err);
        if waiting && let Some(slot) = &self.execution_slot {
            if failed {
                // A failed provider never queues away the lexical answer.
                slot.try_resume();
            } else {
                match tokio::time::timeout_at(
                    tokio::time::Instant::from_std(embedding_deadline),
                    slot.resume(),
                )
                .await
                {
                    Ok(result) => result?,
                    Err(_) => failed = true,
                }
            }
        }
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
        // A parked request can only return its prepared lexical answer. With a
        // native slot, search every successful vector even if a sibling failed.
        if self.parked() {
            vectors.degrade(EmbeddingUnavailable);
        }
        let mut results = Vec::with_capacity(queries.len());
        for vector in vectors.vectors.drain(..) {
            let result = match vector {
                Ok(vector) => self
                    .dense_attribute(
                        attribute,
                        &vector,
                        args.search.exact == Some(true),
                        telemetry,
                    )
                    .await
                    .map(|rows| (rows, Some(vector))),
                Err(_) => Ok((Vec::new(), None)),
            };
            results.push(result);
        }
        Ok::<_, ReaderError>((results, failed))
    }

    async fn compose_queries(
        &mut self,
        args: &QueryRequest,
        predicate: &str,
        lexical: Vec<LexicalQuery>,
        dense: Vec<DenseQuery>,
        completion: &mut Option<(&mut Option<DenseCompletion>, usize)>,
        telemetry: &mut Telemetry,
    ) -> Result<Vec<Vec<Candidate>>> {
        let k = args.effective_limit() as usize;
        let mut ranked_queries = Vec::new();
        for (query_index, (lexical, dense)) in lexical.into_iter().zip(dense).enumerate() {
            let (dense, vector) = dense?;
            let (stage, counters) = (Instant::now(), self.mirror.counters());
            let (lexical, fetched, bound_hits) = lexical?;
            telemetry.lexical_candidates_fetched += fetched;
            telemetry.lexical_tie_bound_hits += bound_hits;
            // No boost or cap may be read on a parked slot: the fallback answers.
            if self.parked() {
                continue;
            }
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
                && self.filter_selection.as_ref().is_none_or(|f| !f.masked)
                // The recall reference searches the built-in vector.
                && args.search.vector_attribute.is_none()
            {
                **completion = Some(DenseCompletion::new(
                    vector.to_vec(),
                    &dense,
                    predicate.to_owned(),
                ));
            }
            let depth = crate::rerank::configured(self, args.members.rerank.as_ref())
                .map_or(k, |rerank| k.max(rerank.settings.candidates));
            let (bonus, selection) =
                crate::cap::ranking_inputs(self, args, [&dense, &lexical]).await?;
            let selected = if args.has_text() {
                compose(
                    dense,
                    lexical,
                    depth,
                    &self.config.namespace.settings.retrieval,
                    &bonus,
                    &selection,
                )?
            } else {
                crate::retrieval::dense_only(dense, depth, &bonus, &selection)?
            };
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

    /// Whether the request waits, or waited, for the provider and has not got
    /// its native slot back.
    fn parked(&self) -> bool {
        self.execution_slot
            .as_ref()
            .is_some_and(|slot| !slot.held())
    }

    async fn finish_search_batch(
        &mut self,
        args: &QueryRequest,
        queries: &[&str],
        mut ranked_queries: Vec<Vec<Candidate>>,
        embedding_failed: bool,
        mut fallback: Option<Result<SearchOutput>>,
        mut telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        let k = args.effective_limit() as usize;
        let output = args.search.output.unwrap_or(OutputMode::Excerpt);
        let max_documents = if args.search.queries.is_some() {
            self.config.namespace.settings.retrieval.max_documents
        } else {
            k
        };
        let mut degraded = if embedding_failed {
            vec![Lane::Dense]
        } else {
            vec![]
        };
        if self.parked() {
            let mut result = fallback.take().ok_or(StorageUnavailable)??;
            // No native hydration or rerank preparation may run on a parked slot.
            // Optional reranking fails open to the prepared composition in this
            // contended deadline path; normal reranking retains its existing path.
            if crate::rerank::configured(self, args.members.rerank.as_ref()).is_some()
                && !result.hits.is_empty()
            {
                degraded.push(Lane::Rerank);
            }
            result.metadata.degraded = degraded;
            result.metadata.telemetry = telemetry;
            return Ok(result);
        }
        drop(fallback);
        // Nothing to rerank against without text; a request may supply it.
        let scored_text = args
            .members
            .rerank
            .as_ref()
            .and_then(|r| r.query.as_deref());
        let texts: Vec<&str> = queries
            .iter()
            .map(|query| scored_text.unwrap_or(query))
            .collect();
        if (args.has_text() || scored_text.is_some())
            && crate::rerank::rerank(
                self,
                &texts,
                &mut ranked_queries,
                args.members.rerank.as_ref(),
                &mut telemetry,
            )
            .await?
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

    pub(crate) fn stage(
        &self,
        telemetry: &mut Telemetry,
        name: &str,
        start: Instant,
        before: crate::mirror::IoSnapshot,
    ) {
        let after = self.mirror.counters();
        telemetry
            .stage_us
            .entry(name.into())
            .and_modify(|us| *us += micros(start.elapsed()))
            .or_insert_with(|| micros(start.elapsed()));
        telemetry
            .stage_s3_requests
            .entry(name.into())
            .and_modify(|count| *count += after.requests - before.requests)
            .or_insert(after.requests - before.requests);
        telemetry
            .stage_s3_bytes
            .entry(name.into())
            .and_modify(|bytes| *bytes += after.bytes - before.bytes)
            .or_insert(after.bytes - before.bytes);
    }
}

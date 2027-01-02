use super::dense::DenseLane;
use super::*;
use lance::cache::DeepSizeOf;
use tokio::sync::OwnedSemaphorePermit;

pub(super) const BATCH_HIT_BYTES: u64 = 1 << 20;

pub(super) type LexicalRows<T = Candidate> = (Vec<T>, u64, u64, bool);

#[derive(Clone)]
pub(super) enum LexicalLane {
    Keys(LexicalRows),
    Hybrid(String, LexicalRows<(u64, f32)>),
    /// Warm single-source page with no cutoff tie, deferring `root_id` until hydration.
    DeferredPage(String, LexicalRows<Candidate<()>>),
}

impl LexicalLane {
    pub(super) fn keys(self) -> Result<LexicalRows> {
        match self {
            Self::Keys(rows) => Ok(rows),
            Self::Hybrid(..) | Self::DeferredPage(..) => Err(SearchResultInvalid),
        }
    }
}

pub(super) enum RankedQuery {
    Keys(Vec<Candidate>),
    Deferred(String, Vec<Candidate<()>>),
}

type DenseQuery = Result<DenseLane>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum VectorSource {
    None,
    Supplied,
    Embedding,
}

struct Arm<'a> {
    index: usize,
    sub: &'a SubQuery,
    source: VectorSource,
    selection: Option<FilterSelection>,
}

struct ResolvedArm<'a> {
    index: usize,
    sub: &'a SubQuery,
    selection: Option<FilterSelection>,
    vector: Option<Arc<[f32]>>,
    query: Option<&'a str>,
    predicate: Option<String>,
    dense_k: usize,
    lexical_k: usize,
}

/// Only admitted arms take scratch or send text to the provider. Keep their
/// original positions for reranking, fusion and the response.
struct SubQueryPlan<'a> {
    arms: Vec<Arm<'a>>,
    texts: Vec<&'a str>,
    mask_claims: Vec<OwnedSemaphorePermit>,
    response_claim: Arc<OwnedSemaphorePermit>,
}

/// The query text can still guide reranking and excerpts without running BM25.
fn ranks_text(args: &QueryRequest) -> bool {
    args.has_text() && args.members.retrieval != Some(Retrieval::Vector)
}

fn has_score_tie(rows: &[(u64, f32)]) -> bool {
    rows.windows(2)
        .any(|pair| pair[0].1.total_cmp(&pair[1].1).is_eq())
}

fn record_lexical<T>(
    telemetry: &mut Telemetry,
    (rows, fetched, bound_hits, widened): LexicalRows<T>,
) -> Vec<T> {
    if let Some(lane) = telemetry
        .diagnostics
        .as_mut()
        .and_then(|d| d.lexical.as_mut())
    {
        lane.retained = rows.len();
        lane.widened = widened;
    }
    telemetry.lexical_candidates_fetched += fetched;
    telemetry.lexical_tie_bound_hits += bound_hits;
    rows
}

impl PreparedReader {
    /// Runs one search, as `fyrr reader search` and the MCP `search` tool do.
    pub async fn search(&mut self, args: &QueryRequest) -> Result<SearchOutput> {
        if args.members.diagnostics == Some(true) {
            return Err(InvalidArgument);
        }
        self.search_input(args, None).await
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
            _ if !self.hidden_rows().is_empty() => Some(self.selected_rows()),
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
        self.current.ranked_hits = None;
        let outcome = self
            .search_admitted(args, embedding_deadline, telemetry)
            .await;
        let stage = Instant::now();
        let counters = self.mirror.counters();
        #[cfg(test)]
        {
            self.test_hooks.observe_admission(self, true);
            self.test_hooks.authorization_output.wait_once().await;
        }
        #[cfg(feature = "test-store")]
        fyrr_storage::test_store::boundary::request_boundary("AUTHORIZE", "authorization-output")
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

    /// Select the existing lexical lane before planning or reserving any
    /// dense work. Apply the same rule to every arm, even on an empty grant.
    fn lexical_request(args: &QueryRequest) -> Result<QueryRequest> {
        let search = &args.search;
        if args.members.retrieval == Some(Retrieval::Vector)
            || search.vector.is_some()
            || search.vectors.is_some()
            || search.vector_attribute.is_some()
            || search.exact == Some(true)
        {
            return Err(NamespaceHasNoVectors);
        }
        let mut request = args.clone();
        if let Some(subs) = &mut request.members.sub_queries {
            for sub in subs {
                if sub.retrieval == Some(Retrieval::Vector)
                    || sub.has_dense()
                    || sub.vector_attribute.is_some()
                {
                    return Err(NamespaceHasNoVectors);
                }
                sub.retrieval = Some(Retrieval::Lexical);
            }
        } else {
            request.members.retrieval = Some(Retrieval::Lexical);
        }
        Ok(request)
    }

    async fn search_admitted(
        &mut self,
        args: &QueryRequest,
        embedding_deadline: Instant,
        mut telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        // Resolve only after admission, against the same identity as the row mask.
        // An API key has a separate principal with operator grants only.
        let mut linked;
        let args = if let Some(role) = args.search.me {
            if self.current.public {
                return Err(MeRequiresLinkedAccount);
            }
            let principal = self
                .identity
                .principal(&self.principal()?)
                .ok_or(MeRequiresLinkedAccount)?;
            let values: Vec<_> = principal
                .accounts
                .iter()
                .filter(|(source, _)| {
                    args.search
                        .sources
                        .as_ref()
                        .is_none_or(|sources| sources.contains(source))
                        && !self.policy.retired_sources.contains_key(*source)
                })
                .flat_map(|(_, indexes)| indexes)
                .map(|&index| self.identity.tokens[index as usize].clone())
                .collect();
            if values.is_empty() {
                return Err(MeRequiresLinkedAccount);
            }
            linked = args.clone();
            linked
                .search
                .attributes
                .get_or_insert_default()
                .push(AttributeFilter {
                    key: match role {
                        AccountRole::Author => "@author",
                        AccountRole::Assignee => "@assignee",
                    }
                    .into(),
                    values,
                });
            &linked
        } else {
            args
        };
        let lexical;
        let args = if self.manifest.settings.embedding.is_none() && !args.is_listing() {
            lexical = Self::lexical_request(args)?;
            &lexical
        } else {
            args
        };
        if let Some(subs) = &args.members.sub_queries {
            return self
                .search_sub_queries(args, subs, embedding_deadline, telemetry)
                .await;
        }
        if args.is_listing() {
            return self.listing(args, telemetry).await;
        }
        let search = &args.search;
        let single = [search.query.as_deref().unwrap_or("")];
        let batch = search
            .queries
            .as_ref()
            .map(|queries| queries.iter().map(String::as_str).collect::<Vec<_>>());
        let queries = batch.as_deref().unwrap_or(&single);
        let k = args.effective_limit() as usize;
        let passed = lexical::IdentifierPage::parse(search.cursor.as_deref())?.start;

        let stage = Instant::now();
        let filter_counters = self.mirror.counters();
        let attribute = search.vector_attribute.as_deref();
        let present = self.present_vector(attribute, args.has_text())?;
        self.apply_filters(
            search.filter_tree().as_ref().map(ComposedFilter::tree),
            present,
        )
        .await?;
        // Keep filter validation ahead of any text error.
        let text = ranks_text(args)
            .then(|| self.text_match(args, queries))
            .transpose();
        if let Ok(Some(text)) = &text
            && let Some(eligible) = self.lexical_selection(args, text).await?
        {
            self.restrict_to_matches(Arc::new(eligible));
        } else {
            self.apply_contains(args.members.contains.as_deref(), search.phrase.as_ref())
                .await?;
        }
        let text = text?;
        let authorization = self.admission_predicate()?;
        let filtered = self.with_request_filter(&authorization);
        let predicate = filtered.as_deref().unwrap_or(&authorization);
        // The request's SQL and the grant's, where the text lane needs SQL.
        let lexical_predicates = text
            .as_ref()
            .is_some_and(|text| self.lexical_needs_sql(text))
            .then_some((predicate, authorization.as_str()));
        self.stage(&mut telemetry, "predicate", stage, filter_counters);
        // Determine participation before preparing query vectors or consulting
        // the process cache. Refused arms cannot observe shared cache membership.
        self.authorization()?;
        let vector_source = self.vector_source(
            args.members.retrieval,
            attribute,
            search.vector.as_deref(),
            search.vectors.as_deref(),
        )?;
        let selected = self.selected_rows().max_len().unwrap_or(0);
        if search.exact == Some(true) {
            super::dense::exact_scan_bound(selected)?;
        }
        if selected == 0 {
            // An earlier page had records.
            if search.cursor.is_some() {
                return Err(StaleCursor);
            }
            return Ok(self.nothing_admitted(args));
        }
        if batch.is_some() {
            let lanes = std::iter::repeat_n((args.members.retrieval, attribute), queries.len());
            self.current.response_claim = Some(self.batch_claim(lanes, queries.len() * k)?);
        }
        let vectors = match vector_source {
            VectorSource::None => None,
            VectorSource::Supplied => search
                .dense_key()
                .map(|key| embedding::QueryWork::supplied(&key)),
            VectorSource::Embedding => Some(self.prepare_embeddings(queries)?),
        };
        let dense_requested = vectors.as_ref().is_some_and(|work| {
            self.published().embedding().reader_live || work.vectors.iter().all(Result::is_ok)
        });
        let retrieval = self.effective_retrieval(args);
        let hybrid_mode = crate::retrieval::HybridMode::from_config(&retrieval);
        let depth = rerank::configured(self, args.members.rerank.as_ref())
            .map_or(k, |rerank| k.max(rerank.settings.candidates));
        let one_per_doc_uncapped = self.manifest.document_layout().one_record_per_document
            && args.members.caps.is_none()
            && args.members.boosts.is_none();
        // Inspect the same admitted records before grouping at every page size.
        let identifier = args.search.query_match == Some(TermMatch::Identifier);
        let (dense_k, lexical_k) = if identifier {
            (DENSE_CANDIDATES, passed + lexical::IDENTIFIER_ROWS + 1)
        } else if dense_requested && text.is_some() {
            hybrid_mode.candidate_limits(depth, one_per_doc_uncapped)
        } else {
            (DENSE_CANDIDATES, LEXICAL_CANDIDATES)
        };
        if dense_requested && attribute.is_none() && search.exact != Some(true) {
            // Routing precedes both lanes here, so its reads belong to admission.
            let (start, before) = (Instant::now(), self.mirror.counters());
            self.route_dense(dense_k).await?;
            self.stage(&mut telemetry, "admission", start, before);
        }
        let start = Instant::now();
        let counters = self.mirror.counters();
        // A single source and unique roots suffice to order ties. A plain
        // lane can read the remaining identity columns with the winning rows.
        let layout = self.manifest.document_layout();
        let page_source = layout.single_source.as_deref().filter(|_| {
            !identifier
                && layout.one_record_per_document
                && args.members.boosts.is_none()
                && args.members.caps.is_none()
                && rerank::configured(self, args.members.rerank.as_ref()).is_none()
        });
        let uniform_output = args.search.text_hits.is_none_or(|n| n as usize >= k);
        let dense_page = page_source
            .filter(|_| dense_requested && k < DENSE_CANDIDATES && selected > k as u64)
            .map(|source| {
                dense::DensePage::new(
                    source,
                    self.generation_state,
                    k,
                    text.is_some(),
                    batch.is_some(),
                    uniform_output,
                )
            });
        // A single string field scores each document once, just as the
        // default text does. A tie below the page needs no document keys.
        let single_string = |text: &TextMatch| {
            self.generation_state == GenerationState::WarmReady
                && matches!(text.attributes.as_slice(), [(name, 1.0)]
            if matches!(self.manifest.settings.namespace.attributes.get(name),
                Some(fyrr_core::attributes::AttributeType::String)))
        };
        let warm_fts = (self.generation_state == GenerationState::WarmReady
            && self.generation.reservation.warm()
            && lexical_predicates.is_none()
            && text.as_ref().is_some_and(TextMatch::is_direct_fts)
            && self.has_local_fts_index())
        .then_some(self.generation.publication.indexes.as_slice());
        let target = if let Some(source) = page_source
            && let Some(text) = &text
            && !dense_requested
            && (vector_source == VectorSource::None
                || hybrid_mode == crate::retrieval::HybridMode::L2)
            && (text.attributes.is_empty() || single_string(text))
        {
            // Ties repeat the search. Repeating a selective mask can cost
            // more than starting with the entire ranking window.
            let probe = self.generation_state == GenerationState::WarmReady
                && self.current.filter.is_none()
                && selected == self.manifest.stats.rows;
            LexicalTarget::Page {
                source,
                limit: k,
                probe,
                warm_indexes: warm_fts,
                weight: (vector_source != VectorSource::None)
                    .then_some(1.0 - retrieval.dense_weight),
                defer_keys: self.generation_state == GenerationState::WarmReady
                    && batch.is_none()
                    && uniform_output,
            }
        } else if let Some(source) = dense_page.and_then(|p| p.key_source) {
            LexicalTarget::Hybrid(source, lexical_k, warm_fts)
        } else if let Some(indexes) = warm_fts {
            LexicalTarget::WarmCandidates(lexical_k, indexes)
        } else {
            LexicalTarget::Candidates(lexical_k)
        };
        if args.members.diagnostics == Some(true) {
            telemetry.diagnostics = Some(Box::new(SearchDiagnostics {
                lexical: text.as_ref().map(|_| LexicalExecution {
                    candidate_limit: lexical_k,
                    retained: 0,
                    filter: if lexical_predicates.is_some() {
                        SearchFilter::SqlAndRowMask
                    } else {
                        SearchFilter::RowMask
                    },
                    direct_page: matches!(target, LexicalTarget::Page { .. }),
                    widened: false,
                }),
                dense: None,
                rerank: false,
            }));
        }
        let mut expanded = Vec::new();
        let lexical = self.lexical_batch(
            args,
            queries,
            lexical_predicates,
            text.as_ref(),
            target,
            &mut expanded,
        );
        let (lexical, dense) = if let Some(mut vectors) = vectors {
            // A request that waits for the provider gives its slot up once its
            // lexical lane has finished, and takes one back before it reads: one
            // not back by the request's deadline answers `DeadlineExceeded`.
            let slot = self.embedding_slot(&vectors);
            let mut lexical = std::pin::pin!(lexical);
            let embed = async {
                self.authorization()?;
                self.vector_dimensions(attribute)?;
                if vector_source == VectorSource::Embedding {
                    self.embed_batch(queries, embedding_deadline, &mut vectors)
                        .await;
                }
                Ok::<_, ReaderError>(())
            };
            let (ended, embedded) =
                crate::sync::ExecutionSlot::wait_beside(slot, &mut lexical, embed).await?;
            let dense = async {
                embedded?;
                self.dense_batch(args, &mut vectors, dense_k, dense_page, &mut telemetry)
                    .await
            };
            match ended {
                Some(lexical) => (lexical, dense.await),
                None => tokio::join!(lexical, dense),
            }
        } else {
            (
                lexical.await,
                Ok((vec![Ok(DenseLane::Keys(Vec::new())); queries.len()], false)),
            )
        };
        let (dense, embedding_failed) = dense?;
        self.stage(&mut telemetry, "retrieval_concurrent", start, counters);
        let ranked_queries = if identifier || matches!(target, LexicalTarget::Page { .. }) {
            let (start, counters) = (Instant::now(), self.mirror.counters());
            let ranked = lexical
                .into_iter()
                .map(|rows| match rows? {
                    LexicalLane::Keys(rows) => {
                        Ok(RankedQuery::Keys(record_lexical(&mut telemetry, rows)))
                    }
                    LexicalLane::DeferredPage(source, rows) => Ok(RankedQuery::Deferred(
                        source,
                        record_lexical(&mut telemetry, rows),
                    )),
                    LexicalLane::Hybrid(..) => Err(SearchResultInvalid),
                })
                .collect::<Result<_>>()?;
            self.stage(&mut telemetry, "fusion", start, counters);
            ranked
        } else {
            self.compose_queries(args, &retrieval, dense_k, lexical, dense, &mut telemetry)
                .await?
        };
        let snippets = match &text {
            Some(text) => self.snippet_terms(args, queries, text, &expanded)?,
            None => Vec::new(),
        };
        self.finish_search_batch(
            args,
            queries,
            ranked_queries,
            embedding_failed,
            telemetry,
            &snippets,
        )
        .await
    }

    /// What a request answers when the caller may read nothing it selects.
    fn nothing_admitted(&self, args: &QueryRequest) -> SearchOutput {
        let mut metadata = self.metadata(Telemetry::default());
        // Preserve the default empty answer. Explicit lanes did not fail.
        if args.members.retrieval.is_none()
            && args
                .members
                .sub_queries
                .as_ref()
                .is_none_or(|subs| subs.iter().any(|sub| sub.retrieval.is_none()))
        {
            metadata.degraded = vec![Lane::Dense];
        }
        SearchOutput {
            hits: Vec::new(),
            truncated: None,
            identifier: (args.search.query_match == Some(TermMatch::Identifier))
                .then(|| IdentifierMatches::new(false, None)),
            metadata,
        }
    }

    /// Whether the call is one search that takes nothing from the memory pool
    /// and calls no provider. More of them can run at once than the generation
    /// reserves copies for without a refusal that those copies would not give.
    pub(crate) fn is_plain(&self, args: &QueryRequest) -> bool {
        let (search, members) = (&args.search, &args.members);
        !args.is_listing()
            && search.exact != Some(true)
            && search.queries.is_none()
            && search.phrase.is_none()
            && members.sub_queries.is_none()
            && members.contains.is_none()
            && members.fields.is_none()
            && rerank::configured(self, members.rerank.as_ref()).is_none()
            && !self.published().embedding().reader_live
    }

    /// Reserve scratch only for participating lanes. Keep the existing
    /// worst-case vector width across the batch for default requests.
    fn batch_claim<'a>(
        &self,
        queries: impl Iterator<Item = (Option<Retrieval>, Option<&'a str>)>,
        documents: usize,
    ) -> Result<Arc<OwnedSemaphorePermit>> {
        let (mut dense, mut lexical, mut rescored) = (0_u64, 0_u64, 0);
        for (retrieval, attribute) in queries {
            if retrieval != Some(Retrieval::Lexical) {
                dense += 1;
                rescored = rescored.max(self.decoded_numbers(attribute, RESCORED_ROWS)?);
            }
            if retrieval != Some(Retrieval::Vector) {
                lexical += 1;
            }
        }
        let max_documents = self.published().settings().retrieval.max_documents;
        let candidate_bytes =
            (std::mem::size_of::<Candidate>() + 3 * fyrr_core::limits::MAX_ID_BYTES) as u64;
        // A selection masks rows after Lance decodes them: it does not bound them.
        // Expanded tie sets, decoded vectors and distance-kernel scratch.
        let bytes = dense
            .saturating_mul(
                RESCORED_ROWS
                    .saturating_mul(candidate_bytes)
                    .saturating_add(rescored.saturating_mul(8)),
            )
            .saturating_add(
                lexical * LEXICAL_CANDIDATES as u64 * 1024u64.div_ceil(50) * candidate_bytes,
            )
            // Includes hydrated metadata/text, typed/JSON copies and escaped
            // structured + textual MCP output through transport buffering.
            .saturating_add(documents.min(max_documents) as u64 * BATCH_HIT_BYTES);
        Ok(Arc::new(
            self.namespace.budget.try_claim(bytes).ok_or(Busy)?,
        ))
    }

    async fn plan_sub_queries<'a>(
        &self,
        args: &QueryRequest,
        subs: &'a [SubQuery],
        telemetry: &mut Telemetry,
    ) -> Result<Option<SubQueryPlan<'a>>> {
        self.authorization()?;
        // An unknown field or a mistyped value is refused even when nothing
        // matches, before any scan. Each filter is compiled once.
        let compile = |tree: &_| crate::filter::published_filter(tree, &self.manifest);
        let request_filter = args
            .search
            .filter_tree()
            .map(|filter| compile(filter.tree()))
            .transpose()?;
        let mut filters = Vec::with_capacity(subs.len());
        let mut limit_sum = 0;
        for sub in subs {
            let own = sub.filter.as_ref().map(compile).transpose()?;
            let sql = match (&request_filter, own) {
                (Some(shared), Some(own)) => Some(format!("({shared}) AND ({own})")),
                (Some(shared), None) => Some(shared.clone()),
                (None, own) => own,
            };
            let attribute = sub.vector_attribute.as_deref();
            let source = self.vector_source(
                sub.retrieval,
                attribute,
                sub.vector.as_deref(),
                sub.vectors.as_deref(),
            )?;
            let present = self.present_vector(attribute, sub.query.is_some())?;
            filters.push((sub, source, crate::filter::selection_filter(sql, present)));
            limit_sum += sub.limit as usize;
        }
        let max_documents = self.published().settings().retrieval.max_documents;
        if args.members.fusion.is_none() && limit_sum > max_documents {
            return Err(InvalidArgument);
        }
        if self.selected_rows().max_len().unwrap_or(0) == 0 {
            return Ok(None);
        }
        // Plan each distinct filter once. One mask fits the native request scratch;
        // charge the others while they are retained across the provider wait.
        let (start, counters) = (Instant::now(), self.mirror.counters());
        let mut masks = BTreeMap::new();
        let mut mask_claims = Vec::new();
        let mut retained_bytes = 0;
        let budget = &self.namespace.budget;
        let mut arms = Vec::with_capacity(subs.len());
        let mut texts = Vec::new();
        let mut documents = 0;
        for (index, (sub, source, filter)) in filters.into_iter().enumerate() {
            let selection = if let Some(predicate) = filter {
                let retained = if let Some(rows) = masks.get(&predicate) {
                    rows
                } else {
                    if retained_bytes > 0 {
                        mask_claims.push(budget.try_claim(retained_bytes).ok_or(Busy)?);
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
            if source == VectorSource::Embedding {
                texts.push(sub.query.as_deref().ok_or(InvalidArgument)?);
            }
            documents += sub.limit as usize;
            arms.push(Arm {
                index,
                sub,
                source,
                selection,
            });
        }
        self.stage(telemetry, "predicate", start, counters);
        if arms.is_empty() {
            return Ok(None);
        }
        if args.members.fusion.is_some() {
            documents = documents.min(args.effective_limit() as usize);
        }
        let lanes = arms
            .iter()
            .map(|arm| (arm.sub.retrieval, arm.sub.vector_attribute.as_deref()));
        let response_claim = self.batch_claim(lanes, documents)?;
        Ok(Some(SubQueryPlan {
            arms,
            texts,
            mask_claims,
            response_claim,
        }))
    }

    async fn search_sub_queries(
        &mut self,
        args: &QueryRequest,
        subs: &[SubQuery],
        embedding_deadline: Instant,
        mut telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        let Some(plan) = self.plan_sub_queries(args, subs, &mut telemetry).await? else {
            return Ok(self.nothing_admitted(args));
        };
        // The response outlives the selections, through hydration and transport.
        self.current.response_claim = Some(plan.response_claim);
        let mut work = if plan.texts.is_empty() {
            None
        } else {
            let mut work = self.prepare_embeddings(&plan.texts)?;
            let slot = self.embedding_slot(&work);
            if let Some(slot) = slot {
                slot.release();
            }
            self.embed_batch(&plan.texts, embedding_deadline, &mut work)
                .await;
            if let Some(slot) = slot {
                slot.reacquire().await?;
            }
            Some(work)
        };
        let mut embedded = work.iter_mut().flat_map(|work| work.vectors.drain(..));
        let mut ranked = vec![Vec::new(); subs.len()];
        let mut embedding_failed = false;
        let retrieval = self.published().settings().retrieval.clone();
        let hybrid_mode = crate::retrieval::HybridMode::from_config(&retrieval);
        let one_per_doc = self.manifest.document_layout().one_record_per_document;
        let rerank_depth = rerank::configured(self, args.members.rerank.as_ref())
            .map(|rerank| rerank.settings.candidates);
        // All arms read the same pinned indexes with the same text options.
        // Only their selected rows and any request SQL vary by arm.
        let dataset = self.dataset.clone();
        let text = TextMatch::default();
        let prefilter = plan
            .arms
            .iter()
            .any(|arm| arm.sub.lexical_query().is_some())
            && self.lexical_needs_sql(&text);
        // `WarmCandidates` searches FTS segments directly (and applies the
        // speculative WAND floor on unrestricted 3+ term OR arms) only when
        // every FTS index file is locally verified in the mirror, so a
        // partial-floor retry can never add object-store requests and every
        // hit still runs `check_lexical_hit`.
        let warm_fts = (self.generation_state == GenerationState::WarmReady
            && self.generation.reservation.warm()
            && self.has_local_fts_index())
        .then(|| self.generation.publication.indexes.clone());

        // Resolve vectors and authorization predicates up front in request
        // order before running lexical-only arms concurrently with vector-only
        // arms (and hybrid arms sequentially afterwards). Concurrent execution
        // returns whichever lane fails first.
        let fused_sub_queries = args.members.fusion.is_some();
        let mut lexical_only_arms = Vec::new();
        let mut vector_only_arms = Vec::new();
        let mut hybrid_arms = Vec::new();
        for arm in plan.arms {
            let sub = arm.sub;
            let attribute = sub.vector_attribute.as_deref();
            let vector = match arm.source {
                VectorSource::None => None,
                VectorSource::Supplied => {
                    sub.dense_key().map(|key| Arc::<[f32]>::from(key.as_ref()))
                }
                VectorSource::Embedding => {
                    let result = embedded
                        .next()
                        .ok_or(EmbeddingUnavailable)?
                        .and_then(|vector| {
                            self.validate_query(attribute, &vector)?;
                            Ok(vector)
                        });
                    match result {
                        Ok(vector) => Some(vector),
                        Err(code) if sub.retrieval == Some(Retrieval::Vector) => return Err(code),
                        Err(_) => {
                            embedding_failed = true;
                            None
                        }
                    }
                }
            };
            let query = sub.lexical_query();
            self.current.filter = arm.selection;
            let predicate = if prefilter && query.is_some() {
                Some(self.request_predicate()?)
            } else {
                self.check_principal()?;
                None
            };
            let selection = self.current.filter.take();
            let depth = rerank_depth.map_or(sub.limit as usize, |c| (sub.limit as usize).max(c));
            let lexical_k =
                if fused_sub_queries && sub.retrieval == Some(Retrieval::Lexical) && one_per_doc {
                    depth.clamp(crate::retrieval::RRF_MIN_CANDIDATES, LEXICAL_CANDIDATES)
                } else if sub.retrieval.is_none() {
                    hybrid_mode.candidate_limits(depth, one_per_doc).1
                } else {
                    LEXICAL_CANDIDATES
                };
            let dense_k = if fused_sub_queries
                && (sub.retrieval == Some(Retrieval::Vector) || query.is_none())
                && one_per_doc
            {
                depth.clamp(crate::retrieval::RRF_MIN_CANDIDATES, DENSE_CANDIDATES)
            } else if sub.retrieval.is_none() && query.is_some() {
                hybrid_mode.candidate_limits(depth, one_per_doc).0
            } else {
                DENSE_CANDIDATES
            };
            let resolved = ResolvedArm {
                index: arm.index,
                sub,
                selection,
                vector,
                query,
                predicate,
                dense_k,
                lexical_k,
            };
            if resolved.vector.is_none() && resolved.query.is_some() {
                lexical_only_arms.push(resolved);
            } else if resolved.query.is_none() {
                vector_only_arms.push(resolved);
            } else {
                hybrid_arms.push(resolved);
            }
        }

        // Snapshot before spawning so mirror counters cover every concurrent lane.
        let (start, counters) = (Instant::now(), self.mirror.counters());
        let mask_claims = Arc::new(plan.mask_claims);

        // Phase 1: run lexical-only arms sequentially inside one spawned task
        // concurrently with sequential vector-only arms (at most one lexical
        // and one dense lane in flight). Phase 2 runs hybrid arms sequentially
        // afterwards so two lexical lanes never overlap. Tuple drop order
        // releases memory/mask/pin/reservation before returning the slot.
        let mut lexical_tasks = tokio::task::JoinSet::new();
        if !lexical_only_arms.is_empty() {
            let base_selected = Arc::clone(self.selected_rows());
            let base_unrestricted = self.unrestricted();
            let owned_arms: Vec<_> = lexical_only_arms
                .into_iter()
                .map(|arm| {
                    let selected = match &arm.selection {
                        None => Arc::clone(&base_selected),
                        Some(
                            FilterSelection::Sql { eligible, .. }
                            | FilterSelection::Masked { eligible, .. },
                        ) => Arc::clone(eligible),
                    };
                    let arm_unrestricted = arm.selection.is_none() && base_unrestricted;
                    let indexes = arm.predicate.is_none().then(|| warm_fts.clone()).flatten();
                    (
                        arm.index,
                        arm.sub.limit as usize,
                        arm.sub.retrieval,
                        arm.lexical_k,
                        selected,
                        arm_unrestricted,
                        arm.predicate,
                        arm.query.unwrap_or_default().to_owned(),
                        indexes,
                    )
                })
                .collect();
            let dataset = dataset.clone();
            let text = text.clone();
            let pin = self.generation.publication.mirror_pin.request();
            let reservation = self.generation.reservation.clone();
            let slot = self.current.execution_slot.clone();
            let response_claim = self.current.response_claim.clone();
            let task_mask_claims = Arc::clone(&mask_claims);
            #[cfg(test)]
            let hooks = self.test_hooks.clone();
            lexical_tasks.spawn(async move {
                let _claims = (response_claim, task_mask_claims, pin?, reservation, slot);
                #[cfg(test)]
                hooks.hybrid_scan.block_once();
                let mut out = Vec::with_capacity(owned_arms.len());
                for (
                    index,
                    limit,
                    arm_retrieval,
                    lexical_k,
                    selected,
                    arm_unrestricted,
                    predicate,
                    query,
                    indexes,
                ) in owned_arms
                {
                    let target = match indexes.as_deref() {
                        Some(indexes) => LexicalTarget::WarmCandidates(lexical_k, indexes),
                        None => LexicalTarget::Candidates(lexical_k),
                    };
                    let rows = Self::lexical_lane(
                        &dataset,
                        (&selected, arm_unrestricted),
                        predicate.as_deref(),
                        &query,
                        &text,
                        None,
                        target,
                    )
                    .await?
                    .keys()?;
                    out.push((index, limit, arm_retrieval, rows));
                }
                Ok::<_, ReaderError>(out)
            });
        }

        let drain_lexical = async {
            match lexical_tasks.join_next().await {
                None => Ok(Vec::new()),
                Some(Ok(result)) => result,
                Some(Err(_)) => Err(StorageUnavailable),
            }
        };

        let run_vector_arms = async {
            let mut vector_outputs = Vec::with_capacity(vector_only_arms.len());
            for arm in vector_only_arms {
                self.current.filter = arm.selection;
                let attribute = arm.sub.vector_attribute.as_deref();
                let dense_rows = if let Some(vector) = &arm.vector {
                    if attribute.is_none() {
                        let route_start = Instant::now();
                        self.route_dense(arm.dense_k).await?;
                        Self::stage_time(&mut telemetry, "admission", route_start);
                    }
                    self.dense_attribute(
                        attribute,
                        vector,
                        arm.dense_k,
                        false,
                        None,
                        &mut telemetry,
                    )
                    .await?
                    .keys()?
                } else {
                    Vec::new()
                };
                vector_outputs.push((
                    arm.index,
                    arm.sub.limit as usize,
                    arm.sub.retrieval,
                    dense_rows,
                    None,
                ));
            }
            Ok::<_, ReaderError>(vector_outputs)
        };

        let (lexical_done, mut dense_done) = tokio::try_join!(drain_lexical, run_vector_arms)?;

        for arm in hybrid_arms {
            self.current.filter = arm.selection;
            let attribute = arm.sub.vector_attribute.as_deref();
            let selected = Arc::clone(self.selected_rows());
            let unrestricted = self.unrestricted();
            let lexical_lane = async {
                let Some(query) = arm.query else {
                    return Ok(None);
                };
                let target = if arm.predicate.is_none()
                    && let Some(indexes) = warm_fts.as_deref()
                {
                    LexicalTarget::WarmCandidates(arm.lexical_k, indexes)
                } else {
                    LexicalTarget::Candidates(arm.lexical_k)
                };
                Self::lexical_lane(
                    &dataset,
                    (&selected, unrestricted),
                    arm.predicate.as_deref(),
                    query,
                    &text,
                    None,
                    target,
                )
                .await?
                .keys()
                .map(Some)
            };
            let dense_lane = async {
                let Some(vector) = &arm.vector else {
                    return Ok(Vec::new());
                };
                if attribute.is_none() {
                    // Here routing overlaps the lexical lane.
                    let route_start = Instant::now();
                    self.route_dense(arm.dense_k).await?;
                    Self::stage_time(&mut telemetry, "admission", route_start);
                }
                self.dense_attribute(attribute, vector, arm.dense_k, false, None, &mut telemetry)
                    .await?
                    .keys()
            };
            // A failed lexical lane answers first, as when it ran alone
            // first, and stops the dense lane, a stalled walk included.
            let (lexical_rows, dense_rows) = tokio::try_join!(lexical_lane, async {
                Ok::<_, ReaderError>(dense_lane.await)
            })?;
            dense_done.push((
                arm.index,
                arm.sub.limit as usize,
                arm.sub.retrieval,
                dense_rows?,
                lexical_rows,
            ));
        }
        self.stage(&mut telemetry, "retrieval_concurrent", start, counters);

        let (stage, counters) = (Instant::now(), self.mirror.counters());
        for (index, limit, arm_retrieval, lexical_rows) in lexical_done {
            let lexical = record_lexical(&mut telemetry, lexical_rows);
            ranked[index] = self.rank_candidates(
                args,
                &retrieval,
                limit,
                arm_retrieval,
                Vec::new(),
                Some(lexical),
                Default::default(),
            )?;
        }
        for (index, limit, arm_retrieval, dense_rows, lexical_rows) in dense_done {
            let lexical = lexical_rows.map(|rows| record_lexical(&mut telemetry, rows));
            ranked[index] = self.rank_candidates(
                args,
                &retrieval,
                limit,
                arm_retrieval,
                dense_rows,
                lexical,
                Default::default(),
            )?;
        }
        self.stage(&mut telemetry, "fusion", stage, counters);
        // Every row was admitted by the caller's permissions and its own
        // sub-query's filter; reranking and hydration check the permissions again.
        self.current.filter = None;
        drop(mask_claims);
        let queries: Vec<&str> = subs
            .iter()
            .map(|sub| sub.query.as_deref().unwrap_or(""))
            .collect();
        self.finish_search_batch(
            args,
            &queries,
            ranked.into_iter().map(RankedQuery::Keys).collect(),
            embedding_failed,
            telemetry,
            &self.snippet_terms(args, &queries, &text, &[])?,
        )
        .await
    }

    // WarmReady describes the last completed warmup. If a local file has
    // since disappeared or changed, a second pass could pay for it twice.
    pub(super) fn has_local_fts_index(&self) -> bool {
        let all_local = |index: &lance_table::format::IndexMetadata| {
            let Some(files) = &index.files else {
                return false;
            };
            let prefix = format!("_indices/{}/", index.uuid);
            index.base_id.is_none()
                && !files.is_empty()
                && files.iter().all(|file| {
                    self.mirror
                        .has_verified_copy(&format!("{prefix}{}", file.path))
                })
        };
        let mut fts = self
            .generation
            .publication
            .indexes
            .iter()
            .filter(|index| index.name == Layout::FTS_INDEX)
            .peekable();
        if fts.peek().is_none() {
            return false;
        }
        // Opening FTS segments during prewarm also loads `frag_reuse_idx` when present.
        fts.all(all_local)
            && self
                .generation
                .publication
                .indexes
                .iter()
                .filter(|index| index.name == lance_index::frag_reuse::FRAG_REUSE_INDEX_NAME)
                .all(all_local)
    }

    async fn lexical_batch(
        &self,
        args: &QueryRequest,
        queries: &[&str],
        lexical_predicates: Option<(&str, &str)>,
        text: Option<&TextMatch>,
        target: LexicalTarget<'_>,
        expanded: &mut Vec<Vec<String>>,
    ) -> Vec<Result<LexicalLane>> {
        let Some(text) = text else {
            return vec![Ok(LexicalLane::Keys((Vec::new(), 0, 0, false))); queries.len()];
        };
        let unrestricted = self.unrestricted();
        let lexical_predicate = lexical_predicates.map(|(request, _)| request);
        // What full windows of near words are checked against, over all the
        // queries of the request: the grant's rows, and its SQL where the text
        // lane needs SQL.
        // A grant of every document has no window of near words to check.
        let fuzzy = text.fuzzy.is_some();
        let rights = (fuzzy && !self.every_content_row().await).then(|| FuzzyRights {
            rows: self.rows.eligible(),
            predicate: lexical_predicates.map(|(_, grant)| grant),
            checks: std::sync::atomic::AtomicUsize::new(FUZZY_CHECKS),
        });
        let fields = args.members.fields.as_ref();
        if fuzzy && fields.is_some_and(|fields| fields.snippet) {
            expanded.resize_with(queries.len(), Vec::new);
        }
        let mut results = Vec::with_capacity(queries.len());
        for (i, query) in queries.iter().enumerate() {
            let result = if let LexicalTarget::Hybrid(source, limit, warm_indexes) = target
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
                let indexes = (warm_indexes.is_some() && self.current.response_claim.is_none())
                    .then(|| self.generation.publication.indexes.clone());
                let mut scan = tokio::task::JoinSet::new();
                #[cfg(test)]
                let hooks = self.test_hooks.clone();
                scan.spawn(async move {
                    let _claims = (pin?, reservation, slot);
                    #[cfg(test)]
                    hooks.hybrid_scan.block_once();
                    Self::lexical_lane(
                        &dataset,
                        (&selected, unrestricted),
                        None,
                        &query,
                        &text,
                        None,
                        LexicalTarget::Deferred(
                            &source,
                            limit,
                            indexes.as_deref().map(Vec::as_slice),
                        ),
                    )
                    .await
                });
                match scan.join_next().await {
                    Some(Ok(rows)) => rows,
                    _ => Err(StorageUnavailable),
                }
            } else {
                Self::lexical_lane(
                    &self.dataset,
                    (self.selected_rows(), unrestricted),
                    lexical_predicate,
                    query,
                    text,
                    Some(lexical::FuzzyQuery {
                        rights: rights.as_ref(),
                        expanded: expanded.get_mut(i),
                    }),
                    target,
                )
                .await
            };
            results.push(result);
        }
        results
    }

    /// Check supplied vectors individually before flattening them. A named
    /// attribute needs a text source only when the provider must supply its key.
    fn vector_source(
        &self,
        retrieval: Option<Retrieval>,
        attribute: Option<&str>,
        vector: Option<&[f32]>,
        vectors: Option<&[Vec<f32>]>,
    ) -> Result<VectorSource> {
        if retrieval == Some(Retrieval::Lexical) {
            return Ok(VectorSource::None);
        }
        let dimensions = self.vector_dimensions(attribute)? as usize;
        let attributes = &self.published().settings().vectors;
        if vector.is_none() && vectors.is_none() {
            if let Some(name) = attribute
                && attributes.get(name).is_none_or(|spec| spec.from.is_none())
            {
                return Err(InvalidArgument);
            }
            return Ok(VectorSource::Embedding);
        }
        if vectors.is_some() != self.is_multi(attribute) {
            return Err(InvalidArgument);
        }
        for each in vector
            .into_iter()
            .chain(vectors.into_iter().flatten().map(Vec::as_slice))
        {
            if each.len() != dimensions || self.validate_query(attribute, each).is_err() {
                return Err(InvalidArgument);
            }
        }
        Ok(VectorSource::Supplied)
    }

    /// Only a live provider miss can park a request. Both paths have already
    /// excluded empty selections before looking in the embedding cache.
    fn embedding_slot(&self, work: &embedding::QueryWork) -> Option<&crate::sync::ExecutionSlot> {
        self.current.execution_slot.as_deref().filter(|_| {
            self.published().embedding().reader_live && work.vectors.iter().any(Result::is_err)
        })
    }

    fn prepare_embeddings(&self, queries: &[&str]) -> Result<embedding::QueryWork> {
        self.providers()
            .query_embeddings
            .as_ref()
            .ok_or(NamespaceHasNoVectors)?
            .prepare(queries)
    }

    async fn embed_batch(
        &self,
        queries: &[&str],
        deadline: Instant,
        work: &mut embedding::QueryWork,
    ) {
        let element = self.published().settings().dense_element;
        let admitted = self.selected_rows().max_len().unwrap_or(0) != 0;
        if let Some(provider) = &self.providers().query_embeddings {
            provider
                .complete(work, queries, admitted, deadline, element)
                .await;
        }
    }

    async fn dense_batch(
        &self,
        args: &QueryRequest,
        vectors: &mut embedding::QueryWork,
        k: usize,
        page: Option<dense::DensePage<'_>>,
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
        // Exact and vector-only searches require every vector. A provider
        // that refused the text is named: asking again does not help. Otherwise
        // the first failure is, for the operator's log: a timeout is not a
        // missing credential or a spent limit.
        if failed
            && (args.search.exact == Some(true)
                || args.members.retrieval == Some(Retrieval::Vector))
        {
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
                        k,
                        args.search.exact == Some(true),
                        page,
                        telemetry,
                    )
                    .await
                    .map(|mut rows| {
                        // Named vectors and exact or fallback scans return full keys.
                        // Match the lexical lane's key before combining raw scores.
                        if page.is_some_and(|p| p.key_source.is_some())
                            && ranks_text(args)
                            && let DenseLane::Keys(keyed) = &mut rows
                        {
                            for row in keyed {
                                row.record = None;
                            }
                        }
                        rows
                    }),
                Err(_) => Ok(DenseLane::Keys(Vec::new())),
            };
            results.push(result);
        }
        Ok::<_, ReaderError>((results, failed))
    }

    pub(super) fn effective_retrieval(
        &self,
        args: &QueryRequest,
    ) -> fyrr_core::config::RetrievalConfig {
        let mut retrieval = self.published().settings().retrieval.clone();
        if args.search.queries.is_none()
            && args.members.sub_queries.is_none()
            && let Some(fusion) = &args.members.fusion
        {
            match fusion.method {
                fyrr_core::mcp::FusionMethod::L2 => {
                    retrieval.fusion = fyrr_core::config::HybridFusion::L2;
                }
                fyrr_core::mcp::FusionMethod::Rrf => {
                    retrieval.fusion = fyrr_core::config::HybridFusion::Rrf;
                    if let Some(rank_constant) = fusion.rank_constant {
                        retrieval.rrf_rank_constant = rank_constant;
                    }
                }
            }
        }
        retrieval
    }

    /// An empty text lane still participates in hybrid scoring. Explicit
    /// single-lane requests keep their own scores independent of fusion weights.
    #[allow(clippy::too_many_arguments)]
    fn rank_candidates(
        &self,
        args: &QueryRequest,
        retrieval: &fyrr_core::config::RetrievalConfig,
        limit: usize,
        retrieval_lane: Option<Retrieval>,
        dense: Vec<Candidate>,
        lexical: Option<Vec<Candidate>>,
        (bonus, selection): (Bonus, Selection),
    ) -> Result<Vec<Candidate>> {
        let depth = rerank::configured(self, args.members.rerank.as_ref())
            .map_or(limit, |rerank| limit.max(rerank.settings.candidates));
        match lexical {
            Some(rows) if retrieval_lane == Some(Retrieval::Lexical) => {
                crate::retrieval::lexical_only(rows, depth, &bonus, &selection)
            }
            Some(rows) => compose(dense, rows, depth, retrieval, &bonus, &selection),
            None => crate::retrieval::dense_only(dense, depth, &bonus, &selection),
        }
    }

    pub(super) async fn lexical_keys(
        &self,
        mut ranked: Vec<(u64, f32)>,
        source: &str,
    ) -> Result<Vec<Candidate>> {
        let wanted = ranked.len();
        if wanted == 0 {
            return Ok(Vec::new());
        }
        ranked.sort_unstable_by_key(|row| row.0);
        let selected: Vec<_> = ranked.iter().map(|row| row.0).collect();
        let keys = self
            .rows_by_id(&selected, &["root_id"], IncompatibleIndex)
            .await?;
        if ids(&keys)?.values().as_ref() != selected.as_slice() {
            return Err(SearchResultInvalid);
        }
        let scores = Float32Array::from_iter_values(ranked.into_iter().map(|row| row.1));
        Self::scored_lane_rows(
            &keys,
            &scores,
            false,
            self.selected_rows(),
            wanted,
            Some(source),
        )
    }

    #[cfg(test)]
    pub(super) async fn hybrid_page(
        &self,
        dense: DenseLane,
        lexical: Vec<(u64, f32)>,
        source: &str,
        limit: usize,
    ) -> Result<Vec<Candidate>> {
        let retrieval = self.published().settings().retrieval.clone();
        match self
            .hybrid_page_ranked(dense, lexical, source, &retrieval, limit, false)
            .await?
        {
            RankedQuery::Keys(rows) => Ok(rows),
            RankedQuery::Deferred(..) => Err(SearchResultInvalid),
        }
    }

    pub(super) async fn hybrid_page_ranked(
        &self,
        mut dense: DenseLane,
        mut lexical: Vec<(u64, f32)>,
        source: &str,
        retrieval: &fyrr_core::config::RetrievalConfig,
        limit: usize,
        defer_root: bool,
    ) -> Result<RankedQuery> {
        let weight = retrieval.dense_weight;
        let mode = crate::retrieval::HybridMode::from_config(retrieval);
        // RRF assigns ranks by deterministic (score desc, key asc) order. If
        // either unkeyed lane has an internal score tie, resolve keys first so
        // tied rows get the exact same ranks as keyed `compose`.
        if matches!(mode, crate::retrieval::HybridMode::Rrf { .. }) {
            lexical.sort_unstable_by(|a, b| b.1.total_cmp(&a.1));
            let dense_tied = match &mut dense {
                DenseLane::Keys(_) => false,
                DenseLane::Deferred(_, rows) => {
                    rows.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
                    has_score_tie(rows)
                }
            };
            if dense_tied || has_score_tie(&lexical) {
                let dense_keyed = match dense {
                    DenseLane::Keys(rows) => rows,
                    DenseLane::Deferred(_, rows) => {
                        let wanted = rows.len();
                        self.dense_keys(rows, wanted, Some(source)).await?
                    }
                };
                let lexical_keyed = self.lexical_keys(lexical, source).await?;
                let rows = compose(
                    dense_keyed,
                    lexical_keyed,
                    limit,
                    retrieval,
                    &Bonus::new(),
                    &Selection::default(),
                )?;
                return Ok(RankedQuery::Keys(rows));
            }
        }
        let (mut rows, mut pending) = match dense {
            DenseLane::Keys(rows) => {
                crate::retrieval::hybrid_page(rows, lexical, weight, mode, limit)?
            }
            DenseLane::Deferred(_, rows) => {
                let dense = crate::retrieval::dense_scores(rows);
                let (mut dense, lexical) =
                    crate::retrieval::hybrid_page(dense, lexical, weight, mode, limit)?;
                dense.extend(lexical);
                (Vec::new(), dense)
            }
        };
        // When both lanes were deferred and no score tie crosses `limit`,
        // hydration reads `root_id` with the payload and breaks internal ties.
        if defer_root && rows.is_empty() && pending.len() <= limit {
            pending.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
            return Ok(RankedQuery::Deferred(source.to_owned(), pending));
        }
        if !pending.is_empty() {
            pending.sort_unstable_by_key(|row| row.row_id);
            let selected: Vec<_> = pending.iter().map(|row| row.row_id).collect();
            let keys = self
                .rows_by_id(&selected, &["root_id"], IncompatibleIndex)
                .await?;
            if ids(&keys)?.values().as_ref() != selected.as_slice() {
                return Err(SearchResultInvalid);
            }
            let roots = strings(&keys, "root_id")?;
            rows.extend(pending.into_iter().enumerate().map(|(i, row)| Candidate {
                source: source.to_owned(),
                root: roots.value(i).to_owned(),
                row_id: row.row_id,
                record: None,
                score: row.score,
                lexical: row.lexical,
                distance: row.distance,
            }));
        }
        let mut rows = crate::retrieval::sorted(rows)?;
        rows.truncate(limit);
        Ok(RankedQuery::Keys(rows))
    }

    async fn compose_queries(
        &mut self,
        args: &QueryRequest,
        retrieval: &fyrr_core::config::RetrievalConfig,
        dense_k: usize,
        lexical: Vec<Result<LexicalLane>>,
        dense: Vec<DenseQuery>,
        telemetry: &mut Telemetry,
    ) -> Result<Vec<RankedQuery>> {
        let k = args.effective_limit() as usize;
        let defer_root =
            args.search.queries.is_none() && args.search.text_hits.is_none_or(|n| n as usize >= k);
        let mut ranked_queries = Vec::new();
        for (lexical, dense) in lexical.into_iter().zip(dense) {
            let dense = dense?;
            let (stage, counters) = (Instant::now(), self.mirror.counters());
            let selected = match (lexical?, dense) {
                (LexicalLane::Keys(rows), DenseLane::Deferred(source, dense))
                    if !ranks_text(args) && defer_root =>
                {
                    let _ = record_lexical(telemetry, rows);
                    let winners = dense
                        .into_iter()
                        .take(k)
                        .map(|(row_id, dist)| Candidate {
                            row_id,
                            source: (),
                            root: (),
                            record: None,
                            score: -f64::from(dist),
                            lexical: None,
                            distance: Some(f64::from(dist)),
                        })
                        .collect();
                    RankedQuery::Deferred(source, winners)
                }
                (LexicalLane::Keys(rows), dense) => {
                    // A lexical cutoff tie or a scan requiring keys uses
                    // ordinary composition with both lanes keyed.
                    let dense = match dense {
                        DenseLane::Keys(rows) => rows,
                        DenseLane::Deferred(source, rows) => {
                            self.dense_keys(rows, dense_k, Some(&source)).await?
                        }
                    };
                    let lexical = record_lexical(telemetry, rows);
                    let inputs = ranking::inputs(self, args, [&dense, &lexical]).await?;
                    RankedQuery::Keys(self.rank_candidates(
                        args,
                        retrieval,
                        k,
                        args.members.retrieval,
                        dense,
                        ranks_text(args).then_some(lexical),
                        inputs,
                    )?)
                }
                (LexicalLane::Hybrid(source, rows), dense) => {
                    let lexical = record_lexical(telemetry, rows);
                    self.hybrid_page_ranked(dense, lexical, &source, retrieval, k, defer_root)
                        .await?
                }
                (LexicalLane::DeferredPage(..), _) => return Err(SearchResultInvalid),
            };
            self.stage(telemetry, "fusion", stage, counters);
            ranked_queries.push(selected);
        }

        Ok(ranked_queries)
    }

    async fn finish_search_batch(
        &mut self,
        args: &QueryRequest,
        queries: &[&str],
        ranked_queries: Vec<RankedQuery>,
        embedding_failed: bool,
        mut telemetry: Telemetry,
        snippets: &[Vec<crate::excerpt::FieldTerms>],
    ) -> Result<SearchOutput> {
        let defer_root =
            ranked_queries.len() == 1 && matches!(ranked_queries[0], RankedQuery::Deferred(..));
        if defer_root
            && (args.search.queries.is_some()
                || args.members.sub_queries.is_some()
                || rerank::configured(self, args.members.rerank.as_ref()).is_some())
        {
            return Err(SearchResultInvalid);
        }
        let mut ranked_queries = ranked_queries
            .into_iter()
            .map(|entry| match entry {
                RankedQuery::Keys(rows) => Ok(rows),
                RankedQuery::Deferred(source, rows) if defer_root => Ok(rows
                    .into_iter()
                    .map(|row| Candidate {
                        row_id: row.row_id,
                        source: source.clone(),
                        root: String::new(),
                        record: None,
                        score: row.score,
                        lexical: row.lexical,
                        distance: row.distance,
                    })
                    .collect()),
                RankedQuery::Deferred(..) => Err(SearchResultInvalid),
            })
            .collect::<Result<Vec<_>>>()?;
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
        let (mut identifier, mut matches) = (Vec::new(), None);
        if args.search.query_match == Some(TermMatch::Identifier) {
            let (start, before) = (Instant::now(), self.mirror.counters());
            let (texts, found) = self
                .identifier_hits(
                    &mut ranked_queries[0],
                    args,
                    telemetry.lexical_tie_bound_hits != 0,
                    &mut degraded,
                )
                .await?;
            matches = Some(found);
            identifier = texts;
            self.stage(&mut telemetry, "fusion", start, before);
        } else if !defer_root
            && (args.has_text() || choice.is_some_and(|r| r.query.is_some()))
            && rerank::apply(self, queries, &mut ranked_queries, choice, &mut telemetry).await?
        {
            degraded.push(Lane::Rerank);
        }
        self.current.ranked_hits = Some(
            ranked_queries
                .iter()
                .map(|rows| u32::from(!rows.is_empty()))
                .sum(),
        );
        let mut selected = select_hits(ranked_queries, queries, args, output, k, max_documents);
        for (hit, checked) in selected.iter_mut().zip(identifier) {
            hit.identifier = Some(checked);
        }
        if defer_root {
            for hit in &mut selected {
                hit.defer_root = true;
            }
        }
        let output = self
            .hydrate_selected(
                selected,
                degraded,
                telemetry,
                args.search
                    .text_hits
                    .filter(|_| args.search.order == Some(SearchOrder::UpdatedAt))
                    .map(|count| (count, output)),
                args.members.fields.as_ref(),
                snippets,
            )
            .await?;
        Ok(SearchOutput {
            identifier: matches,
            ..output
        })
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

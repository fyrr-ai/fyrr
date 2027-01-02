use super::*;
use fyrr_core::connector::API_SOURCE_ID;

#[allow(clippy::too_many_arguments)]
pub(super) async fn content_page(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    batch: &ConnectorBatch,
    changes: Vec<ContentChange>,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base_head: Option<BaseHead>,
    dataset: Option<&lance::Dataset>,
    cache: &mut WriterEmbedding,
    advances_cursor: bool,
    permission_stream: bool,
    check_page: impl FnOnce(&ContentPayload) -> Result<()>,
) -> Result<u64> {
    let (store, root) = namespace_store(config)?;
    // The next sequence is checked before its rows are written: a cursor at
    // its last sequence writes no data file that no envelope could name.
    state
        .sequence
        .checked_add(1)
        .ok_or(WriterError::CursorSequenceOverflow)?;
    lease.state().await?;
    let (mut payload, rows) = stage(
        config,
        source,
        changes,
        &base_head,
        cache,
        permission_stream,
        &[],
    )
    .await?;
    check_page(&payload)?;
    if let Some(rows) = rows {
        payload
            .fragments
            .push(write_fragment(config, rows, Arc::default(), dataset).await?);
    }
    let quarantined_count = payload.quarantined.len() as u64;
    fyrr_storage::persist_native_files(
        config,
        payload
            .fragments
            .iter()
            .flat_map(|fragment| fragment.files.iter().cloned())
            .collect(),
    )
    .await?;
    let envelope = build_envelope(
        config,
        &source.id,
        SyncKind::Content,
        batch.cursor.clone(),
        EnvelopePayload::Content(payload),
        advances_cursor,
        state,
        base_head,
    )?;
    put_envelope_in(config, store.as_ref(), root, envelope, true, state, lease).await?;
    Ok(quarantined_count)
}

/// Builds the same columns for a durable connector page and a queued API request.
pub(super) async fn stage(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: Vec<ContentChange>,
    base_head: &Option<BaseHead>,
    cache: &mut WriterEmbedding,
    permission_stream: bool,
    attributes: &[(String, ArrayRef)],
) -> Result<(ContentPayload, Option<RecordBatch>)> {
    for change in &changes {
        let ContentChange::Write(Judged { change, .. }, _) = change else {
            continue;
        };
        if source.provider != "local-files" || change.op != ChangeOp::Upsert {
            continue;
        }
        // Fixed files carry the configured readers. Synchronized files start
        // closed and require a separate grant for this exact revision.
        let invalid = match source.permissions {
            PermissionsMode::Fixed => source.readers.is_empty() || change.readers != source.readers,
            PermissionsMode::Sync => {
                !change.readers.is_empty()
                    || !change.containers.is_empty()
                    || change.permission_revision.as_deref() != Some(crate::apply::REQUIRE_PROOF)
            }
        };
        if invalid
            || change.sections.iter().any(|section| {
                section
                    .readers
                    .as_ref()
                    .is_some_and(|readers| readers != &change.readers)
            })
        {
            return Err(WriterError::LocalFilesReadersInvalid);
        }
    }
    // Embed only changes that passed the document checks. A refusal
    // below can still quarantine the whole document.
    let embedding_texts = section_texts(config, &changes);
    let mut embedded = cache.embed(&embedding_texts).await?.into_iter();
    let refusals = embedded.as_slice().iter().any(Vec::is_empty);
    let filled;
    let attributes = if config
        .namespace
        .settings
        .vectors
        .values()
        .any(|v| v.from.is_some())
    {
        filled = embed_sources(config, cache, attributes).await?;
        &filled[..]
    } else {
        attributes
    };
    let hasher = fyrr_storage::Hasher::new(config);
    let page = Page {
        config,
        source,
        tokens: crate::apply::SourceTokens::new(config, &hasher, &source.id),
        base_head,
        permission_stream,
        attributes,
    };
    let mut rows = PageRows::default();
    for mut change in changes {
        if refusals {
            // Skip every vector of a refused document, including the good
            // chunks, so the next document still takes its own vectors.
            let count = section_texts(config, std::slice::from_ref(&change)).len();
            let vectors = embedded
                .as_slice()
                .get(..count)
                .ok_or(WriterError::EmbeddingBatchInvalid)?;
            if vectors.iter().any(Vec::is_empty)
                && let ContentChange::Write(judged, _) = &mut change
            {
                judged.verdict = Some(WriterError::EmbeddingTextRefused.as_str());
                embedded.nth(count - 1);
            }
        }
        rows.append(&page, change, &mut embedded)?;
    }
    let batch = rows.columns.batch(&page, &rows.documents)?;
    Ok((
        ContentPayload {
            embedding: config.embedding.identity(),
            chunk_profile: chunk_identity(),
            table_schema_version: fyrr_core::envelope::TABLE_SCHEMA_VERSION,
            documents: rows.documents,
            fragments: Vec::new(),
            quarantined: rows.quarantined,
            filter_writes: rows.filter_writes,
            longest_lists: crate::prepare::longest_lists(config, attributes),
        },
        batch,
    ))
}

struct Page<'a> {
    config: &'a Config,
    source: &'a fyrr_core::config::SourceConfig,
    /// The reader and container tokens of the source, for every row of the page.
    tokens: crate::apply::SourceTokens<'a>,
    base_head: &'a Option<BaseHead>,
    permission_stream: bool,
    /// The typed attribute columns of the rows, in the order of the table's
    /// columns: a fragment names its columns by position, so another order
    /// would store each value under another attribute.
    attributes: &'a [(String, ArrayRef)],
}
#[derive(Default)]
struct PageRows {
    documents: Vec<EnvelopeDocument>,
    quarantined: Vec<QuarantineEntry>,
    filter_writes: Option<Box<fyrr_core::envelope::FilterWrites>>,
    columns: RowColumns,
}
#[derive(Default)]
struct RowColumns {
    sources: Vec<String>,
    roots: Vec<String>,
    records: Vec<String>,
    revisions: Vec<String>,
    /// One token list per section, shared by the rows of its chunks.
    readers: Vec<Arc<[String]>>,
    vectors: Vec<Vec<f32>>,
    texts: Vec<String>,
    metadata: Vec<String>,
    record_orders: Vec<u64>,
    maps: Vec<Option<Vec<u8>>>,
    uris: Vec<String>,
    types: Vec<String>,
    projects: Vec<Option<String>>,
    authors: Vec<Option<String>>,
    updated: Vec<Option<i64>>,
    attributes: Vec<Vec<String>>,
    /// The typed columns of a connector's rows; an API request brings its own.
    typed: Option<AttributeColumns>,
}
/// The texts of the sections without a vector of the upserts that are not
/// quarantined, chunk by chunk: what [`stage`] embeds of the documents.
pub(crate) fn section_texts<'a>(config: &Config, changes: &'a [ContentChange]) -> Vec<&'a str> {
    if config.embedding.omitted {
        return Vec::new();
    }
    changes
        .iter()
        .filter_map(|change| match change {
            ContentChange::Write(Judged { change, verdict }, _) if verdict.is_none() => {
                Some(change)
            }
            ContentChange::Write(..) | ContentChange::Present(_) | ContentChange::Where(_) => None,
        })
        .filter(|change| change.op == ChangeOp::Upsert)
        .flat_map(|change| change.sections.iter())
        .filter(|section| section.vector.is_none())
        .flat_map(|section| {
            let mut chunks = crate::chunk::chunks(&section.text);
            if has_word(&chunks) {
                chunks.retain(|text| !text.trim().is_empty());
            }
            chunks
        })
        .collect()
}

/// Whether the blank chunks of a section take the vector of the chunk before
/// them, or of the first with a word: an embedding service can refuse a text
/// of only white space, and that would quarantine the document.
fn has_word(chunks: &[&str]) -> bool {
    chunks.iter().any(|text| !text.trim().is_empty())
}

/// The texts that [`stage`] embeds for `changes` and `attributes`, in the
/// calls it makes: the sections, then each vector attribute filled from a
/// source. For a caller that embeds them before, as [`stage`] would.
pub(crate) fn texts_to_embed<'a>(
    config: &Config,
    changes: &'a [ContentChange],
    attributes: &'a [(String, ArrayRef)],
) -> Result<Vec<Vec<&'a str>>> {
    let mut calls = vec![section_texts(config, changes)];
    for unfilled in unfilled(config, attributes)? {
        let strings = attributes[unfilled.from].1.as_any();
        let strings = strings.downcast_ref::<StringArray>();
        let strings = strings.ok_or(WriterError::PreparedRowsInvalid)?;
        calls.push(
            unfilled
                .missing
                .iter()
                .map(|&row| strings.value(row))
                .collect(),
        );
    }
    Ok(calls)
}

/// A vector attribute that names a source attribute and has rows to embed.
struct Unfilled {
    /// Where it is, and its source, among the attributes.
    at: usize,
    from: usize,
    dimensions: u32,
    /// The rows that have no vector and a source value.
    missing: Vec<usize>,
}

/// Each vector attribute that names a source attribute and has rows to embed.
fn unfilled(config: &Config, attributes: &[(String, ArrayRef)]) -> Result<Vec<Unfilled>> {
    use arrow_array::Array as _;
    let mut unfilled = Vec::new();
    for (name, spec) in &config.namespace.settings.vectors {
        let Some(source) = &spec.from else {
            continue;
        };
        let find = |wanted: &str| attributes.iter().position(|(n, _)| n == wanted);
        let (Some(at), Some(from)) = (find(name), find(source)) else {
            continue;
        };
        let (Some(texts), Some(current)) = (
            attributes[from].1.as_any().downcast_ref::<StringArray>(),
            attributes[at]
                .1
                .as_any()
                .downcast_ref::<FixedSizeListArray>(),
        ) else {
            return Err(WriterError::PreparedRowsInvalid);
        };
        let missing: Vec<usize> = (0..current.len())
            .filter(|&row| {
                current.is_null(row) && texts.is_valid(row) && !texts.value(row).is_empty()
            })
            .collect();
        if !missing.is_empty() {
            unfilled.push(Unfilled {
                at,
                from,
                dimensions: spec.dimensions,
                missing,
            });
        }
    }
    Ok(unfilled)
}

/// `attributes` with each vector attribute that names a source attribute given,
/// for every row that has none and a source value, the embedding of the value.
async fn embed_sources(
    config: &Config,
    cache: &mut WriterEmbedding,
    attributes: &[(String, ArrayRef)],
) -> Result<Vec<(String, ArrayRef)>> {
    use arrow_array::Array as _;
    let mut filled = attributes.to_vec();
    for Unfilled {
        at,
        from,
        dimensions,
        missing,
    } in unfilled(config, attributes)?
    {
        let (Some(texts), Some(current)) = (
            attributes[from].1.as_any().downcast_ref::<StringArray>(),
            attributes[at]
                .1
                .as_any()
                .downcast_ref::<FixedSizeListArray>(),
        ) else {
            return Err(WriterError::PreparedRowsInvalid);
        };
        let inputs: Vec<&str> = missing.iter().map(|&row| texts.value(row)).collect();
        let vectors = cache.embed(&inputs).await?;
        if vectors.len() != missing.len() || vectors.iter().any(|v| v.len() != dimensions as usize)
        {
            return Err(WriterError::EmbeddingBatchInvalid);
        }
        let element = config.namespace.settings.dense_element;
        filled[at].1 =
            super::table::fill_vector_column(element, dimensions, current, &missing, &vectors)
                .unwrap_or_else(|| {
                    let mut rows: Vec<Option<Vec<f32>>> = (0..current.len())
                        .map(|row| {
                            (!current.is_null(row))
                                .then(|| {
                                    fyrr_reader::embedding::stored_values(
                                        current.value(row).as_ref(),
                                    )
                                })
                                .flatten()
                        })
                        .collect();
                    for (row, vector) in missing.into_iter().zip(vectors) {
                        rows[row] = Some(vector);
                    }
                    nullable_vector_column(element, dimensions, rows.iter().map(Option::as_deref))
                });
    }
    Ok(filled)
}

struct DocumentRows<'a> {
    change: &'a DocumentChange,
    common: Option<fyrr_core::connector::DocumentMetadata>,
    /// A connector document's metadata fields that are typed columns, which
    /// its stored metadata no longer holds.
    typed: serde_json::Map<String, serde_json::Value>,
    attributes: Vec<String>,
    map: Option<Vec<u8>>,
    section_ids: Vec<String>,
    silent: bool,
    /// The pre-serialized JSON prefix of every row's metadata (`{...,"_fyrr":{...}`
    /// without its closing `}`), leaving only what is the row's own: its record
    /// revision, text size and own readers. None for a change without sections,
    /// which has no rows.
    base: Option<String>,
    /// The reader tokens of the sections that state no readers of their own.
    tokens: Option<Arc<[String]>>,
}

impl PageRows {
    fn append(
        &mut self,
        page: &Page<'_>,
        change: ContentChange,
        embedded: &mut std::vec::IntoIter<Vec<f32>>,
    ) -> Result<()> {
        let (mut change, verdict, condition) = match change {
            ContentChange::Write(Judged { change, verdict }, condition) => {
                (*change, verdict, condition)
            }
            ContentChange::Present(document) => {
                self.documents.push(document);
                return Ok(());
            }
            ContentChange::Where(writes) => {
                self.filter_writes = Some(writes);
                return Ok(());
            }
        };
        // Consume transient markers before writing rows. Only a
        // quarantined replacement retires the document and its grants.
        let retire = match (
            page.source.provider.as_str(),
            change.source_revision.as_mut(),
        ) {
            ("slack", Some(revision)) if revision.starts_with("retire:") => {
                revision.drain(.."retire:".len());
                Some("empty")
            }
            // A replacement may omit a deleted reply. Never retain the old thread.
            ("teams", Some(_)) if change.expected_prior_revision.is_some() => Some("empty"),
            ("jira", Some(revision)) if revision.contains('!') => {
                *revision = revision.replacen('!', ":", 1);
                Some("restrictions_changed")
            }
            _ => None,
        };
        // The policy covers the entire upsert. Even invalid input or a
        // downstream refusal must retire text published under older rules.
        let pre_index = page
            .source
            .pre_index
            .as_ref()
            .filter(|_| change.op == ChangeOp::Upsert);
        let count = if let Some(reason) = verdict {
            self.quarantined.push(QuarantineEntry {
                root_digest: digest(change.root_id.as_bytes()),
                revision_digest: digest(change.source_revision.as_deref().unwrap_or("").as_bytes()),
                reason: reason.into(),
            });
            if pre_index.is_none() {
                let Some(revision) = retire else {
                    return Ok(());
                };
                change.source_revision = Some(revision.into());
            }
            change.op = ChangeOp::Delete;
            0
        } else {
            let rows = DocumentRows::new(page, &change)?;
            self.columns.append(page, &rows, embedded)?
        };
        self.documents.push(EnvelopeDocument {
            pre_index: pre_index.map(|step| step.fingerprint()),
            root_id: change.root_id,
            intent: if change.op == ChangeOp::Delete {
                DocumentIntent::Delete
            } else {
                DocumentIntent::Replace
            },
            source_revision: change.source_revision,
            revision_order: change.revision_order,
            expected_prior_revision: change.expected_prior_revision,
            permission_revision: change.permission_revision,
            records: count,
            patch: None,
            condition,
        });
        Ok(())
    }
}
impl<'a> DocumentRows<'a> {
    fn new(page: &Page<'_>, change: &'a DocumentChange) -> Result<Self> {
        let source = page.source;
        let permission_stream = page.permission_stream;
        let mut common = change.metadata.clone();
        let mut map = common.as_mut().and_then(|m| m.connector_map.take());
        let mut attributes = change.attributes.clone();
        // Keep account IDs out of stored connector metadata. Only the writer
        // can produce labels with an @ key, outside the connector key alphabet.
        if source.permissions == PermissionsMode::Sync
            && let Some(accounts) = map.as_mut().and_then(|m| m.remove("_fyrr_accounts"))
        {
            for (role, id) in bounds::account_roles(&accounts) {
                let token = page.tokens.token(&format!("usr:{id}"))?;
                attributes.push(format!("@{role}={token}"));
            }
            if map.as_ref().is_some_and(|m| m.is_empty()) {
                map = None;
            }
        }
        let mut typed = serde_json::Map::new();
        if source.id != API_SOURCE_ID
            && let Some(metadata) = &mut common
        {
            // Leave fields without a typed column in the document metadata.
            let schema = &page.config.namespace.settings.attributes;
            for (name, value) in [
                ("title", &mut metadata.title),
                ("team", &mut metadata.team),
                ("status", &mut metadata.status),
            ] {
                if schema.contains_key(name) {
                    typed.insert(name.into(), value.take().into());
                }
            }
            if schema.contains_key("labels") {
                typed.insert("labels".into(), std::mem::take(&mut metadata.labels).into());
            }
            if schema.contains_key("created_at") {
                typed.insert(
                    "created_at".into(),
                    metadata
                        .created_at
                        .take()
                        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
                        .into(),
                );
            }
        }
        let map = map
            .map(|map| serde_json::to_vec(&map))
            .transpose()
            .map_err(|_| WriterError::DocumentInvalid)?;
        // A connector location identifies its own section, never a sibling's position.
        // An unlocated whole unit keeps the frozen v5 root:chunk identity.
        let section_ids = change
            .sections
            .iter()
            .map(|section| {
                section.location.as_ref().map_or_else(
                    || change.root_id.clone(),
                    |location| {
                        digest(
                            serde_json::json!([change.root_id, location])
                                .to_string()
                                .as_bytes(),
                        )
                    },
                )
            })
            .collect::<Vec<_>>();
        if section_ids
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != section_ids.len()
        {
            // Ambiguous locations cannot supply stable, distinct record identities.
            return Err(WriterError::DocumentInvalid);
        }
        // Where the provider has a permission stream, a sync change without a
        // permission revision, readers or containers makes no permission
        // statement: it is staged without one and without row
        // readers, and its rows take the applied state at commit. Staged
        // that way it is also what a first commit may publish as it is.
        // Without that stream content alone states the readers, and none
        // means nobody.
        let silent = permission_stream
            && source.permissions == PermissionsMode::Sync
            && change.permission_revision.is_none()
            && change.readers.is_empty()
            && change.containers.is_empty();
        if change.sections.is_empty() {
            return Ok(Self {
                change,
                common,
                typed,
                attributes,
                map,
                section_ids,
                silent,
                base: None,
                tokens: None,
            });
        }
        let state = crate::apply::DocumentState {
            revision: change.source_revision.clone(),
            revision_order: change.revision_order,
            deleted: false,
            content_purged: false,
            delete_sequence: None,
            delete_version: None,
            pre_index: page
                .source
                .pre_index
                .as_ref()
                .map(|step| step.fingerprint()),
            publication_sequence: page
                .base_head
                .as_ref()
                .map_or(1, |b| b.content_sequence + 1),
            permission: if silent {
                None
            } else {
                Some(crate::apply::PermissionState {
                    revision: change.permission_revision.clone(),
                    readers: page.tokens.readers(&change.readers, &change.containers)?,
                    containers: change.containers.clone(),
                })
            },
        };
        let mut base_bytes = match &common {
            Some(common) => serde_json::to_vec(common).map_err(|_| WriterError::DocumentInvalid)?,
            None => b"{}".to_vec(),
        };
        if base_bytes.pop() != Some(b'}') {
            return Err(WriterError::DocumentInvalid);
        }
        if base_bytes.len() > 1 {
            base_bytes.push(b',');
        }
        base_bytes.extend_from_slice(br#""_fyrr":"#);
        serde_json::to_writer(&mut base_bytes, &state).map_err(|_| WriterError::DocumentInvalid)?;
        let base = String::from_utf8(base_bytes).map_err(|_| WriterError::DocumentInvalid)?;
        let tokens = if change.sections.iter().any(|s| s.readers.is_none()) {
            let mut tokens = section_tokens(page, &change.readers)?;
            for container in &change.containers {
                tokens.push(page.tokens.container(container)?);
            }
            Some(tokens.into())
        } else {
            None
        };
        Ok(Self {
            change,
            common,
            typed,
            attributes,
            map,
            section_ids,
            silent,
            base: Some(base),
            tokens,
        })
    }
    fn metadata(
        &self,
        page: &Page<'_>,
        records: &[String],
        text: &str,
        own: Option<&[String]>,
        uri: Option<&str>,
        line: Option<u32>,
    ) -> Result<String> {
        use std::io::Write as _;
        let source = page.source;
        let change = self.change;
        let base = self.base.as_deref().ok_or(WriterError::DocumentInvalid)?;
        let record_revision = fyrr_core::limits::record_revision(
            &source.id,
            &change.root_id,
            records.last().ok_or(WriterError::DocumentInvalid)?,
            text,
        );
        let own = own.filter(|_| source.permissions != PermissionsMode::Fixed);
        let extra = 160 + own.map_or(0, |tokens| tokens.len() * 74);
        let mut out = Vec::with_capacity(base.len() + extra);
        out.extend_from_slice(base.as_bytes());
        out.extend_from_slice(br#","_fyrr_record_revision":""#);
        out.extend_from_slice(record_revision.as_bytes());
        out.extend_from_slice(br#"","_fyrr_text_utf8_bytes":"#);
        let _ = write!(out, "{}", text.len() as u64);
        if let Some(uri) = uri {
            out.extend_from_slice(br#","_fyrr_record_uri":"#);
            serde_json::to_writer(&mut out, uri).map_err(|_| WriterError::DocumentInvalid)?;
        }
        if let Some(line) = line {
            let _ = write!(out, r#","_fyrr_line":{line}"#);
        }
        if let Some(tokens) = own {
            // The section's own statement, kept so that its row stays
            // within it whenever the document's readers change.
            out.extend_from_slice(br#",""#);
            out.extend_from_slice(crate::apply::OWN_READERS.as_bytes());
            out.extend_from_slice(br#"":"#);
            serde_json::to_writer(&mut out, tokens).map_err(|_| WriterError::DocumentInvalid)?;
        }
        out.push(b'}');
        String::from_utf8(out).map_err(|_| WriterError::DocumentInvalid)
    }
}
/// The reader tokens of a section that states `readers`: the source's where
/// they are fixed.
fn section_tokens(page: &Page<'_>, readers: &[String]) -> Result<Vec<String>> {
    let source = page.source;
    let readers = if source.permissions == PermissionsMode::Fixed {
        &source.readers
    } else {
        readers
    };
    readers
        .iter()
        .map(|token| page.tokens.token(token))
        .collect()
}
impl RowColumns {
    fn append(
        &mut self,
        page: &Page<'_>,
        rows: &DocumentRows<'_>,
        embedded: &mut std::vec::IntoIter<Vec<f32>>,
    ) -> Result<u32> {
        let config = page.config;
        let source = page.source;
        let change = rows.change;
        let common = &rows.common;
        let section_ids = &rows.section_ids;
        let silent = rows.silent;
        let mut count = 0;
        let mut document = None;
        for (section_number, section) in change.sections.iter().enumerate() {
            // A section with readers of its own has its own tokens; the others
            // share the document's.
            let (stated, own);
            let (tokens, statement) = match (&section.readers, &rows.tokens) {
                (Some(readers), _) => {
                    stated = section_tokens(page, readers)?;
                    // Only those of them its document grants: the readers a
                    // later change of the section derives from the same
                    // statement.
                    own = Arc::from(if source.permissions == PermissionsMode::Fixed {
                        stated.clone()
                    } else {
                        let document = match &mut document {
                            Some(document) => document,
                            None => document
                                .insert(page.tokens.readers(&change.readers, &change.containers)?),
                        };
                        crate::apply::effective_readers(Some(&stated), document)
                    });
                    (&own, &stated[..])
                }
                (None, Some(shared)) => (shared, &shared[..]),
                (None, None) => return Err(WriterError::DocumentInvalid),
            };
            // Where a section of a text file starts, counted from 1.
            let mut line = (section.location.as_ref())
                .filter(|location| location.kind == "line")
                .and_then(|location| location.index);
            let chunks = crate::chunk::chunks(&section.text);
            let has_word = has_word(&chunks);
            for (chunk_number, text) in chunks.into_iter().enumerate() {
                if !config.embedding.omitted {
                    let blank = has_word && text.trim().is_empty();
                    let vector = match &section.vector {
                        Some(vector) => Some(vector.clone()),
                        None if blank && chunk_number > 0 => self.vectors.last().cloned(),
                        None if blank => embedded.as_slice().first().cloned(),
                        None => embedded.next(),
                    };
                    self.vectors
                        .push(vector.ok_or(WriterError::EmbeddingBatchInvalid)?);
                }
                self.sources.push(source.id.clone());
                self.roots.push(change.root_id.clone());
                let record = format!("{}:{chunk_number}", section_ids[section_number]);
                self.records
                    .push(if record.len() > fyrr_core::limits::MAX_ID_BYTES {
                        digest(record.as_bytes())
                    } else {
                        record
                    });
                self.revisions.push(
                    change
                        .source_revision
                        .clone()
                        .ok_or(WriterError::DocumentRevisionMissing)?,
                );
                self.readers.push(if silent {
                    Arc::default()
                } else {
                    Arc::clone(tokens)
                });
                self.texts.push(text.to_owned());
                self.metadata.push(rows.metadata(
                    page,
                    &self.records,
                    text,
                    section.readers.is_some().then_some(statement),
                    record_uri(&source.provider, change, section),
                    // The start of a later chunk is not known here.
                    line.take(),
                )?);
                let common = common.as_ref().ok_or(WriterError::DocumentInvalid)?;
                self.record_orders
                    .push(((section_number as u64) << 32) | chunk_number as u64);
                self.maps.push(rows.map.clone());
                self.uris.push(common.source_uri.clone());
                self.types.push(common.source_type.clone());
                self.projects.push(common.project.clone());
                self.authors.push(common.author.clone());
                self.updated
                    .push(common.updated_at.map(|t| t.timestamp_micros()));
                self.attributes.push(rows.attributes.clone());
                if source.id != API_SOURCE_ID {
                    // Connector fragments use the declared columns in name order.
                    self.typed
                        .get_or_insert_with(|| {
                            let schema = &config.namespace.settings.attributes;
                            AttributeColumns::new(schema, schema.keys().cloned().collect())
                        })
                        .push(&rows.typed)
                        .map_err(|_| WriterError::DocumentInvalid)?;
                }
                count += 1;
            }
        }
        Ok(count)
    }
    fn batch(self, page: &Page<'_>, documents: &[EnvelopeDocument]) -> Result<Option<RecordBatch>> {
        let config = page.config;
        if self.records.is_empty() {
            return Ok(None);
        }
        let reader_array = string_lists(self.readers.iter().map(|tokens| &tokens[..]));
        let attribute_array = string_lists(self.attributes.iter().map(Vec::as_slice));
        // An API request brings its attribute columns; a connector's rows
        // take theirs from the metadata of their documents.
        let mut typed = self
            .typed
            .map_or_else(|| page.attributes.to_vec(), AttributeColumns::finish);
        // API attributes are embedded once per document. Repeat them for
        // each record only after the request has passed its size checks.
        if page.source.id == API_SOURCE_ID
            && !typed.is_empty()
            && documents.iter().any(|d| d.records > 1)
        {
            let indices = arrow_array::UInt32Array::from_iter_values(
                documents
                    .iter()
                    .filter(|d| d.intent == DocumentIntent::Replace)
                    .enumerate()
                    .flat_map(|(i, d)| {
                        std::iter::repeat_n(crate::narrow_u32(i as u64), d.records as usize)
                    }),
            );
            for (_, column) in &mut typed {
                *column = arrow_select::take::take(column.as_ref(), &indices, None)
                    .map_err(|_| WriterError::DocumentInvalid)?;
            }
        }
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(self.sources)),
            Arc::new(StringArray::from(self.roots)),
            Arc::new(StringArray::from(self.records)),
            Arc::new(StringArray::from(self.revisions)),
            Arc::new(reader_array),
        ];
        if !config.embedding.omitted {
            columns.push(vector_column(
                config.namespace.settings.dense_element,
                config.embedding.dimensions,
                self.vectors.iter().map(Vec::as_slice),
            ));
        }
        columns.extend([
            Arc::new(StringArray::from(self.texts)) as ArrayRef,
            Arc::new(StringArray::from(self.metadata)),
            Arc::new(UInt64Array::from(self.record_orders)),
            Arc::new(LargeBinaryArray::from_iter(self.maps)),
            Arc::new(StringArray::from(self.uris)),
            Arc::new(StringArray::from(self.types)),
            Arc::new(StringArray::from(self.projects)),
            Arc::new(StringArray::from(self.authors)),
            Arc::new(TimestampMicrosecondArray::from(self.updated).with_timezone("UTC")),
            Arc::new(attribute_array),
        ]);
        columns.extend(typed.iter().map(|(_, column)| column.clone()));
        let schema = schema_with(
            config.embedding.vector_dimensions(),
            config.namespace.settings.dense_element,
            typed
                .iter()
                .map(|(name, column)| Field::new(name, column.data_type().clone(), true))
                .collect(),
        );
        RecordBatch::try_new(schema, columns)
            .map(Some)
            .map_err(|_| WriterError::PreparedRowsInvalid)
    }
}

pub(super) async fn write_fragment(
    config: &Config,
    rows: RecordBatch,
    staged: Arc<Staged>,
    dataset: Option<&lance::Dataset>,
) -> Result<PreparedFragment> {
    let (store, root) = namespace_store(config)?;
    let schema = rows.schema();
    let params = WriteParams {
        store_params: Some(store_params(config)?),
        progress: staged,
        ..Default::default()
    };
    let uri = dataset_uri(config);
    // One fragment: only then is the file named before it is written.
    let mut builder = FragmentCreateBuilder::new(&uri).write_params(&params);
    // API writes can append attributes out of name order. Keep the table's
    // field IDs when staging a connector batch in name order.
    let projected;
    if let Some(dataset) = dataset.filter(|_| config.namespace.settings.write_api.is_some()) {
        let names = schema
            .fields()
            .iter()
            .map(|field| field.name())
            .collect::<Vec<_>>();
        projected = dataset.schema().project(&names)?;
        builder = builder.schema(&projected);
    }
    let fragment = builder
        .write(RecordBatchIterator::new(vec![Ok(rows)], schema), None)
        .await
        .map_err(|_| WriterError::FragmentWriteFailed)?;
    let paths: Vec<_> = fragment
        .files
        .iter()
        .map(|file| format!("data/{}", file.path))
        .collect();
    let (files, binding) = bind_files(store.as_ref(), &root, &paths, Some(uri.as_str())).await?;
    Ok(PreparedFragment {
        digest: binding,
        rows: fragment.physical_rows.unwrap_or(0) as u64,
        files,
        lance_fragment: serde_json::to_value(fragment)
            .map_err(|_| WriterError::PreparedFragmentInvalid)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The readers staged with each row: a section without readers of its own
    /// takes the document's readers and containers, one with its own takes
    /// those of them its document grants, and its metadata keeps the ones it
    /// states; every row's metadata states the document's rights. A first
    /// publication stores these rows as they are, and a later change derives
    /// each row's readers from that metadata: both must give the same tokens.
    #[test]
    fn a_section_takes_the_documents_readers_and_containers_or_its_own_within_them() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='tokens'\n[storage]\nuri='file:///nonexistent'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={env='PATH'}\n\
             [[sources]]\nid='s'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n",
        )
        .unwrap()
        .config;
        let source = config.sources[0].clone();
        let change: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert", "root_id": "boxed", "source_revision": "r1",
            "permission_revision": "p1",
            "metadata": {"source_uri": "u", "source_type": "t", "labels": []},
            "readers": ["usr:other"], "containers": ["space-1"],
            "sections": [
                {"text": "a".repeat(crate::chunk::MAX_BYTES + 1),
                 "location": {"kind": "heading", "label": "a"}},
                {"text": "b".repeat(crate::chunk::MAX_BYTES + 1),
                 "location": {"kind": "line", "label": "b", "index": 7},
                 "readers": ["usr:other", "usr:outside"]},
                {"text": "c", "location": {"kind": "heading", "label": "c"},
                 "readers": ["usr:outside"]},
            ],
        }))
        .unwrap();
        let hasher = fyrr_storage::Hasher::new(&config);
        let page = Page {
            config: &config,
            source: &source,
            tokens: crate::apply::SourceTokens::new(&config, &hasher, "s"),
            base_head: &None,
            permission_stream: true,
            attributes: &[],
        };
        let rows = DocumentRows::new(&page, &change).unwrap();
        let mut columns = RowColumns::default();
        let mut embedded = vec![vec![0.0; 4]; 5].into_iter();
        assert_eq!(columns.append(&page, &rows, &mut embedded).unwrap(), 5);
        // A row of a document without its revision is not staged.
        let mut unrevised = change.clone();
        unrevised.source_revision = None;
        let rows = DocumentRows::new(&page, &unrevised).unwrap();
        let mut embedded = vec![vec![0.0; 4]; 2].into_iter();
        assert_eq!(
            RowColumns::default()
                .append(&page, &rows, &mut embedded)
                .unwrap_err(),
            WriterError::DocumentRevisionMissing
        );

        let reader = page.tokens.token("usr:other").unwrap();
        let container = page.tokens.container("space-1").unwrap();
        assert_eq!(columns.readers[0][..], [reader.clone(), container]);
        assert_eq!(columns.readers[2][..], *std::slice::from_ref(&reader));
        // A section none of whose readers its document names is read by nobody.
        assert!(columns.readers[4].is_empty());
        // The chunks of a section hold its tokens once.
        assert!(Arc::ptr_eq(&columns.readers[0], &columns.readers[1]));
        assert!(Arc::ptr_eq(&columns.readers[2], &columns.readers[3]));
        let permission = (page.tokens)
            .readers(&change.readers, &change.containers)
            .unwrap();
        let outside = page.tokens.token("usr:outside").unwrap();
        let own = Some(vec![reader, outside.clone()]);
        let rows = columns.readers.iter().zip(&columns.metadata);
        let owns = [None, None, own.clone(), own, Some(vec![outside])];
        assert_eq!(columns.metadata.len(), owns.len());
        // Only the chunk that starts on the stated line names it.
        let lines = columns.metadata.iter().map(|row| {
            let metadata: serde_json::Value = serde_json::from_str(row).unwrap();
            metadata["_fyrr_line"].as_u64()
        });
        assert!(lines.eq([None, None, Some(7), None, None]));
        for ((readers, row), own) in rows.zip(owns) {
            let metadata: serde_json::Value = serde_json::from_str(row).unwrap();
            assert_eq!(
                metadata["_fyrr"]["permission"]["readers"],
                serde_json::json!(permission)
            );
            assert_eq!(
                metadata.get(crate::apply::OWN_READERS),
                own.map(|own| serde_json::json!(own)).as_ref()
            );
            // What a later change of the same input stores for the row.
            let stated: Option<Vec<String>> = (metadata.get(crate::apply::OWN_READERS))
                .map(|own| serde_json::from_value(own.clone()).unwrap());
            let mut later = crate::apply::effective_readers(stated.as_deref(), &permission);
            let mut staged = readers.to_vec();
            later.sort();
            staged.sort();
            assert_eq!(staged, later);
        }
    }

    #[tokio::test]
    async fn typed_columns_follow_the_source_on_first_publication() {
        use crate::apply::{strings, tokens};
        use arrow_array::cast::AsArray;
        let (mut config, _) = crate::lease::tests::local_config("typed");
        config.embedding.omitted = true;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        config.namespace.settings.write_api = Some(serde_json::from_str("{}").unwrap());
        config.namespace.settings.attributes.remove("team");
        let mut source: fyrr_core::config::SourceConfig =
            serde_json::from_str(r#"{"id":"docs","type":"test","permissions":"sync"}"#).unwrap();
        let change: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert", "root_id": "doc", "source_revision": "r1",
            "readers": ["usr:inside"],
            "metadata": {"source_uri": "u", "source_type": "t", "title": "Článek",
                         "team": "red", "status": "open", "labels": ["a", "b"],
                         "created_at": "1970-01-01T00:00:01.123456Z"},
            "sections": [{"text": "東京", "readers": ["usr:outside"]}]
        }))
        .unwrap();
        let staged = async |config: &Config,
                            source: &fyrr_core::config::SourceConfig,
                            attributes: &[(String, ArrayRef)]| {
            let mut cache = WriterEmbedding::open(config, &source.id).await.unwrap();
            let change = ContentChange::Write(Judged::new(config, source, change.clone()), None);
            stage(
                config,
                source,
                vec![change],
                &None,
                &mut cache,
                false,
                attributes,
            )
            .await
            .unwrap()
            .1
            .unwrap()
        };
        let row = staged(&config, &source, &[]).await;
        assert_eq!(strings(&row, "title").unwrap().value(0), "Článek");
        assert_eq!(strings(&row, "status").unwrap().value(0), "open");
        assert_eq!(
            row.column_by_name("labels")
                .unwrap()
                .as_list::<i32>()
                .value_length(0),
            2
        );
        assert_eq!(
            row.column_by_name("created_at")
                .unwrap()
                .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value(0),
            1_123_456
        );
        assert!(row.column_by_name("team").is_none());
        let metadata: serde_json::Value =
            serde_json::from_str(strings(&row, "metadata_json").unwrap().value(0)).unwrap();
        assert_eq!(metadata["team"], "red");
        assert!(tokens(&row, 0).unwrap().is_empty());

        config.namespace.settings.write_api = None;
        source.id = API_SOURCE_ID.into();
        let explicit = Arc::new(StringArray::from(vec!["explicit"])) as ArrayRef;
        let row = staged(&config, &source, &[("title".into(), explicit)]).await;
        assert_eq!(strings(&row, "title").unwrap().value(0), "explicit");
    }

    #[tokio::test]
    async fn a_quarantined_teams_thread_retires_the_deleted_reply() {
        let (config, storage) = crate::lease::tests::local_config("teams");
        let source =
            serde_json::from_value(serde_json::json!({"id": "docs", "type": "teams"})).unwrap();
        let uri = "https://teams.microsoft.com/l/message/19%3Aabc%40thread.tacv2";
        let mut thread: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert", "root_id": "thread", "source_revision": "new",
            "expected_prior_revision": "with-reply",
            "metadata": {"source_uri": format!("{uri}/7"), "source_type": "teams-message"},
            "sections": [
                {"text": "post", "location": {"kind": "message", "label": format!("{uri}/7 · A · time")}},
                {"text": "reply", "location": {"kind": "message", "label": format!("{uri}/81?parentMessageId=7 · B · time")}}
            ]
        })).unwrap();
        let mut reply = thread.sections.pop().unwrap();
        let mut cache =
            WriterEmbedding::open_shared(&config, "docs", Arc::default(), Arc::default()).unwrap();
        let mut replacement = Judged::new(&config, &source, thread.clone());
        assert_eq!(replacement.verdict, None);
        replacement.verdict = Some(WriterError::EmbeddingTextRefused.as_str());
        let changes = vec![ContentChange::Write(replacement, None)];
        let (payload, rows) = stage(&config, &source, changes, &None, &mut cache, true, &[])
            .await
            .unwrap();
        assert!(rows.is_none());
        assert_eq!(payload.quarantined.len(), 1);
        assert_eq!(payload.documents.len(), 1);
        let delete = &payload.documents[0];
        assert_eq!(delete.root_id, "thread");
        assert_eq!(delete.intent, DocumentIntent::Delete);
        assert_eq!(
            delete.expected_prior_revision.as_deref(),
            Some("with-reply")
        );
        assert_eq!(
            record_uri("teams", &thread, &reply),
            Some(format!("{uri}/81?parentMessageId=7").as_str())
        );
        let plain =
            "https://teams.microsoft.com/l/message/19:abc@thread.tacv2/81?parentMessageId=7";
        for (link, expected) in [
            (plain, Some(plain)),
            (
                "https://teams.microsoft.com/l/message/19:other@thread.tacv2/81",
                None,
            ),
            (
                "https://teams.microsoft.com/l/message/%2F19:abc@thread.tacv2/81",
                None,
            ),
        ] {
            reply.location.as_mut().unwrap().label = Some(format!("{link} · B · time"));
            assert_eq!(record_uri("teams", &thread, &reply), expected);
        }
        std::fs::remove_dir_all(storage).ok();
    }

    /// A local-files document is read by the source's readers alone: one
    /// with others is not staged.
    #[tokio::test]
    async fn a_local_files_document_with_other_readers_is_refused() {
        let (_, storage) = crate::lease::tests::local_config("files");
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='files'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='files'\ntype='local-files'\npermissions='fixed'\n\
             readers=['grp:allow']\n",
            storage.display()
        ))
        .unwrap()
        .config;
        let dimensions = config.embedding.dimensions as usize;
        let change: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert", "root_id": "doc", "source_revision": "r1",
            "metadata": {"source_uri": "u", "source_type": "t", "labels": []},
            "sections": [{"text": "text", "vector": vec![0.5_f32; dimensions]}],
        }))
        .unwrap();
        let mut cache =
            WriterEmbedding::open_shared(&config, "files", Arc::default(), Arc::default()).unwrap();
        let fixed = &config.sources[0];
        let mut sync = fixed.clone();
        sync.permissions = PermissionsMode::Sync;
        sync.readers.clear();
        let mut other = change.clone();
        other.readers.push("grp:other".into());
        let mut guarded = change.clone();
        guarded.permission_revision = Some("fyrr:require-proof:v1".into());
        let mut section = guarded.clone();
        section.sections[0].readers = Some(other.readers.clone());
        let mut container = guarded.clone();
        container.containers.push("space".into());
        let mut direct = guarded.clone();
        direct.readers.clone_from(&other.readers);
        for (source, document, allowed) in [
            (fixed, other, false),
            (&sync, change, false),
            (&sync, section, false),
            (&sync, container, false),
            (&sync, direct, false),
            (&sync, guarded, true),
        ] {
            let changes = vec![ContentChange::Write(
                Judged::new(&config, source, document),
                None,
            )];
            let staged = stage(
                &config,
                source,
                changes,
                &None,
                &mut cache,
                source.permissions == PermissionsMode::Sync,
                &[],
            )
            .await;
            if allowed {
                assert!(staged.unwrap().1.is_some());
            } else {
                assert_eq!(staged.err(), Some(WriterError::LocalFilesReadersInvalid));
            }
        }
        std::fs::remove_dir_all(storage).ok();
    }

    /// A content page of a cursor at its last sequence is refused before it writes
    /// a data file: no envelope could name the file, and a purge would leave it.
    #[tokio::test]
    async fn a_content_page_after_the_last_sequence_writes_no_data_file() {
        let (config, storage) = crate::lease::tests::created("page-sequence-limit").await;
        let source: fyrr_core::config::SourceConfig =
            serde_json::from_value(serde_json::json!({"id": "docs", "type": "docs"})).unwrap();
        let lease = crate::sync_lease::CursorLease::acquire(&config, "docs", SyncKind::Content)
            .await
            .unwrap();
        let mut state = lease.state().await.unwrap();
        let dimensions = config.embedding.dimensions as usize;
        let change: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert", "root_id": "doc", "source_revision": "r1",
            "metadata": {"source_uri": "u", "source_type": "t", "labels": []},
            "readers": ["grp:a"],
            "sections": [{"text": "text", "vector": vec![0.5_f32; dimensions]}],
        }))
        .unwrap();
        let batch = ConnectorBatch {
            schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
            source_id: "docs".into(),
            kind: SyncKind::Content,
            cursor: fyrr_core::connector::CursorStep {
                start: None,
                end: "c1".into(),
            },
            body: fyrr_core::connector::BatchBody::DocumentChanges {
                changes: Vec::new(),
            },
        };
        let mut cache =
            WriterEmbedding::open_shared(&config, "docs", Arc::default(), Arc::default()).unwrap();
        let data_files = || {
            let mut files = 0;
            let mut dirs = vec![storage.to_path_buf()];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(dir).unwrap().flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        dirs.push(path);
                    } else if path.extension().is_some_and(|e| e == "lance") {
                        files += 1;
                    }
                }
            }
            files
        };
        let before = data_files();
        // Positive control: the same change stages a data file when the sequence has room.
        let written = content_page(
            &config,
            &source,
            &batch,
            vec![ContentChange::Write(
                Judged::new(&config, &source, change.clone()),
                None,
            )],
            &mut state,
            &lease,
            None,
            None,
            &mut cache,
            true,
            false,
            |_| Ok(()),
        )
        .await;
        assert_eq!(written.unwrap(), 0);
        let after_valid = data_files();
        assert_eq!(after_valid, before + 1, "valid page writes one data file");

        state.sequence = u64::MAX;
        let refused = content_page(
            &config,
            &source,
            &batch,
            vec![ContentChange::Write(
                Judged::new(&config, &source, change),
                None,
            )],
            &mut state,
            &lease,
            None,
            None,
            &mut cache,
            true,
            false,
            |_| Ok(()),
        )
        .await;
        assert_eq!(refused.err(), Some(WriterError::CursorSequenceOverflow));
        assert_eq!(data_files(), after_valid, "no data file is written");
        std::fs::remove_dir_all(storage).ok();
    }

    /// The column a vector attribute is embedded from is a text column, and
    /// the attribute a vector column: rows with others are not staged.
    #[tokio::test]
    async fn an_embedded_attribute_of_another_type_is_refused() {
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='vectors'\n[storage]\nuri='file:///nonexistent'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
        )
        .unwrap()
        .config;
        config.namespace.settings.vectors = serde_json::from_value(
            serde_json::json!({"summary": {"dimensions": 8, "from": "title"}}),
        )
        .unwrap();
        let mut cache =
            WriterEmbedding::open_shared(&config, "_api", Arc::default(), Arc::default()).unwrap();
        let attributes: Vec<(String, ArrayRef)> = vec![
            ("summary".into(), Arc::new(StringArray::from(vec!["x"]))),
            ("title".into(), Arc::new(StringArray::from(vec!["text"]))),
        ];
        assert_eq!(
            embed_sources(&config, &mut cache, &attributes)
                .await
                .unwrap_err(),
            WriterError::PreparedRowsInvalid
        );
    }

    /// Pre-serialized `DocumentRows::metadata` is byte-for-byte identical to
    /// cloning a `serde_json::Value` tree for every chunk across ASCII,
    /// non-ASCII, escaped strings, silent/fixed/sync modes, own readers and
    /// missing metadata.
    #[test]
    fn document_rows_metadata_matches_value_serialization() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='meta-eq'\n[storage]\nuri='file:///nonexistent'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={env='PATH'}\n\
             [[sources]]\nid='sync-src'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n\
             [[sources]]\nid='fixed-src'\ntype='test'\npermissions='fixed'\n\
             readers=['grp:fixed']\n",
        )
        .unwrap()
        .config;
        let hasher = fyrr_storage::Hasher::new(&config);

        let reference = |page: &Page<'_>,
                         rows: &DocumentRows<'_>,
                         record: &str,
                         text: &str,
                         tokens: &[String],
                         own: bool,
                         line: Option<u32>| {
            let mut base = serde_json::to_value(&rows.common).unwrap();
            base["_fyrr"] = serde_json::to_value(crate::apply::DocumentState {
                revision: rows.change.source_revision.clone(),
                revision_order: rows.change.revision_order,
                deleted: false,
                content_purged: false,
                delete_sequence: None,
                delete_version: None,
                pre_index: page
                    .source
                    .pre_index
                    .as_ref()
                    .map(|step| step.fingerprint()),
                publication_sequence: page
                    .base_head
                    .as_ref()
                    .map_or(1, |b| b.content_sequence + 1),
                permission: if rows.silent {
                    None
                } else {
                    Some(crate::apply::PermissionState {
                        revision: rows.change.permission_revision.clone(),
                        readers: page
                            .tokens
                            .readers(&rows.change.readers, &rows.change.containers)
                            .unwrap(),
                        containers: rows.change.containers.clone(),
                    })
                },
            })
            .unwrap();
            base["_fyrr_record_revision"] = fyrr_core::limits::record_revision(
                &page.source.id,
                &rows.change.root_id,
                record,
                text,
            )
            .into();
            base["_fyrr_text_utf8_bytes"] = (text.len() as u64).into();
            if let Some(line) = line {
                base["_fyrr_line"] = line.into();
            }
            if page.source.permissions != PermissionsMode::Fixed && own {
                base[crate::apply::OWN_READERS] = serde_json::json!(tokens);
            }
            base.to_string()
        };

        let rich: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert",
            "root_id": "doc/ž",
            "source_revision": "r1\"\\é",
            "revision_order": 7,
            "permission_revision": "p1",
            "metadata": {
                "source_uri": "https://example.test/ž\"\\a\nb",
                "source_type": "note",
                "title": "Žluťoučký 中文",
                "author": "alice",
                "team": "eng",
                "project": "core",
                "status": "open",
                "labels": ["a\"b", "č"],
                "created_at": "2026-01-02T03:04:05.123456Z",
                "updated_at": "2026-01-03T04:05:06.654321Z"
            },
            "readers": ["usr:a", "grp:b"],
            "containers": ["folder/č"],
            "sections": [
                {"text": "chunk 1 ž", "location": {"kind": "heading", "label": "a"}},
                {"text": "chunk 2 中文", "location": {"kind": "heading", "label": "b"}, "readers": ["usr:a"]}
            ]
        }))
        .unwrap();
        let silent_change: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert",
            "root_id": "doc-silent",
            "source_revision": "r2",
            "metadata": {"source_uri": "u", "source_type": "t"},
            "sections": [{"text": "quiet"}]
        }))
        .unwrap();
        let mut no_meta = silent_change.clone();
        no_meta.metadata = None;

        for (source_idx, permission_stream, change) in [
            (0, true, &rich),
            (1, false, &rich),
            (0, true, &silent_change),
            (0, true, &no_meta),
        ] {
            let source = &config.sources[source_idx];
            let page = Page {
                config: &config,
                source,
                tokens: crate::apply::SourceTokens::new(&config, &hasher, &source.id),
                base_head: &None,
                permission_stream,
                attributes: &[],
            };
            let rows = DocumentRows::new(&page, change).unwrap();
            let tokens = vec!["tok:a".to_owned(), "tok:ž\"\\".to_owned()];
            for (own, line) in [(false, None), (true, Some(7))] {
                let record = "rec:0".to_owned();
                let text = "text žluťoučký 中文";
                assert_eq!(
                    rows.metadata(
                        &page,
                        std::slice::from_ref(&record),
                        text,
                        own.then_some(&tokens[..]),
                        None,
                        line
                    )
                    .unwrap(),
                    reference(&page, &rows, &record, text, &tokens, own, line),
                    "source={} own={own}",
                    source.id
                );
            }
        }
    }
}

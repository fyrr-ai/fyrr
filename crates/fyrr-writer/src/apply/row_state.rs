use super::*;

/// Row-local revision/tombstone metadata in metadata_json._fyrr; its visibility is the Lance pin.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentState {
    pub revision: Option<String>,
    /// Text policy used for this revision, also kept for skipped documents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_index: Option<String>,
    pub revision_order: Option<i64>,
    pub deleted: bool,
    /// Content physically absent while revision and current permission state remain authoritative.
    pub content_purged: bool,
    /// A same-kind log position proves a later observed recreation; listings have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_sequence: Option<u64>,
    /// A version supplied by the write API, independent of the commit order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) delete_version: Option<Box<DeleteVersion>>,
    pub publication_sequence: u64,
    /// On a staged row: the change's permission statement. None: the change
    /// makes none (a provider with a permission stream), so it narrows
    /// nothing and its rows take the applied state.
    pub permission: Option<PermissionState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeleteVersion {
    pub field: String,
    pub value: i128,
    pub expires_ms: i64,
}

impl DocumentState {
    /// The state of the document once the publication `sequence` deletes it. Its
    /// rights end with it: the empty statement is not `None`, which content that
    /// states readers would define again.
    pub(crate) fn delete(&mut self, delete_sequence: Option<u64>, sequence: u64) {
        self.deleted = true;
        self.pre_index = None;
        self.content_purged = false;
        self.delete_sequence = delete_sequence;
        self.publication_sequence = sequence;
        self.permission = Some(PermissionState::default());
    }

    /// Whether no permissions read has named the readers of the document's
    /// content yet, or only those of another revision of it, as opposed to one
    /// that said that nobody reads it.
    pub(crate) fn awaits_permissions(&self) -> bool {
        self.permission.as_ref().is_none_or(|permission| {
            if permission.readers.is_empty() {
                matches!(
                    permission.revision.as_deref(),
                    None | Some(super::REQUIRE_PROOF)
                )
            } else {
                permission.readers_for(self.revision.as_deref()).is_empty()
            }
        })
    }
}
/// Separate permission revision inside DocumentState, including for a not-yet-ingested root.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionState {
    pub revision: Option<String>,
    pub readers: Vec<String>,
    pub containers: Vec<String>,
}

impl PermissionState {
    // A scan can prove access to a pending replacement. Keep its grant for
    // that exact revision without exposing the currently published text.
    fn proof(&self) -> Option<&str> {
        self.revision.as_deref()?.strip_prefix("fyrr:proof:v1:")
    }

    pub(crate) fn proof_revision(value: &str) -> Option<&str> {
        value
            .strip_prefix("fyrr:proof:v1:")?
            .rsplit_once(':')
            .map(|(bound, _)| bound)
    }

    pub(crate) fn proves(&self, revision: Option<&str>) -> bool {
        self.revision
            .as_deref()
            .and_then(Self::proof_revision)
            .is_some_and(|bound| Some(bound) == revision)
    }

    pub(super) fn readers_for(&self, revision: Option<&str>) -> &[String] {
        if self.proof().is_some() && !self.proves(revision) {
            return &[];
        }
        &self.readers
    }
}

/// Row-local key in metadata_json: the hashed readers a section states for
/// itself. A row without it takes its document's readers.
pub(crate) const OWN_READERS: &str = "_fyrr_own_readers";

/// Keep the prepared columns intact until the API request has been judged.
/// Only metadata and reader tokens change. Take other columns once, and only
/// if the accepted rows differ from the staged rows in number or order.
#[derive(Default)]
pub(super) struct ApiRows {
    pub(super) taken: Vec<u32>,
    pub(super) metadata: Vec<String>,
    pub(super) permissions: Vec<Vec<String>>,
}

impl ApiRows {
    pub(super) fn finish(self, config: &Config, staged: &RecordBatch) -> Result<RecordBatch> {
        let settings = &config.namespace.settings;
        let built_in =
            fyrr_core::attributes::BUILT_IN_COLUMNS.len() - usize::from(config.embedding.omitted);
        let indices = (self.taken.len() != staged.num_rows()
            || self
                .taken
                .iter()
                .enumerate()
                .any(|(i, &row)| row as usize != i))
        .then(|| arrow_array::UInt32Array::from(self.taken));
        let schema = staged.schema();
        let mut fields = Vec::with_capacity(staged.num_columns());
        let mut arrays = Vec::with_capacity(staged.num_columns());
        let metadata: ArrayRef = Arc::new(StringArray::from(self.metadata));
        let permissions: ArrayRef = Arc::new(crate::prepare::string_lists(
            self.permissions.iter().map(Vec::as_slice),
        ));
        for (i, (field, column)) in schema.fields().iter().zip(staged.columns()).enumerate() {
            if i < built_in {
                fields.push(field.clone());
            } else {
                let data_type = match settings.attributes.get(field.name()) {
                    Some(kind) => kind.arrow_type(),
                    None if settings.vectors.contains_key(field.name()) => {
                        column.data_type().clone()
                    }
                    None => continue,
                };
                fields.push(Arc::new(arrow_schema::Field::new(
                    field.name(),
                    data_type,
                    true,
                )));
            }
            arrays.push(match field.name().as_str() {
                "metadata_json" => metadata.clone(),
                "readers" => permissions.clone(),
                _ => match &indices {
                    Some(indices) => arrow_select::take::take(column.as_ref(), indices, None)
                        .map_err(|_| WriterError::ChangedRowsInvalid)?,
                    None => column.clone(),
                },
            });
        }
        if fields.len() != built_in + settings.attributes.len() + settings.vectors.len() {
            return Err(WriterError::ChangedRowsInvalid);
        }
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays)
            .map_err(|_| WriterError::ChangedRowsInvalid)
    }
}

pub(crate) fn own_readers(batch: &RecordBatch, row: usize) -> Result<Option<Vec<String>>> {
    let metadata: serde_json::Value =
        serde_json::from_str(strings(batch, "metadata_json")?.value(row))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
    section_readers(&metadata)
}

pub(super) fn section_readers(metadata: &serde_json::Value) -> Result<Option<Vec<String>>> {
    metadata
        .get(OWN_READERS)
        .map(|own| {
            serde_json::from_value(own.clone()).map_err(|_| WriterError::DocumentStateInvalid)
        })
        .transpose()
}

/// The readers of a row: its document's, or its own section readers within
/// them. The only derivation: prepare, content and permissions all use it.
pub(crate) fn effective_readers(own: Option<&[String]>, document: &[String]) -> Vec<String> {
    match own {
        None => document.to_vec(),
        Some(own) => {
            let document: std::collections::HashSet<&str> =
                document.iter().map(String::as_str).collect();
            own.iter()
                .filter(|token| document.contains(token.as_str()))
                .cloned()
                .collect()
        }
    }
}

/// The reader and container tokens of one source, hashed with one [`Hasher`]:
/// whether the source syncs its permissions, which scopes its tokens, is looked
/// up once, and the hashing key is read at the first hash. A loop over tokens
/// builds one before it.
///
/// [`Hasher`]: fyrr_storage::Hasher
#[derive(Debug)]
pub struct SourceTokens<'a> {
    hasher: &'a fyrr_storage::Hasher<'a>,
    source: &'a str,
    sync: bool,
}

impl<'a> SourceTokens<'a> {
    pub fn new(config: &Config, hasher: &'a fyrr_storage::Hasher<'a>, source: &'a str) -> Self {
        let sync = config
            .sources
            .iter()
            .find(|s| s.id == source)
            .is_some_and(|s| s.permissions == fyrr_core::config::PermissionsMode::Sync);
        Self {
            hasher,
            source,
            sync,
        }
    }

    /// The token of reader `token` in this source: scoped by the source's id
    /// where it syncs its permissions.
    pub fn token(&self, token: &str) -> Result<String> {
        let source = self.source;
        self.hasher
            .principal(
                "tok",
                &if self.sync {
                    format!("{source}:{token}")
                } else {
                    token.into()
                },
            )
            .map_err(WriterError::from)
    }

    /// The token of container `id` of this source.
    pub fn container(&self, id: &str) -> Result<String> {
        let source = self.source;
        self.hasher
            .principal("tok", &format!("container:{source}:{id}"))
            .map_err(WriterError::from)
    }

    /// The readers of a row: the tokens of the readers `raw` and of the
    /// `containers`, as a set.
    pub fn readers(&self, raw: &[String], containers: &[String]) -> Result<Vec<String>> {
        let mut readers = raw
            .iter()
            .map(|token| self.token(token))
            .collect::<Result<Vec<_>>>()?;
        for container in containers {
            readers.push(self.container(container)?);
        }
        readers.sort();
        readers.dedup();
        Ok(readers)
    }
}

pub fn state_source(source: &str) -> String {
    format!(
        "{}{}",
        fyrr_core::connector::STATE_SOURCE_PREFIX,
        &digest(source.as_bytes())[7..39]
    )
}
pub(crate) fn keys_filter(source: &str, roots: &[String]) -> String {
    format!(
        "source_id IN ({},{}) AND root_id IN ({})",
        sql(source),
        sql(&state_source(source)),
        roots.iter().map(|r| sql(r)).collect::<Vec<_>>().join(",")
    )
}
/// The content rows of the documents `roots`, without their tombstones.
pub(crate) fn rows_filter(source: &str, roots: &[String]) -> String {
    format!(
        "source_id = {} AND root_id IN ({})",
        sql(source),
        roots.iter().map(|r| sql(r)).collect::<Vec<_>>().join(",")
    )
}
pub fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref())
        .ok_or(WriterError::ChangedRowsInvalid)
}
pub fn tokens(batch: &RecordBatch, row: usize) -> Result<Vec<String>> {
    let values = readers_column(batch)?.value(row);
    let values = values
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or(WriterError::ChangedRowsInvalid)?;
    Ok(values
        .iter()
        .map(|s| s.unwrap_or_default().to_owned())
        .collect())
}
/// Whether the row `row` of `batch` has a reader token, without copying its tokens.
pub(crate) fn has_readers(batch: &RecordBatch, row: usize) -> Result<bool> {
    let readers = readers_column(batch)?;
    if !readers.values().as_any().is::<StringArray>() {
        return Err(WriterError::ChangedRowsInvalid);
    }
    Ok(readers.value_length(row) > 0)
}
fn readers_column(batch: &RecordBatch) -> Result<&ListArray> {
    batch
        .column_by_name("readers")
        .and_then(|a| a.as_any().downcast_ref::<ListArray>())
        .ok_or(WriterError::ChangedRowsInvalid)
}
pub fn state(batch: &RecordBatch, row: usize) -> Result<DocumentState> {
    let metadata: serde_json::Value =
        serde_json::from_str(strings(batch, "metadata_json")?.value(row))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
    metadata_state(&metadata)
}

pub(super) fn metadata_state(metadata: &serde_json::Value) -> Result<DocumentState> {
    let value = metadata
        .get("_fyrr")
        .ok_or(WriterError::DocumentStateInvalid)?;
    serde_json::from_value(value.clone()).map_err(|_| WriterError::DocumentStateInvalid)
}
fn replace(batch: &RecordBatch, name: &str, array: ArrayRef) -> Result<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    columns[batch
        .schema()
        .index_of(name)
        .map_err(|_| WriterError::ChangedRowsInvalid)?] = array;
    RecordBatch::try_new(batch.schema(), columns).map_err(|_| WriterError::ChangedRowsInvalid)
}
fn readers(values: &[String]) -> ArrayRef {
    Arc::new(crate::prepare::string_lists(std::iter::once(values)))
}
pub(crate) fn with_state(
    batch: &RecordBatch,
    state: &DocumentState,
    permissions: &[String],
) -> Result<RecordBatch> {
    let mut metadata: serde_json::Value =
        serde_json::from_str(strings(batch, "metadata_json")?.value(0))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
    metadata["_fyrr"] =
        serde_json::to_value(state).map_err(|_| WriterError::DocumentStateInvalid)?;
    with_metadata(batch, metadata.to_string(), permissions)
}

pub(super) fn with_metadata(
    batch: &RecordBatch,
    metadata: String,
    permissions: &[String],
) -> Result<RecordBatch> {
    let result = replace(
        batch,
        "metadata_json",
        Arc::new(StringArray::from(vec![metadata])),
    )?;
    replace(&result, "readers", readers(permissions))
}
/// A one-row batch with the values of `patch` written over it: its revision,
/// the text with its vector, and the typed attributes the patch names. Every
/// other column stays as it is.
pub(crate) fn with_patch(
    batch: &RecordBatch,
    patch: &fyrr_core::envelope::DocumentPatch,
    revision: &str,
    attributes: &fyrr_core::attributes::AttributeSchema,
    element: DenseElement,
) -> Result<RecordBatch> {
    let mut batch = replace(
        batch,
        "source_revision",
        Arc::new(StringArray::from(vec![revision])),
    )?;
    if let Some(text) = &patch.text {
        let mut metadata: serde_json::Value =
            serde_json::from_str(strings(&batch, "metadata_json")?.value(0))
                .map_err(|_| WriterError::ChangedRowsInvalid)?;
        metadata["_fyrr_record_revision"] = fyrr_core::limits::record_revision(
            strings(&batch, "source_id")?.value(0),
            strings(&batch, "root_id")?.value(0),
            strings(&batch, "record_id")?.value(0),
            text,
        )
        .into();
        metadata["_fyrr_text_utf8_bytes"] = (text.len() as u64).into();
        batch = replace(
            &batch,
            "searchable_text",
            Arc::new(StringArray::from(vec![text.as_str()])),
        )?;
        if let Some(vector) = &patch.vector {
            let dimensions =
                u32::try_from(vector.len()).map_err(|_| WriterError::ChangedRowsInvalid)?;
            batch = replace(
                &batch,
                "vector",
                crate::prepare::vector_column(
                    element,
                    dimensions,
                    std::iter::once(vector.as_slice()),
                ),
            )?;
        }
        batch = replace(
            &batch,
            "metadata_json",
            Arc::new(StringArray::from(vec![metadata.to_string()])),
        )?;
    }
    let named: fyrr_core::attributes::AttributeSchema = attributes
        .iter()
        .filter(|(name, _)| patch.attributes.contains_key(*name))
        .map(|(name, kind)| (name.clone(), *kind))
        .collect();
    let mut columns =
        crate::prepare::AttributeColumns::new(&named, named.keys().cloned().collect());
    columns
        .push(&patch.attributes)
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    for (name, array) in columns.finish() {
        batch = replace(&batch, &name, array)?;
    }
    Ok(batch)
}
pub(crate) fn marker_row(
    dimensions: u32,
    element: DenseElement,
    source: &str,
    root: &str,
    state: &DocumentState,
) -> Result<RecordBatch> {
    let schema = crate::prepare::schema(dimensions, element);
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| match field.name().as_str() {
            "source_id" => Arc::new(StringArray::from(vec![state_source(source)])) as ArrayRef,
            "root_id" => Arc::new(StringArray::from(vec![root])),
            "record_id" => Arc::new(StringArray::from(vec![format!(
                "state-{}",
                &digest(root.as_bytes())[7..39]
            )])),
            // Only a purged root still represents a document. Give its
            // marker the first row's order so access scans can distinguish
            // it from deletes and grants preceding the first content.
            "record_order" if state.content_purged => {
                Arc::new(arrow_array::UInt64Array::from(vec![0u64]))
            }
            "source_revision" => Arc::new(StringArray::from(vec![
                state.revision.clone().unwrap_or_default(),
            ])),
            "metadata_json" => Arc::new(StringArray::from(vec![
                serde_json::json!({"_fyrr":state}).to_string(),
            ])),
            "searchable_text" => Arc::new(StringArray::from(vec![""])),
            "readers" => readers(&[]),
            "vector" => {
                // The first axis: a vector that is never zero.
                let unit: Vec<f32> = (0..dimensions).map(|d| f32::from(d == 0)).collect();
                crate::prepare::vector_column(element, dimensions, std::iter::once(unit.as_slice()))
            }
            _ => arrow_array::new_null_array(field.data_type(), 1),
        })
        .collect();
    RecordBatch::try_new(schema, columns).map_err(|_| WriterError::ChangedRowsInvalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sync source's row tokens are the hashes of `<source>:<token>` and
    /// `container:<source>:<id>`, which a recovery's closed identity tells
    /// apart by their prefix; a fixed source's are the tokens as written.
    #[test]
    fn a_sync_source_scopes_its_row_tokens_by_its_id() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='tokens'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={env='PATH'}\n\
             [[sources]]\nid='drive'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n\
             [[sources]]\nid='notes'\ntype='test'\npermissions='fixed'\nreaders=['staff']\n",
        )
        .unwrap()
        .config;
        let hash = |text: &str| fyrr_storage::hash_principal(&config, "tok", text).unwrap();
        let hasher = fyrr_storage::Hasher::new(&config);
        let sync = SourceTokens::new(&config, &hasher, "drive");
        let fixed = SourceTokens::new(&config, &hasher, "notes");
        for token in ["usr:alice", "grp:eng", "staff", "drive:usr:alice", ""] {
            assert_eq!(sync.token(token).unwrap(), hash(&format!("drive:{token}")));
            assert_eq!(
                sync.container(token).unwrap(),
                hash(&format!("container:drive:{token}"))
            );
            assert_eq!(fixed.token(token).unwrap(), hash(token));
        }
        assert_eq!(
            sync.readers(&["usr:a".into(), "usr:a".into()], &["f1".into()])
                .unwrap(),
            {
                let mut both = vec![hash("drive:usr:a"), hash("container:drive:f1")];
                both.sort();
                both
            }
        );
    }

    /// The code of a source file before its inline test module. An
    /// out-of-line `mod tests;` hides nothing after it.
    fn production(text: &str) -> &str {
        text.split("#[cfg(test)]\nmod tests {").next().unwrap()
    }

    /// The names of the string constants of `code` that hold the token domain.
    fn domain_constants(code: &str) -> impl Iterator<Item = String> + '_ {
        let constant =
            regex::Regex::new(r#"(?:const|static)\s+(\w+)\s*:\s*&(?:'static\s+)?str\s*=\s*"tok""#)
                .unwrap();
        constant
            .captures_iter(code)
            .map(|captures| captures[1].to_owned())
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// The function around each use in `code` of the token domain, the literal
    /// or one of the constants `names` that hold it, their definitions aside.
    fn domain_uses(code: &str, names: &BTreeSet<String>) -> Vec<String> {
        let function = regex::Regex::new(r"\bfn\s+(\w+)").unwrap();
        let definition =
            regex::Regex::new(r#"(?:const|static)\s+\w+\s*:\s*&(?:'static\s+)?str\s*=\s*"tok""#)
                .unwrap();
        let mut pattern = String::from(r#""tok""#);
        for name in names {
            pattern.push_str(&format!(r"|\b{name}\b"));
        }
        let defined: Vec<_> = definition.find_iter(code).map(|m| m.range()).collect();
        regex::Regex::new(&pattern)
            .unwrap()
            .find_iter(code)
            .filter(|found| !defined.iter().any(|range| range.contains(&found.start())))
            .map(|found| {
                function
                    .captures_iter(&code[..found.start()])
                    .last()
                    .map_or_else(String::new, |captures| captures[1].to_owned())
            })
            .collect()
    }

    /// A use of the token domain through a constant is found where it is
    /// used, in the function that uses it.
    #[test]
    fn a_token_domain_in_a_constant_is_found_where_it_is_used() {
        let text = "const DOMAIN: &str = \"tok\";\n\
                    fn hidden(c: &Config) { hash(c, DOMAIN, \"x\") }\n\
                    #[cfg(test)]\nmod tests;\n\
                    fn plain(c: &Config) { hash(c, \"tok\", \"y\") }\n\
                    #[cfg(test)]\nmod tests {\n\
                    fn in_a_test(c: &Config) { hash(c, \"tok\", \"z\") }\n}\n";
        let code = production(text);
        let names = domain_constants(code).collect();
        assert_eq!(domain_uses(code, &names), ["hidden", "plain"]);
    }

    /// Every function outside tests that hashes a reader token, and how many
    /// times. Review new sites against the recovery gate before adding them.
    /// The closed identity keeps literal operator tokens. The reader withholds
    /// a copied sync source until both permissions and reconciliation clear.
    #[test]
    fn reader_tokens_are_hashed_only_where_reviewed() {
        let allowed: BTreeMap<(&str, &str), usize> = [
            // `SourceTokens`: a sync row's readers and containers.
            (("fyrr-writer/src/apply/row_state.rs", "token"), 1),
            (("fyrr-writer/src/apply/row_state.rs", "container"), 1),
            // A fixed source's configured readers.
            (("fyrr-writer/src/commit.rs", "fixed_grants"), 1),
            // During a switch from fixed to sync, keep only shared literals
            // for the same revision. Scoped grants could admit linked users.
            (("fyrr-writer/src/python/prepared.rs", "fixed_tokens"), 1),
            // The stdio subject's readers.
            (
                ("fyrr-writer/src/commit/namespace.rs", "configured_identity"),
                1,
            ),
            // Directory users and groups: `usr:` and `grp:keycloak:`, and an
            // estimate of the shapes of a published snapshot.
            (("fyrr-writer/src/directory_pull.rs", "keycloak_users"), 1),
            (
                ("fyrr-writer/src/directory_pull.rs", "least_snapshot_bytes"),
                2,
            ),
            (("fyrr-writer/src/directory_pull.rs", "read_groups"), 2),
            // The operators' readers, and the closed identity's literal ones.
            (
                ("fyrr-writer/src/membership/grants.rs", "operator_grants"),
                1,
            ),
            (("fyrr-writer/src/membership/gate.rs", "closed"), 1),
            // SCIM users and groups: `usr:` and `grp:scim:`.
            (("fyrr-writer/src/scim.rs", "snapshot"), 2),
        ]
        .into_iter()
        .collect();
        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap();
        let mut sources = BTreeMap::new();
        let mut pending = vec![crates.to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(&directory).unwrap() {
                let path = entry.unwrap().path();
                let relative = path.strip_prefix(crates).unwrap().to_string_lossy();
                if path.is_dir() {
                    // Sources only: no tests, no build output.
                    let skipped = ["tests", "target", "benches", "examples"];
                    if !skipped.iter().any(|name| path.ends_with(name)) {
                        pending.push(path);
                    }
                    continue;
                }
                if !relative.contains("/src/")
                    || path.extension().is_none_or(|e| e != "rs")
                    || path.file_name().is_some_and(|name| name == "tests.rs")
                {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                let code = production(&text).to_owned();
                sources.insert(relative.replace('\\', "/"), code);
            }
        }
        // A constant may be used in another file than its own.
        let names: BTreeSet<String> = sources
            .values()
            .flat_map(|code| domain_constants(code))
            .collect();
        let mut found: BTreeMap<(String, String), usize> = BTreeMap::new();
        for (file, code) in &sources {
            for function in domain_uses(code, &names) {
                *found.entry((file.clone(), function)).or_default() += 1;
            }
        }
        let found: BTreeMap<(&str, &str), usize> = found
            .iter()
            .map(|((file, function), count)| ((file.as_str(), function.as_str()), *count))
            .collect();
        assert_eq!(found, allowed);
    }
}

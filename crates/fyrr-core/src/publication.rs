//! The content publication manifest and the serving head.
//!
//! The manifest binds one published content version: namespace, exact Lance
//! version (FTS included), the namespace settings it was built with, chunking,
//! index and file identities, and the envelope IDs it
//! published (the commit point of their receipts). The serving head points at
//! the content publication and, separately, at the policy and identity
//! generations, so those can move without a new content publication. Head CAS
//! is the only visibility point; readers compare publication IDs and
//! generations, never ETags.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::config::{PersistedSettings, RerankSettings};
use crate::connector::{LastEnvelope, SyncKind};
use crate::envelope::{ChunkProfileIdentity, EmbeddingIdentity, FileRef, chain_position};
use crate::limits::{check_digest, check_id, check_object_key};
use crate::version::{Contract, SchemaVersion};

/// The version of the history cut and the last head without a write window.
pub const PUBLICATION_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(4, 2);
/// Manifests with the original metadata index inventory.
pub const INDEXED_MANIFEST_VERSION: SchemaVersion = SchemaVersion::new(6, 0);
/// Omitting metadata indexes requires a writer that preserves the proof.
pub const MANIFEST_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(6, 1);
/// The version of the policy artifact.
pub(crate) const POLICY_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(5, 0);

/// The index and retrieval settings a namespace is created with and keeps for
/// its life. The process configuration only supplies them when the namespace is
/// created; every reader and writer afterwards takes them from the namespace's
/// policy artifact, which each content manifest pins.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(transform = stored_settings_required)]
pub struct NamespaceSettings {
    // Required even when null. The default schema describes hybrid namespaces.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schemars(with = "EmbeddingIdentity")]
    pub embedding: Option<EmbeddingIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank: Option<RerankSettings>,
    #[serde(flatten)]
    pub namespace: PersistedSettings,
}

/// The settings whose members a stored document names too: a file may leave
/// one out for its default, a stored document may not.
const COMPLETE_MEMBERS: [&str; 2] = ["retrieval", "analyzer"];

/// A stored document names every setting that has a default in a file, and
/// every member of the settings in [`COMPLETE_MEMBERS`].
fn stored_settings_required(schema: &mut schemars::Schema) {
    let defaults = PersistedSettings::defaults();
    let mut required = vec!["embedding".to_owned()];
    required.extend(defaults.keys().cloned());
    schema.insert("required".into(), required.into());
    for key in COMPLETE_MEMBERS {
        let members: Vec<String> = defaults[key]
            .as_object()
            .map_or_default(|members| members.keys().cloned().collect());
        if let Some(property) = schema
            .get_mut("properties")
            .and_then(|properties| properties.get_mut(key))
            .and_then(|property| property.as_object_mut())
        {
            property.insert("required".into(), members.into());
        }
    }
}

/// Whether `request` fits `schema` as far as keys go: an object names only the
/// properties of an object schema (and, for a map, fits its value schema); a
/// value that is not an object does not stand where a struct is declared.
fn names_only(
    request: &serde_json::Value,
    schema: &serde_json::Value,
    root: &serde_json::Value,
) -> bool {
    use serde_json::Value;
    let Value::Object(schema) = schema else {
        return !matches!(schema, Value::Bool(false));
    };
    // The target and the keywords beside the reference both bind the request.
    if let Some(Value::String(reference)) = schema.get("$ref")
        && !reference
            .strip_prefix('#')
            .filter(|pointer| pointer.starts_with('/'))
            .and_then(|pointer| root.pointer(pointer))
            .is_some_and(|target| names_only(request, target, root))
    {
        return false;
    }
    for union in ["anyOf", "oneOf"] {
        if let Some(Value::Array(branches)) = schema.get(union)
            && !branches
                .iter()
                .any(|branch| names_only(request, branch, root))
        {
            return false;
        }
    }
    // A branch of a union fits the value only if its type is the value's.
    let kind = match request {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    };
    let fits = |declared: &serde_json::Value| {
        declared == kind || (kind == "number" && declared == "integer")
    };
    if let Some(declared) = schema.get("type")
        && !declared
            .as_array()
            .map_or_else(|| fits(declared), |types| types.iter().any(fits))
    {
        return false;
    }
    let declared = schema.get("properties").and_then(Value::as_object);
    let values = schema.get("additionalProperties").filter(|v| v.is_object());
    match request {
        Value::Object(members) => match (declared, values) {
            (Some(declared), _) => members.iter().all(|(key, member)| {
                declared
                    .get(key)
                    .is_some_and(|schema| names_only(member, schema, root))
            }),
            (None, Some(values)) => members
                .values()
                .all(|member| names_only(member, values, root)),
            // An enum or a constant is no object.
            (None, None) => !schema.contains_key("enum") && !schema.contains_key("const"),
        },
        Value::Array(elements) => {
            declared.is_none()
                && schema.get("items").is_none_or(|items| {
                    elements
                        .iter()
                        .all(|element| names_only(element, items, root))
                })
        }
        // A struct does not stand in for an array: serde would read one.
        _ => declared.is_none(),
    }
}

impl NamespaceSettings {
    /// Whether a request's `settings` names only settings, at every depth. A key
    /// this build does not know would otherwise be dropped without a word.
    /// Persisted types may not refuse it (a newer minor version adds fields),
    /// so the request is checked against the keys the schema declares.
    pub fn names_only_settings(request: &serde_json::Value) -> bool {
        // The schema of this build, built once.
        static SCHEMA: std::sync::LazyLock<serde_json::Value> = std::sync::LazyLock::new(|| {
            serde_json::Value::from(schemars::schema_for!(NamespaceSettings))
        });
        names_only(request, &SCHEMA, &SCHEMA)
    }

    /// Deserializes stored settings. On [`crate::version::parse_contract`]'s
    /// single-pass fast path, checks completeness and value readability without
    /// re-parsing the outer document; on the error fallback path and in direct
    /// deserialization, delegates straight to `NamespaceSettings::deserialize`
    /// so error positions and duplicate-field handling match `main`.
    fn deserialize_stored<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        if !crate::version::on_fast_path() {
            return Self::deserialize(deserializer);
        }
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        Self::check_complete_raw(raw.get()).map_err(serde::de::Error::custom)?;
        serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)
    }

    fn check_complete_raw(raw: &str) -> Result<(), String> {
        let settings: serde_json::Value = serde_json::from_str(raw)
            .map_err(|error| format!("settings cannot be read: {}", unreadable_reason(&error)))?;
        let Some(stored) = settings.as_object() else {
            return Err("settings are missing".into());
        };
        let defaults = PersistedSettings::defaults();
        let missing =
            |stored: &serde_json::Map<String, serde_json::Value>,
             defaults: &'static serde_json::Map<String, serde_json::Value>| {
                defaults.keys().find(|key| !stored.contains_key(*key))
            };
        if let Some(key) = missing(stored, defaults) {
            return Err(format!("settings.{key} is missing"));
        }
        for key in COMPLETE_MEMBERS {
            let group = stored
                .get(key)
                .and_then(serde_json::Value::as_object)
                .ok_or_else(|| format!("settings.{key} must be an object"))?;
            if let Some(member) = defaults[key].as_object().and_then(|d| missing(group, d)) {
                return Err(format!("settings.{key}.{member} is missing"));
            }
        }
        Ok(())
    }

    /// Error-path completeness check over the top-level members of a document
    /// that failed the single-pass read, preserving refusal diagnostics and
    /// check precedence.
    fn check_complete(members: &crate::version::Members<'_>) -> Result<(), String> {
        let Some(raw) = members.get("settings") else {
            return Err("settings are missing".into());
        };
        Self::check_complete_raw(raw.get())
    }

    /// Width of a stored vector, or zero when the column is absent.
    pub fn vector_dimensions(&self) -> u32 {
        self.embedding.as_ref().map_or(0, |e| e.dimensions)
    }

    /// The stored major and the presence of a profile must agree.
    fn validate_stored<T: Contract>(&self, version: SchemaVersion) -> Result<(), String> {
        if self.embedding.is_some() != (version.major == T::VERSION.major) {
            return Err("settings.embedding does not match the schema major".into());
        }
        self.validate()
    }

    /// The bounds a configuration file is held to, so that no stored settings
    /// can fail a build or a search later.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(profile) = &self.embedding {
            profile.validate_profile()?;
        } else if !self.namespace.vectors.is_empty() {
            return Err("a namespace without embeddings cannot have named vectors".into());
        }
        let mut issues = Vec::new();
        let mut issue = |path: &str, message: String| issues.push(format!("{path}: {message}"));
        crate::config::check_namespace(
            &self.namespace,
            self.vector_dimensions(),
            false,
            &mut issue,
        );
        if let Some(rerank) = &self.rerank {
            crate::config::check_rerank(rerank, &mut issue);
        }
        issues.into_iter().next().map_or(Ok(()), Err)
    }
}

/// Immutable policy generation used by the reader's admission path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PolicyArtifact {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    pub generation: u64,
    /// Fixed for the life of the namespace but its attributes and their
    /// indexes, which only grow and change by a schema request.
    #[serde(deserialize_with = "NamespaceSettings::deserialize_stored")]
    pub settings: NamespaceSettings,
    /// Source-wide fixed grants: the hashed reader tokens of every source with
    /// `permissions = "fixed"`. Rows of other sources carry their own readers.
    pub fixed_grants: BTreeMap<String, Vec<String>>,
    /// Old pins predating a row-ACL change cannot authorize with their old rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_acl_sequence: Option<u64>,
    /// Retired sources: readers deny them at once and the committer
    /// rejects their envelopes. An entry is never removed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub retired_sources: BTreeMap<String, RetiredSource>,
    /// Denied across all revisions. Only the separate 7.x schema carries this set.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    #[schemars(skip)]
    pub hidden_documents: BTreeSet<crate::mcp::DocumentKey>,
    /// Complete withdrawal mask for one native version. Other pins resolve keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub hidden_rows: Option<HiddenRows>,
    /// The namespace is frozen: API writes and connector syncs are refused
    /// while it stays readable. An envelope that was prepared before the
    /// switch is still committed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
}

/// At most this many sources of a namespace can ever be retired.
pub const MAX_RETIRED_SOURCES: usize = 1024;

/// When a source was retired and, once its data was removed, purged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RetiredSource {
    pub retired_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purged_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HiddenRows {
    pub dataset_version: u64,
    /// Sorted, disjoint, nonadjacent [start, end) row ID ranges.
    pub ranges: Vec<[u64; 2]>,
}

impl HiddenRows {
    pub const MAX_RANGES: usize = 65_536;
    // Bound the bitmap built from even a tiny serialized policy.
    pub const MAX_ROWS: u64 = 64_000_000;

    fn valid(&self) -> bool {
        if self.dataset_version == 0 || self.ranges.len() > Self::MAX_RANGES {
            return false;
        }
        let mut previous = None;
        let mut remaining = Self::MAX_ROWS;
        for &[start, end] in &self.ranges {
            if previous.is_some_and(|last| start <= last) || start >= end || end - start > remaining
            {
                return false;
            }
            remaining -= end - start;
            previous = Some(end);
        }
        true
    }
}

impl PolicyArtifact {
    pub fn api_open(&self) -> bool {
        self.settings
            .namespace
            .write_api
            .as_ref()
            .is_some_and(|api| api.open)
    }

    pub fn has_connector_grants(&self) -> bool {
        !self.fixed_grants.is_empty() || !self.retired_sources.is_empty()
    }

    pub fn hidden_at(&self, version: u64) -> Option<&[[u64; 2]]> {
        self.hidden_rows
            .as_ref()
            .filter(|rows| rows.dataset_version == version)
            .map(|rows| rows.ranges.as_slice())
    }

    pub const VECTORLESS_VERSION: SchemaVersion = SchemaVersion::new(6, 0);
    pub const HIDDEN_VERSION: SchemaVersion = SchemaVersion::new(7, 0);
    pub const MAX_HIDDEN_DOCUMENTS: usize = 64;

    pub fn publication_version(&self) -> SchemaVersion {
        if !self.hidden_documents.is_empty() {
            Self::HIDDEN_VERSION
        } else if self.settings.embedding.is_none() {
            Self::VECTORLESS_VERSION
        } else {
            Self::VERSION
        }
    }
}

impl Contract for PolicyArtifact {
    const NAME: &'static str = "policy-artifact";
    const VERSION: SchemaVersion = POLICY_CONTRACT_VERSION;
    const VERSIONS: &'static [SchemaVersion] = &[
        Self::VERSION,
        Self::VECTORLESS_VERSION,
        Self::HIDDEN_VERSION,
    ];
    const CHECK_DOCUMENT: Option<crate::version::DocumentCheck> =
        Some(NamespaceSettings::check_complete);
    const CHECK_DOCUMENT_IN_DESERIALIZE: bool = true;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }
    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        // Purging the API retires it even in a namespace that never had connectors.
        let has_connectors = !self.fixed_grants.is_empty()
            || self
                .retired_sources
                .keys()
                .any(|id| id != crate::connector::API_SOURCE_ID);
        if has_connectors && !self.settings.namespace.has_connector_columns() {
            return Err("a connector namespace needs its typed connector columns".into());
        }
        if self.retired_sources.len() > MAX_RETIRED_SOURCES {
            return Err("retired_sources holds too many sources".into());
        }
        for (source, retired) in &self.retired_sources {
            check_id("retired_sources.source", source)?;
            if retired.purged_at.is_some_and(|at| at < retired.retired_at) {
                return Err("retired_sources: purged before retired".into());
            }
        }
        if self.schema_version.major != self.publication_version().major {
            return Err("policy major does not match embedding and hidden documents".into());
        }
        if self.hidden_documents.len() > Self::MAX_HIDDEN_DOCUMENTS {
            return Err("too many hidden documents".into());
        }
        if let Some(rows) = &self.hidden_rows
            && (self.hidden_documents.is_empty() || !rows.valid())
        {
            return Err("invalid hidden row mask".into());
        }
        for key in &self.hidden_documents {
            check_id("hidden_documents.source_id", &key.source_id)?;
            check_id("hidden_documents.root_id", &key.root_id)?;
        }
        self.settings.validate()?;
        for (source, tokens) in &self.fixed_grants {
            check_id("fixed_grants.source", source)?;
            if tokens
                .iter()
                .any(|t| !crate::identity::is_hashed(t, crate::identity::TOKEN_PREFIX))
            {
                return Err("fixed_grants contains an unhashed token".into());
            }
        }
        if self.row_acl_sequence == Some(0) {
            return Err("row_acl_sequence must be positive".into());
        }
        Ok(())
    }
}

/// A content publication manifest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ContentManifest {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    pub publication_id: String,
    /// Monotonic content publication sequence (listing watermarks use it).
    pub sequence: u64,
    pub previous_publication_id: Option<String>,
    /// Exact Lance version, including its FTS index.
    pub lance_version: u64,
    pub committed_at: DateTime<Utc>,
    /// Last completed maintenance, inherited by ordinary publications.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_completed_at: Option<DateTime<Utc>>,
    /// The namespace's settings as this version was built with them. The reader
    /// refuses a version that differs from the policy's, apart from
    /// `attribute_indexes`, which here holds the indexes that are built.
    #[serde(deserialize_with = "NamespaceSettings::deserialize_stored")]
    pub settings: NamespaceSettings,
    pub chunk_profile: ChunkProfileIdentity,
    pub indexes: Vec<IndexIdentity>,
    /// Of each vector index with more live segments than `writer serve` leaves
    /// alone (64), the smallest sum of the rows of two neighboring segments, in
    /// fragment order. `writer serve` compares it with the rows one merge step
    /// may rewrite, to know whether a merge has anything to do.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub merge_pair_rows: BTreeMap<String, u64>,
    /// Of each multi-vector attribute, the most vectors one row has held since
    /// the namespace was created: a delete does not lower it. The reader sizes
    /// the memory a search of the attribute claims by it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub longest_lists: BTreeMap<String, u64>,
    /// Immutable files of this version, relative to the dataset root.
    pub files: Vec<FileRef>,
    /// Envelopes this publication committed.
    pub envelope_ids: Vec<String>,
    /// Exact Lance transactions made by the leased holder.
    pub lineage: CommitLineage,
    /// Pins immutable membership/container inputs through the identity artifact.
    pub identity: GenerationPointer,
    pub policy: GenerationPointer,
    /// The incarnation of the namespace that published this version, copied
    /// from the serving head.
    pub incarnation: String,
    /// What the version holds.
    pub stats: PublicationStats,
    /// The watermark of each source and kind.
    pub chains: Chains,
    /// The rejected envelopes that no complete read of a newer rejection
    /// generation replaced: of a source and kind at most the oldest and the newest
    /// of the newest generation, which tell where the replacement starts and
    /// whether the watermark was refused.
    pub open_rejections: Vec<String>,
}

/// The newest envelope of each source and kind that a publication took, applied or
/// refused: no commit takes one at or below it, and the committer walks the chain
/// of the cursor back to it.
pub type Chains = BTreeMap<String, BTreeMap<SyncKind, LastEnvelope>>;

/// Guarantees about live document rows. A false flag or an absent source
/// means unknown. A later write can invalidate a guarantee but cannot prove
/// it again for unchanged documents.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DocumentLayout {
    pub one_record_per_document: bool,
    pub uri_is_root: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub single_source: Option<String>,
}

impl ContentManifest {
    /// A copy can have document rows without the original sync chains.
    pub fn has_connector_sources(&self) -> bool {
        self.chains
            .keys()
            .any(|id| id != crate::connector::API_SOURCE_ID)
            || self.stats.documents.as_ref().is_some_and(|layout| {
                layout.single_source.as_deref() != Some(crate::connector::API_SOURCE_ID)
            })
    }

    /// Publications before layout tracking guaranteed one record with the
    /// root as its URI only for the dedicated API source.
    pub fn document_layout(&self) -> std::borrow::Cow<'_, DocumentLayout> {
        use std::borrow::Cow;
        match &self.stats.documents {
            Some(layout) => Cow::Borrowed(layout),
            None if self.settings.namespace.write_api.is_some()
                && !self.has_connector_sources() =>
            {
                Cow::Owned(DocumentLayout {
                    one_record_per_document: true,
                    uri_is_root: true,
                    single_source: Some(crate::connector::API_SOURCE_ID.into()),
                })
            }
            None => Cow::Owned(DocumentLayout::default()),
        }
    }
}

/// Independent guarantees about live document rows in this Lance version.
/// Missing or false flags give no guarantee. State markers do not count.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct EmptyMetadata {
    /// Every author is null.
    pub author: bool,
    /// Every project is null.
    pub project: bool,
    /// Every update time is null.
    pub updated_at: bool,
    /// Every connector label list is a valid empty list, never null.
    pub attributes: bool,
}

impl EmptyMetadata {
    pub fn proves_empty(&self, column: &str) -> bool {
        match column {
            "author" => self.author,
            "project" => self.project,
            "updated_at" => self.updated_at,
            "attributes" => self.attributes,
            _ => false,
        }
    }
}

/// The size of a published version and when its namespace was first published.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PublicationStats {
    /// What the writer established while verifying the published rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documents: Option<DocumentLayout>,
    /// Only a proven empty column may omit its metadata index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_metadata: Option<EmptyMetadata>,
    /// Live rows, deleted ones not counted.
    pub rows: u64,
    /// Bytes of the data files of those rows, indexes and deletion files not counted.
    pub logical_bytes: u64,
    /// When the namespace's first content publication was committed, carried
    /// forward by every later one.
    pub first_published_at: DateTime<Utc>,
}

/// Where `writer maintain` cut the publication chain: the manifests before
/// `publication_id` are deleted, and a walk of the chain ends at that
/// manifest. A manifest missing anywhere else was lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HistoryCut {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    /// The oldest publication the namespace keeps.
    pub publication_id: String,
    /// Its sequence: the cut only moves to a higher one.
    pub sequence: u64,
}

/// The object that holds the [`HistoryCut`], in the namespace root.
pub const HISTORY_CUT_OBJECT: &str = "history-cut.json";

impl Contract for HistoryCut {
    const NAME: &'static str = "history-cut";
    const VERSION: SchemaVersion = PUBLICATION_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }
    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_id("publication_id", &self.publication_id)?;
        if self.sequence == 0 {
            return Err("sequence must be positive".into());
        }
        Ok(())
    }
}

fn check_unique(field: &str, ids: &[String]) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    if ids.iter().all(|id| seen.insert(id)) {
        Ok(())
    } else {
        Err(format!("{field} has duplicates"))
    }
}

/// The requested filter index, the kind on this publication (null for a
/// scan), and whether maintenance still needs to build the requested kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct StringIndexStatus {
    pub requested: crate::attributes::FilterIndex,
    pub actual: Option<crate::attributes::StringIndex>,
    pub pending: bool,
}

impl ContentManifest {
    pub fn string_indexes(
        &self,
        policy: &NamespaceSettings,
    ) -> BTreeMap<String, StringIndexStatus> {
        use crate::attributes::{AttributeType, FilterIndex};
        let built = &self.settings.namespace;
        built
            .attributes
            .iter()
            .filter(|(_, ty)| **ty == AttributeType::String)
            .map(|(name, _)| {
                let requested = FilterIndex::of(&policy.namespace.attribute_indexes, name);
                let actual = FilterIndex::of(&built.attribute_indexes, name).string_kind();
                (
                    name.clone(),
                    StringIndexStatus {
                        requested,
                        actual,
                        pending: requested.string_kind() != actual,
                    },
                )
            })
            .collect()
    }

    /// Whether this publication was built with the settings its namespace
    /// records. The built indexes are the manifest's own record.
    pub fn built_with(&self, settings: &NamespaceSettings) -> bool {
        // Destructure exhaustively so that every new field gets a comparison policy.
        fn compared(settings: &NamespaceSettings) -> impl PartialEq + '_ {
            let NamespaceSettings {
                embedding,
                rerank,
                namespace:
                    PersistedSettings {
                        retrieval,
                        fts_positions,
                        analyzer,
                        dense_rq_bits,
                        dense_partition_rows,
                        dense_metric,
                        dense_element,
                        attributes,
                        attribute_indexes: _,
                        vectors,
                        write_api,
                    },
            } = settings;
            (
                embedding,
                rerank,
                retrieval,
                fts_positions,
                analyzer,
                dense_rq_bits,
                dense_partition_rows,
                dense_metric,
                dense_element,
                attributes,
                vectors,
                write_api,
            )
        }
        compared(&self.settings) == compared(settings)
            && (!self.has_connector_sources() || settings.namespace.has_connector_columns())
    }
}

/// Publication-local fencing evidence, immutable with the content manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CommitLineage {
    pub holder: String,
    pub epoch: u64,
    pub base_version: u64,
    /// A recovery Restore supersedes unpublished history before this boundary.
    pub recovery_version: Option<u64>,
    pub transactions: Vec<LineageTransaction>,
}

/// Identity of one actual Lance transaction, never an inferred version range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LineageTransaction {
    pub version: u64,
    pub transaction_id: String,
}

/// One index of the published version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct IndexIdentity {
    pub name: String,
    pub uuid: String,
    /// The IVF partitions of the model of a vector index segment; absent for
    /// every other kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<u32>,
}

/// How many successful keyed writes a namespace remembers, in commit order.
pub const WRITE_WINDOW: usize = 16;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WriteReceipt {
    pub key: String,
    pub payload: String,
    pub response: crate::http_api::WriteResponse,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WriteWindow {
    /// Number of successful keyed writes since creation, including evicted ones.
    pub generation: u64,
    pub receipts: Vec<WriteReceipt>,
}

/// The serving head: the single mutable object per namespace (CAS-updated).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServingHead {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    /// `null` until the first content publication.
    pub content: Option<ContentPointer>,
    pub policy: GenerationPointer,
    pub identity: GenerationPointer,
    /// The single committer's lease; renewals change the ETag, not what is served.
    pub lease: Option<Lease>,
    pub updated_at: DateTime<Utc>,
    /// Rejection references before the first content publication exists: of a
    /// source and kind at most those that `open_rejections` of a manifest would
    /// hold, the newest of which is its watermark.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected_envelope_ids: Vec<String>,
    /// A random identifier written once by `namespace create`. A namespace
    /// deleted and created again at the same storage URI restarts its
    /// sequence; the incarnation tells its publications apart from the old
    /// ones.
    pub incarnation: String,
    /// Whether the identity it names has a recovery gate that is not
    /// accepted, so a worker learns it without reading the identity.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovering: bool,
    /// The identity's check value, so a sync worker can verify its key without
    /// fetching the identity. Absent before head 4.4.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hashing_key_mac: Option<String>,
    /// Follows the head through restores, independent of content history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writes: Option<WriteWindow>,
}

/// Points at a content publication manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ContentPointer {
    pub publication_id: String,
    pub sequence: u64,
    pub lance_version: u64,
    /// Manifest object key, relative to the namespace root.
    pub manifest: String,
    pub committed_at: DateTime<Utc>,
}

/// Points at one immutable generation of a policy or identity artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct GenerationPointer {
    pub generation: u64,
    /// Object key, relative to the namespace root.
    pub object: String,
    pub digest: String,
}

/// The namespace committer lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Lease {
    /// Opaque holder identity (host and process), never a user identity.
    pub holder: String,
    /// Incremented on every takeover; fences a former holder.
    pub epoch: u64,
    pub expires_at: DateTime<Utc>,
}

impl Lease {
    pub(crate) fn check_epoch(&self) -> Result<(), String> {
        if self.epoch == 0 {
            return Err("lease.epoch must be positive".into());
        }
        Ok(())
    }
}

impl ContentManifest {
    pub const VECTORLESS_VERSION: SchemaVersion = SchemaVersion::new(7, 0);
}

impl Contract for ContentManifest {
    const NAME: &'static str = "content-manifest";
    const VERSION: SchemaVersion = MANIFEST_CONTRACT_VERSION;
    const VERSIONS: &'static [SchemaVersion] = &[Self::VERSION, Self::VECTORLESS_VERSION];
    const CHECK_DOCUMENT: Option<crate::version::DocumentCheck> =
        Some(NamespaceSettings::check_complete);
    const CHECK_DOCUMENT_IN_DESERIALIZE: bool = true;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_id("publication_id", &self.publication_id)?;
        check_id("incarnation", &self.incarnation)?;
        if self.sequence == 0 {
            return Err("sequence must be positive".into());
        }
        if let Some(source) = self
            .stats
            .documents
            .as_ref()
            .and_then(|d| d.single_source.as_ref())
        {
            check_id("stats.documents.single_source", source)?;
        }
        check_digest("chunk_profile.digest", &self.chunk_profile.digest)?;
        check_digest("identity.digest", &self.identity.digest)?;
        check_digest("policy.digest", &self.policy.digest)?;
        check_object_key("identity.object", &self.identity.object)?;
        check_object_key("policy.object", &self.policy.object)?;
        for file in &self.files {
            check_object_key("files[].path", &file.path)?;
            check_digest("files[].digest", &file.digest)?;
        }
        self.settings.validate_stored::<Self>(self.schema_version)?;
        if self.settings.embedding.is_none()
            && self.indexes.iter().any(|index| {
                index.name == crate::layout::NamespaceLayout::VECTOR_INDEX
                    || index.partitions.is_some()
            })
        {
            return Err("a namespace without embeddings cannot have vector indexes".into());
        }
        if !self.indexes.iter().any(|index| index.name == "readers_idx") {
            // A publication lacking the readers index is refused.
            return Err("the readers index is missing".into());
        }
        check_unique("envelope_ids", &self.envelope_ids)?;
        for (source, kinds) in &self.chains {
            for (kind, end) in kinds {
                if !end.matches(source, *kind) {
                    return Err("chains: an ID is of another position".into());
                }
            }
        }
        check_unique("open_rejections", &self.open_rejections)?;
        if self
            .open_rejections
            .iter()
            .any(|id| chain_position(id).is_none())
        {
            return Err("open_rejections: an ID has no position".into());
        }
        let lineage = &self.lineage;
        check_id("lineage.holder", &lineage.holder)?;
        if lineage.epoch == 0 {
            return Err("lineage epoch must be positive".into());
        }
        let mut previous = lineage.base_version;
        for (position, transaction) in lineage.transactions.iter().enumerate() {
            check_id("lineage.transaction_id", &transaction.transaction_id)?;
            let recovery = position == 0 && lineage.recovery_version == Some(transaction.version);
            if transaction.version <= previous
                || (!recovery && previous.checked_add(1) != Some(transaction.version))
            {
                return Err("lineage versions are not contiguous".into());
            }
            previous = transaction.version;
        }
        if previous != self.lance_version
            || lineage
                .recovery_version
                .is_some_and(|v| lineage.transactions.first().is_none_or(|t| t.version != v))
        {
            return Err("lineage does not end at the publication".into());
        }
        Ok(())
    }
}

impl Contract for ServingHead {
    const NAME: &'static str = "serving-head";
    const VERSION: SchemaVersion = SchemaVersion::new(4, 4);

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_digest("policy.digest", &self.policy.digest)?;
        check_digest("identity.digest", &self.identity.digest)?;
        if let Some(mac) = &self.hashing_key_mac
            && !crate::identity::is_hashed(mac, "mac:")
        {
            return Err("invalid hashing_key_mac".into());
        }
        check_object_key("policy.object", &self.policy.object)?;
        check_object_key("identity.object", &self.identity.object)?;
        check_id("incarnation", &self.incarnation)?;
        if let Some(content) = &self.content {
            check_id("content.publication_id", &content.publication_id)?;
            check_object_key("content.manifest", &content.manifest)?;
            if content.sequence == 0 {
                return Err("content.sequence must be positive".into());
            }
        }
        if let Some(writes) = &self.writes {
            if self.schema_version <= PUBLICATION_CONTRACT_VERSION
                || writes.receipts.len() as u64 != writes.generation.min(WRITE_WINDOW as u64)
            {
                return Err("invalid write window".into());
            }
            let mut keys = BTreeSet::new();
            for receipt in &writes.receipts {
                check_digest("writes.key", &receipt.key)?;
                check_digest("writes.payload", &receipt.payload)?;
                if !keys.insert(&receipt.key) {
                    return Err("duplicate write receipt".into());
                }
            }
        } else if self.schema_version > PUBLICATION_CONTRACT_VERSION
            && self.schema_version <= Self::VERSION
        {
            return Err("missing write window".into());
        }
        if let Some(lease) = &self.lease {
            check_id("lease.holder", &lease.holder)?;
            lease.check_epoch()?;
        }
        check_unique("rejected_envelope_ids", &self.rejected_envelope_ids)?;
        if self
            .rejected_envelope_ids
            .iter()
            .any(|id| chain_position(id).is_none())
        {
            return Err("rejected_envelope_ids: an ID has no position".into());
        }
        Ok(())
    }
}

/// Closed set of safe refusal reasons for unreadable `settings` JSON so no
/// document value can ever be interpolated into `ContractError::Invalid`.
fn unreadable_reason(error: &serde_json::Error) -> &'static str {
    let message = error.to_string();
    if message.starts_with("number out of range") {
        "number out of range"
    } else if message.starts_with("recursion limit exceeded") {
        "recursion limit exceeded"
    } else {
        match error.classify() {
            serde_json::error::Category::Io => "io",
            serde_json::error::Category::Syntax => "syntax",
            serde_json::error::Category::Data => "data",
            serde_json::error::Category::Eof => "eof",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A request names only what the schema declares, inside arrays and beside a `$ref`.
    #[test]
    fn names_only_reads_array_items_and_the_keywords_beside_a_reference() {
        let schema = json!({
            "type": "object",
            "properties": {
                "list": {"type": "array", "items": {"$ref": "#/$defs/item"}},
                "empty_only": {"type": "array", "items": false},
                "never": {"$ref": "#/$defs/never"},
                "pinned": {"$ref": "#/$defs/item", "type": "object", "properties": {"k": {"type": "string"}}},
                "pinned_union": {
                    "$ref": "#/$defs/item",
                    "anyOf": [{"type": "object"}],
                    "properties": {"k": {"type": "string"}},
                },
            },
            "$defs": {
                "item": {"type": "object", "properties": {"k": {"type": "string"}, "é": {"type": "string"}}},
                "never": false,
            },
        });
        for (request, expected) in [
            (json!({"list": [{"k": "x"}, {"é": "y"}]}), true),
            (json!({"list": [{"k": "x"}, {"unknown": "y"}]}), false),
            (json!({"list": [[]]}), false),
            (json!({"empty_only": []}), true),
            (json!({"empty_only": [{"unknown": 1}]}), false),
            (json!({"never": "anything"}), false),
            (json!({"pinned": {"k": "x"}}), true),
            // Declared by the target, not by the keywords beside the reference.
            (json!({"pinned": {"é": "x"}}), false),
            (json!({"pinned_union": {"k": "x"}}), true),
            // A union beside properties still enforces the sibling properties.
            (json!({"pinned_union": {"é": "x"}}), false),
        ] {
            assert_eq!(
                names_only(&request, &schema, &schema),
                expected,
                "{request}"
            );
        }
    }
}

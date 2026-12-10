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
use crate::limits::{check_digest, check_id};
use crate::version::{Contract, SchemaVersion};

/// The version of the serving head and the history cut.
pub const PUBLICATION_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(4, 2);
/// The version of the content manifest.
pub const MANIFEST_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(6, 0);
/// The version of the policy artifact.
pub(crate) const POLICY_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(5, 0);

/// The index and retrieval settings a namespace is created with and keeps for
/// its life. The process configuration only supplies them when the namespace is
/// created; every reader and writer afterwards takes them from the namespace's
/// policy artifact, which each content manifest pins.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(transform = stored_settings_required)]
pub struct NamespaceSettings {
    pub embedding: EmbeddingIdentity,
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
            .map(|members| members.keys().cloned().collect())
            .unwrap_or_default();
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
        return true;
    };
    if let Some(Value::String(reference)) = schema.get("$ref") {
        return reference
            .strip_prefix('#')
            .filter(|pointer| pointer.starts_with('/'))
            .and_then(|pointer| root.pointer(pointer))
            .is_some_and(|target| names_only(request, target, root));
    }
    for union in ["anyOf", "oneOf"] {
        if let Some(Value::Array(branches)) = schema.get(union) {
            return branches
                .iter()
                .any(|branch| names_only(request, branch, root));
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

    /// Deserializes stored settings in one pass, refusing a document that
    /// leaves a setting out (which this build would fill with its own default)
    /// or omits a `retrieval` or `analyzer` member.
    fn deserialize_stored<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        stored_settings::deserialize_stored(deserializer)
    }

    /// Error-path completeness check over the top-level members of a document
    /// that failed the single-pass read, preserving exact refusal diagnostics
    /// and check precedence.
    fn check_complete(members: &crate::version::Members<'_>) -> Result<(), String> {
        let settings: Option<serde_json::Value> = members
            .get("settings")
            .map(|raw| serde_json::from_str(raw.get()))
            .transpose()
            .map_err(|error| {
                format!(
                    "settings cannot be read: {}",
                    stored_settings::unreadable_reason(&error)
                )
            })?;
        let Some(stored) = settings.as_ref().and_then(serde_json::Value::as_object) else {
            return Err("settings are missing".into());
        };
        let required = stored_settings::required();
        if let Some(key) = required.top.iter().find(|&&key| !stored.contains_key(key)) {
            return Err(format!("settings.{key} is missing"));
        }
        for (index, key) in COMPLETE_MEMBERS.iter().enumerate() {
            let group = stored
                .get(*key)
                .and_then(serde_json::Value::as_object)
                .ok_or_else(|| format!("settings.{key} must be an object"))?;
            if let Some(member) = required.groups[index]
                .iter()
                .find(|&&member| !group.contains_key(member))
            {
                return Err(format!("settings.{key}.{member} is missing"));
            }
        }
        Ok(())
    }

    /// The bounds a configuration file is held to, so that no stored settings
    /// can fail a build or a search later.
    pub fn validate(&self) -> Result<(), String> {
        self.embedding.validate_profile()?;
        let mut issues = Vec::new();
        let mut issue = |path: &str, message: String| issues.push(format!("{path}: {message}"));
        crate::config::check_namespace(&self.namespace, self.embedding.dimensions, &mut issue);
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

impl Contract for PolicyArtifact {
    const NAME: &'static str = "policy-artifact";
    const VERSION: SchemaVersion = POLICY_CONTRACT_VERSION;
    const CHECK_DOCUMENT: Option<crate::version::DocumentCheck> =
        Some(NamespaceSettings::check_complete);

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }
    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        if self.settings.namespace.write_api.is_none()
            && crate::attributes::missing_connector_columns(&self.settings.namespace.attributes)
                .next()
                .is_some()
        {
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

/// The size of a published version and when its namespace was first published.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PublicationStats {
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

impl ContentManifest {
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

impl Contract for ContentManifest {
    const NAME: &'static str = "content-manifest";
    const VERSION: SchemaVersion = MANIFEST_CONTRACT_VERSION;
    const CHECK_DOCUMENT: Option<crate::version::DocumentCheck> =
        Some(NamespaceSettings::check_complete);

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_id("publication_id", &self.publication_id)?;
        check_id("incarnation", &self.incarnation)?;
        check_digest("chunk_profile.digest", &self.chunk_profile.digest)?;
        for file in &self.files {
            check_digest("files[].digest", &file.digest)?;
        }
        self.settings.validate()?;
        if !self.indexes.iter().any(|index| index.name == "readers_idx") {
            // A publication lacking the readers index is refused.
            return Err("the readers index is missing".into());
        }
        check_unique("envelope_ids", &self.envelope_ids)?;
        for (source, kinds) in &self.chains {
            for (kind, end) in kinds {
                if chain_position(&end.id).is_none_or(|at| {
                    (at.source_id, at.kind, at.sequence) != (source.as_str(), *kind, end.sequence)
                }) {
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
    const VERSION: SchemaVersion = PUBLICATION_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_digest("policy.digest", &self.policy.digest)?;
        check_digest("identity.digest", &self.identity.digest)?;
        check_id("incarnation", &self.incarnation)?;
        Ok(())
    }
}

/// Single-pass completeness tracking for stored [`NamespaceSettings`].
///
/// Wraps the incoming `Deserializer` directly (without buffering into a
/// `RawValue` or `serde_json::Value` tree) so valid documents parse in one
/// pass and type errors inside `settings` retain their exact position in the
/// document.
mod stored_settings {
    use std::fmt;
    use std::sync::LazyLock;

    use serde::Deserialize;
    use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, Visitor};

    use super::{COMPLETE_MEMBERS, NamespaceSettings, PersistedSettings};

    pub(super) struct RequiredSettings {
        pub(super) top: Vec<&'static str>,
        top_mask: u64,
        pub(super) groups: [Vec<&'static str>; COMPLETE_MEMBERS.len()],
        group_masks: [u64; COMPLETE_MEMBERS.len()],
    }

    pub(super) fn required() -> &'static RequiredSettings {
        static REQUIRED: LazyLock<RequiredSettings> = LazyLock::new(|| {
            let defaults = PersistedSettings::defaults();
            let to_keys = |map: &'static serde_json::Map<String, serde_json::Value>| {
                let keys: Vec<&'static str> = map.keys().map(String::as_str).collect();
                assert!(keys.len() <= 64, "settings key count exceeds 64-bit mask");
                let count = u32::try_from(keys.len()).unwrap_or(64);
                let mask = u64::checked_shl(1, count).map_or(u64::MAX, |bits| bits - 1);
                (keys, mask)
            };
            let (top, top_mask) = to_keys(defaults);
            let mut groups: [Vec<&'static str>; COMPLETE_MEMBERS.len()] = Default::default();
            let mut group_masks = [0u64; COMPLETE_MEMBERS.len()];
            for (index, key) in COMPLETE_MEMBERS.iter().enumerate() {
                let map = defaults[*key]
                    .as_object()
                    .unwrap_or_else(|| unreachable!("PersistedSettings.{key} is an object"));
                (groups[index], group_masks[index]) = to_keys(map);
            }
            RequiredSettings {
                top,
                top_mask,
                groups,
                group_masks,
            }
        });
        &REQUIRED
    }

    /// Closed set of safe refusal reasons for unreadable `settings` JSON so no
    /// document value can ever be interpolated into `ContractError::Invalid`.
    pub(super) fn unreadable_reason(error: &serde_json::Error) -> &'static str {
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

    #[derive(Default)]
    struct Seen {
        top: u64,
        groups: [Option<u64>; COMPLETE_MEMBERS.len()],
    }

    pub(super) fn deserialize_stored<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<NamespaceSettings, D::Error> {
        let layout = required();
        let mut seen = Seen::default();
        let settings = NamespaceSettings::deserialize(SettingsDe {
            inner: deserializer,
            layout,
            seen: &mut seen,
        })?;
        if seen.top != layout.top_mask
            || seen
                .groups
                .iter()
                .zip(layout.group_masks)
                .any(|(got, expected)| *got != Some(expected))
        {
            return Err(D::Error::custom("incomplete stored settings"));
        }
        Ok(settings)
    }

    struct SettingsDe<'a, D> {
        inner: D,
        layout: &'static RequiredSettings,
        seen: &'a mut Seen,
    }

    impl<'de, D: Deserializer<'de>> Deserializer<'de> for SettingsDe<'_, D> {
        type Error = D::Error;

        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_any(SettingsVisitor {
                inner: visitor,
                layout: self.layout,
                seen: self.seen,
            })
        }

        fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_map(SettingsVisitor {
                inner: visitor,
                layout: self.layout,
                seen: self.seen,
            })
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct struct enum identifier ignored_any
        }
    }

    struct SettingsVisitor<'a, V> {
        inner: V,
        layout: &'static RequiredSettings,
        seen: &'a mut Seen,
    }

    impl<'de, V: Visitor<'de>> Visitor<'de> for SettingsVisitor<'_, V> {
        type Value = V::Value;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.expecting(formatter)
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            self.inner.visit_map(SettingsMap {
                inner: map,
                layout: self.layout,
                seen: self.seen,
                active_group: None,
            })
        }
    }

    struct SettingsMap<'a, A> {
        inner: A,
        layout: &'static RequiredSettings,
        seen: &'a mut Seen,
        active_group: Option<usize>,
    }

    impl<'de, A: MapAccess<'de>> MapAccess<'de> for SettingsMap<'_, A> {
        type Error = A::Error;

        fn next_key_seed<K: DeserializeSeed<'de>>(
            &mut self,
            seed: K,
        ) -> Result<Option<K::Value>, Self::Error> {
            self.active_group = None;
            let mut matched = None;
            let result = self.inner.next_key_seed(KeyPeekSeed {
                inner: seed,
                on_key: |key: &str| {
                    if let Some(pos) = self.layout.top.iter().position(|&k| k == key) {
                        self.seen.top |= 1u64 << pos;
                    }
                    matched = COMPLETE_MEMBERS.iter().position(|&k| k == key);
                },
            })?;
            self.active_group = matched;
            Ok(result)
        }

        fn next_value_seed<V: DeserializeSeed<'de>>(
            &mut self,
            seed: V,
        ) -> Result<V::Value, Self::Error> {
            let Some(group) = self.active_group.take() else {
                return self.inner.next_value_seed(seed);
            };
            // Reset so a repeated group key reflects its last occurrence,
            // matching map-based completeness checking.
            self.seen.groups[group] = None;
            self.inner.next_value_seed(GroupValueSeed {
                inner: seed,
                keys: &self.layout.groups[group],
                seen: &mut self.seen.groups[group],
            })
        }

        fn size_hint(&self) -> Option<usize> {
            self.inner.size_hint()
        }
    }

    struct GroupValueSeed<'a, S> {
        inner: S,
        keys: &'static [&'static str],
        seen: &'a mut Option<u64>,
    }

    impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for GroupValueSeed<'_, S> {
        type Value = S::Value;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            self.inner.deserialize(GroupDe {
                inner: deserializer,
                keys: self.keys,
                seen: self.seen,
            })
        }
    }

    struct GroupDe<'a, D> {
        inner: D,
        keys: &'static [&'static str],
        seen: &'a mut Option<u64>,
    }

    impl<'de, D: Deserializer<'de>> Deserializer<'de> for GroupDe<'_, D> {
        type Error = D::Error;

        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_any(GroupVisitor {
                inner: visitor,
                keys: self.keys,
                seen: self.seen,
            })
        }

        fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_map(GroupVisitor {
                inner: visitor,
                keys: self.keys,
                seen: self.seen,
            })
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct struct enum identifier ignored_any
        }
    }

    struct GroupVisitor<'a, V> {
        inner: V,
        keys: &'static [&'static str],
        seen: &'a mut Option<u64>,
    }

    impl<'de, V: Visitor<'de>> Visitor<'de> for GroupVisitor<'_, V> {
        type Value = V::Value;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.expecting(formatter)
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            let mut bits = 0u64;
            let value = self.inner.visit_map(GroupMap {
                inner: map,
                keys: self.keys,
                bits: &mut bits,
            })?;
            *self.seen = Some(bits);
            Ok(value)
        }
    }

    struct GroupMap<'a, A> {
        inner: A,
        keys: &'static [&'static str],
        bits: &'a mut u64,
    }

    impl<'de, A: MapAccess<'de>> MapAccess<'de> for GroupMap<'_, A> {
        type Error = A::Error;

        fn next_key_seed<K: DeserializeSeed<'de>>(
            &mut self,
            seed: K,
        ) -> Result<Option<K::Value>, Self::Error> {
            self.inner.next_key_seed(KeyPeekSeed {
                inner: seed,
                on_key: |key: &str| {
                    if let Some(pos) = self.keys.iter().position(|&k| k == key) {
                        *self.bits |= 1u64 << pos;
                    }
                },
            })
        }

        fn next_value_seed<V: DeserializeSeed<'de>>(
            &mut self,
            seed: V,
        ) -> Result<V::Value, Self::Error> {
            self.inner.next_value_seed(seed)
        }

        fn size_hint(&self) -> Option<usize> {
            self.inner.size_hint()
        }
    }

    struct KeyPeekSeed<S, F> {
        inner: S,
        on_key: F,
    }

    impl<'de, S: DeserializeSeed<'de>, F: FnMut(&str)> DeserializeSeed<'de> for KeyPeekSeed<S, F> {
        type Value = S::Value;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            self.inner.deserialize(KeyPeekDe {
                inner: deserializer,
                on_key: self.on_key,
            })
        }
    }

    struct KeyPeekDe<D, F> {
        inner: D,
        on_key: F,
    }

    impl<'de, D: Deserializer<'de>, F: FnMut(&str)> Deserializer<'de> for KeyPeekDe<D, F> {
        type Error = D::Error;

        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_any(KeyPeekVisitor {
                inner: visitor,
                on_key: self.on_key,
            })
        }

        fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_str(KeyPeekVisitor {
                inner: visitor,
                on_key: self.on_key,
            })
        }

        fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_string(KeyPeekVisitor {
                inner: visitor,
                on_key: self.on_key,
            })
        }

        fn deserialize_identifier<V: Visitor<'de>>(
            self,
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            self.inner.deserialize_identifier(KeyPeekVisitor {
                inner: visitor,
                on_key: self.on_key,
            })
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map struct enum ignored_any
        }
    }

    struct KeyPeekVisitor<V, F> {
        inner: V,
        on_key: F,
    }

    impl<'de, V: Visitor<'de>, F: FnMut(&str)> Visitor<'de> for KeyPeekVisitor<V, F> {
        type Value = V::Value;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.expecting(formatter)
        }

        fn visit_str<E: Error>(mut self, v: &str) -> Result<Self::Value, E> {
            (self.on_key)(v);
            self.inner.visit_str(v)
        }

        fn visit_borrowed_str<E: Error>(mut self, v: &'de str) -> Result<Self::Value, E> {
            (self.on_key)(v);
            self.inner.visit_borrowed_str(v)
        }

        fn visit_string<E: Error>(mut self, v: String) -> Result<Self::Value, E> {
            (self.on_key)(&v);
            self.inner.visit_string(v)
        }
    }
}

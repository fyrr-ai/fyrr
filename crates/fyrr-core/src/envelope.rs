//! The prepared envelope: durable, recoverable input written by
//! a sync worker and published only by the namespace's committer. Envelopes
//! live outside the Lance dataset directory. Lance fragment metadata is carried
//! opaquely: Lance's private fragment format is never part of this contract.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::{INPUT_TYPE_MAX_BYTES, PREFIX_MAX_BYTES, embedding_role_fits};
use crate::connector::{ContainerGrant, CursorStep, DocumentPermission, SyncKind, check_listing};
use crate::limits::{
    Json, MAX_REVISION_BYTES, check_digest, check_id, check_object_key, check_text, digest_json,
};
use crate::version::{Contract, SchemaVersion};

/// The envelope contract version written by this build.
pub const ENVELOPE_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(6, 1);

/// The version of the namespace table this build writes fragments in and
/// commits to. 2.0 holds a connector map in the `connector_map` column.
pub const TABLE_SCHEMA_VERSION: SchemaVersion = SchemaVersion::new(2, 0);

/// A prepared envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PreparedEnvelope {
    pub schema_version: SchemaVersion,
    /// Deterministic ID from [`leased_envelope_id`]; a repeated sync is a no-op.
    pub envelope_id: String,
    pub namespace: String,
    pub source_id: String,
    pub kind: SyncKind,
    /// Per-source, per-kind sequence number.
    pub sequence: u64,
    /// Rejection generation of this source and kind; part of the ID so
    /// re-fetched changes after a rejection form a new envelope.
    pub rejection_generation: u32,
    /// Connector cursors before and after the envelope's changes.
    pub cursor: CursorStep,
    /// False when the envelope leaves the cursor where it was, absent or opaque.
    pub advances_cursor: bool,
    /// The serving head the worker prepared against; `null` on a namespace
    /// without a publication.
    pub base_head: Option<BaseHead>,
    /// Written to the microsecond, always: the encoding of an envelope is as
    /// long whenever it is written.
    #[serde(serialize_with = "to_the_microsecond")]
    #[schemars(with = "DateTime<Utc>")]
    pub created_at: DateTime<Utc>,
    /// The generation of the cursor lease its worker held; part of its ID, so
    /// two workers never write the same one.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub lease_generation: u64,
    /// The envelope of its source and kind this one follows, from the cursor
    /// of its worker; none for the first. The committer applies only the
    /// envelopes that chain back from the one the cursor confirmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<String>,
    pub payload: EnvelopePayload,
}

fn to_the_microsecond<S: serde::Serializer>(
    time: &DateTime<Utc>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
}

/// The largest envelope that ends a permission read in `namespace`: no root,
/// the longest source ID and numbers, its flags as they encode longest (it
/// ends a read; it may leave the cursor), and cursors of the most bytes, each
/// escaped as JSON escapes a control character. `writer.commit.group_max_bytes` holds it, so
/// that the envelope that ends a read is never over the bound.
pub(crate) fn largest_permission_end(namespace: &str) -> PreparedEnvelope {
    use chrono::TimeZone;
    // A source ID is of characters JSON does not escape.
    let source = "a".repeat(crate::config::SOURCE_ID_MAX_BYTES);
    let cursor = "\u{1}".repeat(crate::limits::MAX_CURSOR_BYTES);
    let id = |sequence| {
        leased_envelope_id(
            namespace,
            &source,
            SyncKind::Permissions,
            sequence,
            u32::MAX,
            Some(&cursor),
            u64::MAX,
        )
    };
    let previous = Some(id(u64::MAX - 1));
    PreparedEnvelope {
        schema_version: ENVELOPE_CONTRACT_VERSION,
        envelope_id: id(u64::MAX),
        namespace: namespace.into(),
        source_id: source,
        kind: SyncKind::Permissions,
        sequence: u64::MAX,
        rejection_generation: u32::MAX,
        cursor: CursorStep {
            start: Some(cursor.clone()),
            end: cursor,
        },
        advances_cursor: false,
        base_head: Some(BaseHead {
            content_publication_id: format!("pub-{}", "f".repeat(32)),
            content_sequence: u64::MAX,
            lance_version: u64::MAX,
        }),
        created_at: Utc
            .with_ymd_and_hms(9999, 12, 31, 23, 59, 59)
            .single()
            .unwrap_or_else(|| unreachable!("a valid time")),
        lease_generation: u64::MAX,
        previous,
        payload: EnvelopePayload::Permissions(PermissionsPayload {
            complete_read: true,
            documents: Vec::new(),
            container_grants: Vec::new(),
        }),
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// The head an envelope was prepared against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BaseHead {
    pub content_publication_id: String,
    pub content_sequence: u64,
    pub lance_version: u64,
}

/// Kind-specific envelope content, tagged by `type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EnvelopePayload {
    Content(ContentPayload),
    Permissions(PermissionsPayload),
    Members(MembersPayload),
    Reconcile(ReconcilePayload),
}

/// Prepared content: per-document intent and the unreferenced Lance fragments
/// that hold the new records.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ContentPayload {
    /// Embedding model identity used for the fragments.
    pub embedding: EmbeddingIdentity,
    /// Chunk profile identity used for the fragments.
    pub chunk_profile: ChunkProfileIdentity,
    /// Version of the namespace table schema the fragments were written in.
    pub table_schema_version: SchemaVersion,
    pub documents: Vec<EnvelopeDocument>,
    pub fragments: Vec<PreparedFragment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quarantined: Vec<QuarantineEntry>,
    /// Deletes and patches of every document that matches a filter, which the
    /// committer evaluates once against the state the envelope is applied to;
    /// written by the write API only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_writes: Option<Box<FilterWrites>>,
    /// Of each multi-vector attribute the rows carry lists of, the most vectors
    /// one row carries; written by the write API only.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub longest_lists: std::collections::BTreeMap<String, u64>,
}

/// What an envelope does to the documents that match a filter. Deletes apply
/// first, then patches, then the documents of the envelope itself, which win
/// over a filter for the documents they name, except that a patch by id of a
/// document the filter deletes finds it deleted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FilterWrites {
    /// The revision and its order of the documents the filters match.
    pub source_revision: String,
    pub revision_order: i64,
    /// The documents to delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<crate::mcp::Filter>,
    /// The documents to patch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<FilterPatch>,
}

/// A patch of every document that matches `filter`. It writes attributes or
/// readers, never a text, which would need a vector of its own per document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FilterPatch {
    pub filter: crate::mcp::Filter,
    pub values: Box<DocumentPatch>,
}

/// Replacement or delete intent for one document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EnvelopeDocument {
    /// Settings used to transform this document, including a refusal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_index: Option<String>,
    pub root_id: String,
    pub intent: DocumentIntent,
    pub source_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_order: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_prior_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_revision: Option<String>,
    /// Records written for this document (0 for a delete or a patch).
    pub records: u32,
    /// What a `Patch` writes; present for that intent only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<Box<DocumentPatch>>,
    /// A condition the stored document must meet when the committer applies
    /// this intent, else it is skipped and writes nothing. A document that is
    /// not there skips a `Patch` or a `Delete` and meets it for a `Replace`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<crate::mcp::Filter>,
}

/// The values a patch writes into the stored records of a document. Every
/// column it does not name stays as stored, the vector unless the patch brings
/// one with the new text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DocumentPatch {
    /// Hashed readers that replace the document's; `null` keeps them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readers: Option<Vec<String>>,
    /// The new text of the record; `null` keeps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// The vector of the new text, which replaces the stored one; present
    /// with `text` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector: Option<Vec<f32>>,
    /// Attribute values by name; a `null` clears the attribute.
    pub attributes: serde_json::Map<String, serde_json::Value>,
}

/// What the committer does with a document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DocumentIntent {
    /// Atomically replace every record of the document.
    Replace,
    /// Remove every record of the document.
    Delete,
    /// Write the values of `patch` into the records of an existing document;
    /// a document that does not exist is skipped, never created.
    Patch,
}

/// A Lance fragment written by the worker but not yet committed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PreparedFragment {
    pub rows: u64,
    /// Data files, relative to the namespace dataset root.
    pub files: Vec<FileRef>,
    /// Lance's own fragment description. The committer refuses one that reads
    /// any file but `files`, in their order, or has a base path, a deletion file
    /// or an overlay.
    pub lance_fragment: serde_json::Value,
    /// SHA-256 of the files' digests, in order.
    pub digest: String,
}

/// A file with its size, for accounting and the mirror, and the digest of its
/// bytes as they were written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FileRef {
    pub path: String,
    pub size_bytes: u64,
    /// `sha256:<hex>`: the root of the tree over the file's 4 KiB pages
    /// ([`crate::pages`]), so that a reader can check one page as well as the
    /// whole file.
    pub digest: String,
}

/// The embedding identity bound into envelopes and publications.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EmbeddingIdentity {
    pub model: String,
    pub dimensions: u32,
    /// Digest of the model settings and text transformation (prefix,
    /// normalization) that keys the embedding cache.
    pub fingerprint: String,
    pub settings: Box<EmbeddingSettings>,
}

/// Vector-affecting settings recorded with a publication's model/dimensions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EmbeddingSettings {
    pub api_style: EmbeddingApiStyle,
    pub roles: EmbeddingRoles,
    pub send_dimensions: bool,
}

/// Fixed protocol identity recorded in persisted embedding settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum EmbeddingApiStyle {
    OpenaiCompatible,
}

/// Persisted role transformations accept future minor-version additions.
/// Configuration uses strict types at its TOML boundary.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EmbeddingRoles {
    pub document: EmbeddingRole,
    pub query: EmbeddingRole,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EmbeddingRole {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = PREFIX_MAX_BYTES), extend("x-maxUtf8Bytes" = PREFIX_MAX_BYTES))]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = INPUT_TYPE_MAX_BYTES),
        extend("x-maxUtf8Bytes" = INPUT_TYPE_MAX_BYTES)
    )]
    pub input_type: Option<String>,
}

impl EmbeddingSettings {
    /// A tuple avoids JSON object-order differences between feature graphs.
    pub fn fingerprint(&self, model: &str, dimensions: u32) -> String {
        digest_json(
            &(
                "embedding-profile-v1",
                model,
                dimensions,
                self.api_style,
                // The prefix both roles shared, which is gone: every other
                // profile keeps its fingerprint, and the vectors cached under it.
                "",
                self.roles.document.prefix.as_deref(),
                self.roles.document.input_type.as_deref(),
                self.roles.query.prefix.as_deref(),
                self.roles.query.input_type.as_deref(),
                self.send_dimensions,
                "exact-utf8",
            ),
            Json::Compact,
        )
    }
}

impl EmbeddingIdentity {
    pub fn validate_profile(&self) -> Result<(), String> {
        check_digest("embedding.fingerprint", &self.fingerprint)?;
        if self.model.is_empty()
            || self.model.len() as u64 > crate::config::MODEL_MAX_BYTES
            || self.dimensions == 0
            || u64::from(self.dimensions) > crate::config::DIMENSIONS_MAX
        {
            return Err("embedding profile invalid".into());
        }
        let settings = &self.settings;
        if [&settings.roles.document, &settings.roles.query]
            .iter()
            .any(|role| !embedding_role_fits(role.prefix.as_deref(), role.input_type.as_deref()))
        {
            return Err("embedding role invalid".into());
        }
        let expected = settings.fingerprint(&self.model, self.dimensions);
        if self.fingerprint != expected {
            return Err("embedding profile fingerprint invalid".into());
        }
        Ok(())
    }
}

/// The chunk profile identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChunkProfileIdentity {
    pub name: String,
    pub max_unit_bytes: u32,
    pub overlap_bytes: u32,
    pub digest: String,
}

/// A permission sync's per-document readers and container grants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PermissionsPayload {
    /// True on the envelope that ends a read: the read's only envelope, or its
    /// last when the read is published in parts. Only such an envelope consumes
    /// the rejection markers.
    pub complete_read: bool,
    pub documents: Vec<DocumentPermission>,
    pub container_grants: Vec<ContainerGrant>,
}

/// A membership sync's immutable principal snapshot on S3.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MembersPayload {
    /// True only on the empty envelope that ends a read replacing a rejected
    /// generation; it alone consumes the rejection markers.
    pub complete_read: bool,
    pub snapshot_id: String,
    /// Object key of the snapshot, relative to the namespace root.
    pub snapshot_object: String,
    pub snapshot_digest: String,
    pub part: u32,
    pub last: bool,
    pub principals: u64,
}

/// One part of a full-ID listing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReconcilePayload {
    pub listing_id: String,
    pub part: u32,
    pub last: bool,
    pub complete: bool,
    /// The head's content publication sequence when the listing started;
    /// derived deletes cover only documents published at or before it.
    pub watermark: u64,
    pub root_ids: Vec<String>,
}

impl PreparedEnvelope {
    /// Deterministic envelope ID derived from its header fields.
    #[must_use]
    pub fn derived_id(&self) -> String {
        leased_envelope_id(
            &self.namespace,
            &self.source_id,
            self.kind,
            self.sequence,
            self.rejection_generation,
            self.cursor.start.as_deref(),
            self.lease_generation,
        )
    }
}

impl Contract for PreparedEnvelope {
    const NAME: &'static str = "prepared-envelope";
    const VERSION: SchemaVersion = ENVELOPE_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_id("source_id", &self.source_id)?;
        if self.envelope_id != self.derived_id() {
            return Err("envelope_id does not match its derivation".into());
        }
        if let Some(previous) = &self.previous
            && chain_sequence(previous, &self.source_id, self.kind)
                .is_none_or(|sequence| sequence >= self.sequence)
        {
            return Err("previous must name an earlier envelope of this source and kind".into());
        }
        let kind = match &self.payload {
            EnvelopePayload::Content(content) => {
                content.embedding.validate_profile()?;
                check_digest(
                    "payload.chunk_profile.digest",
                    &content.chunk_profile.digest,
                )?;
                for fragment in &content.fragments {
                    check_digest("fragments[].digest", &fragment.digest)?;
                    for file in &fragment.files {
                        check_object_key("fragments[].files[].path", &file.path)?;
                        check_digest("fragments[].files[].digest", &file.digest)?;
                    }
                }
                for entry in &content.quarantined {
                    check_digest("quarantined[].root_digest", &entry.root_digest)?;
                    check_digest("quarantined[].revision_digest", &entry.revision_digest)?;
                    if !matches!(
                        entry.reason.as_str(),
                        "document_invalid"
                            | "document_oversized"
                            | "embedding_text_refused"
                            | "pre_index_failed"
                            | "pre_index_skipped"
                    ) {
                        return Err("quarantine reason invalid".into());
                    }
                }
                if let Some(writes) = &content.filter_writes {
                    check_text(
                        "filter_writes.source_revision",
                        &writes.source_revision,
                        MAX_REVISION_BYTES,
                    )?;
                    if let Some(patch) = &writes.patch {
                        if patch.values.text.is_some() || patch.values.vector.is_some() {
                            return Err("a patch by filter writes no text".into());
                        }
                        check_patch_readers(&patch.values)?;
                    }
                }
                for document in &content.documents {
                    check_id("documents[].root_id", &document.root_id)?;
                    if let Some(step) = &document.pre_index {
                        check_digest("documents[].pre_index", step)?;
                    }
                    match (document.intent, &document.source_revision) {
                        (DocumentIntent::Replace | DocumentIntent::Patch, None) => {
                            return Err("a replace or a patch needs source_revision".into());
                        }
                        (_, Some(revision)) => {
                            check_text(
                                "documents[].source_revision",
                                revision,
                                MAX_REVISION_BYTES,
                            )?;
                        }
                        (DocumentIntent::Delete, None) => {}
                    }
                    if document.intent != DocumentIntent::Replace && document.records != 0 {
                        return Err("only a replace writes records".into());
                    }
                    if (document.intent == DocumentIntent::Patch) != document.patch.is_some() {
                        return Err("a patch, and only a patch, carries patch values".into());
                    }
                    if let Some(patch) = &document.patch {
                        if patch.vector.is_some() != patch.text.is_some() {
                            return Err(
                                "a patch carries a vector with its text, and only so".into()
                            );
                        }
                        if patch
                            .vector
                            .as_ref()
                            .is_some_and(|vector| vector.iter().any(|v| !v.is_finite()))
                        {
                            return Err("patch vector contains a non-finite number".into());
                        }
                        check_patch_readers(patch)?;
                    }
                }
                SyncKind::Content
            }
            EnvelopePayload::Permissions(p) => {
                for document in &p.documents {
                    document.check_identity()?;
                }
                for grant in &p.container_grants {
                    grant.check_identity()?;
                }
                for token in p
                    .documents
                    .iter()
                    .flat_map(|d| &d.readers)
                    .chain(p.container_grants.iter().flat_map(|g| &g.readers))
                {
                    if !crate::identity::is_hashed(token, crate::identity::TOKEN_PREFIX) {
                        return Err("permission reader token must be hashed".into());
                    }
                }
                SyncKind::Permissions
            }
            EnvelopePayload::Members(members) => {
                check_id("payload.snapshot_id", &members.snapshot_id)?;
                check_object_key("payload.snapshot_object", &members.snapshot_object)?;
                check_digest("payload.snapshot_digest", &members.snapshot_digest)?;
                SyncKind::Members
            }
            EnvelopePayload::Reconcile(listing) => {
                check_listing(
                    &listing.listing_id,
                    listing.last,
                    listing.complete,
                    &listing.root_ids,
                )?;
                SyncKind::Reconcile
            }
        };
        if kind != self.kind {
            return Err("payload type does not match kind".into());
        }
        Ok(())
    }
}

fn check_patch_readers(patch: &DocumentPatch) -> Result<(), String> {
    if patch.readers.as_ref().is_some_and(|readers| {
        readers
            .iter()
            .any(|token| !crate::identity::is_hashed(token, crate::identity::TOKEN_PREFIX))
    }) {
        return Err("patch reader token must be hashed".into());
    }
    Ok(())
}

/// Where an envelope is on its chain, as its ID states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainPosition<'a> {
    pub source_id: &'a str,
    pub kind: SyncKind,
    pub sequence: u64,
    pub rejection_generation: u32,
}

/// The position that the envelope ID `id` states: none of an ID that is no
/// position, which nothing at a watermark holds. Read from the end, where each
/// part has its own length, so that a source ID may hold whatever it wants.
pub fn chain_position(id: &str) -> Option<ChainPosition<'_>> {
    let (rest, digest) = id.strip_prefix("env-")?.rsplit_once('-')?;
    let (rest, generation) = rest.rsplit_once('-')?;
    let (rest, sequence) = rest.rsplit_once('-')?;
    let (source_id, kind) = rest.rsplit_once('-')?;
    let hex = crate::limits::lowercase_hex;
    if source_id.is_empty() || !(hex(digest, 32) && hex(generation, 8) && hex(sequence, 16)) {
        return None;
    }
    Some(ChainPosition {
        source_id,
        kind: SyncKind::parse(kind)?,
        sequence: u64::from_str_radix(sequence, 16).ok()?,
        rejection_generation: u32::from_str_radix(generation, 16).ok()?,
    })
}

/// A stored link must name a bounded object on the chain being followed.
pub(crate) fn chain_sequence(id: &str, source: &str, kind: SyncKind) -> Option<u64> {
    if id.len() > crate::limits::MAX_ID_BYTES || id.contains('/') {
        return None;
    }
    let at = chain_position(id)?;
    (at.source_id == source && at.kind == kind).then_some(at.sequence)
}

/// Derives an envelope ID from the fields that identify one sync step:
/// namespace, source, kind, sequence, rejection generation and start cursor,
/// and the generation of the lease of the worker that wrote it (zero: none, as
/// for content). It spells out the position on the chain ([`chain_position`]);
/// every field is length-prefixed in the digest, so different splits never
/// collide.
pub fn leased_envelope_id(
    namespace: &str,
    source_id: &str,
    kind: SyncKind,
    sequence: u64,
    rejection_generation: u32,
    start_cursor: Option<&str>,
    lease_generation: u64,
) -> String {
    let mut hasher = Sha256::new();
    let mut part = |bytes: &[u8]| {
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    };
    part(b"fyrr.envelope.v1");
    part(namespace.as_bytes());
    part(source_id.as_bytes());
    part(kind.as_str().as_bytes());
    part(&sequence.to_le_bytes());
    part(&rejection_generation.to_le_bytes());
    match start_cursor {
        None => part(b"-"),
        Some(cursor) => {
            part(b"+");
            part(cursor.as_bytes());
        }
    }
    if lease_generation > 0 {
        part(b"lease");
        part(&lease_generation.to_le_bytes());
    }
    let mut suffix = [0; 32];
    hex::encode_to_slice(&hasher.finalize()[..16], &mut suffix)
        .unwrap_or_else(|_| unreachable!("the suffix uses 32 hexadecimal digits"));
    let suffix =
        str::from_utf8(&suffix).unwrap_or_else(|_| unreachable!("hexadecimal digits are ASCII"));
    format!(
        "env-{source_id}-{}-{sequence:016x}-{rejection_generation:08x}-{suffix}",
        kind.as_str()
    )
}

/// Immutable envelope-log rejection; a later generation consumes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RejectionMarker {
    pub schema_version: SchemaVersion,
    pub envelope_id: String,
    pub source_id: String,
    pub kind: SyncKind,
    pub sequence: u64,
    pub rejection_generation: u32,
    pub start_cursor: Option<String>,
    pub reason: String,
}
impl Contract for RejectionMarker {
    const NAME: &'static str = "envelope-rejection";
    const VERSION: SchemaVersion = ENVELOPE_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }
    fn validate(&self) -> Result<(), String> {
        check_id("envelope_id", &self.envelope_id)?;
        check_id("source_id", &self.source_id)?;
        let position = ChainPosition {
            source_id: &self.source_id,
            kind: self.kind,
            sequence: self.sequence,
            rejection_generation: self.rejection_generation,
        };
        if chain_position(&self.envelope_id) != Some(position) {
            return Err("envelope_id does not match the rejection position".into());
        }
        check_id("reason", &self.reason)
    }
}
/// Value-free diagnostic carried by an immutable envelope, never mutable state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct QuarantineEntry {
    pub root_digest: String,
    pub revision_digest: String,
    pub reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_ids_are_deterministic_and_distinct() {
        let id = leased_envelope_id("acme", "docs", SyncKind::Content, 7, 0, Some("c6"), 0);
        assert_eq!(
            id,
            leased_envelope_id("acme", "docs", SyncKind::Content, 7, 0, Some("c6"), 0)
        );
        assert!(id.starts_with("env-docs-content-0000000000000007-00000000-"));
        let variants = [
            leased_envelope_id("acme", "docs", SyncKind::Content, 7, 1, Some("c6"), 0),
            leased_envelope_id("acme", "docs", SyncKind::Content, 8, 0, Some("c6"), 0),
            leased_envelope_id("acme", "docs", SyncKind::Permissions, 7, 0, Some("c6"), 0),
            leased_envelope_id("acme", "docs", SyncKind::Content, 7, 0, None, 0),
            leased_envelope_id("acme", "docs", SyncKind::Content, 7, 0, Some(""), 0),
            leased_envelope_id("acmed", "ocs", SyncKind::Content, 7, 0, Some("c6"), 0),
        ];
        for other in variants {
            assert_ne!(id, other);
        }
    }

    #[test]
    fn an_envelope_id_states_its_position_and_no_other() {
        let kinds = [
            SyncKind::Content,
            SyncKind::Permissions,
            SyncKind::Members,
            SyncKind::Reconcile,
        ];
        // Whatever a source ID looks like, also the rest of an ID.
        let sources = [
            "docs",
            "docs-content",
            "docs-content-0000000000000001",
            "docs-content-0000000000000001-00000000",
            "content",
            "-",
            "env-docs-content-0000000000000001-00000000-00000000000000000000000000000000",
            "_api",
        ];
        let mut seen = std::collections::BTreeSet::new();
        for source in sources {
            for kind in kinds {
                for (sequence, generation) in [(0, 0), (1, 0), (0, 1), (u64::MAX, u32::MAX)] {
                    let id =
                        leased_envelope_id("acme", source, kind, sequence, generation, None, 0);
                    let position = ChainPosition {
                        source_id: source,
                        kind,
                        sequence,
                        rejection_generation: generation,
                    };
                    assert_eq!(chain_position(&id), Some(position), "{id}");
                    assert!(seen.insert(id));
                }
            }
        }
        for id in [
            "env-00000000000000000000000000000000",
            "env--content-0000000000000001-00000000-00000000000000000000000000000000",
            "env-docs-other-0000000000000001-00000000-00000000000000000000000000000000",
            "env-docs-content-000000000000001-00000000-00000000000000000000000000000000",
            "env-docs-content-000000000000000A-00000000-00000000000000000000000000000000",
            "env-docs-content-0000000000000001-0000000-00000000000000000000000000000000",
            "env-docs-content-0000000000000001-00000000-0000000000000000000000000000000",
            "env-docs-content-+000000000000001-00000000-00000000000000000000000000000000",
            "docs-content-0000000000000001-00000000-00000000000000000000000000000000",
        ] {
            assert_eq!(chain_position(id), None, "{id}");
        }
    }

    /// A recorded role is held to the bounds the configuration states (#1088).
    #[test]
    fn a_profile_role_is_bounded_as_configured() {
        let profile = |document: EmbeddingRole| {
            let settings = EmbeddingSettings {
                api_style: EmbeddingApiStyle::OpenaiCompatible,
                roles: EmbeddingRoles {
                    document,
                    query: EmbeddingRole::default(),
                },
                send_dimensions: false,
            };
            EmbeddingIdentity {
                model: "model".into(),
                dimensions: 8,
                fingerprint: settings.fingerprint("model", 8),
                settings: Box::new(settings),
            }
            .validate_profile()
        };
        let prefix = |text| EmbeddingRole {
            prefix: Some(text),
            input_type: None,
        };
        let input_type = |text| EmbeddingRole {
            prefix: None,
            input_type: Some(text),
        };
        for (limit, role) in [
            (
                PREFIX_MAX_BYTES,
                &prefix as &dyn Fn(String) -> EmbeddingRole,
            ),
            (INPUT_TYPE_MAX_BYTES, &input_type),
        ] {
            let text = |bytes: u64| "a".repeat(usize::try_from(bytes).unwrap());
            assert_eq!(profile(role(text(limit))), Ok(()), "{limit}");
            assert!(profile(role(text(limit + 1))).is_err(), "{limit}");
        }
    }
}

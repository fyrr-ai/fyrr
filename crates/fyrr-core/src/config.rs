//! The deployment configuration: one TOML file read by
//! both images, parsed into these types with unknown fields rejected, checked
//! across fields, and published as a JSON Schema generated from the types.
//!
//! Every constraint the published schema states (patterns, ranges) is also
//! enforced by [`LoadedConfig::validate`], from the same constants; a test
//! walks the generated schema and proves each constraint fails `config check`.
//!
//! Secrets are never in the file: a secret field holds `{ env = "VAR" }` and is
//! resolved from the environment only where it is used. No error, `Debug`
//! output or `config show` line contains a secret value, and errors never
//! quote values from the file.

mod api_key;
mod bounds;
mod defaults;
mod effective;
mod load;
mod secret;
mod settings;
mod storage;
mod urls;
mod validation;

pub use bounds::*;
pub(crate) use defaults::*;
pub use effective::*;
pub use load::*;
pub use secret::*;
pub use settings::Namespace;
pub use urls::*;

pub(crate) use validation::{
    namespace_settings as check_namespace, rerank_settings as check_rerank,
};

pub(crate) use api_key::valid_key_sources;
pub use api_key::{API_KEY_PREFIX, ApiKeyConfig, is_namespace_prefix};
pub use api_key::{ApiKeyRole, is_api_key_secret, prefix_allows};
pub use storage::{StorageBackend, StorageOptions};

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::LazyLock;

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::connector::check_readers;
use crate::units::{ByteSize, ConfigDuration};

/// Configuration schema revision: adding a storage backend changes the URI
/// contract beyond an optional field, so it starts a new major revision.
pub(crate) const CONFIG_SCHEMA_VERSION: crate::SchemaVersion = crate::SchemaVersion::new(6, 3);

/// The whole configuration file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(title = "fyrr configuration")]
pub struct Config {
    pub namespace: NamespaceConfig,
    pub storage: StorageConfig,
    /// Omit for keyword search only. An explicit empty table uses caller-supplied vectors.
    #[serde(
        default = "EmbeddingConfig::absent",
        skip_serializing_if = "EmbeddingConfig::is_absent"
    )]
    pub embedding: EmbeddingConfig,
    #[serde(default)]
    pub identity: IdentityConfig,
    #[serde(default)]
    pub reader: ReaderConfig,
    #[serde(default)]
    pub writer: WriterConfig,
    /// Connector sources (`[[sources]]`).
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
}

/// The namespace this deployment serves and writes: one Lance dataset. Every
/// key but `name` is the default for a namespace created from this file; an
/// existing namespace keeps the settings it was created with.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NamespaceConfig {
    /// Namespace ID: lowercase letters, digits and `-`, at most 63 bytes.
    #[schemars(regex(pattern = NAMESPACE_PATTERN))]
    pub name: String,
    /// Optional hosted reranker. Without it the reader makes no reranker calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank: Option<RerankConfig>,
    #[serde(flatten)]
    pub settings: PersistedSettings,
}

/// The settings a namespace is created with and keeps: the keys of `[namespace]`
/// that the policy artifact records, besides the reranker. A setting added here
/// is read from the file, stored, restored and validated without any other change.
/// Persisted types accept the fields a newer minor version adds, so this type
/// does not deny unknown fields; [`NamespaceConfig`] does for the file. A file
/// may leave a setting out for its default; a stored document may not
/// (`NamespaceSettings::check_complete`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PersistedSettings {
    /// Fusion weight and output bounds.
    #[serde(default)]
    pub retrieval: RetrievalConfig,
    /// Token positions in the `searchable_text` index; a `phrase` condition needs them.
    #[serde(default)]
    pub fts_positions: bool,
    /// How the full-text index of `searchable_text` cuts a text into terms: the
    /// tokenizer, the language, the stop words and the other settings of an
    /// attribute's analyzer. The index, the highlights and the excerpts of a hit
    /// all use it. Absent: the `simple` tokenizer, lowercase, tokens under 40 bytes,
    /// no stemming, stop words or folding. Fixed when the namespace is created.
    #[serde(default)]
    pub analyzer: crate::attributes::analyzer::Analyzer,
    /// RaBitQ bits per dimension of the dense vector index.
    #[serde(default = "default_dense_rq_bits")]
    #[schemars(range(min = 1, max = DENSE_RQ_BITS_MAX))]
    pub dense_rq_bits: u8,
    /// Target rows per partition of the dense vector index.
    #[serde(default = "default_dense_partition_rows")]
    #[schemars(range(min = DENSE_PARTITION_ROWS_MIN, max = DENSE_PARTITION_ROWS_MAX))]
    pub dense_partition_rows: u32,
    /// The distance the dense index and the rescoring measure, fixed for the
    /// life of the namespace: `cosine`, `squared_l2` or `dot`.
    #[serde(default)]
    pub dense_metric: DenseMetric,
    /// The element type the vectors are stored in, fixed for the life of the
    /// namespace: `f16` or `f32`.
    #[serde(default)]
    pub dense_element: DenseElement,
    /// Typed attributes declared for a new namespace: name to `string`, `int`,
    /// `float`, `bool` or `datetime`. Each is a nullable column with its own
    /// index. A request that changes the schema adds attributes and never
    /// changes or removes one.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub attributes: crate::attributes::AttributeSchema,
    /// The attributes whose indexes differ from the default (the scalar index
    /// of the attribute's type): `index = false` leaves the attribute to a scan
    /// of the table, `full_text` and `ngram` add a text index to a `string`
    /// (`full_text` also to an array of strings, one document per element),
    /// and `analyzer` sets how the full-text index cuts a text into terms. An
    /// index switched on is built by the next maintenance.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub attribute_indexes: crate::attributes::AttributeIndexes,
    /// Named vector attributes declared for a new namespace, fixed for its
    /// life: name to `dimensions` and, optionally, the `string` attribute
    /// (`from`) the writer embeds the vector from. Each is a nullable column
    /// with its own vector index. The built-in `vector` is not declared: it
    /// stays the default attribute of every namespace. Needs `write_api`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub vectors: crate::attributes::VectorAttributes,
    /// Present: the writer serves `POST /v1/namespaces/{namespace}/documents`,
    /// and a namespace created from this file or through that route takes its
    /// documents only from the API (no `[[sources]]`). The keys are the
    /// defaults of a new namespace; an existing one keeps its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_api: Option<WriteApiSettings>,
}

impl PersistedSettings {
    /// Connector documents require all five typed metadata columns.
    pub fn has_connector_columns(&self) -> bool {
        crate::attributes::missing_connector_columns(&self.attributes)
            .next()
            .is_none()
    }

    /// Files and API patches may spell out the default. Keep unknown names
    /// for validation, even if they only ask for the default.
    pub fn normalize_indexes(&mut self) {
        self.attribute_indexes.retain(|name, options| {
            !self.attributes.contains_key(name)
                || *options != crate::attributes::AttributeIndex::default()
        });
    }

    /// The settings of a file that sets none, as JSON: the names a stored
    /// document must carry. Built once.
    pub(crate) fn defaults() -> &'static serde_json::Map<String, serde_json::Value> {
        static DEFAULTS: LazyLock<serde_json::Map<String, serde_json::Value>> =
            LazyLock::new(|| {
                match serde_json::from_value::<PersistedSettings>(serde_json::json!({}))
                    .map(serde_json::to_value)
                {
                    Ok(Ok(serde_json::Value::Object(settings))) => settings,
                    _ => unreachable!("every setting has a default and serializes"),
                }
            });
        &DEFAULTS
    }

    /// The most vectors of the column `name` that `rows` rows hold in data files
    /// of `bytes`: one a row, but a row of a multi-vector attribute holds a list.
    /// How long the lists are is in no metadata, so as many as the files have
    /// room for. The files hold the other columns too, so this counts high.
    pub fn vectors_held(&self, name: &str, rows: u64, bytes: u64) -> u64 {
        match self.vectors.get(name) {
            Some(vector) if vector.multi => {
                rows.max(bytes / (u64::from(vector.dimensions) * self.dense_element.bytes()))
            }
            _ => rows,
        }
    }
}

/// How a namespace written through the HTTP API stores and shows its rows. Fixed
/// for the life of the namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WriteApiSettings {
    /// The key of a row that holds its text: embedded, full-text indexed and
    /// returned as the content of the record. It is not a typed attribute and
    /// not one of `attributes`.
    #[serde(default = "default_text_attribute")]
    pub text_attribute: String,
    /// `false`: a row is readable by the reader tokens it names, and a row
    /// that names none by nobody. `true`: every authenticated subject of the
    /// deployment reads every row, and a write that names readers is refused.
    #[serde(default)]
    pub open: bool,
}

/// Optional reranking after fusion. Each search batch runs up to four provider
/// calls at once under one deadline, without retries or redirects. The reader
/// releases its native execution slot during provider calls and reacquires
/// a slot before fetching the results.
/// Authorization is checked after connecting, immediately before emitting the
/// body. A revocation between that check and the provider receiving the bytes
/// remains possible, as with any read that returns data.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RerankConfig {
    /// What of the reranker decides results: recorded in the namespace.
    #[serde(flatten)]
    pub settings: RerankSettings,
    /// Complete HTTPS endpoint (loopback HTTP is allowed for a local provider).
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<SecretRef>,
    /// One deadline for preparation and every provider call in a search batch.
    pub deadline: ConfigDuration,
    /// Shared process-lifetime namespace cap, in millionths of a US dollar.
    /// Reservations are not refunded after dispatch, even on failure.
    pub spend_limit_microusd: u64,
    /// Operator-attested upper cost bound for any request up to 1 MiB of text.
    /// Must cover the chosen model's billing, including repeated query tokens.
    /// This amount is reserved before each dispatch; no provider invoice is trusted.
    #[schemars(range(min = 1))]
    pub max_call_cost_microusd: u64,
}

impl fmt::Debug for RerankConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            settings,
            endpoint,
            api_key,
            deadline,
            spend_limit_microusd,
            max_call_cost_microusd,
        } = self;
        f.debug_struct("RerankConfig")
            .field("settings", settings)
            .field("endpoint", &redacted_url(endpoint))
            .field("api_key", api_key)
            .field("deadline", deadline)
            .field("spend_limit_microusd", spend_limit_microusd)
            .field("max_call_cost_microusd", max_call_cost_microusd)
            .finish()
    }
}

/// What of a reranker decides results: recorded in the namespace when it is
/// created. The endpoint, credential, spend caps and deadline stay process
/// configuration ([`RerankConfig`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RerankSettings {
    pub model: String,
    /// Authorized composed documents to rerank before the request limit.
    #[schemars(range(min = 1, max = RESULT_SLOTS_MAX))]
    pub candidates: usize,
    /// Logistic population-z score blend; 1 uses raw reranker order, 0 fusion order.
    #[schemars(range(min = 0, max = 1))]
    pub weight: f64,
    /// Optional per-candidate text bound in characters: send the window with the
    /// most distinct query terms instead of the whole record. Absent sends the
    /// whole record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = RERANK_TEXT_CHARS_MIN, max = RERANK_TEXT_CHARS_MAX))]
    pub text_chars: Option<usize>,
}

/// How hybrid search combines the dense and lexical lanes of one query.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HybridFusion {
    /// Unit-L2 normalized weighted sum (with sigmoid fallback when the dense
    /// lane has fewer than 75 candidates).
    #[default]
    L2,
    /// Reciprocal rank fusion, scaled into `(0, 1]` by `(k + 1) / (k + rank)`
    /// and weighted by `dense_weight`.
    Rrf,
}

impl HybridFusion {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Retrieval policy bound into each publication's ranking identity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RetrievalConfig {
    #[schemars(range(min = 0, max = 1))]
    pub dense_weight: f64,
    /// Soft cap of documents per source; zero disables it.
    #[schemars(range(max = RESULT_SLOTS_MAX))]
    pub source_cap: usize,
    /// Total unique documents in a multi-query response.
    #[schemars(range(min = 1, max = MAX_DOCUMENTS_MAX))]
    pub max_documents: usize,
    /// How hybrid search combines the dense and lexical lanes of one query.
    #[serde(default, skip_serializing_if = "HybridFusion::is_default")]
    pub fusion: HybridFusion,
    /// Rank constant `k` for hybrid reciprocal rank fusion; default 60.
    #[serde(
        default = "default_rrf_rank_constant",
        skip_serializing_if = "is_default_rrf_rank_constant"
    )]
    #[schemars(range(min = 1))]
    pub rrf_rank_constant: u32,
}
impl Default for RetrievalConfig {
    fn default() -> Self {
        Self {
            dense_weight: 0.5,
            source_cap: 2,
            max_documents: 75,
            fusion: HybridFusion::default(),
            rrf_rank_constant: default_rrf_rank_constant(),
        }
    }
}

/// The durable truth: S3 (or S3-compatible) storage, or a local directory
/// for single-host use. The other keys configure S3 access only.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    /// Root URI, `s3://bucket[/prefix]` or `file:///absolute/path`.
    #[schemars(regex(pattern = STORAGE_URI_PATTERN))]
    pub uri: String,
    #[serde(default = "default_region")]
    pub region: String,
    /// Endpoint of an S3-compatible service; absent for AWS S3.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Allow a plain-HTTP endpoint (development only).
    #[serde(default)]
    pub allow_http: bool,
    /// Use virtual-hosted-style requests instead of path-style.
    #[serde(default)]
    pub virtual_hosted_style: bool,
    /// Static credentials; absent means the default AWS credential chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<SecretRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<SecretRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<SecretRef>,
    /// KMS key (ID, ARN or alias) that encrypts every object fyrr writes;
    /// absent, the bucket's default encryption applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = KMS_KEY_ID_PATTERN))]
    pub kms_key_id: Option<String>,
}

impl fmt::Debug for StorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            uri,
            region,
            endpoint,
            allow_http,
            virtual_hosted_style,
            access_key_id,
            secret_access_key,
            session_token,
            kms_key_id,
        } = self;
        f.debug_struct("StorageConfig")
            .field("uri", &redacted_url(uri))
            .field("region", region)
            .field("endpoint", &redacted_opt_url(endpoint))
            .field("allow_http", allow_http)
            .field("virtual_hosted_style", virtual_hosted_style)
            .field("access_key_id", access_key_id)
            .field("secret_access_key", secret_access_key)
            .field("session_token", session_token)
            .field("kms_key_id", kms_key_id)
            .finish()
    }
}

/// Embedding identity, role transformations and bounded provider access.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingConfig {
    /// Distinguish an omitted table from an explicit profile without an endpoint.
    #[serde(skip)]
    pub omitted: bool,
    /// Base URL of the OpenAI-compatible embeddings API. Empty: no provider,
    /// and a document without a vector is refused.
    #[serde(default)]
    pub endpoint: String,
    #[serde(default = "default_model")]
    #[schemars(length(min = 1, max = MODEL_MAX_BYTES), extend("x-maxUtf8Bytes" = MODEL_MAX_BYTES))]
    pub model: String,
    #[serde(default = "default_dimensions")]
    #[schemars(range(min = 1, max = DIMENSIONS_MAX))]
    pub dimensions: u32,
    /// Optional document/query transformations; exact UTF-8 is preserved.
    #[serde(default)]
    pub roles: EmbeddingRoles,
    /// Send the configured dimension as the standard API `dimensions` field.
    #[serde(default)]
    pub send_dimensions: bool,
    /// Permit live query embeddings after reader authorization (off by default).
    #[serde(default)]
    pub reader_live: bool,
    /// Writer document-vector cache directory; default
    /// `$XDG_CACHE_HOME/fyrr/writer-embeddings`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_cache: Option<String>,
    /// Required for live calls. Scope: one reader process or writer sync
    /// invocation, including retries; this is not an account-wide spending cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spend: Option<SpendConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<SecretRef>,
    #[serde(default = "default_embedding_batch")]
    #[schemars(range(min = 1, max = BATCH_SIZE_MAX))]
    pub batch_size: u32,
    #[serde(default = "default_embedding_timeout")]
    pub timeout: ConfigDuration,
}

impl fmt::Debug for EmbeddingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            omitted: _,
            endpoint,
            model,
            dimensions,
            roles,
            send_dimensions,
            reader_live,
            local_cache,
            spend,
            api_key,
            batch_size,
            timeout,
        } = self;
        f.debug_struct("EmbeddingConfig")
            .field("endpoint", &redacted_url(endpoint))
            .field("model", model)
            .field("dimensions", dimensions)
            .field("roles", roles)
            .field("send_dimensions", send_dimensions)
            .field("reader_live", reader_live)
            .field("local_cache", local_cache)
            .field("spend", spend)
            .field("api_key", api_key)
            .field("batch_size", batch_size)
            .field("timeout", timeout)
            .finish()
    }
}

impl Default for EmbeddingConfig {
    fn default() -> Self {
        Self {
            omitted: false,
            endpoint: String::new(),
            model: default_model(),
            dimensions: default_dimensions(),
            roles: EmbeddingRoles::default(),
            send_dimensions: false,
            reader_live: false,
            local_cache: None,
            spend: None,
            api_key: None,
            batch_size: default_embedding_batch(),
            timeout: default_embedding_timeout(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingRole {
    /// Added before the unchanged input text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = PREFIX_MAX_BYTES), extend("x-maxUtf8Bytes" = PREFIX_MAX_BYTES))]
    pub prefix: Option<String>,
    /// Sent as `input_type` only when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = INPUT_TYPE_MAX_BYTES),
        extend("x-maxUtf8Bytes" = INPUT_TYPE_MAX_BYTES)
    )]
    pub input_type: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingRoles {
    #[serde(default)]
    pub document: EmbeddingRole,
    #[serde(default)]
    pub query: EmbeddingRole,
}

/// Conservative reservation before every attempt, including identity probes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpendConfig {
    #[schemars(range(min = 1))]
    pub limit_microusd: u64,
    /// Upper bound on one call's cost; reserved even for an ambiguous timeout.
    #[schemars(range(min = 1))]
    pub max_call_microusd: u64,
}

/// Identity mapping and the identity artifact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IdentityConfig {
    /// 32-byte hex AEAD key, supplied only through an environment reference.
    /// Required with a `permissions = "sync"` source, a `snapshot` or
    /// `keycloak` directory, or writer administration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption_key: Option<SecretRef>,

    /// Reader tokens (`usr:<id>`, `grp:<id>`) of the configured stdio subject.
    #[serde(default)]
    pub stdio_readers: Vec<String>,
    /// Namespace HMAC key, required; only an environment reference is accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hashing_key: Option<SecretRef>,
    /// A subject with more reader tokens gets `authorization_unavailable`.
    #[serde(default = "default_max_tokens_per_user")]
    #[schemars(range(min = 1, max = MAX_TOKENS_PER_USER_MAX))]
    pub max_tokens_per_user: u32,
    /// The most the sealed SCIM state may hold, as JSON. A change that would
    /// take it over gets a 413 `tooLarge`.
    #[serde(default = "default_max_state_bytes")]
    pub max_state_bytes: ByteSize,
    /// The most a directory snapshot may hold, as it is written. A pull or a
    /// SCIM change that would take it over is refused.
    #[serde(default = "default_max_snapshot_bytes")]
    pub max_snapshot_bytes: ByteSize,
    /// The subject of the stdio transport (one process identity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdio_user: Option<String>,
    #[serde(default)]
    pub directory: DirectoryConfig,
    /// OIDC login for HTTP MCP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oidc: Option<OidcConfig>,
    /// Operator-issued bearer keys for HTTP MCP, each with its own grants
    /// (`[[identity.api_keys]]`). Only the writer reads their secrets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub api_keys: Vec<ApiKeyConfig>,
}

/// Where canonical users and groups come from.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DirectoryConfig {
    #[serde(default)]
    pub provider: DirectoryProvider,
    /// Interval for Keycloak and snapshot pulls and for the account links file.
    #[serde(default = "default_directory_interval")]
    pub sync_interval: ConfigDuration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<SecretRef>,
    /// Keycloak base URL; HTTPS except explicitly allowed loopback fixtures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    /// Optional Keycloak service-account client; credentials then reference its secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    /// Corporate domains accepted for Keycloak canonical e-mail keys.
    #[serde(default)]
    pub verified_domains: Vec<String>,
    /// A complete generic DirectorySnapshot file, read at the writer boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_file: Option<PathBuf>,
    /// JSON array of source, account and person records on the writer host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links_file: Option<PathBuf>,
    /// How far the clock of the machine that builds the `snapshot` file may
    /// run ahead of the writer's, at most 24h. A copy behind a recovery gate
    /// takes the file for a directory read after the copy only when its
    /// `built_at` is later than the latest of the copy (`copied_at`), its
    /// rights (`rights_as_of`) and the directory it carried, by more than
    /// this.
    #[serde(default = "default_max_clock_skew")]
    pub max_clock_skew: ConfigDuration,
}

impl fmt::Debug for DirectoryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            provider,
            sync_interval,
            credentials,
            endpoint,
            realm,
            issuer,
            client_id,
            verified_domains,
            snapshot_file,
            links_file,
            max_clock_skew,
        } = self;
        f.debug_struct("DirectoryConfig")
            .field("provider", provider)
            .field("sync_interval", sync_interval)
            .field("credentials", credentials)
            .field("endpoint", &redacted_opt_url(endpoint))
            .field("realm", realm)
            .field("issuer", &redacted_opt_url(issuer))
            .field("client_id", client_id)
            .field("verified_domains", verified_domains)
            .field("snapshot_file", snapshot_file)
            .field("links_file", links_file)
            .field("max_clock_skew", max_clock_skew)
            .finish()
    }
}

/// Directory provider.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum DirectoryProvider {
    Scim,
    Keycloak,
    Snapshot,
    #[default]
    None,
}

/// Access tokens whose delegated scopes are in `scp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum OidcProfile {
    Entra,
    Okta,
}

impl OidcProfile {
    /// Keep provider IDs separate from ordinary `sub` values, including while
    /// readers and writers are being reconfigured.
    pub fn subject(self, issuer: &str, id: &str) -> Option<String> {
        match self {
            Self::Entra => {
                let guid = crate::attributes::format_uuid(crate::attributes::parse_uuid(id)?);
                Some(format!("oidc-oid:{}:{issuer}{guid}", issuer.len()))
            }
            Self::Okta
                if id.starts_with("00u")
                    && id.len() == 20
                    && id.bytes().all(|b| b.is_ascii_alphanumeric()) =>
            {
                Some(format!("oidc-uid:{}:{issuer}{id}", issuer.len()))
            }
            _ => None,
        }
    }
}

/// OIDC resource-server settings for HTTP MCP.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OidcConfig {
    /// Operator-pinned key endpoint; token headers never choose a URL. With
    /// `keycloak = true` it defaults to `<issuer>/protocol/openid-connect/certs`.
    #[serde(default)]
    pub jwks_url: String,
    #[serde(default = "default_mcp_scope")]
    pub scope: String,
    /// Accept Keycloak's `JWT`/`Bearer` access-token profile. Defaults to
    /// true when the issuer is taken from a Keycloak directory.
    #[serde(default)]
    pub keycloak: bool,
    /// Accept Entra ID or Okta access tokens and identify users by oid or uid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<OidcProfile>,
    /// Bind SCIM users without explicit subjects to the profile's immutable user ID.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bind_external_id: bool,
    /// Login server advertised to clients. Defaults to issuer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_server: Option<String>,
    /// Scope advertised to clients. Defaults to scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertised_scope: Option<String>,
    /// Exact issuer. With a Keycloak directory it defaults to the directory's
    /// issuer; with a Keycloak or SCIM directory it must equal it.
    #[serde(default)]
    pub issuer: String,
    /// Required audience: the token's `aud`, a string or an array, contains it.
    pub audience: String,
}

impl fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            jwks_url,
            scope,
            keycloak,
            profile,
            bind_external_id,
            authorization_server,
            advertised_scope,
            issuer,
            audience,
        } = self;
        f.debug_struct("OidcConfig")
            .field("jwks_url", &redacted_url(jwks_url))
            .field("scope", scope)
            .field("keycloak", keycloak)
            .field("profile", profile)
            .field("bind_external_id", bind_external_id)
            .field(
                "authorization_server",
                &redacted_opt_url(authorization_server),
            )
            .field("advertised_scope", advertised_scope)
            .field("issuer", &redacted_url(issuer))
            .field("audience", audience)
            .finish()
    }
}

/// Operator-controlled HTTP boundary and bounded authorized-state retention.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    /// Append HTTP search and fetch audit lines to a private file or "stdout".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_log: Option<String>,
    /// Include search text in the dedicated audit stream.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub audit_queries: bool,
    /// Allow anonymous queries only on the configured open API namespace.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub public_read: bool,
    pub listen: String,
    #[schemars(length(min = 1, max = URL_MAX_BYTES))]
    pub public_url: String,
    /// Serve public MCP setup instructions at GET /.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub connect_page: bool,
    /// Public OAuth client ID for the connect page. Never a client secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = URL_MAX_BYTES))]
    pub oauth_client_id: Option<String>,
    /// Bearer credential of `POST /admin/refresh`; absent, the route is not served.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_credential: Option<SecretRef>,
    #[serde(default = "default_requests_per_minute")]
    #[schemars(range(min = 1))]
    pub user_requests_per_minute: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub group_requests_per_minute: Option<u32>,
    /// Address of an extra listener that serves `GET /metrics` in the
    /// Prometheus text format; absent, there is none. It has no authentication
    /// and carries no namespace name, identity, query or document text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_listen: Option<String>,
}

impl HttpConfig {
    /// Keep a reader-wide ceiling even without groups. An explicit allowance
    /// above the default must remain usable by one user, key or group.
    pub fn reader_requests_per_minute(&self) -> u32 {
        1_200
            .max(self.user_requests_per_minute)
            .max(self.group_requests_per_minute.unwrap_or(0))
    }
}

impl fmt::Debug for HttpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            listen,
            public_url,
            audit_log,
            audit_queries,
            connect_page,
            oauth_client_id,
            public_read,
            operator_credential,
            user_requests_per_minute,
            group_requests_per_minute,
            metrics_listen,
        } = self;
        f.debug_struct("HttpConfig")
            .field("listen", listen)
            .field("public_url", &redacted_url(public_url))
            .field("audit_log", &audit_log.is_some())
            .field("audit_queries", audit_queries)
            .field("connect_page", connect_page)
            .field("oauth_client_id", oauth_client_id)
            .field("public_read", public_read)
            .field("operator_credential", operator_credential)
            .field("user_requests_per_minute", user_requests_per_minute)
            .field("group_requests_per_minute", group_requests_per_minute)
            .field("metrics_listen", metrics_listen)
            .finish()
    }
}

fn redacted_url(url: &str) -> &str {
    if effective::has_sensitive_url_part(url) {
        REDACTED
    } else {
        url
    }
}

fn redacted_opt_url(url: &Option<String>) -> Option<&str> {
    url.as_deref().map(redacted_url)
}

/// Search overrides for one namespace. Unset fields follow the reader defaults.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VectorSearch {
    /// Minimum partitions to probe per segment, replacing reader.nprobes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = NPROBES_MAX))]
    pub nprobes: Option<usize>,
    /// Initial candidates for exact rescoring on the warm, unfiltered primary index.
    /// Ties may expand the pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = RESCORE_MIN, max = RESCORE_MAX))]
    pub rescore_candidates: Option<usize>,
    /// Rank partitions by cosine similarity on the warm, unfiltered primary cosine index.
    #[serde(default)]
    pub cosine_routing: bool,
}

impl Config {
    /// Overrides for the namespace being served.
    pub fn vector_search(&self) -> VectorSearch {
        self.reader
            .vector_search
            .get(&self.namespace.name)
            .copied()
            .unwrap_or_default()
    }

    /// Probe floor before query-specific routing.
    pub fn vector_nprobes(&self) -> usize {
        self.vector_search()
            .nprobes
            .or(self.reader.nprobes)
            .unwrap_or_else(default_nprobes)
    }

    /// An explicit floor or namespace tuning table pins the routing policy,
    /// even when the settings coincide with the defaults.
    pub fn automatic_vector_probes(&self) -> bool {
        self.reader.nprobes.is_none()
            && !self.reader.vector_search.contains_key(&self.namespace.name)
    }
}

/// Reader settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReaderConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpConfig>,
    /// Independent requests executing native work at once per namespace; up to twice this many are admitted and HTTP bursts wait briefly in a bounded queue. Omit for one per CPU thread, at least 8 and at most 32, or 8 with `embedding.reader_live`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = CONCURRENCY_MAX))]
    pub concurrency: Option<usize>,
    /// Maximum authorized rows inspected by one list_filters call; no partial counts.
    #[serde(default = "default_filter_rows")]
    #[schemars(range(min = 1, max = FILTER_COUNT_MAX_ROWS))]
    pub filter_count_max_rows: usize,
    /// Minimum readable IVF partitions per segment. Omit for automatic routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "usize", range(min = 1, max = NPROBES_MAX))]
    pub nprobes: Option<usize>,
    /// Exponent of the earlier stop for callers who may read part of a segment's rows:
    /// once `nprobes x (indexed rows / readable rows)^probe_widening` partitions hold
    /// as many readable rows as the rescore pool. 1 turns the earlier stop off.
    #[serde(default = "default_probe_widening")]
    #[schemars(range(min = 0, max = 1))]
    pub probe_widening: f64,
    /// Vector search settings keyed by exact namespace name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vector_search: BTreeMap<String, VectorSearch>,
    /// Local immutable-file mirror directory; default
    /// `$XDG_CACHE_HOME/fyrr/<namespace>`, else `$HOME/.cache/fyrr/<namespace>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror_path: Option<String>,
    /// Disk limit for the read-through mirror.
    #[serde(default = "default_mirror_bytes")]
    pub mirror_max_bytes: u64,
    /// Reader memory envelope for native caches, generation preparation and request headroom.
    #[serde(default = "default_reader_memory")]
    pub memory_max_bytes: ByteSize,
    /// Process-wide document deduplication limit for aggregate and list_filters.
    /// At least 4 KiB and below memory_max_bytes. Counts whole 4 KiB pages.
    #[serde(default = "default_dedup_bytes")]
    pub dedup_max_bytes: ByteSize,
    /// How often the reader reads the serving head for a new publication.
    #[serde(default = "default_version_check_interval")]
    pub version_check_interval: ConfigDuration,
    /// Optional search response budget, in bytes of the serialized MCP tool result
    /// including its structured JSON and text copies, for MCP
    /// clients that refuse large tool results. Over budget, whole hits are dropped
    /// from the end of the rank order (each query keeps at least 4 while another
    /// still has tail hits); only then do the lowest-ranked hits lose their excerpt
    /// or content. `truncated` reports both counts and the removed bytes count as
    /// `omitted_bytes`. Absent returns every selected hit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = RESPONSE_BYTES_MIN, max = RESPONSE_BYTES_MAX))]
    pub max_response_bytes: Option<usize>,
    /// Text sent to MCP clients as `instructions` in the `initialize` result.
    /// Absent sends the built-in text; an empty string sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = INSTRUCTIONS_MAX_CHARS))]
    pub instructions: Option<String>,
    /// Wire format of MCP tool results: `structured` (default) sends
    /// `structuredContent` with its JSON text copy and `outputSchema` in
    /// `tools/list`; `compact` sends concise plain text without
    /// `structuredContent` or `outputSchema`; `chatgpt` offers only `search`
    /// and `fetch`, with the arguments and results ChatGPT connectors use.
    #[serde(default)]
    pub mcp_format: McpFormat,
}

/// Wire format of MCP tool definitions and results.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum McpFormat {
    #[default]
    Structured,
    Compact,
    Chatgpt,
}

impl ReaderConfig {
    /// The requests a namespace reserves memory for when it opens. Without a
    /// configured number it does not follow the host: more CPU threads must
    /// never keep a namespace closed.
    pub fn reserved_slots(&self) -> usize {
        self.concurrency.unwrap_or_else(default_concurrency)
    }

    /// The `instructions` the reader serves: the configured text, the built-in
    /// text when absent, nothing when empty.
    pub fn served_instructions(&self) -> Option<&str> {
        match self.instructions.as_deref() {
            None => Some(crate::mcp::SERVER_INSTRUCTIONS),
            Some("") => None,
            Some(text) => Some(text),
        }
    }
}

/// The distance of the dense index. Lance's IVF_RQ index supports all three on
/// 16-bit and 32-bit float vectors. Its `_distance` is lower for a nearer row:
/// `cosine` is one minus the cosine similarity, `squared_l2` the squared
/// Euclidean distance and `dot` one minus the dot product.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DenseMetric {
    #[default]
    Cosine,
    SquaredL2,
    Dot,
}

/// The element type of a stored vector. A 16-bit float halves the vector
/// column; a 32-bit one keeps the numbers the caller sent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DenseElement {
    #[default]
    F16,
    F32,
}

impl DenseElement {
    /// Bytes of one stored element.
    pub fn bytes(self) -> u64 {
        match self {
            Self::F16 => 2,
            Self::F32 => 4,
        }
    }
}

/// Writer settings: envelopes, commit, maintenance, retention.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriterConfig {
    /// Environment references resolved from encrypted credential records by workers.
    #[serde(default)]
    pub credentials: BTreeMap<String, String>,
    /// Per-worker committed-memory ceiling (RLIMIT_DATA); virtual address reservations are unrestricted.
    #[serde(default = "default_worker_memory_max_bytes")]
    pub worker_memory_max_bytes: ByteSize,
    /// CPU threads of each writer process: its async runtime, Lance's compute
    /// runtime, the parallel-iterator pool and the full-text build workers.
    /// Absent uses every CPU of the host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub threads: Option<usize>,
    /// Deleted or revoked content leaves old versions and the mirror within it.
    #[serde(default = "default_purge_window")]
    pub purge_window: ConfigDuration,
    /// How long an API delete conditioned on a strictly older version guards against late writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_version_retention: Option<ConfigDuration>,
    /// Default per-document size limit; larger documents are quarantined.
    #[serde(default = "default_document_max_bytes")]
    pub document_max_bytes: ByteSize,
    #[serde(default)]
    pub commit: CommitConfig,
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    #[serde(default)]
    pub serve: WriterServeConfig,
}

impl WriterConfig {
    /// Bytes of a connector batch, of a part of a permission read and of the body of a
    /// write request, never more than a publication group holds.
    pub fn envelope_max_bytes(&self) -> ByteSize {
        ByteSize::bytes(crate::limits::MAX_ENVELOPE_BYTES).min(self.commit.group_max_bytes)
    }
}

/// Commit groups.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CommitConfig {
    #[serde(default = "default_group_max_bytes")]
    pub group_max_bytes: ByteSize,
    /// `fyrr writer serve` closes a group after this long.
    #[serde(default = "default_coalescing_timer")]
    pub coalescing_timer: ConfigDuration,
}

/// Maintenance in bounded steps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    #[serde(default = "default_step_max_duration")]
    pub step_max_duration: ConfigDuration,
}

/// The optional standing writer service.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriterServeConfig {
    /// Run the committer role; switch off to keep batch `commit` jobs.
    #[serde(default = "default_true")]
    pub committer: bool,
    /// Run `fyrr writer maintain` when the served version has work for it
    /// (needs the committer role); switch off to schedule it yourself.
    #[serde(default = "default_true")]
    pub maintenance: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin: Option<WriterAdminConfig>,
    /// Reserve this namespace for private notes over MCP on the writer listener.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<NotesConfig>,
    /// Address of an extra listener that serves `GET /metrics` in the
    /// Prometheus text format; absent, there is none. It has no authentication
    /// and carries no namespace name, identity, query or document text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_listen: Option<String>,
}

/// Slots and UTF-8 bytes per private note.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct NotesConfig {
    #[schemars(range(min = 1, max = 16384))]
    pub max_bytes: u16,
    #[schemars(range(min = 1))]
    pub max_notes: u16,
}

/// Optional writer administration; production uses a TLS-terminating proxy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriterAdminConfig {
    pub listen: String,
    pub operator_token: SecretRef,
    /// Required for non-loopback listeners, which must sit behind a TLS proxy.
    #[serde(default)]
    pub tls_terminated: bool,
}

/// Transform or refuse the text of one document before indexing.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PreIndex {
    /// Complete HTTPS URL, without credentials, query or fragment.
    pub endpoint: String,
    /// Change this when the service changes its rules.
    pub version: String,
    /// Deadline per document, from 1 ms to 30 s.
    pub timeout: ConfigDuration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<SecretRef>,
}

impl fmt::Debug for PreIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PreIndex(<redacted>)")
    }
}

impl PreIndex {
    pub fn fingerprint(&self) -> String {
        crate::limits::digest_json(self, crate::limits::Json::Compact)
    }
}

/// One connector source (`[[sources]]`).
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Source ID, stable for the life of the source. `container`, `grp` and
    /// `usr` are reserved.
    #[schemars(
        regex(pattern = SOURCE_ID_PATTERN),
        extend("not" = { "enum": RESERVED_SOURCE_IDS })
    )]
    pub id: String,
    /// Connector provider name, e.g. `local-files`.
    #[serde(rename = "type")]
    #[schemars(regex(pattern = PROVIDER_PATTERN))]
    pub provider: String,
    /// `sync` maps the source's permissions; `fixed` uses `readers`.
    #[serde(default)]
    pub permissions: PermissionsMode,
    /// Reader tokens (`usr:<id>`, `grp:<id>`) of a fixed connection.
    #[serde(default)]
    pub readers: Vec<String>,
    #[serde(default)]
    pub intervals: SourceIntervals,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_error: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub retention_days: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_index: Option<PreIndex>,
    /// Sync scope; validated by the provider's schema.
    #[serde(default, deserialize_with = "deserialize_opaque_table")]
    pub scope: Map<String, Value>,
    /// Provider connection settings; secrets as `{ env = "VAR" }`.
    #[serde(default, deserialize_with = "deserialize_opaque_table")]
    pub settings: Map<String, Value>,
}

impl fmt::Debug for SourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceConfig")
            .field("id", &self.id)
            .field("provider", &self.provider)
            .field("permissions", &self.permissions)
            .field("readers", &self.readers)
            .field("intervals", &self.intervals)
            .field("row_error", &self.row_error)
            .field("retention_days", &self.retention_days)
            .field("pre_index", &self.pre_index.is_some())
            .field("scope", &"<redacted>")
            .field("settings", &"<redacted>")
            .finish()
    }
}

fn deserialize_opaque_table<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Map<String, Value>, D::Error> {
    let table = Map::<String, Value>::deserialize(deserializer)?;
    if table.values().any(contains_null) {
        return Err(serde::de::Error::custom(
            "opaque provider tables cannot hold null, NaN or infinite numbers",
        ));
    }
    Ok(table)
}

fn contains_null(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Array(values) => values.iter().any(contains_null),
        Value::Object(table) => table.values().any(contains_null),
        _ => false,
    }
}

/// Permissions mode of a connection.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum PermissionsMode {
    #[default]
    Sync,
    Fixed,
}

/// When each of a source's syncs is due.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceIntervals {
    #[serde(default = "default_content_interval")]
    pub content: ConfigDuration,
    /// Required for `sync` permissions, absent for `fixed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<ConfigDuration>,
    /// Membership snapshot interval; absent for `fixed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub members: Option<ConfigDuration>,
    /// Full-ID listing interval.
    #[serde(default = "default_reconcile_interval")]
    pub reconcile: ConfigDuration,
}

#[cfg(test)]
mod tests;

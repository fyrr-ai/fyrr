use super::*;
use crate::limits::{Json, VERSION_GRACE, json_len};

impl LoadedConfig {
    /// Cross-field validation. Errors make the file unusable.
    pub fn validate(&self) -> Vec<Issue> {
        let config = &self.config;
        let mut issues = Vec::new();
        let mut error = |path: &str, message: String| issues.push(Issue::error(path, message));
        rerank(config, &mut error);
        identity_keys(config, &mut error);
        api_key::validate(config, &mut error);
        identity_urls_and_http(config, &mut error);
        let namespace_valid = is_namespace_name(&config.namespace.name);
        patterns(config, namespace_valid, &mut error);
        namespace_settings(
            &config.namespace.settings,
            config.embedding.dimensions,
            &mut error,
        );
        embedding(config, &mut error);
        ranges(config, &mut error);
        storage(config, &mut error);
        storage::validate(config, &self.raw, &mut error);
        embedding_endpoint(config, &mut error);
        write_api_keys(&self.raw, &mut error);
        reader(config, &mut error);
        writer_bounds(config, namespace_valid, &mut error);
        positive_intervals(config, &mut error);
        administration(config, &mut error);
        metrics(config, &mut error);
        directory(config, &mut error);
        writer_credentials(config, &mut error);
        sources(config, &mut error);
        if config.namespace.settings.write_api.is_some() && !config.sources.is_empty() {
            error(
                "namespace.write_api",
                "a namespace written through the API takes no [[sources]]".into(),
            );
        }
        for (index, source) in config.sources.iter().enumerate() {
            if source.permissions == PermissionsMode::Fixed {
                issues.push(Issue::warning(
                    format!("sources[{index}].permissions"),
                    "fixed connection: every listed reader may read every document; the operator owns the over-sharing risk",
                ));
            }
        }
        issues
    }
}

fn rerank(config: &Config, error: &mut impl FnMut(&str, String)) {
    if let Some(rerank) = &config.namespace.rerank {
        if secure_url(&rerank.endpoint).is_none() || rerank.endpoint.len() as u64 > URL_MAX_BYTES {
            error(
                "namespace.rerank.endpoint",
                "requires HTTPS or loopback HTTP without credentials, query or fragment".into(),
            );
        }
        rerank_settings(&rerank.settings, error);
        if !(std::time::Duration::from_millis(1)..=std::time::Duration::from_secs(300))
            .contains(&rerank.deadline.as_duration())
        {
            error(
                "namespace.rerank.deadline",
                "must be between 1ms and 300s".into(),
            );
        }
        if rerank.max_call_cost_microusd == 0 {
            error(
                "namespace.rerank.max_call_cost_microusd",
                "must be positive".into(),
            );
        }
    }
}

/// What a namespace records of its reranker.
pub(crate) fn rerank_settings(rerank: &RerankSettings, error: &mut impl FnMut(&str, String)) {
    if rerank.model.trim().is_empty() || rerank.model.len() > 256 {
        error("namespace.rerank.model", "must contain 1–256 bytes".into());
    }
    if let Some(message) = range_issue(rerank.candidates as u64, 1, RESULT_SLOTS_MAX) {
        error("namespace.rerank.candidates", message);
    }
    if !rerank.weight.is_finite() || !(0.0..=1.0).contains(&rerank.weight) {
        error("namespace.rerank.weight", "must be between 0 and 1".into());
    }
    if let Some(chars) = rerank.text_chars
        && let Some(message) =
            range_issue(chars as u64, RERANK_TEXT_CHARS_MIN, RERANK_TEXT_CHARS_MAX)
    {
        error("namespace.rerank.text_chars", message);
    }
}

fn identity_keys(config: &Config, error: &mut impl FnMut(&str, String)) {
    let identity = &config.identity;
    if identity.hashing_key.is_none() {
        error(
            "identity.hashing_key",
            "required: reader tokens and subjects are stored only as HMACs under this key".into(),
        );
    }
    if identity.directory.max_clock_skew.as_duration() > MAX_CLOCK_SKEW {
        error(
            "identity.directory.max_clock_skew",
            "must be at most 24h".into(),
        );
    }
    if let Err(message) = check_readers("stdio_readers", &identity.stdio_readers) {
        error("identity.stdio_readers", message);
    }
    if identity.encryption_key.is_some() {
        return;
    }
    if let Some(index) = config
        .sources
        .iter()
        .position(|source| source.permissions == PermissionsMode::Sync)
    {
        error(
            "identity.encryption_key",
            format!(
                "required by sources[{index}]: permissions = \"sync\" stores encrypted member snapshots"
            ),
        );
    }
    if identity.directory.provider == DirectoryProvider::Snapshot {
        error(
            "identity.encryption_key",
            "required for directory snapshots, which are stored encrypted".into(),
        );
    }
}

/// The most a snapshot file's builder's clock is taken to run ahead.
const MAX_CLOCK_SKEW: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

fn valid_scope(scope: &str) -> bool {
    (1..=256).contains(&scope.len())
        && scope
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":._-/".contains(&b))
}

fn identity_urls_and_http(config: &Config, error: &mut impl FnMut(&str, String)) {
    if let Some(oidc) = &config.identity.oidc {
        if oidc.profile.is_some() && oidc.keycloak {
            error(
                "identity.oidc.profile",
                "cannot be combined with keycloak = true".into(),
            );
        }
        if oidc.bind_external_id
            && (oidc.profile.is_none()
                || config.identity.directory.provider != DirectoryProvider::Scim)
        {
            error(
                "identity.oidc.bind_external_id",
                "requires a SCIM directory and an entra or okta profile".into(),
            );
        }
        if oidc
            .authorization_server
            .as_ref()
            .is_some_and(|url| url.len() as u64 > URL_MAX_BYTES || secure_url(url).is_none())
        {
            error(
                "identity.oidc.authorization_server",
                "requires HTTPS or loopback HTTP without credentials, query or fragment".into(),
            );
        }
        if oidc
            .advertised_scope
            .as_ref()
            .is_some_and(|s| !valid_scope(s))
        {
            error(
                "identity.oidc.advertised_scope",
                "requires one scope of 1 to 256 bytes".into(),
            );
        }
        if oidc.issuer.is_empty() {
            error(
                "identity.oidc.issuer",
                "required unless identity.directory.provider = \"keycloak\" supplies it".into(),
            );
        }
        if oidc.jwks_url.is_empty() {
            error(
                "identity.oidc.jwks_url",
                "required unless keycloak = true derives it from the issuer".into(),
            );
        }
        if [&oidc.issuer, &oidc.jwks_url]
            .iter()
            .any(|value| !value.is_empty() && secure_url(value).is_none())
        {
            error(
                "identity.oidc",
                "requires HTTPS or loopback HTTP URLs without credentials, query or fragment"
                    .into(),
            );
        }
        if let Some(directory) = config.identity.directory.subject_issuer()
            && !oidc.issuer.is_empty()
            && oidc.issuer != directory
        {
            error(
                "identity.oidc.issuer",
                "differs from the directory issuer (identity.directory.issuer, or <endpoint>/realms/<realm> for Keycloak), which binds every subject: no token would be admitted".into(),
            );
        }
    }
    let directory = &config.identity.directory;
    let keycloak = directory.provider == DirectoryProvider::Keycloak;
    for (path, value) in [
        ("identity.directory.endpoint", directory.endpoint.as_deref()),
        (
            "identity.directory.issuer",
            directory.issuer.as_deref().filter(|_| keycloak),
        ),
    ] {
        if value.is_some_and(|url| secure_url(url).is_none()) {
            error(
                path,
                "requires HTTPS or loopback HTTP URL without credentials, query or fragment".into(),
            );
        }
    }
    if let Some(http) = &config.reader.http {
        if http
            .audit_log
            .as_ref()
            .is_some_and(|p| p.trim().is_empty() || p.contains('\0'))
        {
            error(
                "reader.http.audit_log",
                "requires a file path or stdout".into(),
            );
        }
        if secure_url(&http.public_url).is_none_or(|url| url.path() != "/mcp") {
            error(
                "reader.http.public_url",
                "requires a secure /mcp URL".into(),
            );
        }
        if http.oauth_client_id.as_ref().is_some_and(|id| {
            id.trim().is_empty() || id.len() as u64 > URL_MAX_BYTES || id.contains(char::is_control)
        }) {
            error(
                "reader.http.oauth_client_id",
                format!(
                    "requires 1 to {URL_MAX_BYTES} bytes of nonblank text without control characters"
                ),
            );
        }
        if http.listen.parse::<std::net::SocketAddr>().is_err()
            || http.public_url.is_empty()
            || http.public_url.len() as u64 > URL_MAX_BYTES
            || http.user_requests_per_minute == 0
            || http.group_requests_per_minute == Some(0)
        {
            error("reader.http", "invalid bounded HTTP configuration".into());
        }
        if let Some(oidc) = &config.identity.oidc
            && (oidc.jwks_url.is_empty()
                || oidc.jwks_url.len() as u64 > URL_MAX_BYTES
                || !valid_scope(&oidc.scope)
                || oidc.issuer.len() as u64 > URL_MAX_BYTES
                || oidc.audience.is_empty()
                || oidc.audience.len() as u64 > URL_MAX_BYTES)
        {
            error(
                "identity.oidc",
                "HTTP requires pinned JWKS, audience, scope and issuer-scoped subject".into(),
            );
        }
    }
}

fn patterns(config: &Config, namespace_valid: bool, error: &mut impl FnMut(&str, String)) {
    for (index, source) in config.sources.iter().enumerate() {
        if RESERVED_SOURCE_IDS.contains(&source.id.as_str()) {
            error(
                &format!("sources[{index}].id"),
                format!("`{}` is reserved", source.id),
            );
        }
    }
    // The schema's patterns and ranges (same constants as the attributes).
    let mut check = |path: &str, pattern: &str| {
        error(path, format!("does not match the pattern {pattern}"));
    };
    if !namespace_valid {
        check("namespace.name", NAMESPACE_PATTERN);
    }
    if let Some(key) = &config.storage.kms_key_id
        && !is_kms_key_id(key)
    {
        check("storage.kms_key_id", KMS_KEY_ID_PATTERN);
    }
    for (index, source) in config.sources.iter().enumerate() {
        if !is_source_id(&source.id) {
            check(&format!("sources[{index}].id"), SOURCE_ID_PATTERN);
        }
        if !is_provider_name(&source.provider) {
            check(&format!("sources[{index}].type"), PROVIDER_PATTERN);
        }
    }
}

/// What a namespace is created with: the same bounds for a configuration file
/// and for the settings a policy artifact records.
pub(crate) fn namespace_settings(
    namespace: &PersistedSettings,
    embedding_dimensions: u32,
    error: &mut impl FnMut(&str, String),
) {
    dense_weight(namespace, error);
    namespace_ranges(namespace, error);
    if !namespace.analyzer.is_valid() {
        error(
            "namespace.analyzer",
            "a setting is out of its bounds, or is one its tokenizer ignores".into(),
        );
    } else if namespace.analyzer.tokenizer == crate::attributes::analyzer::Tokenizer::Ngram {
        error(
            "namespace.analyzer",
            "the ngram tokenizer is not offered for the text: attributes inherit it, its index holds no positions for a phrase, and an excerpt would match every sentence".into(),
        );
    }
    if let Err(code) = crate::attributes::check_schema(&namespace.attributes) {
        error("namespace.attributes", code.to_string());
    } else if let Err(code) =
        crate::attributes::check_indexes(&namespace.attributes, &namespace.attribute_indexes)
    {
        error("namespace.attribute_indexes", code.to_string());
    }
    if !namespace.vectors.is_empty() {
        if namespace.write_api.is_none() {
            error(
                "namespace.vectors",
                "vector attributes are written through the write API".into(),
            );
        } else if let Err(code) = crate::attributes::check_vectors(
            &namespace.attributes,
            &namespace.vectors,
            embedding_dimensions,
            namespace.dense_metric,
        ) {
            error("namespace.vectors", code.to_string());
        }
    }
    if namespace.write_api.is_none() {
        for name in crate::attributes::missing_connector_columns(&namespace.attributes) {
            error(
                "namespace.attributes",
                format!("the connector column {name} is missing or has another type"),
            );
        }
    }
    if let Some(api) = &namespace.write_api {
        if let Err(code) = crate::attributes::check_name(&api.text_attribute) {
            error("namespace.write_api.text_attribute", code.to_string());
        } else if namespace.attributes.contains_key(&api.text_attribute)
            || namespace.vectors.contains_key(&api.text_attribute)
        {
            error(
                "namespace.write_api.text_attribute",
                "is also declared in namespace.attributes or namespace.vectors".into(),
            );
        }
    }
}

fn dense_weight(namespace: &PersistedSettings, error: &mut impl FnMut(&str, String)) {
    if !namespace.retrieval.dense_weight.is_finite()
        || !(0.0..=1.0).contains(&namespace.retrieval.dense_weight)
    {
        error(
            "namespace.retrieval.dense_weight",
            "must be between 0 and 1".into(),
        );
    }
}

fn embedding(config: &Config, error: &mut impl FnMut(&str, String)) {
    if config.embedding.timeout.as_duration().is_zero() {
        error(
            "embedding.timeout",
            "embedding_configuration_invalid".into(),
        );
    }
    if config.embedding.reader_live && config.embedding.spend.is_none() {
        error("embedding.spend", "embedding_spend_limit_required".into());
    }
    if let Some(spend) = &config.embedding.spend
        && (spend.limit_microusd == 0
            || spend.max_call_microusd == 0
            || spend.max_call_microusd > spend.limit_microusd)
    {
        error(
            "embedding.spend",
            "embedding_spend_configuration_invalid".into(),
        );
    }
    for (role, transform) in [
        ("document", &config.embedding.roles.document),
        ("query", &config.embedding.roles.query),
    ] {
        if !embedding_role_fits(transform.prefix.as_deref(), transform.input_type.as_deref()) {
            error(
                &format!("embedding.roles.{role}"),
                "invalid role transformation".into(),
            );
        }
    }
    if config.embedding.model.is_empty() || config.embedding.model.len() as u64 > MODEL_MAX_BYTES {
        error(
            "embedding.model",
            format!("must contain 1–{MODEL_MAX_BYTES} UTF-8 bytes"),
        );
    }
}

fn namespace_ranges(namespace: &PersistedSettings, error: &mut impl FnMut(&str, String)) {
    let ranges = [
        (
            "namespace.retrieval.source_cap",
            namespace.retrieval.source_cap as u64,
            0,
            RESULT_SLOTS_MAX,
        ),
        (
            "namespace.retrieval.max_documents",
            namespace.retrieval.max_documents as u64,
            1,
            MAX_DOCUMENTS_MAX,
        ),
        (
            "namespace.retrieval.rrf_rank_constant",
            u64::from(namespace.retrieval.rrf_rank_constant),
            1,
            u64::from(u32::MAX),
        ),
        (
            "namespace.dense_rq_bits",
            u64::from(namespace.dense_rq_bits),
            1,
            DENSE_RQ_BITS_MAX,
        ),
        (
            "namespace.dense_partition_rows",
            u64::from(namespace.dense_partition_rows),
            DENSE_PARTITION_ROWS_MIN,
            DENSE_PARTITION_ROWS_MAX,
        ),
    ];
    for (path, value, min, max) in ranges {
        if let Some(message) = range_issue(value, min, max) {
            error(path, message);
        }
    }
}

fn ranges(config: &Config, error: &mut impl FnMut(&str, String)) {
    let ranges = [
        (
            "embedding.dimensions",
            u64::from(config.embedding.dimensions),
            1,
            DIMENSIONS_MAX,
        ),
        (
            "embedding.batch_size",
            u64::from(config.embedding.batch_size),
            1,
            BATCH_SIZE_MAX,
        ),
        (
            "identity.max_tokens_per_user",
            u64::from(config.identity.max_tokens_per_user),
            1,
            MAX_TOKENS_PER_USER_MAX,
        ),
        (
            "identity.max_state_bytes",
            config.identity.max_state_bytes.as_u64(),
            crate::directory::MIN_DIRECTORY_BYTES,
            crate::directory::MAX_DIRECTORY_BYTES,
        ),
        (
            "identity.max_snapshot_bytes",
            config.identity.max_snapshot_bytes.as_u64(),
            crate::directory::MIN_DIRECTORY_BYTES,
            crate::directory::MAX_DIRECTORY_BYTES,
        ),
    ];
    for (path, value, min, max) in ranges {
        if let Some(message) = range_issue(value, min, max) {
            error(path, message);
        }
    }
    for (index, source) in config.sources.iter().enumerate() {
        if let Some(days) = source.retention_days
            && let Some(message) = range_issue(u64::from(days), 1, u64::MAX)
        {
            error(&format!("sources[{index}].retention_days"), message);
        }
    }
}

fn storage(config: &Config, error: &mut impl FnMut(&str, String)) {
    let storage = &config.storage;
    if let Some(endpoint) = &storage.endpoint {
        let url = if endpoint.len() as u64 <= URL_MAX_BYTES {
            http_endpoint(endpoint)
        } else {
            None
        };
        match url {
            Some(url) if url.scheme() == "http" && !storage.allow_http => error(
                "storage.endpoint",
                "a plain-HTTP endpoint needs storage.allow_http = true".into(),
            ),
            None => error(
                "storage.endpoint",
                format!(
                    "must be an http:// or https:// URL of at most {URL_MAX_BYTES} bytes with a host, without credentials, query or fragment"
                ),
            ),
            Some(_) => (),
        }
    }
    if storage.access_key_id.is_some() != storage.secret_access_key.is_some() {
        error(
            "storage.access_key_id",
            "set access_key_id and secret_access_key together, or neither".into(),
        );
    }
    if storage.session_token.is_some() && storage.access_key_id.is_none() {
        error(
            "storage.session_token",
            "needs access_key_id and secret_access_key".into(),
        );
    }
}

fn embedding_endpoint(config: &Config, error: &mut impl FnMut(&str, String)) {
    let endpoint = &config.embedding.endpoint;
    if !endpoint.is_empty() && http_endpoint(endpoint).is_none() {
        error(
            "embedding.endpoint",
            "must be an http:// or https:// URL with a host, without credentials, query or fragment"
                .into(),
        );
    }
}

/// `[namespace.write_api]` names only the keys this build declares. Its
/// persisted type takes the fields a newer minor version adds, so the file is
/// checked against the declared keys, as the HTTP route checks a request.
fn write_api_keys(raw: &toml::Table, error: &mut impl FnMut(&str, String)) {
    let Some(table) = raw
        .get("namespace")
        .and_then(|namespace| namespace.get("write_api"))
        .and_then(toml::Value::as_table)
    else {
        return;
    };
    for (key, value) in table {
        let request = serde_json::json!({ "write_api": { key: value } });
        if !crate::publication::NamespaceSettings::names_only_settings(&request) {
            error(
                &format!("namespace.write_api.{key}"),
                format!("unknown field `{key}`"),
            );
        }
    }
}

fn reader(config: &Config, error: &mut impl FnMut(&str, String)) {
    let reader = &config.reader;
    for (path, value, max) in [
        (
            "reader.concurrency",
            reader.reserved_slots(),
            CONCURRENCY_MAX,
        ),
        (
            "reader.filter_count_max_rows",
            reader.filter_count_max_rows,
            FILTER_COUNT_MAX_ROWS,
        ),
        (
            "reader.nprobes",
            reader.nprobes.unwrap_or_else(default_nprobes),
            NPROBES_MAX,
        ),
    ] {
        if let Some(message) = range_issue(value as u64, 1, max) {
            error(path, message);
        }
    }
    if !reader.probe_widening.is_finite() || !(0.0..=1.0).contains(&reader.probe_widening) {
        error("reader.probe_widening", "must be between 0 and 1".into());
    }
    for (name, tuning) in &reader.vector_search {
        if !is_namespace_name(name) {
            error(
                "reader.vector_search",
                "each key must be a namespace name".into(),
            );
            continue;
        }
        for (field, value, min, max) in [
            ("nprobes", tuning.nprobes, 1, NPROBES_MAX),
            (
                "rescore_candidates",
                tuning.rescore_candidates,
                RESCORE_MIN,
                RESCORE_MAX,
            ),
        ] {
            if let Some(message) = value.and_then(|v| range_issue(v as u64, min, max)) {
                error(&format!("reader.vector_search.{name}.{field}"), message);
            }
        }
    }
    if reader.mirror_path.as_deref().is_some_and(str::is_empty) {
        error(
            "reader.mirror_path",
            "must name a directory; leave it out for the default".into(),
        );
    }
    if let Some(bytes) = reader.max_response_bytes
        && let Some(message) = range_issue(bytes as u64, RESPONSE_BYTES_MIN, RESPONSE_BYTES_MAX)
    {
        error("reader.max_response_bytes", message);
    }
    if reader
        .instructions
        .as_ref()
        .is_some_and(|text| text.chars().count() as u64 > INSTRUCTIONS_MAX_CHARS)
    {
        error(
            "reader.instructions",
            format!("must contain at most {INSTRUCTIONS_MAX_CHARS} characters"),
        );
    }
    if config.reader.memory_max_bytes <= READER_MEMORY_HEADROOM {
        error(
            "reader.memory_max_bytes",
            format!("must exceed {READER_MEMORY_HEADROOM}"),
        );
    }
    if config.reader.dedup_max_bytes < READER_MEMORY_PAGE
        || config.reader.dedup_max_bytes >= config.reader.memory_max_bytes
    {
        error(
            "reader.dedup_max_bytes",
            format!("must be at least {READER_MEMORY_PAGE} and less than reader.memory_max_bytes"),
        );
    }
}

fn writer_bounds(config: &Config, namespace_valid: bool, error: &mut impl FnMut(&str, String)) {
    static EMPTY_NAMESPACE_END_BYTES: LazyLock<u64> = LazyLock::new(|| {
        json_len(&crate::envelope::largest_permission_end(""), Json::Contract) as u64
    });
    let writer = &config.writer;
    if writer.purge_window.as_duration() <= VERSION_GRACE {
        error(
            "writer.purge_window",
            "must exceed 1h, the time a version stays after it stopped serving".into(),
        );
    }
    if writer.threads == Some(0) {
        error("writer.threads", "must be at least 1".into());
    }
    if writer.worker_memory_max_bytes.as_u64() == 0
        || writer.worker_memory_max_bytes.as_u64() > i64::MAX as u64
    {
        error(
            "writer.worker_memory_max_bytes",
            "must be between 1B and 9223372036854775807B".into(),
        );
    }
    let namespace = &config.namespace.name;
    // The namespace occurs once as JSON text; it also affects the ID's hash,
    // whose encoded width is fixed. Valid names never need JSON escapes.
    let escaped_bytes = if namespace_valid {
        namespace.len()
    } else {
        json_len(namespace, Json::Compact) - 2
    };
    let end = *EMPTY_NAMESPACE_END_BYTES + escaped_bytes as u64;
    if writer.commit.group_max_bytes.as_u64() < end {
        error(
            "writer.commit.group_max_bytes",
            format!(
                "must hold the envelope that ends a permission read with the largest cursors: {end}B"
            ),
        );
    }
    if writer.document_max_bytes >= writer.envelope_max_bytes() {
        error(
            "writer.document_max_bytes",
            "must be below 256MiB and writer.commit.group_max_bytes: a document never spans envelopes".into(),
        );
    }
}

fn positive_intervals(config: &Config, error: &mut impl FnMut(&str, String)) {
    let writer = &config.writer;
    for (path, value) in [
        (
            "writer.commit.coalescing_timer",
            writer.commit.coalescing_timer,
        ),
        (
            "writer.maintenance.step_max_duration",
            writer.maintenance.step_max_duration,
        ),
        (
            "reader.version_check_interval",
            config.reader.version_check_interval,
        ),
        (
            "identity.directory.sync_interval",
            config.identity.directory.sync_interval,
        ),
    ] {
        if value.as_millis() == 0 {
            error(path, "must be greater than zero".into());
        }
    }
}

fn metrics(config: &Config, error: &mut impl FnMut(&str, String)) {
    for (path, address) in [
        (
            "reader.http.metrics_listen",
            config
                .reader
                .http
                .as_ref()
                .and_then(|http| http.metrics_listen.as_deref()),
        ),
        (
            "writer.serve.metrics_listen",
            config.writer.serve.metrics_listen.as_deref(),
        ),
    ] {
        if address.is_some_and(|address| address.parse::<std::net::SocketAddr>().is_err()) {
            error(path, "must be an IP socket address".into());
        }
    }
}

fn administration(config: &Config, error: &mut impl FnMut(&str, String)) {
    let writer = &config.writer;
    if let Some(notes) = &writer.serve.notes {
        if writer.serve.admin.is_none()
            || !writer.serve.committer
            || config
                .namespace
                .settings
                .write_api
                .as_ref()
                .is_none_or(|api| api.open || api.text_attribute != "text")
        {
            error("writer.serve.notes", "requires writer.serve.admin, a committer and a private namespace.write_api with text_attribute = 'text'".into());
        }
        if !(1..=16_384).contains(&notes.max_bytes) || notes.max_notes == 0 {
            error(
                "writer.serve.notes",
                "max_bytes must be 1..16384 and max_notes must be positive".into(),
            );
        }
    }
    if let Some(admin) = &writer.serve.admin {
        match admin.listen.parse::<std::net::SocketAddr>() {
            Ok(address) if address.ip().is_loopback() || admin.tls_terminated => {}
            Ok(_) => error(
                "writer.serve.admin.tls_terminated",
                "a non-loopback listener requires a TLS-terminating proxy".into(),
            ),
            Err(_) => error(
                "writer.serve.admin.listen",
                "must be an IP socket address".into(),
            ),
        }
        if config.identity.encryption_key.is_none() {
            error(
                "identity.encryption_key",
                "required for persisted identity inputs and writer administration".into(),
            );
        }
        if config.identity.directory.provider == DirectoryProvider::Scim
            && config.identity.directory.credentials.is_none()
        {
            error(
                "identity.directory.credentials",
                "SCIM requires a separate provider credential".into(),
            );
        }
    }
}

fn directory(config: &Config, error: &mut impl FnMut(&str, String)) {
    if config.identity.directory.provider == DirectoryProvider::Scim {
        if config
            .identity
            .directory
            .issuer
            .as_ref()
            .is_none_or(|v| v.is_empty())
        {
            error(
                "identity.directory.issuer",
                "SCIM requires its configured IdP issuer".into(),
            );
        }
        if config.identity.directory.verified_domains.is_empty() {
            error(
                "identity.directory.verified_domains",
                "SCIM requires corporate domains".into(),
            );
        }
    }
    if config.identity.directory.provider == DirectoryProvider::Keycloak {
        let directory = &config.identity.directory;
        if directory.keycloak_realm().is_none() {
            error(
                "identity.directory.realm",
                "Keycloak requires a realm of 1..=256 bytes".into(),
            );
        }
        for (path, missing) in [
            ("identity.directory.endpoint", directory.endpoint.is_none()),
            (
                "identity.directory.credentials",
                directory.credentials.is_none(),
            ),
            (
                "identity.directory.verified_domains",
                directory.verified_domains.is_empty(),
            ),
            (
                "identity.encryption_key",
                config.identity.encryption_key.is_none(),
            ),
        ] {
            if missing {
                error(path, "required for Keycloak directory pulls".into());
            }
        }
    }
    if let Some(path) = &config.identity.directory.links_file {
        if path.as_os_str().is_empty() {
            error("identity.directory.links_file", "must not be empty".into());
        } else if config.identity.directory.provider == DirectoryProvider::None {
            error(
                "identity.directory.links_file",
                "requires a directory provider".into(),
            );
        }
    }
    if config.identity.directory.provider == DirectoryProvider::Snapshot
        && config.identity.directory.snapshot_file.is_none()
    {
        error(
            "identity.directory.snapshot_file",
            "required for snapshot directory pulls".into(),
        );
    }
}

fn writer_credentials(config: &Config, error: &mut impl FnMut(&str, String)) {
    let writer = &config.writer;
    if writer.credentials.iter().any(|(env, id)| {
        !valid_env_name(env) || env.len() > HOST_ENV_NAME_MAX || id.is_empty() || id.len() > 256
    }) {
        error(
            "writer.credentials",
            "expected an environment variable name and a nonempty credential ID, each at most 256 bytes".into(),
        );
    }
}

/// The Arrow bytes of a local-files quarantine marker without its readers, at
/// most: with a root ID of 512 bytes and a source URI of 4,096 it takes 4,938
/// (`connectors/tests/test_local_files.py` encodes it).
const LOCAL_FILES_MARKER_BYTES: u64 = 5_120;

fn sources(config: &Config, error: &mut impl FnMut(&str, String)) {
    let writer = &config.writer;
    let mut ids = BTreeSet::new();
    for (index, source) in config.sources.iter().enumerate() {
        let at = |field: &str| format!("sources[{index}].{field}");
        if !ids.insert(source.id.as_str()) {
            error(&at("id"), "duplicate source ID".into());
        }
        if let Some(step) = &source.pre_index {
            if step.endpoint.len() as u64 > URL_MAX_BYTES
                || http_endpoint(&step.endpoint).is_none_or(|url| url.scheme() != "https")
            {
                error(
                    &at("pre_index.endpoint"),
                    "requires HTTPS without credentials, query or fragment".into(),
                );
            }
            if step.version.trim().is_empty() || step.version.len() > 256 {
                error(&at("pre_index.version"), "must contain 1–256 bytes".into());
            }
            if !(std::time::Duration::from_millis(1)..=std::time::Duration::from_secs(30))
                .contains(&step.timeout.as_duration())
            {
                error(
                    &at("pre_index.timeout"),
                    "must be between 1ms and 30s".into(),
                );
            }
        }
        let intervals = &source.intervals;
        match source.permissions {
            PermissionsMode::Fixed => {
                if source.readers.is_empty() {
                    error(
                        &at("readers"),
                        "a fixed connection needs at least one reader token".into(),
                    );
                } else if let Err(message) = check_readers("readers", &source.readers) {
                    error(&at("readers"), message);
                } else if source.provider == "local-files" {
                    // Every local-files row holds the readers, a quarantine
                    // marker too: they must leave room for the rest of the
                    // marker within one connector batch. Other providers' rows
                    // are not bounded here.
                    let bytes: u64 = source.readers.iter().map(|r| r.len() as u64 + 4).sum();
                    let room = writer
                        .envelope_max_bytes()
                        .as_u64()
                        .saturating_sub(LOCAL_FILES_MARKER_BYTES);
                    if bytes > room {
                        error(
                            &at("readers"),
                            format!(
                                "take {bytes}B of every row, more than the {room}B a connector batch \
                                 (writer.commit.group_max_bytes) leaves beside a quarantine marker"
                            ),
                        );
                    }
                }
                if intervals.permissions.is_some() || intervals.members.is_some() {
                    error(
                        &at("intervals"),
                        "a fixed connection makes no permission or member reads".into(),
                    );
                }
            }
            PermissionsMode::Sync => {
                if !source.readers.is_empty() {
                    error(
                        &at("readers"),
                        "readers apply only to permissions = \"fixed\"".into(),
                    );
                }
                if intervals.permissions.is_none() {
                    error(
                        &at("intervals.permissions"),
                        "required when permissions = \"sync\"".into(),
                    );
                }
            }
        }
        for (field, interval) in [
            ("intervals.content", Some(intervals.content)),
            ("intervals.reconcile", Some(intervals.reconcile)),
            ("intervals.permissions", intervals.permissions),
            ("intervals.members", intervals.members),
        ] {
            let Some(interval) = interval else { continue };
            if interval.as_millis() == 0 {
                error(&at(field), "must be greater than zero".into());
            }
        }
        for (table, value) in [("scope", &source.scope), ("settings", &source.settings)] {
            let path = at(table);
            let mut inline = Vec::new();
            find_inline_secrets_in_object(&path, value, false, &mut inline);
            for (path, message) in inline {
                error(&path, message);
            }
            // A stored credential reaches the provider host's environment.
            let mut references = Vec::new();
            env_references(&path, value, &mut references);
            for (path, name) in references {
                if writer.credentials.contains_key(&name)
                    && let Some(message) = host_env_refusal(&name)
                {
                    error(&path, message.into());
                }
            }
        }
    }
}

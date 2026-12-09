//! Defaults: the value of each key a file leaves out, those that follow
//! from other keys of the same file, and the reader's mirror directory.

use super::*;

/// Providers whose `settings.corporate_domains` defaults to
/// `identity.directory.verified_domains`: the same operator assertion.
pub(crate) const DIRECTORY_DOMAIN_PROVIDERS: [&str; 2] = ["slack", "jira"];

/// Fills defaults that follow from other keys of the same file; explicit
/// values always win. Every derived URL comes from operator configuration.
pub(super) fn derive_defaults(config: &mut Config, raw: &toml::Table) {
    // A namespace fed by connectors stores their metadata fields as columns,
    // and a query can rank by the title: it has a full-text index.
    if config.namespace.settings.write_api.is_none() {
        for (name, kind) in crate::attributes::CONNECTOR_COLUMNS {
            config
                .namespace
                .settings
                .attributes
                .entry(name.into())
                .or_insert(kind);
        }
        config
            .namespace
            .settings
            .attribute_indexes
            .entry("title".into())
            .or_insert_with(|| crate::attributes::AttributeIndex {
                full_text: true,
                ..Default::default()
            });
    }
    let identity = &mut config.identity;
    if let Some(oidc) = &mut identity.oidc {
        if oidc.issuer.is_empty()
            && identity.directory.provider == DirectoryProvider::Keycloak
            && let Some(issuer) = identity.directory.subject_issuer()
        {
            oidc.issuer = issuer;
            let keycloak_set = raw
                .get("identity")
                .and_then(|identity| identity.get("oidc"))
                .is_some_and(|oidc| oidc.get("keycloak").is_some());
            if !keycloak_set {
                oidc.keycloak = true;
            }
        }
        if oidc.keycloak && oidc.jwks_url.is_empty() && !oidc.issuer.is_empty() {
            oidc.jwks_url = format!(
                "{}/protocol/openid-connect/certs",
                oidc.issuer.trim_end_matches('/')
            );
        }
    }
    let domains = &identity.directory.verified_domains;
    if !domains.is_empty() {
        for source in &mut config.sources {
            if DIRECTORY_DOMAIN_PROVIDERS.contains(&source.provider.as_str()) {
                source
                    .settings
                    .entry("corporate_domains")
                    .or_insert_with(|| Value::from(domains.clone()));
            }
        }
    }
}

impl DirectoryConfig {
    /// The issuer under which the directory binds OIDC subjects: `issuer`,
    /// or for Keycloak without it `<endpoint>/realms/<realm>`. `None` for
    /// directories that bind no single issuer.
    pub fn subject_issuer(&self) -> Option<String> {
        match self.provider {
            DirectoryProvider::Keycloak => self.issuer.clone().or_else(|| {
                let mut url = url::Url::parse(self.endpoint.as_deref()?).ok()?;
                let realm = self.realm.as_deref().filter(|realm| !realm.is_empty())?;
                url.path_segments_mut()
                    .ok()?
                    .pop_if_empty()
                    .extend(["realms", realm]);
                Some(url.to_string())
            }),
            DirectoryProvider::Scim => self.issuer.clone(),
            DirectoryProvider::Snapshot | DirectoryProvider::None => None,
        }
    }
}

impl Config {
    /// The reader's mirror directory: `reader.mirror_path`, or
    /// `$XDG_CACHE_HOME/fyrr/<namespace>`, else `$HOME/.cache/fyrr/<namespace>`.
    /// `None` when it is not configured and neither variable is an absolute path.
    pub fn mirror_directory(&self, env: &dyn Environment) -> Option<PathBuf> {
        if let Some(path) = &self.reader.mirror_path {
            return Some(PathBuf::from(path));
        }
        let absolute = |name: &str| {
            env.var(name)
                .map(PathBuf::from)
                .filter(|path| path.is_absolute())
        };
        let cache = absolute("XDG_CACHE_HOME")
            .or_else(|| absolute("HOME").map(|home| home.join(".cache")))?;
        Some(cache.join("fyrr").join(&self.namespace.name))
    }
}

pub(super) fn default_text_attribute() -> String {
    "text".into()
}

pub(super) fn default_mcp_scope() -> String {
    "fyrr:read".into()
}
pub(super) fn default_requests_per_minute() -> u32 {
    120
}

pub(super) fn default_dense_rq_bits() -> u8 {
    1
}
pub(super) fn default_dense_partition_rows() -> u32 {
    550
}
pub(super) fn default_region() -> String {
    "us-east-1".to_owned()
}
pub(super) fn default_model() -> String {
    "BAAI/bge-m3".to_owned()
}
pub(super) fn default_dimensions() -> u32 {
    1024
}
pub(super) fn default_concurrency() -> usize {
    8
}
pub(super) fn default_filter_rows() -> usize {
    1_000_000
}
pub(super) fn default_nprobes() -> usize {
    256
}
pub(super) fn default_reader_memory() -> ByteSize {
    ByteSize::mib(2304)
}
pub(super) fn default_mirror_bytes() -> u64 {
    8 * 1024 * 1024 * 1024
}
pub(super) fn default_embedding_batch() -> u32 {
    32
}
pub(super) fn default_embedding_timeout() -> ConfigDuration {
    ConfigDuration::from_secs(30)
}
pub(super) fn default_max_tokens_per_user() -> u32 {
    5000
}
pub(super) fn default_max_state_bytes() -> ByteSize {
    ByteSize::bytes(crate::directory::DEFAULT_MAX_STATE_BYTES)
}
pub(super) fn default_max_snapshot_bytes() -> ByteSize {
    ByteSize::bytes(crate::directory::DEFAULT_MAX_SNAPSHOT_BYTES)
}
pub(super) fn default_directory_interval() -> ConfigDuration {
    ConfigDuration::from_mins(15)
}
pub(super) fn default_max_clock_skew() -> ConfigDuration {
    ConfigDuration::from_mins(10)
}
pub(super) fn default_version_check_interval() -> ConfigDuration {
    ConfigDuration::from_secs(30)
}
pub(super) fn default_purge_window() -> ConfigDuration {
    ConfigDuration::from_hours(24)
}
pub(super) fn default_worker_memory_max_bytes() -> ByteSize {
    ByteSize::gib(2)
}
pub(super) fn default_document_max_bytes() -> ByteSize {
    ByteSize::mib(8)
}
pub(super) fn default_group_max_bytes() -> ByteSize {
    ByteSize::gib(4)
}
pub(super) fn default_coalescing_timer() -> ConfigDuration {
    ConfigDuration::from_secs(60)
}
pub(super) fn default_step_max_duration() -> ConfigDuration {
    ConfigDuration::from_mins(5)
}
pub(super) fn default_true() -> bool {
    true
}
pub(super) fn default_content_interval() -> ConfigDuration {
    ConfigDuration::from_mins(15)
}
pub(super) fn default_reconcile_interval() -> ConfigDuration {
    ConfigDuration::from_hours(24)
}

macro_rules! default_from_serde {
    ($($type:ty),*) => {$(
        impl Default for $type {
            fn default() -> Self {
                toml::from_str("").unwrap_or_else(|error| {
                    unreachable!("{} has a default for every field: {error}", stringify!($type))
                })
            }
        }
    )*};
}

default_from_serde!(
    IdentityConfig,
    DirectoryConfig,
    ReaderConfig,
    WriterConfig,
    CommitConfig,
    MaintenanceConfig,
    WriterServeConfig,
    SourceIntervals
);

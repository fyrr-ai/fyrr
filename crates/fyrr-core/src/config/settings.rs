//! A namespace's stored settings and the process resources used to serve it.

use std::sync::Arc;

use super::{
    Config, EmbeddingConfig, EmbeddingRole, EmbeddingRoles, PersistedSettings, RerankConfig,
    RerankSettings,
};
use crate::envelope::{self, EmbeddingApiStyle, EmbeddingIdentity, EmbeddingSettings};
use crate::publication::NamespaceSettings;

/// One namespace as this process serves it: the profile and settings of the
/// namespace with the process's endpoints, credentials and limits.
#[derive(Debug, Clone)]
pub struct Namespace {
    process: Arc<Config>,
    name: String,
    settings: Arc<NamespaceSettings>,
    embedding: EmbeddingConfig,
    rerank: Option<RerankConfig>,
}

impl Namespace {
    /// Resolve a published profile. A policy that enables reranking requires
    /// a reranker endpoint in the process configuration.
    #[must_use]
    pub fn new(process: Arc<Config>, name: &str, settings: Arc<NamespaceSettings>) -> Option<Self> {
        let rerank = reranker(process.namespace.rerank.as_ref(), settings.rerank.as_ref())?;
        let embedding = process.embedding.for_namespace(settings.embedding.as_ref());
        Some(Self {
            process,
            name: name.to_owned(),
            settings,
            embedding,
            rerank,
        })
    }

    /// The configured namespace with the file's defaults.
    #[must_use]
    pub fn configured(process: Arc<Config>) -> Self {
        Self {
            name: process.namespace.name.clone(),
            settings: Arc::new(process.namespace_settings()),
            embedding: process.embedding.clone(),
            rerank: process.namespace.rerank.clone(),
            process,
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub fn settings(&self) -> &PersistedSettings {
        &self.settings.namespace
    }

    #[must_use]
    pub fn embedding(&self) -> &EmbeddingConfig {
        &self.embedding
    }

    #[must_use]
    pub fn rerank(&self) -> Option<&RerankConfig> {
        self.rerank.as_ref()
    }

    /// The file, for the keys that belong to the process. Its `[namespace]`
    /// section and embedding profile are not this namespace's.
    #[must_use]
    pub fn process(&self) -> &Config {
        &self.process
    }
}

/// Writer commands that still consume a complete configuration take ownership
/// of the loaded file and apply the resolved fields once at startup.
impl From<Namespace> for Config {
    fn from(namespace: Namespace) -> Self {
        let mut config = Arc::unwrap_or_clone(namespace.process);
        config.namespace.name = namespace.name;
        config.namespace.settings = Arc::unwrap_or_clone(namespace.settings).namespace;
        config.namespace.rerank = namespace.rerank;
        config.embedding = namespace.embedding;
        config
    }
}

impl EmbeddingConfig {
    pub(super) fn absent() -> Self {
        Self {
            omitted: true,
            ..Self::default()
        }
    }

    pub(super) fn is_absent(&self) -> bool {
        self.omitted
    }

    /// Width of the table column, or zero when it is absent. Prepared envelopes
    /// retain the default profile for their existing identity check.
    pub fn vector_dimensions(&self) -> u32 {
        if self.omitted { 0 } else { self.dimensions }
    }

    /// The identity a publication records of this profile.
    #[must_use]
    pub fn identity(&self) -> EmbeddingIdentity {
        let role = |role: &EmbeddingRole| envelope::EmbeddingRole {
            prefix: role.prefix.clone(),
            input_type: role.input_type.clone(),
        };
        let settings = EmbeddingSettings {
            api_style: EmbeddingApiStyle::OpenaiCompatible,
            roles: envelope::EmbeddingRoles {
                document: role(&self.roles.document),
                query: role(&self.roles.query),
            },
            send_dimensions: self.send_dimensions,
        };
        EmbeddingIdentity {
            model: self.model.clone(),
            dimensions: self.dimensions,
            fingerprint: settings.fingerprint(&self.model, self.dimensions),
            settings: Box::new(settings),
        }
    }

    fn for_namespace(&self, identity: Option<&EmbeddingIdentity>) -> Self {
        let Some(identity) = identity else {
            return Self::absent();
        };
        let mut config = self.clone();
        config.omitted = false;
        let role = |role: &envelope::EmbeddingRole| EmbeddingRole {
            prefix: role.prefix.clone(),
            input_type: role.input_type.clone(),
        };
        config.model.clone_from(&identity.model);
        config.dimensions = identity.dimensions;
        config.send_dimensions = identity.settings.send_dimensions;
        config.roles = EmbeddingRoles {
            document: role(&identity.settings.roles.document),
            query: role(&identity.settings.roles.query),
        };
        config
    }
}

/// The reranker of a namespace that records `settings`, reached as `process`
/// says. The outer `None`: it records one and there is no way to reach it.
fn reranker(
    process: Option<&RerankConfig>,
    settings: Option<&RerankSettings>,
) -> Option<Option<RerankConfig>> {
    match (settings, process) {
        (Some(settings), Some(process)) => Some(Some(RerankConfig {
            settings: settings.clone(),
            ..process.clone()
        })),
        (Some(_), None) => None,
        (None, _) => Some(None),
    }
}

impl Config {
    /// The configuration of the namespace `name`: this one, which holds the
    /// defaults of a namespace that is created.
    #[must_use]
    pub fn named(&self, name: &str) -> Self {
        let mut config = self.clone();
        // Sources belong only to the configured namespace. An HTTP request
        // for another namespace must never carry their fixed grants.
        if name != self.namespace.name {
            config.sources.clear();
        }
        name.clone_into(&mut config.namespace.name);
        config
    }

    /// The settings this configuration asks for: what a new namespace is created
    /// with, and what an existing one must already have for a request to repeat
    /// its creation.
    #[must_use]
    pub fn namespace_settings(&self) -> NamespaceSettings {
        NamespaceSettings {
            embedding: (!self.embedding.omitted).then(|| self.embedding.identity()),
            rerank: self
                .namespace
                .rerank
                .as_ref()
                .map(|rerank| rerank.settings.clone()),
            namespace: self.namespace.settings.clone(),
        }
    }

    /// This configuration with the settings the namespace was created with in
    /// place of the defaults the file supplies for a new namespace. What stays
    /// is process configuration: the embedding endpoint, credentials, spend and
    /// timeouts, the reranker's endpoint, credential, spend and deadline, and
    /// everything outside `[namespace]` and the embedding profile. Returns `None` when
    /// the namespace has a reranker and this configuration has no
    /// `[namespace.rerank]` to reach one with.
    #[must_use]
    pub fn with_settings(&self, settings: &NamespaceSettings) -> Option<Self> {
        let rerank = reranker(self.namespace.rerank.as_ref(), settings.rerank.as_ref())?;
        let mut config = self.clone();
        config.embedding = self.embedding.for_namespace(settings.embedding.as_ref());
        config.namespace.settings.clone_from(&settings.namespace);
        config.namespace.rerank = rerank;
        Some(config)
    }
}

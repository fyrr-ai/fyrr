//! The overlay of a namespace's stored settings on the process
//! configuration.

use super::{Config, EmbeddingRole, EmbeddingRoles, RerankConfig};

impl Config {
    /// The configuration of the namespace `name`: this one, which holds the
    /// defaults of a namespace that is created.
    #[must_use]
    pub fn named(&self, name: &str) -> Self {
        let mut config = self.clone();
        name.clone_into(&mut config.namespace.name);
        config
    }

    /// This configuration with the settings the namespace was created with in
    /// place of the defaults the file supplies for a new namespace. What stays
    /// is process configuration: the embedding endpoint, credentials, spend and
    /// timeouts, the reranker's endpoint, credential, spend and deadline, and
    /// everything outside `[namespace]` and the embedding profile. `None` when
    /// the namespace has a reranker and this configuration has no
    /// `[namespace.rerank]` to reach one with.
    #[must_use]
    pub fn with_settings(&self, settings: &crate::publication::NamespaceSettings) -> Option<Self> {
        let mut config = self.clone();
        let embedding = &settings.embedding;
        config.embedding.model.clone_from(&embedding.model);
        config.embedding.dimensions = embedding.dimensions;
        config.embedding.send_dimensions = embedding.settings.send_dimensions;
        let role = |role: &crate::envelope::EmbeddingRole| EmbeddingRole {
            prefix: role.prefix.clone(),
            input_type: role.input_type.clone(),
        };
        config.embedding.roles = EmbeddingRoles {
            document: role(&embedding.settings.roles.document),
            query: role(&embedding.settings.roles.query),
        };
        config.namespace.settings.clone_from(&settings.namespace);
        config.namespace.rerank = match (&settings.rerank, &self.namespace.rerank) {
            (Some(settings), Some(process)) => Some(RerankConfig {
                settings: settings.clone(),
                ..process.clone()
            }),
            (Some(_), None) => return None,
            (None, _) => None,
        };
        Some(config)
    }
}

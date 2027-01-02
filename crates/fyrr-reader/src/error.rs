//! Closed reader diagnostics and their stable MCP representation.
use fyrr_core::mcp::ErrorCode;

/// The complete failure set of native index verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexVerificationError {
    StorageUnavailable,
    ReadersIndexMissing,
    IncompatibleIndex,
}

macro_rules! errors {
    ($($(#[$attr:meta])* $variant:ident => (
        $text:literal, $wire:ident $(,)?)),* $(,)?) => {
        /// Closed reader failure. Only its fixed code crosses a process boundary.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum ReaderError { $($(#[$attr])* $variant),* }
        impl ReaderError {
            #[cfg(test)]
            pub(crate) const ALL: &'static [Self] = &[$($(#[$attr])* Self::$variant),*];
            pub const fn as_str(self) -> &'static str {
                match self { $($(#[$attr])* Self::$variant => $text),* }
            }
            pub(crate) const fn mcp_code(self) -> ErrorCode {
                match self { $($(#[$attr])* Self::$variant => ErrorCode::$wire),* }
            }
        }
    };
}

errors! {
    AuthorizationUnavailable => ("authorization_unavailable", AuthorizationUnavailable),
    Busy => ("busy", Busy),
    Cancelled => ("cancelled", Cancelled),
    ConfigurationInvalid => ("configuration_invalid", StorageUnavailable),
    DeadlineExceeded => ("deadline_exceeded", DeadlineExceeded),
    EmbeddingBatchInvalid => ("embedding_batch_invalid", StorageUnavailable),
    EmbeddingConfigurationInvalid => ("embedding_configuration_invalid", StorageUnavailable),
    EmbeddingCredentialsUnavailable => ("embedding_credentials_unavailable", StorageUnavailable),
    EmbeddingInvalid => ("embedding_invalid", StorageUnavailable),
    EmbeddingMemoryBudgetExhausted => ("embedding_memory_budget_exhausted", StorageUnavailable),
    EmbeddingModelMismatch => ("embedding_model_mismatch", StorageUnavailable),
    EmbeddingProfileInvalid => ("embedding_profile_invalid", StorageUnavailable),
    EmbeddingProviderUnavailable => ("embedding_provider_unavailable", StorageUnavailable),
    // The provider refused the request: asking again does not help.
    EmbeddingProviderRefused => ("embedding_provider_refused", EmbeddingProviderRefused),
    EmbeddingResponseInvalid => ("embedding_response_invalid", StorageUnavailable),
    EmbeddingSpendConfigurationInvalid => (
        "embedding_spend_configuration_invalid",
        StorageUnavailable,
    ),
    EmbeddingSpendLimitExceeded => ("embedding_spend_limit_exceeded", StorageUnavailable),
    EmbeddingSpendLimitRequired => ("embedding_spend_limit_required", StorageUnavailable),
    EmbeddingTimeout => ("embedding_timeout", StorageUnavailable),
    EmbeddingUnavailable => ("embedding_unavailable", StorageUnavailable),
    // HTTP only: the authenticated API key lacks the role the route needs, or
    // may not act in this namespace.
    Forbidden => ("forbidden", StorageUnavailable),
    // HTTP only: the `Host` header is not the authority of `public_url`.
    HostMismatch => ("host_mismatch", StorageUnavailable),
    IncompatibleIndex => ("incompatible_index", IncompatibleIndex),
    IndexRowsInvalid => ("index_rows_invalid", StorageUnavailable),
    InvalidArgument => ("invalid_argument", InvalidArgument),
    MirrorCapacityExhausted => ("mirror_capacity_exhausted", StorageUnavailable),
    MeRequiresLinkedAccount => ("me_requires_linked_account", InvalidArgument),
    NamespaceHasNoVectors => ("namespace_has_no_vectors", InvalidArgument),
    NamespaceLayoutOld => ("namespace_layout_old", StorageUnavailable),
    // The first head read of an open found none: the writer's code for it.
    NamespaceUnavailable => ("namespace_unavailable", StorageUnavailable),
    PartitionMapUnavailable => ("partition_map_unavailable", StorageUnavailable),
    PreparationBudgetExhausted => ("preparation_budget_exhausted", StorageUnavailable),
    PreparationBudgetImpossible => ("preparation_budget_impossible", StorageUnavailable),
    PreparationDeadline => ("preparation_deadline", StorageUnavailable),
    PreparationSuperseded => ("preparation_superseded", StorageUnavailable),
    PublicationInvalid => ("publication_invalid", StorageUnavailable),
    PublicationRowsInvalid => ("publication_rows_invalid", StorageUnavailable),
    PublicationUnavailable => ("publication_unavailable", StorageUnavailable),
    RateLimited => ("rate_limited", RateLimited),
    ReadersIndexMissing => ("readers_index_missing", StorageUnavailable),
    // `identity.stdio_user` is no subject yet of a copy whose rights are read again.
    RecoveryGateClosed => ("recovery_gate_closed", AuthorizationUnavailable),
    RerankDeadline => ("rerank_deadline", StorageUnavailable),
    RerankPayloadLimit => ("rerank_payload_limit", StorageUnavailable),
    RerankProviderFailed => ("rerank_provider_failed", StorageUnavailable),
    RerankResponseInvalid => ("rerank_response_invalid", StorageUnavailable),
    RerankSpendExhausted => ("rerank_spend_exhausted", StorageUnavailable),
    // More readable rows than `reader.filter_count_max_rows`.
    ScanLimitExceeded => ("scan_limit_exceeded", ScanLimitExceeded),
    SearchResultInvalid => ("search_result_invalid", StorageUnavailable),
    StaleCursor => ("stale_cursor", StaleCursor),
    StorageConfigurationInvalid => ("storage_configuration_invalid", StorageUnavailable),
    StorageRootOld => ("storage_root_old", StorageUnavailable),
    StorageUnavailable => ("storage_unavailable", StorageUnavailable),
    // The listing of namespaces matches more names than it returns.
    TooManyNamespaces => ("too_many_namespaces", StorageUnavailable),
    TransportUnavailable => ("transport_unavailable", StorageUnavailable),
    Unauthorized => ("unauthorized", StorageUnavailable),
}

pub(crate) use ReaderError::*;
pub(crate) type Result<T, E = ReaderError> = std::result::Result<T, E>;

impl From<IndexVerificationError> for ReaderError {
    fn from(error: IndexVerificationError) -> Self {
        match error {
            IndexVerificationError::StorageUnavailable => Self::StorageUnavailable,
            IndexVerificationError::ReadersIndexMissing => Self::ReadersIndexMissing,
            IndexVerificationError::IncompatibleIndex => Self::IncompatibleIndex,
        }
    }
}

impl std::fmt::Display for IndexVerificationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&ReaderError::from(*self), formatter)
    }
}
impl std::error::Error for IndexVerificationError {}

use fyrr_storage::from_same_variants;
fyrr_storage::with_storage_errors!(from_same_variants!(fyrr_storage::StorageError => ReaderError));

impl std::fmt::Display for ReaderError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}
impl std::error::Error for ReaderError {}
impl ReaderError {
    pub(crate) const fn tool_message(self) -> &'static str {
        match self {
            Self::PublicationUnavailable => {
                "Folder indexing is under way. Retry after the first publication."
            }
            Self::MeRequiresLinkedAccount => "me requires a signed-in person with a linked account",
            Self::NamespaceHasNoVectors => {
                "this namespace has no vectors; search with words instead"
            }
            Self::StaleCursor => {
                "the cursor is expired, malformed, belongs to another subject or namespace, \
                 or what it covers changed. Start again without cursor."
            }
            _ => self.mcp_code().meaning(),
        }
    }

    /// Logs a failure that a client is answered under another code: the closed
    /// set of `mcp_code` does not tell a storage blip from a fault that no
    /// retry fixes, so the operator gets the fixed name of this one beside it.
    pub(crate) fn log_if_renamed(self, tool: &'static str) {
        let client = self.mcp_code().as_str();
        if client != self.as_str() {
            crate::telemetry::emit(format_args!(
                "telemetry error=renamed internal={self} client={client} tool={tool}"
            ));
        }
    }
}
#[cfg(test)]
mod tests;

//! Closed embedding failures shared by the reader and writer adapters.

/// The embedding codes, the one list of them: `$callback! { $args Variant =>
/// "wire", ... }`. [`EmbeddingError`] is made from it, and so are the `From`
/// impls of the reader's and the writer's codes, which spell each the same.
#[macro_export]
macro_rules! with_embedding_errors {
    ($callback:ident ! $args:tt) => {
        $callback! { $args
            EmbeddingConfigurationInvalid => "embedding_configuration_invalid",
            EmbeddingSpendLimitRequired => "embedding_spend_limit_required",
            EmbeddingSpendConfigurationInvalid => "embedding_spend_configuration_invalid",
            EmbeddingSpendLimitExceeded => "embedding_spend_limit_exceeded",
            EmbeddingCredentialsUnavailable => "embedding_credentials_unavailable",
            EmbeddingMemoryBudgetExhausted => "embedding_memory_budget_exhausted",
            EmbeddingTimeout => "embedding_timeout",
            EmbeddingProviderUnavailable => "embedding_provider_unavailable",
            EmbeddingProviderRefused => "embedding_provider_refused",
            EmbeddingResponseInvalid => "embedding_response_invalid",
            EmbeddingModelMismatch => "embedding_model_mismatch",
            EmbeddingBatchInvalid => "embedding_batch_invalid",
            EmbeddingInvalid => "embedding_invalid",
            EmbeddingProfileInvalid => "embedding_profile_invalid",
            EmbeddingUnavailable => "embedding_unavailable",
        }
    };
}

macro_rules! errors {
    (() $($variant:ident => $wire:literal),* $(,)?) => {
        /// A fixed diagnostic; provider messages never enter this type.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum EmbeddingError { $($variant),* }

        impl EmbeddingError {
            pub const ALL: &'static [Self] = &[$(Self::$variant),*];

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),* }
            }
        }
    };
}

crate::with_embedding_errors!(errors!());
use fyrr_storage::from_same_variants;
crate::with_embedding_errors!(from_same_variants!(EmbeddingError => crate::error::ReaderError));

impl std::fmt::Display for EmbeddingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}
impl std::error::Error for EmbeddingError {}

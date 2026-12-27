//! Closed writer diagnostics and their existing wire spelling.

pub type Result<T, E = WriterError> = std::result::Result<T, E>;

/// The provider host's closed explanation, independent of the connector's own code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderReason {
    NotFound,
    NotReadable,
    CredentialRefused,
    PermissionMissing,
    RateLimited,
    JsonlLine(u32),
    #[default]
    #[serde(other)]
    Other,
}

impl ProviderReason {
    pub(crate) fn is_other(&self) -> bool {
        *self == Self::Other
    }

    pub(crate) fn hint(self) -> Option<&'static str> {
        Some(match self {
            Self::NotFound => {
                "The provider could not find a resource, so check the source settings and scope."
            }
            Self::NotReadable => {
                "The provider could not read a resource, so check the writer's read permissions."
            }
            Self::CredentialRefused => {
                "The provider refused authentication, so check the credentials in the source settings."
            }
            Self::PermissionMissing => {
                "The provider denied access, so check the permissions granted to the connector."
            }
            Self::RateLimited => {
                "The provider rate limit was reached, so wait before retrying the sync."
            }
            Self::JsonlLine(_) | Self::Other => return None,
        })
    }
}

macro_rules! writer_errors {
    ($($name:ident => ($wire:literal, $provider:literal)),* $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum WriterError {
            $($name,)*
            /// `storage_unavailable` from a storage or dataset error, with its
            /// cause: logged, never sent.
            Storage(StorageCause),
            /// `directory_pull_failed`, with its cause: logged, never sent.
            DirectoryPull(PullCause),
            /// `provider_invalid` because the provider host did not start,
            /// with the closed code of why: logged, never sent.
            ProviderInvalidStart(&'static str),
            /// `provider_failure` with a host start or connector code when known
            /// and the host's classification. Only the worker reports these.
            ProviderFailureCause(Option<&'static str>, ProviderReason),
        }

        impl WriterError {
            pub(crate) const ALL: &[Self] = &[$(Self::$name),*];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $wire,)*
                    Self::Storage(_) => Self::StorageUnavailable.as_str(),
                    Self::DirectoryPull(_) => Self::DirectoryPullFailed.as_str(),
                    Self::ProviderInvalidStart(_) => Self::ProviderInvalid.as_str(),
                    Self::ProviderFailureCause(..) => Self::ProviderFailure.as_str(),
                }
            }
            pub(crate) const fn provider_allowed(self) -> bool {
                match self {
                    $(Self::$name => $provider,)*
                    Self::Storage(_) => Self::StorageUnavailable.provider_allowed(),
                    Self::DirectoryPull(_) => Self::DirectoryPullFailed.provider_allowed(),
                    Self::ProviderInvalidStart(_) => Self::ProviderInvalid.provider_allowed(),
                    Self::ProviderFailureCause(..) => Self::ProviderFailure.provider_allowed(),
                }
            }
            pub(crate) fn parse(value: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|code| code.as_str() == value)
            }
        }
    };
}

writer_errors! {
    ConfigurationInvalid => ("configuration_invalid", false),
    ProviderInvalid => ("provider_invalid", false),
    SourceInvalid => ("source_invalid", false),
    RuntimeUnavailable => ("runtime_unavailable", false),
    NamespaceUnavailable => ("namespace_unavailable", false),
    StorageUnavailable => ("storage_unavailable", true),
    StorageConfigurationInvalid => ("storage_configuration_invalid", false),
    PublicationInvalid => ("publication_invalid", false),
    EnvelopeNamespaceInvalid => ("envelope_namespace_invalid", false),
    CursorInvalid => ("cursor_invalid", false),
    CursorBehind => ("cursor_behind", false),
    ImmutableObjectConflict => ("immutable_object_conflict", false),
    SyncBusy => ("sync_busy", false),
    SourceRetired => ("source_retired", false),
    SyncLeaseLost => ("sync_lease_lost", false),
    RejectionGenerationOverflow => ("rejection_generation_overflow", false),
    ContentBackpressure => ("content_backpressure", false),
    PreIndexTimeout => ("pre_index_timeout", false),
    ProviderFailure => ("provider_failure", true),
    MembershipSnapshotIncomplete => ("membership_snapshot_incomplete", false),
    BatchInvalid => ("batch_invalid", true),
    PreparedRowsInvalid => ("prepared_rows_invalid", true),
    FragmentWriteFailed => ("fragment_write_failed", true),
    ChunkProfileMismatch => ("chunk_profile_mismatch", false),
    SettingsInvalid => ("settings_invalid", false),
    NamespaceSettingsFixed => ("namespace_settings_fixed", false),
    AttributeTypeChange => ("attribute_type_change_refused", false),
    AttributeRemoval => ("attribute_removal_refused", false),
    NamespaceChanged => ("namespace_changed", false),
    NamespaceNotPublished => ("namespace_not_published", false),
    EmbeddingLocalCacheConfigurationInvalid => ("embedding_local_cache_configuration_invalid", false),
    EmbeddingLocalCacheUnavailable => ("embedding_local_cache_unavailable", true),
    EmbeddingLocalCacheInvalid => ("embedding_local_cache_invalid", true),
    LocalFilesReadersInvalid => ("local_files_readers_invalid", true),
    SourceRowLimit => ("source_row_limit", true),
    BatchRejected => ("batch_rejected", false),
    HostCallbackFailed => ("host_callback_failed", false),
    AdminCredentialInvalid => ("admin_credential_invalid", false),
    AdminCredentialsMustDiffer => ("admin_credentials_must_differ", false),
    AdminListenInvalid => ("admin_listen_invalid", false),
    AdminListenUnavailable => ("admin_listen_unavailable", false),
    AdminTlsRequired => ("admin_tls_required", false),
    MetricsListenUnavailable => ("metrics_listen_unavailable", false),
    ApiNamespaceHasSources => ("api_namespace_has_sources", false),
    WriteApiNeedsCommitter => ("write_api_needs_committer", false),
    AuthorizationUnavailable => ("authorization_unavailable", false),
    BatchHeaderExceedsLimit => ("batch_header_exceeds_limit", false),
    BatchRowsExceedLimit => ("batch_rows_exceed_limit", false),
    ChangedRowScanFailed => ("changed_row_scan_failed", false),
    ChangedRowsInvalid => ("changed_rows_invalid", false),
    CommitterBusy => ("committer_busy", false),
    ConfigurationChanged => ("configuration_changed", false),
    ConfigInvalid => ("config_invalid", false),
    CredentialInvalid => ("credential_invalid", false),
    CredentialReferenceInvalid => ("credential_reference_invalid", false),
    CredentialUnavailable => ("credential_unavailable", false),
    DirectoryEndpointInvalid => ("directory_endpoint_invalid", false),
    DirectoryLinksInvalid => ("directory_links_invalid", false),
    DirectoryOfAnotherProvider => ("directory_of_another_provider", false),
    DirectoryPullFailed => ("directory_pull_failed", false),
    DirectoryPullIncomplete => ("directory_pull_incomplete", false),
    DirectoryPullLimit => ("directory_pull_limit", false),
    DirectoryPullTimeout => ("directory_pull_timeout", false),
    DirectoryPullUnsupported => ("directory_pull_unsupported", false),
    DirectorySnapshotInvalid => ("directory_snapshot_invalid", false),
    DirectorySnapshotStale => ("directory_snapshot_stale", false),
    DirectorySnapshotUnavailable => ("directory_snapshot_unavailable", false),
    DirectoryVerifiedDomainsRequired => ("directory_verified_domains_required", false),
    DocumentStateInvalid => ("document_state_invalid", false),
    DocumentUrlNotUnique => ("document_url_not_unique", false),
    DuplicateChangedRows => ("duplicate_changed_rows", false),
    DuplicateDocumentChange => ("duplicate_document_change", false),
    EncryptedInputInvalid => ("encrypted_input_invalid", false),
    EncryptionKeyInvalid => ("encryption_key_invalid", false),
    EncryptionKeyMissing => ("encryption_key_missing", false),
    EncryptionKeyRotated => ("encryption_key_rotated", false),
    EncryptionUnavailable => ("encryption_unavailable", false),
    EnvelopeBoundsInvalid => ("envelope_bounds_invalid", false),
    EnvelopeIdInvalid => ("envelope_id_invalid", false),
    EnvelopeInvalid => ("envelope_invalid", false),
    HeadCasFailed => ("head_cas_failed", false),
    HiddenDocumentsFull => ("hidden_documents_full", false),
    IdentityGenerationOverflow => ("identity_generation_overflow", false),
    JsonlInvalidLine => ("jsonl_invalid_line", false),
    LeaseEpochOverflow => ("lease_epoch_overflow", false),
    LeaseInvalid => ("lease_invalid", false),
    LeaseLost => ("lease_lost", false),
    LinearTeamIdsInvalid => ("linear_team_ids_invalid", false),
    MembershipExpansionLimit => ("membership_expansion_limit", false),
    MembershipSnapshotInvalid => ("membership_snapshot_invalid", false),
    PermissionCursorLost => ("permission_cursor_lost", false),
    PermissionRootOversized => ("permission_root_oversized", false),
    PermissionSnapshotInvalid => ("permission_snapshot_invalid", false),
    PolicyGenerationOverflow => ("policy_generation_overflow", false),
    PreparedFragmentInvalid => ("prepared_fragment_invalid", false),
    PublicationNamespaceInvalid => ("publication_namespace_invalid", false),
    PublicationUnavailable => ("publication_unavailable", false),
    ReceiptUnpublished => ("receipt_unpublished", false),
    ReceiptExpired => ("receipt_expired", false),
    RestoreHistoryIdentityChanged => ("restore_history_identity_changed", false),
    RetiredSourcesFull => ("retired_sources_full", false),
    ScratchUnavailable => ("scratch_unavailable", false),
    SecretInputTooLarge => ("secret_input_too_large", false),
    SourceCheckTimeout => ("source_check_timeout", false),
    SourceUnknown => ("source_unknown", false),
    StaleCursor => ("stale_cursor", false),
    NamespaceLayoutOld => ("namespace_layout_old", false),
    StorageRootOld => ("storage_root_old", false),
    NewerReleaseRequired => ("newer_release_required", false),
    TooManyNamespaces => ("too_many_namespaces", false),
    TombstoneInvalid => ("tombstone_invalid", false),
    WorkerFailure => ("worker_failure", false),
    CleanupBranchUnavailable => ("cleanup_branch_unavailable", false),
    CompactionCommitFailed => ("compaction_commit_failed", false),
    CompactionFailed => ("compaction_failed", false),
    CursorSequenceOverflow => ("cursor_sequence_overflow", false),
    DeleteStageFailed => ("delete_stage_failed", false),
    DocumentInvalid => ("document_invalid", false),
    DocumentRevisionMissing => ("document_revision_missing", false),
    ConditionalDeleteUnsupported => ("conditional_delete_unsupported", false),
    ConditionalPutUnsupported => ("conditional_put_unsupported", false),
    FilterInvalid => ("filter_invalid", false),
    FilterMatchesTooMany => ("filter_matches_too_many", false),
    ExportInvalid => ("export_invalid", false),
    DeleteConfirmationInvalid => ("delete_confirmation_invalid", false),
    NamespaceDeleting => ("namespace_deleting", false),
    NamespaceReadOnly => ("namespace_read_only", false),
    NamespaceExists => ("namespace_exists", false),
    HashingKeyMismatch => ("hashing_key_mismatch", false),
    CopySourceUnsupported => ("copy_source_unsupported", false),
    CopySameStorage => ("copy_same_storage", false),
    CopyIncomplete => ("copy_incomplete", false),
    CopySourceChanged => ("copy_source_changed", false),
    RecoveryNotPending => ("recovery_not_pending", false),
    RecoveryCommitRequired => ("recovery_commit_required", false),
    FileInventoryUnavailable => ("file_inventory_unavailable", false),
    FileDigestMismatch => ("file_digest_mismatch", false),
    SidecarTooLarge => ("sidecar_too_large", false),
    ForeignLineage => ("foreign_lineage", false),
    IncompatibleIndex => ("incompatible_index", false),
    IndexBuildFailed => ("index_build_failed", false),
    IndexMergeFailed => ("index_merge_failed", false),
    MaintenanceStepDeadline => ("maintenance_step_deadline", false),
    NativeUpdateFailed => ("native_update_failed", false),
    PreparedSchemaInvalid => ("prepared_schema_invalid", false),
    PublicationIdInvalid => ("publication_id_invalid", false),
    PublicationSequenceOverflow => ("publication_sequence_overflow", false),
    ReadersIndexMissing => ("readers_index_missing", false),
    RestoreCommitFailed => ("restore_commit_failed", false),
    RestoreHorizonExpired => ("restore_horizon_expired", false),
    RestoreUnsupported => ("restore_unsupported", false),
    HeadUnrecoverable => ("head_unrecoverable", false),
    VerificationFailed => ("verification_failed", false),
    VersionCleanupFailed => ("version_cleanup_failed", false),
    NamespaceHasNoVectors => ("namespace_has_no_vectors", false),
    EmbeddingConfigurationInvalid => ("embedding_configuration_invalid", false),
    EmbeddingSpendLimitRequired => ("embedding_spend_limit_required", false),
    EmbeddingSpendConfigurationInvalid => ("embedding_spend_configuration_invalid", false),
    EmbeddingSpendLimitExceeded => ("embedding_spend_limit_exceeded", false),
    EmbeddingCredentialsUnavailable => ("embedding_credentials_unavailable", false),
    EmbeddingMemoryBudgetExhausted => ("embedding_memory_budget_exhausted", false),
    EmbeddingTimeout => ("embedding_timeout", false),
    EmbeddingProviderUnavailable => ("embedding_provider_unavailable", false),
    EmbeddingProviderRefused => ("embedding_provider_refused", false),
    EmbeddingTextRefused => ("embedding_text_refused", false),
    EmbeddingResponseInvalid => ("embedding_response_invalid", false),
    EmbeddingModelMismatch => ("embedding_model_mismatch", false),
    EmbeddingBatchInvalid => ("embedding_batch_invalid", false),
    EmbeddingInvalid => ("embedding_invalid", false),
    EmbeddingProfileInvalid => ("embedding_profile_invalid", false),
    EmbeddingUnavailable => ("embedding_unavailable", false),
}

use fyrr_storage::from_same_variants;
fyrr_reader::with_embedding_errors!(
    from_same_variants!(fyrr_reader::embedding::EmbeddingError => WriterError)
);
fyrr_storage::with_storage_errors!(from_same_variants!(fyrr_storage::StorageError => WriterError));

impl From<fyrr_reader::IndexVerificationError> for WriterError {
    fn from(error: fyrr_reader::IndexVerificationError) -> Self {
        use fyrr_reader::IndexVerificationError as I;
        match error {
            I::StorageUnavailable => Self::StorageUnavailable,
            I::ReadersIndexMissing => Self::ReadersIndexMissing,
            I::IncompatibleIndex => Self::IncompatibleIndex,
        }
    }
}

impl std::fmt::Display for WriterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
impl std::error::Error for WriterError {}
impl serde::Serialize for WriterError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}
/// A closed code, as a worker reports it.
impl<'de> serde::Deserialize<'de> for WriterError {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let code = String::deserialize(deserializer)?;
        Self::parse(&code).ok_or_else(|| serde::de::Error::custom("not a closed code"))
    }
}

#[cfg(test)]
mod tests;

impl From<WriterError> for String {
    fn from(code: WriterError) -> Self {
        code.as_str().to_owned()
    }
}

impl From<object_store::Error> for WriterError {
    fn from(error: object_store::Error) -> Self {
        Self::Storage(StorageCause::of(&error))
    }
}
impl From<lance::Error> for WriterError {
    fn from(error: lance::Error) -> Self {
        Self::Storage(StorageCause::of_dataset(&error))
    }
}

impl WriterError {
    /// Whether storage could not be used, with its cause known or not.
    pub(crate) const fn is_storage_unavailable(self) -> bool {
        matches!(self, Self::StorageUnavailable | Self::Storage(_))
    }
    /// The cause of a storage failure, where it is known.
    pub(crate) const fn cause(self) -> Option<StorageCause> {
        match self {
            Self::Storage(cause) => Some(cause),
            _ => None,
        }
    }
    /// ` cause=<category>` where the cause of this failure is known and says
    /// more than its code, for the log line that names the code.
    pub(crate) fn cause_field(self) -> String {
        match self {
            Self::DirectoryPull(cause) => format!(" cause={}", cause.as_str()),
            Self::ProviderInvalidStart(cause) | Self::ProviderFailureCause(Some(cause), _) => {
                format!(" cause={cause}")
            }
            _ => StorageCause::field(self.cause()),
        }
    }
    pub(crate) const fn provider_reason(self) -> ProviderReason {
        match self {
            Self::ProviderFailureCause(_, reason) => reason,
            _ => ProviderReason::Other,
        }
    }

    /// The closed code of why the provider failed, where it is known.
    pub(crate) const fn provider_cause(self) -> Option<&'static str> {
        match self {
            Self::ProviderInvalidStart(cause) | Self::ProviderFailureCause(Some(cause), _) => {
                Some(cause)
            }
            _ => None,
        }
    }
}

/// The closed category of a failed directory pull: never a URL, an id, a
/// status text or a library message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullCause {
    /// The HTTP client could not be built.
    ClientUnavailable,
    /// A request failed in a way that is not tried again (TLS, a redirect,
    /// a malformed request).
    RequestFailed,
    /// Every try of a request failed transiently: a timeout, a failed or
    /// broken connection, a 5xx or 429 answer.
    RetriesExhausted,
    /// A 401 or 403 answer: the credential is wrong or lacks a role.
    Unauthorized,
    /// Any other answer that is not a success.
    Status,
    /// A body over 2 MiB.
    BodyTooLarge,
    /// A body that is not JSON.
    BodyInvalid,
    /// JSON of another shape than the answer has: not a count, not a page,
    /// a page over its size.
    ShapeInvalid,
    /// A field the pull reads is missing, empty or too long.
    FieldInvalid,
    /// A user or group id read twice, or a group in a cycle.
    DuplicateId,
    /// More groups than a pull reads.
    GroupLimit,
    /// A membership names a group that was not read.
    UnknownGroup,
    /// The snapshot read does not validate.
    SnapshotInvalid,
}
impl PullCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClientUnavailable => "client_unavailable",
            Self::RequestFailed => "request_failed",
            Self::RetriesExhausted => "retries_exhausted",
            Self::Unauthorized => "unauthorized",
            Self::Status => "status",
            Self::BodyTooLarge => "body_too_large",
            Self::BodyInvalid => "body_invalid",
            Self::ShapeInvalid => "shape_invalid",
            Self::FieldInvalid => "field_invalid",
            Self::DuplicateId => "duplicate_id",
            Self::GroupLimit => "group_limit",
            Self::UnknownGroup => "unknown_group",
            Self::SnapshotInvalid => "snapshot_invalid",
        }
    }
}

/// The closed category of a storage or dataset error: never its path, its
/// object or its library's message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageCause {
    Precondition,
    AlreadyExists,
    NotFound,
    PermissionDenied,
    Unauthenticated,
    /// The store does not implement a conditional PUT.
    NotImplemented,
    Unavailable,
    /// The writer's local scratch space (`TMPDIR`) could not be used.
    Scratch,
}
impl StorageCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Precondition => "precondition",
            Self::AlreadyExists => "already_exists",
            Self::NotFound => "not_found",
            Self::PermissionDenied => "permission_denied",
            Self::Unauthenticated => "unauthenticated",
            Self::NotImplemented => "not_implemented",
            Self::Unavailable => "storage_unavailable",
            Self::Scratch => "scratch",
        }
    }
    /// ` cause=<category>` where the cause of a storage failure is known and says more
    /// than its code, for the log line that names the code.
    pub(crate) fn field(cause: Option<Self>) -> String {
        cause
            .filter(|cause| *cause != Self::Unavailable)
            .map_or(String::new(), |cause| format!(" cause={}", cause.as_str()))
    }
    pub(crate) fn of(error: &object_store::Error) -> Self {
        use object_store::Error as E;
        match error {
            E::Precondition { .. } => Self::Precondition,
            E::AlreadyExists { .. } => Self::AlreadyExists,
            E::NotFound { .. } => Self::NotFound,
            E::PermissionDenied { .. } => Self::PermissionDenied,
            E::Unauthenticated { .. } => Self::Unauthenticated,
            _ => Self::Unavailable,
        }
    }
    /// A dataset error by what it says of storage, or of the storage error it carries.
    pub(crate) fn of_dataset(error: &lance::Error) -> Self {
        use lance::Error as E;
        let carried = |source: &(dyn std::error::Error + 'static)| {
            if let Some(error) = source.downcast_ref::<object_store::Error>() {
                Self::of(error)
            } else if let Some(error) = source.downcast_ref::<lance::Error>() {
                Self::of_dataset(error)
            } else {
                Self::Unavailable
            }
        };
        match error {
            E::DatasetNotFound { .. }
            | E::NotFound { .. }
            | E::IndexNotFound { .. }
            | E::VersionNotFound { .. }
            | E::RefNotFound { .. } => Self::NotFound,
            E::DatasetAlreadyExists { .. } => Self::AlreadyExists,
            E::CommitConflict { .. }
            | E::RetryableCommitConflict { .. }
            | E::IncompatibleTransaction { .. }
            | E::TooMuchWriteContention { .. } => Self::Precondition,
            E::IO { source, .. } => carried(source.as_ref()),
            E::Wrapped { error, .. } | E::External { source: error } => carried(error.as_ref()),
            E::Shared { source } => Self::of_dataset(source),
            _ => Self::Unavailable,
        }
    }
}

// Provider text cannot select a host-only diagnostic.
impl WriterError {
    pub(crate) fn from_provider(code: String) -> Self {
        Self::parse(&code)
            .filter(|code| code.provider_allowed())
            .unwrap_or(Self::BatchRejected)
    }
}

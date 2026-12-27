use super::WriterError;
use fyrr_storage::StorageError as S;

#[test]
fn writer_error_wire_strings_and_admission_are_unchanged() {
    // Independent literals pin the existing wire contract and provider boundary.
    let expected = [
        ("configuration_invalid", false),
        ("provider_invalid", false),
        ("source_invalid", false),
        ("runtime_unavailable", false),
        ("namespace_unavailable", false),
        ("storage_unavailable", true),
        ("storage_configuration_invalid", false),
        ("publication_invalid", false),
        ("envelope_namespace_invalid", false),
        ("cursor_invalid", false),
        ("cursor_behind", false),
        ("immutable_object_conflict", false),
        ("sync_busy", false),
        ("source_retired", false),
        ("sync_lease_lost", false),
        ("rejection_generation_overflow", false),
        ("content_backpressure", false),
        ("pre_index_timeout", false),
        ("provider_failure", true),
        ("membership_snapshot_incomplete", false),
        ("batch_invalid", true),
        ("prepared_rows_invalid", true),
        ("fragment_write_failed", true),
        ("chunk_profile_mismatch", false),
        ("settings_invalid", false),
        ("namespace_settings_fixed", false),
        ("attribute_type_change_refused", false),
        ("attribute_removal_refused", false),
        ("namespace_changed", false),
        ("namespace_not_published", false),
        ("embedding_local_cache_configuration_invalid", false),
        ("embedding_local_cache_unavailable", true),
        ("embedding_local_cache_invalid", true),
        ("local_files_readers_invalid", true),
        ("source_row_limit", true),
        ("batch_rejected", false),
        ("host_callback_failed", false),
        ("admin_credential_invalid", false),
        ("admin_credentials_must_differ", false),
        ("admin_listen_invalid", false),
        ("admin_listen_unavailable", false),
        ("admin_tls_required", false),
        ("metrics_listen_unavailable", false),
        ("api_namespace_has_sources", false),
        ("write_api_needs_committer", false),
        ("authorization_unavailable", false),
        ("batch_header_exceeds_limit", false),
        ("batch_rows_exceed_limit", false),
        ("changed_row_scan_failed", false),
        ("changed_rows_invalid", false),
        ("committer_busy", false),
        ("configuration_changed", false),
        ("config_invalid", false),
        ("credential_invalid", false),
        ("credential_reference_invalid", false),
        ("credential_unavailable", false),
        ("directory_endpoint_invalid", false),
        ("directory_links_invalid", false),
        ("directory_of_another_provider", false),
        ("directory_pull_failed", false),
        ("directory_pull_incomplete", false),
        ("directory_pull_limit", false),
        ("directory_pull_timeout", false),
        ("directory_pull_unsupported", false),
        ("directory_snapshot_invalid", false),
        ("directory_snapshot_stale", false),
        ("directory_snapshot_unavailable", false),
        ("directory_verified_domains_required", false),
        ("document_state_invalid", false),
        ("document_url_not_unique", false),
        ("duplicate_changed_rows", false),
        ("duplicate_document_change", false),
        ("encrypted_input_invalid", false),
        ("encryption_key_invalid", false),
        ("encryption_key_missing", false),
        ("encryption_key_rotated", false),
        ("encryption_unavailable", false),
        ("envelope_bounds_invalid", false),
        ("envelope_id_invalid", false),
        ("envelope_invalid", false),
        ("head_cas_failed", false),
        ("hidden_documents_full", false),
        ("identity_generation_overflow", false),
        ("jsonl_invalid_line", false),
        ("lease_epoch_overflow", false),
        ("lease_invalid", false),
        ("lease_lost", false),
        ("linear_team_ids_invalid", false),
        ("membership_expansion_limit", false),
        ("membership_snapshot_invalid", false),
        ("permission_cursor_lost", false),
        ("permission_root_oversized", false),
        ("permission_snapshot_invalid", false),
        ("policy_generation_overflow", false),
        ("prepared_fragment_invalid", false),
        ("publication_namespace_invalid", false),
        ("publication_unavailable", false),
        ("receipt_unpublished", false),
        ("receipt_expired", false),
        ("restore_history_identity_changed", false),
        ("retired_sources_full", false),
        ("scratch_unavailable", false),
        ("secret_input_too_large", false),
        ("source_check_timeout", false),
        ("source_unknown", false),
        ("stale_cursor", false),
        ("namespace_layout_old", false),
        ("storage_root_old", false),
        ("newer_release_required", false),
        ("too_many_namespaces", false),
        ("tombstone_invalid", false),
        ("worker_failure", false),
        ("cleanup_branch_unavailable", false),
        ("compaction_commit_failed", false),
        ("compaction_failed", false),
        ("cursor_sequence_overflow", false),
        ("delete_stage_failed", false),
        ("document_invalid", false),
        ("document_revision_missing", false),
        ("conditional_delete_unsupported", false),
        ("conditional_put_unsupported", false),
        ("filter_invalid", false),
        ("filter_matches_too_many", false),
        ("export_invalid", false),
        ("delete_confirmation_invalid", false),
        ("namespace_deleting", false),
        ("namespace_read_only", false),
        ("namespace_exists", false),
        ("hashing_key_mismatch", false),
        ("copy_source_unsupported", false),
        ("copy_same_storage", false),
        ("copy_incomplete", false),
        ("copy_source_changed", false),
        ("recovery_not_pending", false),
        ("recovery_commit_required", false),
        ("file_inventory_unavailable", false),
        ("file_digest_mismatch", false),
        ("sidecar_too_large", false),
        ("foreign_lineage", false),
        ("incompatible_index", false),
        ("index_build_failed", false),
        ("index_merge_failed", false),
        ("maintenance_step_deadline", false),
        ("native_update_failed", false),
        ("prepared_schema_invalid", false),
        ("publication_id_invalid", false),
        ("publication_sequence_overflow", false),
        ("readers_index_missing", false),
        ("restore_commit_failed", false),
        ("restore_horizon_expired", false),
        ("restore_unsupported", false),
        ("head_unrecoverable", false),
        ("verification_failed", false),
        ("version_cleanup_failed", false),
        ("namespace_has_no_vectors", false),
        ("embedding_configuration_invalid", false),
        ("embedding_spend_limit_required", false),
        ("embedding_spend_configuration_invalid", false),
        ("embedding_spend_limit_exceeded", false),
        ("embedding_credentials_unavailable", false),
        ("embedding_memory_budget_exhausted", false),
        ("embedding_timeout", false),
        ("embedding_provider_unavailable", false),
        ("embedding_provider_refused", false),
        ("embedding_text_refused", false),
        ("embedding_response_invalid", false),
        ("embedding_model_mismatch", false),
        ("embedding_batch_invalid", false),
        ("embedding_invalid", false),
        ("embedding_profile_invalid", false),
        ("embedding_unavailable", false),
    ];
    assert_eq!(WriterError::ALL.len(), expected.len());
    for (code, (wire, provider)) in WriterError::ALL.iter().copied().zip(expected) {
        assert_eq!(code.as_str(), wire);
        assert_eq!(WriterError::parse(wire), Some(code));
        assert_eq!(code.provider_allowed(), provider);
        assert_eq!(code.to_string(), wire);
        assert_eq!(serde_json::to_value(code).unwrap(), serde_json::json!(wire));
        assert_eq!(
            WriterError::from_provider(wire.to_owned()).as_str(),
            if provider { wire } else { "batch_rejected" }
        );
    }
    for &error in fyrr_reader::embedding::EmbeddingError::ALL {
        let mapped = WriterError::from(error);
        assert_eq!(mapped.as_str(), error.as_str());
        assert_ne!(mapped, WriterError::HostCallbackFailed);
    }
    assert!(WriterError::parse("unregistered").is_none());
    assert_eq!(
        WriterError::from_provider("unregistered".to_owned()).as_str(),
        "batch_rejected"
    );
    for (storage, writer, wire) in [
        (
            S::StorageConfigurationInvalid,
            WriterError::StorageConfigurationInvalid,
            "storage_configuration_invalid",
        ),
        (
            S::StorageUnavailable,
            WriterError::StorageUnavailable,
            "storage_unavailable",
        ),
        (
            S::PublicationInvalid,
            WriterError::PublicationInvalid,
            "publication_invalid",
        ),
        (
            S::AuthorizationUnavailable,
            WriterError::AuthorizationUnavailable,
            "authorization_unavailable",
        ),
        (S::StaleCursor, WriterError::StaleCursor, "stale_cursor"),
        (
            S::TooManyNamespaces,
            WriterError::TooManyNamespaces,
            "too_many_namespaces",
        ),
        (
            S::StorageRootOld,
            WriterError::StorageRootOld,
            "storage_root_old",
        ),
        (
            S::NamespaceLayoutOld,
            WriterError::NamespaceLayoutOld,
            "namespace_layout_old",
        ),
        (
            S::PublicationUnavailable,
            WriterError::PublicationUnavailable,
            "publication_unavailable",
        ),
    ] {
        assert_eq!(WriterError::from(storage), writer);
        assert_eq!(writer.as_str(), wire);
    }
    for (index, writer, wire) in [
        (
            fyrr_reader::IndexVerificationError::StorageUnavailable,
            WriterError::StorageUnavailable,
            "storage_unavailable",
        ),
        (
            fyrr_reader::IndexVerificationError::ReadersIndexMissing,
            WriterError::ReadersIndexMissing,
            "readers_index_missing",
        ),
        (
            fyrr_reader::IndexVerificationError::IncompatibleIndex,
            WriterError::IncompatibleIndex,
            "incompatible_index",
        ),
    ] {
        assert_eq!(WriterError::from(index), writer);
        assert_eq!(writer.as_str(), wire);
    }
}

#[test]
fn a_storage_failure_keeps_a_closed_cause_and_the_one_wire_code() {
    use super::StorageCause as C;
    use object_store::Error as E;
    let source = || Box::new(std::io::Error::other("private/path")) as _;
    let path = || "namespaces/private/head.json".to_owned();
    let stores = [
        (
            E::Precondition {
                path: path(),
                source: source(),
            },
            C::Precondition,
        ),
        (
            E::AlreadyExists {
                path: path(),
                source: source(),
            },
            C::AlreadyExists,
        ),
        (
            E::NotFound {
                path: path(),
                source: source(),
            },
            C::NotFound,
        ),
        (
            E::PermissionDenied {
                path: path(),
                source: source(),
            },
            C::PermissionDenied,
        ),
        (
            E::Unauthenticated {
                path: path(),
                source: source(),
            },
            C::Unauthenticated,
        ),
        (
            E::Generic {
                store: "private",
                source: source(),
            },
            C::Unavailable,
        ),
    ];
    for (error, cause) in stores {
        let writer = WriterError::from(error);
        assert_eq!(writer, WriterError::Storage(cause));
        assert_eq!(writer.as_str(), "storage_unavailable");
        assert!(writer.provider_allowed());
        assert!(writer.is_storage_unavailable());
        let field = match cause {
            // The code says as much.
            C::Unavailable => String::new(),
            _ => format!(" cause={}", cause.as_str()),
        };
        assert_eq!(writer.cause_field(), field);
    }
    let datasets = [
        (
            lance::Error::from(E::PermissionDenied {
                path: path(),
                source: source(),
            }),
            C::PermissionDenied,
        ),
        (
            lance::Error::from(E::NotFound {
                path: path(),
                source: source(),
            }),
            C::NotFound,
        ),
        (
            lance::Error::wrapped(Box::new(E::Precondition {
                path: path(),
                source: source(),
            })),
            C::Precondition,
        ),
        (
            lance::Error::dataset_already_exists(path()),
            C::AlreadyExists,
        ),
        (
            lance::Error::dataset_not_found(path(), source()),
            C::NotFound,
        ),
        (
            lance::Error::External {
                source: Box::new(E::Unauthenticated {
                    path: path(),
                    source: source(),
                }),
            },
            C::Unauthenticated,
        ),
        (lance::Error::io("private message"), C::Unavailable),
        (
            lance::Error::invalid_input("private message"),
            C::Unavailable,
        ),
    ];
    for (error, cause) in datasets {
        assert_eq!(WriterError::from(error), WriterError::Storage(cause));
    }
    let categories: Vec<_> = [
        C::Precondition,
        C::AlreadyExists,
        C::NotFound,
        C::PermissionDenied,
        C::Unauthenticated,
        C::Unavailable,
    ]
    .map(C::as_str)
    .into();
    assert_eq!(
        categories,
        [
            "precondition",
            "already_exists",
            "not_found",
            "permission_denied",
            "unauthenticated",
            "storage_unavailable"
        ]
    );
    // A storage failure without a known cause, and any other code, logs none.
    assert!(WriterError::StorageUnavailable.is_storage_unavailable());
    assert_eq!(WriterError::StorageUnavailable.cause_field(), "");
    assert!(!WriterError::LeaseLost.is_storage_unavailable());
    assert_eq!(WriterError::LeaseLost.cause_field(), "");
}

/// A directory pull and a commit's scratch space keep their one wire code; only
/// the operator's log names the cause, from a closed set.
#[test]
fn a_pull_and_a_scratch_failure_keep_their_wire_code_and_log_a_closed_cause() {
    use super::PullCause as P;
    let pulls = [
        (P::ClientUnavailable, "client_unavailable"),
        (P::RequestFailed, "request_failed"),
        (P::RetriesExhausted, "retries_exhausted"),
        (P::Unauthorized, "unauthorized"),
        (P::Status, "status"),
        (P::BodyTooLarge, "body_too_large"),
        (P::BodyInvalid, "body_invalid"),
        (P::ShapeInvalid, "shape_invalid"),
        (P::FieldInvalid, "field_invalid"),
        (P::DuplicateId, "duplicate_id"),
        (P::GroupLimit, "group_limit"),
        (P::UnknownGroup, "unknown_group"),
        (P::SnapshotInvalid, "snapshot_invalid"),
    ];
    for (cause, name) in pulls {
        let error = WriterError::DirectoryPull(cause);
        assert_eq!(error.as_str(), "directory_pull_failed");
        assert_eq!(
            serde_json::to_value(error).unwrap(),
            "directory_pull_failed"
        );
        assert_eq!(String::from(error), "directory_pull_failed");
        assert!(!error.provider_allowed());
        assert!(!error.is_storage_unavailable());
        assert_eq!(error.cause_field(), format!(" cause={name}"));
    }
    assert_eq!(WriterError::DirectoryPullFailed.cause_field(), "");
    let scratch = crate::scratch::UNAVAILABLE;
    assert_eq!(scratch.as_str(), "storage_unavailable");
    assert!(scratch.provider_allowed() && scratch.is_storage_unavailable());
    assert_eq!(scratch.cause_field(), " cause=scratch");
}

#[test]
fn a_worker_diagnostic_logs_the_code_its_report_spells() {
    use crate::worker::Diagnostic as D;
    for diagnostic in [
        D::ProviderFailure,
        D::BatchRejected,
        D::InvalidSource,
        D::WorkerFailure,
        D::TimedOut,
        D::InvalidReport,
    ] {
        assert_eq!(
            serde_json::to_value(diagnostic).unwrap(),
            diagnostic.code(),
            "{diagnostic:?}"
        );
    }
}

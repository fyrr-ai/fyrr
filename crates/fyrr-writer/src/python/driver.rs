//! One provider boundary with explicit row and diagnostic policies.
use super::failure_code::FailureCode;
use super::host::{Bounds, Failure, Host, Revisions, Rows};
use crate::batch::{BatchChecker, BatchRejection, KindStats};
use crate::worker::Diagnostic;
use crate::{ProviderReason, Result, WriterError};
use fyrr_core::connector::{ConnectorBatch, SyncKind};

#[derive(Clone, Copy)]
pub(super) enum RowPolicy {
    Optional,
    Forbidden,
    Required,
}

pub(super) struct ErrMap<E> {
    provider: fn(Option<FailureCode>, ProviderReason) -> E,
    tuple: E,
    batch: E,
    pub(super) validation: fn(BatchRejection) -> E,
}

impl<E: Copy> ErrMap<E> {
    pub(super) fn of(&self, failure: Failure) -> E {
        match failure {
            Failure::Provider(code, reason) => (self.provider)(code, reason),
            Failure::Tuple => self.tuple,
            Failure::Batch => self.batch,
        }
    }
}

impl ErrMap<Diagnostic> {
    pub(super) const DRY_RUN: Self = Self {
        provider: |code, reason| match (code, reason) {
            (None, ProviderReason::Other) => Diagnostic::ProviderFailure,
            _ => Diagnostic::ProviderDetail(code, reason),
        },
        tuple: Diagnostic::BatchRejected,
        batch: Diagnostic::BatchRejected,
        validation: |_| Diagnostic::BatchRejected,
    };
}

impl ErrMap<WriterError> {
    pub(super) const NON_CONTENT: Self = Self {
        provider: |code, reason| match (code, reason) {
            (None, ProviderReason::Other) => WriterError::ProviderFailure,
            _ => WriterError::ProviderFailureCause(code.map(FailureCode::as_str), reason),
        },
        tuple: WriterError::BatchInvalid,
        batch: WriterError::BatchInvalid,
        validation: |rejection| match rejection {
            // The checker's own code, which the host chose.
            BatchRejection::Code(code) => code,
            BatchRejection::Invalid(description) => WriterError::from_provider(description),
        },
    };
    pub(super) const CONTENT: Self = Self {
        tuple: WriterError::ProviderFailure,
        ..Self::NON_CONTENT
    };
}

/// What to run: one sync kind of one source, from `cursor`.
pub(super) struct Request<'a> {
    pub(super) source_json: &'a str,
    pub(super) kind: SyncKind,
    pub(super) cursor: Option<&'a str>,
}

/// Runs the request in `host` and passes every checked batch to `on_batch`.
pub(super) async fn drive_provider<E: Copy>(
    host: &mut Host,
    request: &Request<'_>,
    mut revisions: Option<&mut dyn Revisions>,
    checker: &mut BatchChecker,
    policy: RowPolicy,
    errors: ErrMap<E>,
    mut on_batch: impl AsyncFnMut(ConnectorBatch, &mut KindStats) -> Result<(), E>,
) -> Result<(), E> {
    let mut run = host
        .run(
            request.source_json,
            request.kind,
            request.cursor,
            revisions.is_some(),
        )
        .await
        .map_err(|failure| errors.of(failure))?;
    // Every frame and the declared and decoded rows are bounded before they
    // are used, whatever the row policy: a header is as large as the envelope.
    let bounds = Bounds {
        max_bytes: checker.limits.max_bytes,
        // Content rows are bounded as they are inspected, before they are
        // decoded; the checker enforces the same limit on what it is given.
        rows: match policy {
            RowPolicy::Forbidden => Rows::Forbidden,
            RowPolicy::Optional | RowPolicy::Required => Rows::AtMost(checker.limits.max_rows),
        },
    };
    while let Some(item) = run
        .next(
            bounds,
            revisions.as_deref_mut().map(|r| r as &mut dyn Revisions),
        )
        .await
        .map_err(|failure| errors.of(failure))?
    {
        let rows = item.rows;
        if matches!(policy, RowPolicy::Required) && rows.is_none() {
            return Err(errors.batch);
        }
        // The checked batch, with the changes of content rows, is what is prepared.
        let batch = match policy {
            RowPolicy::Required => checker.check_prepared(&item.header, rows.as_ref()),
            RowPolicy::Optional | RowPolicy::Forbidden => {
                checker.check(&item.header, rows.as_ref())
            }
        }
        .map_err(errors.validation)?;
        // The checked batch holds the changes: the Arrow frame they came in
        // is not kept while the batch is embedded and written.
        drop(rows);
        on_batch(batch, &mut checker.stats).await?;
    }
    checker.stats.unread_parts = run.unread_parts;
    if request.kind == SyncKind::Content {
        checker.stats.without_text = run.without_text;
        checker.stats.too_large = run.too_large;
        checker.stats.unsupported_type = run.unsupported_type;
    } else if request.kind == SyncKind::Reconcile
        && let Some(count) = run.without_text
        && let Some(total) = &mut checker.stats.listing_from_start
    {
        // Blank files can be absent from the IDs used to reconcile deletions.
        *total = total.checked_add(count).ok_or(errors.batch)?;
    }
    Ok(())
}

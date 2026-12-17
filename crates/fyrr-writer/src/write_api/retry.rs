//! A key records the number of keyed writes committed at issuance.
//! Absence proves non-application while every later receipt is retained.
use super::*;
use fyrr_core::limits::{Json as Form, digest, digest_json};
use fyrr_core::publication::{WRITE_WINDOW, WriteReceipt};

pub(crate) fn generation(head: &ServingHead) -> u64 {
    head.writes.as_ref().map_or(0, |w| w.generation)
}

fn token(head: &ServingHead, subject: &str, at: u64, nonce: &str) -> String {
    let binding = digest_json(
        &(&head.namespace, &head.incarnation, subject, at, nonce),
        Form::Compact,
    );
    format!("{at}.{nonce}.{binding}")
}

pub(super) async fn issue(config: &Config, subject: &str) -> Result<Response, ApiError> {
    let (existing, _) = resolve_namespace(config, None).await?;
    let (head, policy) = existing
        .filter(|(h, _)| h.content.is_some())
        .ok_or(WriterError::NamespaceNotPublished)?;
    if policy.read_only {
        return Err(WriterError::NamespaceReadOnly.into());
    }
    let idempotency_key = token(&head, subject, generation(&head), &execute::new_id()?);
    Ok(Json(fyrr_core::http_api::WriteKey { idempotency_key }).into_response())
}

pub(crate) struct Retry {
    pub(crate) key: String,
    payload: String,
    at: u64,
}

impl Retry {
    pub(crate) fn payload(&self) -> &str {
        &self.payload
    }
    pub(super) fn bind(
        head: &ServingHead,
        subject: &str,
        key: &str,
        payload: String,
    ) -> Result<Self, ApiError> {
        let mut parts = key.split('.');
        let at = parts
            .next()
            .and_then(|n| n.parse().ok())
            .ok_or(ApiError::KEY_INVALID)?;
        let nonce = parts.next().ok_or(ApiError::KEY_INVALID)?;
        if nonce.len() != 36 || token(head, subject, at, nonce) != key {
            return Err(ApiError::KEY_INVALID);
        }
        Ok(Self {
            key: digest(key.as_bytes()),
            payload,
            at,
        })
    }

    /// Check once before preparing any rows and again under the lease.
    pub(crate) fn lookup(&self, head: &ServingHead) -> Result<Option<WriteResponse>, ApiError> {
        if let Some(window) = &head.writes
            && let Some(receipt) = window.receipts.iter().find(|r| r.key == self.key)
        {
            if receipt.payload != self.payload {
                return Err(ApiError::KEY_CONFLICT);
            }
            return Ok(Some(receipt.response));
        }
        match generation(head).checked_sub(self.at) {
            Some(age) if age <= WRITE_WINDOW as u64 => Ok(None),
            _ => Err(ApiError::KEY_INVALID),
        }
    }

    pub(crate) fn record(&self, head: &mut ServingHead, response: WriteResponse) -> Result<()> {
        let window = head.writes.get_or_insert_default();
        window.generation = window
            .generation
            .checked_add(1)
            .ok_or(WriterError::PublicationSequenceOverflow)?;
        if window.receipts.len() == WRITE_WINDOW {
            window.receipts.remove(0);
        }
        window.receipts.push(WriteReceipt {
            key: self.key.clone(),
            payload: self.payload.clone(),
            response,
        });
        head.schema_version = <ServingHead as fyrr_core::Contract>::VERSION;
        Ok(())
    }
}

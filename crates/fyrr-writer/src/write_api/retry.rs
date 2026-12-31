//! A key records the number of keyed writes committed at issuance.
//! Absence proves non-application while every later receipt is retained.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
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

pub(super) async fn issue(
    config: &Config,
    subject: &str,
    namespace_admin: bool,
) -> Result<Response, ApiError> {
    let (existing, _) = resolve_namespace(config, None).await?;
    let (head, policy) = existing.ok_or(WriterError::NamespaceNotPublished)?;
    let content = head
        .content
        .as_ref()
        .ok_or(WriterError::NamespaceNotPublished)?;
    if policy.read_only {
        return Err(WriterError::NamespaceReadOnly.into());
    }
    let nonce = if namespace_admin {
        // Keep the 36-byte nonce and its 128 random bits. Older writers
        // can still validate this opaque key for ordinary writes.
        let mut bytes = [0; 24];
        bytes[..8].copy_from_slice(&content.sequence.to_be_bytes());
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes[8..])
            .map_err(|_| WriterError::RuntimeUnavailable)?;
        format!("pub-{}", URL_SAFE_NO_PAD.encode(bytes))
    } else {
        execute::new_id()?
    };
    let idempotency_key = token(&head, subject, generation(&head), &nonce);
    Ok(Json(fyrr_core::http_api::WriteKey { idempotency_key }).into_response())
}

pub(crate) struct Retry {
    pub(crate) key: String,
    payload: String,
    at: u64,
    /// Only large requests compare document state with this publication.
    pub(crate) issued: Option<u64>,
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
        large: bool,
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
        let issued = if large && let Some(encoded) = nonce.strip_prefix("pub-") {
            let bytes = URL_SAFE_NO_PAD
                .decode(encoded)
                .map_err(|_| ApiError::KEY_INVALID)?;
            let sequence = u64::from_be_bytes(*bytes.first_chunk().ok_or(ApiError::KEY_INVALID)?);
            if sequence == 0 || head.content.as_ref().is_none_or(|p| sequence > p.sequence) {
                return Err(ApiError::KEY_INVALID);
            }
            Some(sequence)
        } else {
            None
        };
        Ok(Self {
            issued,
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

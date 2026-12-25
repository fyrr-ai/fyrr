//! The keyed hashes of principals and API keys a namespace stores.

use super::StorageError;
use fyrr_core::config::{Config, ProcessEnvironment};

/// The keyed hashes of one config: the HMAC key schedule is built from the
/// hashing key at the first hash and reused by every later one, each framing
/// its parts on a clone of it. A loop builds one and hashes all its values
/// with it, and it lives no longer: the key is read at the loop's first hash,
/// and a changed key reaches the next loop.
pub struct Hasher<'a> {
    config: &'a Config,
    keyed: std::sync::OnceLock<hmac::Hmac<sha2::Sha256>>,
}

impl std::fmt::Debug for Hasher<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hasher").finish_non_exhaustive()
    }
}

impl<'a> Hasher<'a> {
    pub fn new(config: &'a Config) -> Self {
        Self {
            config,
            keyed: std::sync::OnceLock::new(),
        }
    }

    /// The HMAC keyed with the hashing key, built at the first call. A key
    /// that cannot be read fails this call, and the next one reads it again.
    fn keyed(&self) -> Result<&hmac::Hmac<sha2::Sha256>, StorageError> {
        use hmac::KeyInit;
        if let Some(keyed) = self.keyed.get() {
            return Ok(keyed);
        }
        let key = self
            .config
            .identity
            .hashing_key
            .as_ref()
            .ok_or(StorageError::AuthorizationUnavailable)?
            .resolve(&ProcessEnvironment)
            .map_err(|_| StorageError::AuthorizationUnavailable)?;
        let keyed = hmac::Hmac::<sha2::Sha256>::new_from_slice(key.expose().as_bytes())
            .map_err(|_| StorageError::AuthorizationUnavailable)?;
        Ok(self.keyed.get_or_init(|| keyed))
    }

    /// The MAC of `value` in `kind` under the hashing key, scoped to `scope`: a
    /// namespace name, or empty for what every namespace of a deployment shares.
    pub(super) fn mac(
        &self,
        scope: &str,
        kind: &str,
        value: &str,
    ) -> Result<hmac::Hmac<sha2::Sha256>, StorageError> {
        use hmac::Mac;
        let mut mac = self.keyed()?.clone();
        for part in ["fyrr-hmac-2", scope, kind, value] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        Ok(mac)
    }

    /// [`hash_principal`] with this hasher's key.
    pub fn principal(&self, prefix: &str, value: &str) -> Result<String, StorageError> {
        self.in_domain(&self.config.namespace.name, prefix, prefix, value)
    }

    /// `<prefix>:<hex>` of the HMAC of `value` in its own MAC domain and
    /// `scope`. [`Self::mac`] frames every part with its length, so two
    /// different domains or scopes never yield the same MAC input, whatever the
    /// values: a hash in one cannot equal one in another except by an
    /// HMAC-SHA256 collision.
    fn in_domain(
        &self,
        scope: &str,
        prefix: &str,
        domain: &str,
        value: &str,
    ) -> Result<String, StorageError> {
        use hmac::Mac;
        Ok(format!(
            "{prefix}:{}",
            hex::encode(self.mac(scope, domain, value)?.finalize().into_bytes())
        ))
    }
}

fn namespace_mac(
    config: &Config,
    kind: &str,
    value: &str,
) -> Result<hmac::Hmac<sha2::Sha256>, StorageError> {
    Hasher::new(config).mac(config.namespace.name.as_str(), kind, value)
}

pub fn hash_principal(config: &Config, prefix: &str, value: &str) -> Result<String, StorageError> {
    Hasher::new(config).principal(prefix, value)
}

/// The principal key of `config.identity.stdio_user`, trimmed and lowercased so
/// creation, identity rebuilds, and reader authorization all hash the same key
/// and match case-normalized directory users.
pub fn stdio_principal(config: &Config) -> Result<Option<String>, StorageError> {
    config
        .identity
        .stdio_user
        .as_deref()
        .map(|user| hash_principal(config, "key", &user.trim().to_lowercase()))
        .transpose()
}

fn hash_in_domain(
    config: &Config,
    scope: &str,
    prefix: &str,
    domain: &str,
    value: &str,
) -> Result<String, StorageError> {
    Hasher::new(config).in_domain(scope, prefix, domain, value)
}

/// Bind the namespace to the hashing key without using any principal or token as a probe.
#[cfg(feature = "writer-support")]
pub fn hashing_key_mac(config: &Config) -> Result<String, StorageError> {
    use hmac::Mac;
    Ok(format!(
        "mac:{}",
        hex::encode(key_check(config)?.finalize().into_bytes())
    ))
}

#[cfg(feature = "writer-support")]
fn key_check(config: &Config) -> Result<hmac::Hmac<sha2::Sha256>, StorageError> {
    namespace_mac(config, "identity-hashing-key", "v1")
}

/// Verify the published check value in constant time.
#[cfg(feature = "writer-support")]
pub fn hashing_key_matches(config: &Config, published: &str) -> Result<bool, StorageError> {
    use hmac::Mac;
    let mut tag = [0; 32];
    let Some(value) = published.strip_prefix("mac:") else {
        return Ok(false);
    };
    Ok(hex::decode_to_slice(value, &mut tag).is_ok()
        && key_check(config)?.verify_slice(&tag).is_ok())
}

/// The subject key of an API-key secret, as a `key:` hash. Its MAC domain is
/// not the one of `hash_principal(config, "key", …)` (directory users, the
/// stdio subject, OIDC subjects), so no value of those can produce it.
pub fn api_key_subject(config: &Config, secret: &str) -> Result<String, StorageError> {
    api_key_subject_in(config, &config.namespace.name, secret)
}

/// `api_key_subject` in the namespace `namespace`, which need not be the
/// one `config` names.
pub fn api_key_subject_in(
    config: &Config,
    namespace: &str,
    secret: &str,
) -> Result<String, StorageError> {
    hash_in_domain(config, namespace, "key", "api-key-secret", secret)
}

/// The hash of an API-key secret that names no namespace: the same in every
/// namespace that shares a hashing key, so the one published set of keys
/// (`API_KEYS_FILE`) can name a key for all of them. Only that set holds it;
/// each namespace's identity binds `api_key_subject`.
pub fn api_key_deployment_hash(config: &Config, secret: &str) -> Result<String, StorageError> {
    hash_in_domain(config, "", "key", "api-key-secret", secret)
}

/// The principal key an API key acts as: the hash of its name in a domain of
/// its own, apart from every user and from the secret domain.
#[cfg(feature = "writer-support")]
pub fn api_key_principal(config: &Config, name: &str) -> Result<String, StorageError> {
    hash_in_domain(config, &config.namespace.name, "key", "api-key-name", name)
}

pub fn verify_hash(
    config: &Config,
    kind: &str,
    value: &str,
    signature: &[u8],
) -> Result<(), StorageError> {
    use hmac::Mac;
    namespace_mac(config, kind, value)?
        .verify_slice(signature)
        .map_err(|_| StorageError::StaleCursor)
}

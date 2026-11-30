//! The identity artifact: one published, versioned
//! snapshot per namespace that maps each canonical user to reader tokens. The
//! reader only looks callers up in it, never calls a provider at query time.
//! Principal keys and tokens are hashed; the artifact is a token dictionary
//! with compact per-user index lists, published as full snapshots.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

use crate::config::{ApiKeyRole, is_namespace_prefix};
use crate::limits::check_id;
use crate::version::{Contract, SchemaVersion};

/// The identity artifact contract version written by this build.
pub const IDENTITY_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(2, 0);

/// The API-keys artifact contract version written by this build.
pub const API_KEYS_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(1, 0);

/// One identity artifact generation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct IdentityArtifact {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    pub generation: u64,
    /// How principal keys and tokens were hashed.
    pub hashing: HashingScheme,
    /// Hashed reader tokens (`tok:<64 lowercase hex>`, the HMAC-SHA256 of the
    /// raw token); principals refer to them by index.
    pub tokens: Vec<String>,
    pub principals: Vec<Principal>,
    /// Whether it holds a published directory read. A reader configured with a
    /// directory provider serves no other identity.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub directory: bool,
    /// What the writer built it from. Readers do not look at it: only the writer
    /// refuses an identity without it, or with a form of it that it does not know.
    #[serde(
        default,
        deserialize_with = "known_inputs",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<serde_json::Value>")]
    pub inputs: Option<Vec<IdentityInput>>,
    /// Hashed issuer/subject bindings; never taken from unverified token claims.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subjects: Vec<SubjectBinding>,
}

/// Keyed hashing of principal keys and tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HashingScheme {
    /// `hmac-sha256`.
    pub algorithm: String,
    /// Identifier of the namespace hashing key (never the key itself).
    pub key_id: String,
}

/// A canonical user and the indexes of its tokens in `tokens`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Principal {
    /// Hashed canonical user key (`key:<64 lowercase hex>`, the HMAC-SHA256 of
    /// e.g. the corporate e-mail).
    pub key: String,
    pub tokens: Vec<u32>,
    /// Group memberships, as indexes into the same token dictionary.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<u32>,
}

/// A hashed subject mapped to a principal: an issuer-scoped OIDC subject, or
/// an API-key secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubjectBinding {
    pub subject: String,
    pub principal: String,
}

/// One input snapshot of the build.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityInput {
    /// `source` (a connector principal snapshot) or `directory`.
    pub kind: IdentityInputKind,
    /// Source ID, or the directory provider name.
    pub id: String,
    /// Object key of the immutable snapshot, relative to the namespace root.
    pub object: String,
    pub digest: String,
    pub read_at: DateTime<Utc>,
}

/// The inputs, or none when this build does not know their form.
fn known_inputs<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<IdentityInput>>, D::Error> {
    let inputs = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(inputs).ok())
}

/// The origin of an identity input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityInputKind {
    Source,
    Directory,
}

impl IdentityArtifact {
    pub fn principal_for_subject(&self, subject: &str) -> Option<&Principal> {
        let binding = self.subjects.iter().find(|b| b.subject == subject)?;
        self.principals.iter().find(|p| p.key == binding.principal)
    }
}

impl Contract for IdentityArtifact {
    const NAME: &'static str = "identity-artifact";
    const VERSION: SchemaVersion = IDENTITY_CONTRACT_VERSION;

    fn validate(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_id("hashing.key_id", &self.hashing.key_id)?;
        if self.hashing.algorithm != "hmac-sha256" {
            return Err("hashing.algorithm must be hmac-sha256".into());
        }
        let mut tokens = BTreeSet::new();
        for (index, token) in self.tokens.iter().enumerate() {
            if !is_hashed(token, TOKEN_PREFIX) {
                return Err(format!(
                    "tokens[{index}] is not a hashed token ({TOKEN_PREFIX}<64 hex>)"
                ));
            }
            if !tokens.insert(token) {
                return Err("tokens has duplicates".into());
            }
        }
        let mut keys = BTreeSet::new();
        for (index, principal) in self.principals.iter().enumerate() {
            if !is_hashed(&principal.key, KEY_PREFIX) {
                return Err(format!(
                    "principals[{index}].key is not a hashed key ({KEY_PREFIX}<64 hex>)"
                ));
            }
            if !keys.insert(&principal.key) {
                return Err(format!("principals[{index}]: duplicate key"));
            }
            if principal
                .tokens
                .iter()
                .any(|token| *token as usize >= self.tokens.len())
            {
                return Err(format!("principals[{index}]: token index out of range"));
            }
        }
        let mut subjects = BTreeSet::new();
        for binding in &self.subjects {
            if !is_hashed(&binding.subject, KEY_PREFIX)
                || !keys.contains(&binding.principal)
                || !subjects.insert(&binding.subject)
            {
                return Err("subject binding invalid".into());
            }
        }
        for principal in &self.principals {
            let groups: BTreeSet<_> = principal.groups.iter().collect();
            let tokens: BTreeSet<_> = principal.tokens.iter().collect();
            if groups.len() != principal.groups.len()
                || tokens.len() != principal.tokens.len()
                || !groups.is_subset(&tokens)
            {
                return Err("principal group membership invalid".into());
            }
        }
        Ok(())
    }
}

/// The API keys of a deployment, published once under the storage root and
/// read by every reader of it. A key is the keyed hash of its secret; the
/// artifact never holds a secret, a name or a reader token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ApiKeysArtifact {
    pub schema_version: SchemaVersion,
    pub keys: Vec<ApiKeyGrant>,
}

/// One published API key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ApiKeyGrant {
    /// `key:<64 lowercase hex>`, the keyed hash of the secret. The same hash
    /// binds the key in the identity artifact of each namespace.
    pub subject: String,
    pub roles: Vec<ApiKeyRole>,
    /// The key acts only in namespaces whose name starts with this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace_prefix: Option<String>,
}

impl ApiKeysArtifact {
    pub fn grant(&self, subject: &str) -> Option<&ApiKeyGrant> {
        self.keys.iter().find(|key| key.subject == subject)
    }
}

impl Contract for ApiKeysArtifact {
    const NAME: &'static str = "api-keys-artifact";
    const VERSION: SchemaVersion = API_KEYS_CONTRACT_VERSION;

    fn validate(&self) -> Result<(), String> {
        let mut subjects = BTreeSet::new();
        for key in &self.keys {
            if !is_hashed(&key.subject, KEY_PREFIX) || !subjects.insert(&key.subject) {
                return Err("keys[].subject must be a distinct hashed key".into());
            }
            if key.roles.is_empty() {
                return Err("keys[].roles must not be empty".into());
            }
            if key
                .namespace_prefix
                .as_deref()
                .is_some_and(|prefix| !is_namespace_prefix(prefix))
            {
                return Err("keys[].namespace_prefix is not a namespace prefix".into());
            }
        }
        Ok(())
    }
}

/// Prefix of a hashed reader token.
pub const TOKEN_PREFIX: &str = "tok:";
/// Prefix of a hashed principal key.
pub const KEY_PREFIX: &str = "key:";

/// `<prefix><64 lowercase hex>`: the artifact never holds raw identities or
/// tokens, so `usr:…`, `grp:…` or an e-mail is refused.
pub(crate) fn is_hashed(value: &str, prefix: &str) -> bool {
    crate::limits::prefixed_hex(value, prefix, 64)
}

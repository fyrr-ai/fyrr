//! The identity artifact: one published, versioned
//! snapshot per namespace that maps each canonical user to reader tokens. The
//! reader only looks callers up in it, never calls a provider at query time.
//! Principal keys and tokens are hashed; the artifact is a token dictionary
//! with compact per-user index lists, published as full snapshots.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

use crate::config::{ApiKeyRole, is_namespace_prefix, prefix_allows};
use crate::limits::check_id;
use crate::version::{Contract, SchemaVersion};

/// The identity artifact contract version written by this build.
pub const IDENTITY_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(3, 2);

/// The API-keys artifact contract version written by this build.
pub const API_KEYS_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(1, 1);
/// Keep the original format when no key needs a limit.
pub const API_KEYS_BASE_VERSION: SchemaVersion = SchemaVersion::new(1, 0);

/// One identity artifact generation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct IdentityArtifact {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    pub generation: u64,
    /// How principal keys and tokens were hashed.
    pub hashing: HashingScheme,
    /// Namespace-scoped MAC of a fixed message in its own domain. Absent in 3.0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hashing_key_mac: Option<String>,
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
    /// Set on a copy of a namespace whose rights were synchronized: the reads
    /// the copy's rights still wait for. While it is not accepted, readers
    /// admit no row of a withheld source (`Recovery::withheld`) through its readers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<Recovery>,
}

/// The recovery gate of a copied namespace: what it carried of the source's
/// rights, which reads must follow the copy before any of them is served, and
/// which have. Unlike the rest of the contract it refuses a field it does
/// not know: a gate of a shape this build cannot read is never taken for open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Recovery {
    /// The oldest read the carried rights were taken from.
    pub rights_as_of: DateTime<Utc>,
    /// When the copy was made, by the clock of the writer that made it: a
    /// read that clears an entry is made after it.
    pub copied_at: DateTime<Utc>,
    /// The source's identity inputs, sealed for this namespace. Only an
    /// explicit acceptance makes them inputs; until then no right is read from
    /// them. Readers do not look at them. Unlike `inputs`, an entry of a form
    /// this build does not know refuses the whole artifact.
    #[serde(
        default,
        deserialize_with = "carried_inputs",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Vec<CarriedInput>>")]
    pub carried: Option<Vec<IdentityInput>>,
    /// The reads that must follow the copy: `<source>:<kind>`, the kind being
    /// `permissions`, `members` or `reconcile`, and `directory`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub required: BTreeSet<String>,
    /// Those of `required` that have followed it.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub cleared: BTreeSet<String>,
    /// The sources whose rows or reads the copy carried, the write API's aside.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub drop: BTreeSet<String>,
    /// When the operator accepted the carried rights; the gate is then open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_at: Option<DateTime<Utc>>,
}

/// The reads of a source that a recovery can require.
const RECOVERY_KINDS: [&str; 3] = ["permissions", "members", "reconcile"];

/// The required read of a directory.
pub const RECOVERY_DIRECTORY: &str = "directory";

impl Recovery {
    /// The sources of `drop` and `required` that have not read both their
    /// permissions and their listing since the copy: no reader of one of their
    /// rows is trusted, whatever it names.
    pub fn withheld(&self) -> BTreeSet<&str> {
        let required = self
            .required
            .iter()
            .filter_map(|entry| entry.split_once(':').map(|(source, _)| source));
        let mut withheld: BTreeSet<&str> = self
            .drop
            .iter()
            .map(String::as_str)
            .chain(required)
            .collect();
        if !withheld.is_empty() && !self.cleared.is_empty() {
            withheld.retain(|source| {
                !(cleared_contains(&self.cleared, source, "permissions")
                    && cleared_contains(&self.cleared, source, "reconcile"))
            });
        }
        withheld
    }
}

/// Whether `cleared` contains `"{source}:{kind}"`, built on the stack for
/// bounded identifiers so recovery queries avoid per-source allocations.
fn cleared_contains(cleared: &BTreeSet<String>, source: &str, kind: &str) -> bool {
    let needed = source.len().saturating_add(1).saturating_add(kind.len());
    let mut stack = [0u8; crate::limits::MAX_ID_BYTES + 16];
    if needed <= stack.len() {
        stack[..source.len()].copy_from_slice(source.as_bytes());
        stack[source.len()] = b':';
        stack[source.len() + 1..needed].copy_from_slice(kind.as_bytes());
        if let Ok(key) = std::str::from_utf8(&stack[..needed]) {
            return cleared.contains(key);
        }
    }
    cleared.contains(&format!("{source}:{kind}"))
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
    /// Active linked accounts by source, as indexes into the same token dictionary.
    /// Operator grants and group memberships never establish ownership.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub accounts: std::collections::BTreeMap<String, Vec<u32>>,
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

/// An identity input as a recovery carries it: a field this build does not
/// know refuses it.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct CarriedInput {
    kind: IdentityInputKind,
    id: String,
    object: String,
    digest: String,
    read_at: DateTime<Utc>,
}

/// The carried inputs, each of a form this build knows.
fn carried_inputs<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<IdentityInput>>, D::Error> {
    let carried = Option::<Vec<CarriedInput>>::deserialize(deserializer)?;
    Ok(carried.map(|inputs| {
        inputs
            .into_iter()
            .map(|input| IdentityInput {
                kind: input.kind,
                id: input.id,
                object: input.object,
                digest: input.digest,
                read_at: input.read_at,
            })
            .collect()
    }))
}

/// Whether the `inputs` of the stored identity artifact `bytes` are each of a
/// form this build knows whole, as [`Recovery::carried`] requires: none has a
/// field or a kind that reading them as [`IdentityInput`] would drop.
pub fn inputs_known_whole(bytes: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Stored {
        #[serde(default)]
        #[allow(dead_code)]
        inputs: Option<Vec<CarriedInput>>,
    }
    serde_json::from_slice::<Stored>(bytes).is_ok()
}

/// The origin of an identity input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IdentityInputKind {
    Source,
    Directory,
}

impl IdentityArtifact {
    /// The recovery gate, while it is closed.
    pub fn closed(&self) -> Option<&Recovery> {
        self.recovery.as_ref().filter(|r| r.accepted_at.is_none())
    }
}

/// One entry in a sorted key index: an inline 8-byte prefix of the key (after
/// `key:` when present) paired with the item's position in the artifact list.
#[derive(Debug, Clone, Copy)]
struct IndexEntry {
    prefix: u64,
    pos: usize,
}

/// First 8 bytes after `"key:"` (or of the whole string when unprefixed),
/// packed big-endian for cache-friendly comparisons.
fn key_prefix(value: &str) -> u64 {
    let bytes = value.strip_prefix(KEY_PREFIX).unwrap_or(value).as_bytes();
    if let Some(head) = bytes.first_chunk::<8>() {
        u64::from_be_bytes(*head)
    } else {
        let mut head = [0u8; 8];
        head[..bytes.len()].copy_from_slice(bytes);
        u64::from_be_bytes(head)
    }
}

/// An identity artifact with its principals indexed by key and its subject
/// bindings by subject, built once as the artifact is read. A lookup finds the
/// first matching entry in stored order, without relying on the stored order.
/// The index holds inline prefixes and positions only.
#[derive(Debug)]
pub struct IndexedIdentity {
    artifact: IdentityArtifact,
    /// Entries of `principals`, ordered by `(prefix, key, pos)`.
    by_key: Vec<IndexEntry>,
    /// Entries of `subjects`, ordered by `(prefix, subject, pos)`.
    by_subject: Vec<IndexEntry>,
}

impl From<IdentityArtifact> for IndexedIdentity {
    fn from(artifact: IdentityArtifact) -> Self {
        let by_key = positions(&artifact.principals, |p| p.key.as_str());
        let by_subject = positions(&artifact.subjects, |b| b.subject.as_str());
        Self {
            artifact,
            by_key,
            by_subject,
        }
    }
}

/// Positions of `items` paired with inline 8-byte key prefixes, sorted by
/// `(prefix, name, pos)`.
fn positions<T>(items: &[T], name: impl Fn(&T) -> &str) -> Vec<IndexEntry> {
    let mut entries: Vec<IndexEntry> = items
        .iter()
        .enumerate()
        .map(|(pos, item)| IndexEntry {
            prefix: key_prefix(name(item)),
            pos,
        })
        .collect();
    entries.sort_unstable_by(|a, b| {
        a.prefix
            .cmp(&b.prefix)
            .then_with(|| name(&items[a.pos]).cmp(name(&items[b.pos])))
            .then_with(|| a.pos.cmp(&b.pos))
    });
    entries
}

impl IndexedIdentity {
    /// The principal of `key`.
    pub fn principal(&self, key: &str) -> Option<&Principal> {
        first(&self.artifact.principals, &self.by_key, key, |p| {
            p.key.as_str()
        })
    }

    /// The principal bound to `subject`.
    pub fn principal_for_subject(&self, subject: &str) -> Option<&Principal> {
        let binding = first(&self.artifact.subjects, &self.by_subject, subject, |b| {
            b.subject.as_str()
        })?;
        self.principal(&binding.principal)
    }
}

/// The first of `items`, in their stored order, whose name is `wanted`;
/// `order` holds entries sorted by `(prefix, name, pos)`.
fn first<'a, T>(
    items: &'a [T],
    order: &[IndexEntry],
    wanted: &str,
    name: impl Fn(&T) -> &str,
) -> Option<&'a T> {
    let wanted_prefix = key_prefix(wanted);
    let at = order.partition_point(|entry| {
        entry.prefix < wanted_prefix
            || (entry.prefix == wanted_prefix && name(&items[entry.pos]) < wanted)
    });
    let entry = order.get(at)?;
    let item = &items[entry.pos];
    (entry.prefix == wanted_prefix && name(item) == wanted).then_some(item)
}

impl std::ops::Deref for IndexedIdentity {
    type Target = IdentityArtifact;
    fn deref(&self) -> &IdentityArtifact {
        &self.artifact
    }
}

impl Serialize for IndexedIdentity {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.artifact.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for IndexedIdentity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        IdentityArtifact::deserialize(deserializer).map(Self::from)
    }
}

impl Contract for IndexedIdentity {
    const NAME: &'static str = IdentityArtifact::NAME;
    const VERSION: SchemaVersion = IdentityArtifact::VERSION;
    const CHECK_DOCUMENT: Option<crate::version::DocumentCheck> = IdentityArtifact::CHECK_DOCUMENT;
    const CHECK_DOCUMENT_IN_DESERIALIZE: bool = IdentityArtifact::CHECK_DOCUMENT_IN_DESERIALIZE;

    fn schema_version(&self) -> SchemaVersion {
        self.artifact.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        self.artifact.validate_header_and_tokens()?;
        self.artifact
            .validate_with_index(&self.by_key, &self.by_subject)
    }
}

fn bytes_prefix(bytes: &[u8; 64]) -> u64 {
    u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

impl IdentityArtifact {
    fn validate_header_and_tokens(&self) -> Result<(), String> {
        check_id("namespace", &self.namespace)?;
        check_id("hashing.key_id", &self.hashing.key_id)?;
        if self.hashing.algorithm != "hmac-sha256" {
            return Err("hashing.algorithm must be hmac-sha256".into());
        }
        if let Some(mac) = &self.hashing_key_mac
            && !is_hashed(mac, "mac:")
        {
            return Err("hashing_key_mac must be mac:<64 lowercase hex>".into());
        }
        // The writer stores tokens in strictly ascending order; check that in
        // one pass without allocating, falling back to sorting inline prefixes
        // when unsorted.
        let mut prev: Option<&[u8; 64]> = None;
        let mut unsorted_at = None;
        for (index, token) in self.tokens.iter().enumerate() {
            let Some(bytes) = hashed_bytes(token, TOKEN_PREFIX) else {
                return Err(format!(
                    "tokens[{index}] is not a hashed token ({TOKEN_PREFIX}<64 hex>)"
                ));
            };
            if let Some(last) = prev {
                match last.cmp(bytes) {
                    std::cmp::Ordering::Less => {}
                    std::cmp::Ordering::Equal => return Err("tokens has duplicates".into()),
                    std::cmp::Ordering::Greater => {
                        unsorted_at = Some(index);
                        break;
                    }
                }
            }
            prev = Some(bytes);
        }
        let Some(split) = unsorted_at else {
            return Ok(());
        };
        // Stop at the first malformed token so a duplicate before it still
        // wins over the malformed entry.
        let mut invalid_at = None;
        let mut entries: Vec<(u64, &[u8; 64])> = Vec::with_capacity(self.tokens.len());
        for token in &self.tokens[..split] {
            let bytes: &[u8; 64] = (&token.as_bytes()[TOKEN_PREFIX.len()..])
                .try_into()
                .unwrap_or_else(|_| unreachable!("validated as {TOKEN_PREFIX}<64 hex>"));
            entries.push((bytes_prefix(bytes), bytes));
        }
        for (offset, token) in self.tokens[split..].iter().enumerate() {
            let Some(bytes) = hashed_bytes(token, TOKEN_PREFIX) else {
                invalid_at = Some(split + offset);
                break;
            };
            entries.push((bytes_prefix(bytes), bytes));
        }
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
        if entries
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0 && pair[0].1 == pair[1].1)
        {
            return Err("tokens has duplicates".into());
        }
        if let Some(index) = invalid_at {
            return Err(format!(
                "tokens[{index}] is not a hashed token ({TOKEN_PREFIX}<64 hex>)"
            ));
        }
        Ok(())
    }

    fn validate_with_index(
        &self,
        by_key: &[IndexEntry],
        by_subject: &[IndexEntry],
    ) -> Result<(), String> {
        // `by_key` groups equal keys in ascending stored order, so the smallest
        // second position across all adjacent equal pairs is the first
        // principal whose key repeats.
        let first_duplicate = by_key
            .windows(2)
            .filter(|pair| {
                pair[0].prefix == pair[1].prefix
                    && self.principals[pair[0].pos].key == self.principals[pair[1].pos].key
            })
            .map(|pair| pair[1].pos)
            .min();
        let token_count = self.tokens.len();
        let mut groups_invalid = false;
        let mut scratch_tokens = Vec::new();
        let mut scratch_groups = Vec::new();
        for (index, principal) in self.principals.iter().enumerate() {
            if !is_hashed(&principal.key, KEY_PREFIX) {
                return Err(format!(
                    "principals[{index}].key is not a hashed key ({KEY_PREFIX}<64 hex>)"
                ));
            }
            if first_duplicate == Some(index) {
                return Err(format!("principals[{index}]: duplicate key"));
            }
            check_principal_tokens(
                index,
                principal,
                token_count,
                &mut groups_invalid,
                &mut scratch_tokens,
                &mut scratch_groups,
            )?;
        }
        if by_subject.windows(2).any(|pair| {
            pair[0].prefix == pair[1].prefix
                && self.subjects[pair[0].pos].subject == self.subjects[pair[1].pos].subject
        }) {
            return Err("subject binding invalid".into());
        }
        if self.subjects.len().saturating_mul(16) < self.principals.len() {
            for binding in &self.subjects {
                if !is_hashed(&binding.subject, KEY_PREFIX)
                    || first(&self.principals, by_key, &binding.principal, |p| {
                        p.key.as_str()
                    })
                    .is_none()
                {
                    return Err("subject binding invalid".into());
                }
            }
        } else {
            let mut by_principal: Vec<(u64, &[u8; 64])> = Vec::with_capacity(self.subjects.len());
            for binding in &self.subjects {
                if !is_hashed(&binding.subject, KEY_PREFIX) {
                    return Err("subject binding invalid".into());
                }
                let Some(principal) = binding
                    .principal
                    .strip_prefix(KEY_PREFIX)
                    .and_then(|tail| <&[u8; 64]>::try_from(tail.as_bytes()).ok())
                else {
                    return Err("subject binding invalid".into());
                };
                by_principal.push((bytes_prefix(principal), principal));
            }
            by_principal.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
            let mut k = 0;
            for (prefix, wanted) in by_principal {
                while k < by_key.len()
                    && (by_key[k].prefix < prefix
                        || (by_key[k].prefix == prefix
                            && &self.principals[by_key[k].pos].key.as_bytes()[KEY_PREFIX.len()..]
                                < wanted.as_slice()))
                {
                    k += 1;
                }
                if k == by_key.len()
                    || by_key[k].prefix != prefix
                    || &self.principals[by_key[k].pos].key.as_bytes()[KEY_PREFIX.len()..]
                        != wanted.as_slice()
                {
                    return Err("subject binding invalid".into());
                }
            }
        }
        self.validate_recovery()?;
        if groups_invalid {
            return Err("principal group membership invalid".into());
        }
        Ok(())
    }

    fn validate_recovery(&self) -> Result<(), String> {
        if let Some(recovery) = &self.recovery {
            let entry = |entry: &String| {
                entry == RECOVERY_DIRECTORY
                    || entry.split_once(':').is_some_and(|(source, kind)| {
                        check_id("recovery source", source).is_ok()
                            && !source.contains(':')
                            && RECOVERY_KINDS.contains(&kind)
                    })
            };
            if !recovery.required.iter().all(entry)
                || !recovery.cleared.iter().all(entry)
                || !recovery.drop.iter().all(|source| {
                    check_id("recovery source", source).is_ok() && !source.contains(':')
                })
            {
                return Err("recovery invalid".into());
            }
        }
        Ok(())
    }
}

fn check_principal_tokens(
    index: usize,
    principal: &Principal,
    token_count: usize,
    groups_invalid: &mut bool,
    scratch_tokens: &mut Vec<u32>,
    scratch_groups: &mut Vec<u32>,
) -> Result<(), String> {
    let mut tokens_ascending = true;
    let mut prev: Option<u32> = None;
    for &token in &principal.tokens {
        if token as usize >= token_count {
            return Err(format!("principals[{index}]: token index out of range"));
        }
        if prev.is_some_and(|p| p >= token) {
            tokens_ascending = false;
        }
        prev = Some(token);
    }
    for (source, accounts) in &principal.accounts {
        check_id("source", source)?;
        if !valid_group_membership(
            &principal.tokens,
            tokens_ascending,
            accounts,
            scratch_tokens,
            scratch_groups,
        ) {
            return Err(format!("principals[{index}]: invalid account indexes"));
        }
    }
    if !*groups_invalid
        && !valid_group_membership(
            &principal.tokens,
            tokens_ascending,
            &principal.groups,
            scratch_tokens,
            scratch_groups,
        )
    {
        *groups_invalid = true;
    }
    Ok(())
}

/// Whether `groups` is a subset of `tokens` and both lists hold distinct
/// entries, given whether `tokens` was already observed to be strictly
/// ascending.
fn valid_group_membership(
    tokens: &[u32],
    tokens_ascending: bool,
    groups: &[u32],
    scratch_tokens: &mut Vec<u32>,
    scratch_groups: &mut Vec<u32>,
) -> bool {
    if groups.len() > tokens.len() {
        return false;
    }
    let groups_ascending = groups.windows(2).all(|pair| pair[0] < pair[1]);
    let sorted_tokens = if tokens_ascending {
        tokens
    } else {
        scratch_tokens.clear();
        scratch_tokens.extend_from_slice(tokens);
        scratch_tokens.sort_unstable();
        if scratch_tokens.windows(2).any(|pair| pair[0] == pair[1]) {
            return false;
        }
        scratch_tokens.as_slice()
    };
    let sorted_groups = if groups_ascending {
        groups
    } else {
        scratch_groups.clear();
        scratch_groups.extend_from_slice(groups);
        scratch_groups.sort_unstable();
        if scratch_groups.windows(2).any(|pair| pair[0] == pair[1]) {
            return false;
        }
        scratch_groups.as_slice()
    };
    sorted_subset(sorted_groups, sorted_tokens)
}

/// Whether every element of strictly ascending `needles` appears in strictly
/// ascending `haystack`.
fn sorted_subset(needles: &[u32], haystack: &[u32]) -> bool {
    let mut i = 0;
    for &needle in needles {
        while i < haystack.len() && haystack[i] < needle {
            i += 1;
        }
        if i == haystack.len() || haystack[i] != needle {
            return false;
        }
        i += 1;
    }
    true
}

impl Contract for IdentityArtifact {
    const NAME: &'static str = "identity-artifact";
    const VERSION: SchemaVersion = IDENTITY_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        self.validate_header_and_tokens()?;
        let by_key = positions(&self.principals, |p| p.key.as_str());
        let by_subject = positions(&self.subjects, |b| b.subject.as_str());
        self.validate_with_index(&by_key, &by_subject)
    }
}

/// The API keys of a deployment, published once under the storage root and
/// read by every reader of it. A key is the keyed hash of its secret; the
/// artifact never holds a secret, a name or a reader token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ApiKeysArtifact {
    pub schema_version: SchemaVersion,
    pub keys: Vec<ApiKeyGrant>,
    /// Separate from `keys` so older readers refuse these keys altogether.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limited_keys: Vec<LimitedApiKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LimitedApiKey {
    pub grant: ApiKeyGrant,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sources: Option<Vec<String>>,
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
    fn limited(&self, subject: &str) -> Option<&LimitedApiKey> {
        self.limited_keys
            .iter()
            .find(|key| key.grant.subject == subject)
    }

    /// Check wall time on each use, including a recheck of a cached grant.
    pub fn grant(&self, subject: &str) -> Option<&ApiKeyGrant> {
        self.keys
            .iter()
            .find(|key| key.subject == subject)
            .or_else(|| {
                let key = self.limited(subject)?;
                key.expires_at
                    .is_none_or(|end| crate::clock::now() < end)
                    .then_some(&key.grant)
            })
    }

    pub fn sources(&self, subject: &str) -> Option<&[String]> {
        self.limited(subject)?.sources.as_deref()
    }
}

impl ApiKeyGrant {
    /// Whether the key may use a route that needs one of `roles`, in the
    /// namespace `namespace`: one its `namespace_prefix` starts. A route that
    /// names no namespace (`None`) needs only the role; the prefix then limits
    /// what it lists.
    pub fn allows(&self, roles: &[ApiKeyRole], namespace: Option<&str>) -> bool {
        roles.iter().any(|role| self.roles.contains(role))
            && namespace.is_none_or(|name| prefix_allows(self.namespace_prefix.as_deref(), name))
    }
}

impl Contract for ApiKeysArtifact {
    const NAME: &'static str = "api-keys-artifact";
    const VERSION: SchemaVersion = API_KEYS_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    fn validate(&self) -> Result<(), String> {
        let mut subjects = BTreeSet::new();
        for key in &self.limited_keys {
            if key.expires_at.is_none() && key.sources.is_none()
                || key
                    .sources
                    .as_ref()
                    .is_some_and(|ids| !crate::config::valid_key_sources(ids))
            {
                return Err("limited_keys[] needs a valid expiry or source list".into());
            }
        }
        for key in self
            .keys
            .iter()
            .chain(self.limited_keys.iter().map(|k| &k.grant))
        {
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
pub(crate) const TOKEN_PREFIX: &str = "tok:";
/// Prefix of a hashed principal key.
pub(crate) const KEY_PREFIX: &str = "key:";

/// Returns the 64 lowercase hex bytes after `prefix`, or `None` if `value` is
/// not `<prefix><64 lowercase hex>`.
pub(crate) fn hashed_bytes<'a>(value: &'a str, prefix: &str) -> Option<&'a [u8; 64]> {
    let bytes: &[u8; 64] = value.strip_prefix(prefix)?.as_bytes().try_into().ok()?;
    let mut valid = true;
    for &b in bytes {
        valid &= b.is_ascii_digit() | matches!(b, b'a'..=b'f');
    }
    valid.then_some(bytes)
}

/// `<prefix><64 lowercase hex>`: the artifact never holds raw identities or
/// tokens, so `usr:…`, `grp:…` or an e-mail is refused.
pub(crate) fn is_hashed(value: &str, prefix: &str) -> bool {
    hashed_bytes(value, prefix).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A key holds a route when it has one of its roles and, where the route
    /// names a namespace, its prefix starts that name.
    #[test]
    fn a_key_holds_a_route_by_role_and_namespace_prefix() {
        use ApiKeyRole::{Admin, List, Read, Write};
        let grant = |roles: &[ApiKeyRole], prefix: Option<&str>| ApiKeyGrant {
            subject: format!("{KEY_PREFIX}{}", "0".repeat(64)),
            roles: roles.to_vec(),
            namespace_prefix: prefix.map(str::to_owned),
        };
        let writer = grant(&[Write], Some("team-"));
        assert!(writer.allows(&[Write], Some("team-a")));
        assert!(writer.allows(&[Read, Write], Some("team-")));
        assert!(!writer.allows(&[Write], Some("other")));
        assert!(!writer.allows(&[Write], Some("team")));
        assert!(!writer.allows(&[Admin], Some("team-a")));
        assert!(!writer.allows(&[], Some("team-a")));
        assert!(writer.allows(&[Write], None));
        assert!(!writer.allows(&[List], None));
        let unlimited = grant(&[Read, Admin], None);
        assert!(unlimited.allows(&[Admin], Some("any")));
        assert!(unlimited.allows(&[Read], None));
        assert!(!unlimited.allows(&[Write], Some("any")));
    }

    fn principal(key: &str) -> Principal {
        Principal {
            accounts: Default::default(),
            key: key.into(),
            tokens: vec![0],
            groups: Vec::new(),
        }
    }
    fn binding(subject: &str, principal: &str) -> SubjectBinding {
        SubjectBinding {
            subject: subject.into(),
            principal: principal.into(),
        }
    }

    /// The index finds what the linear lookup finds for every subject and
    /// key, whatever the stored order, duplicates and absent ones included.
    #[test]
    fn the_index_finds_what_the_linear_lookup_finds() {
        let mut artifact: IdentityArtifact = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap();
        // Not ascending, with repeated keys, repeated subjects, and keys that
        // share the same 8-byte inline prefix after `"key:"` (plus an
        // unprefixed string with that same 8-byte prefix).
        let shared_a = format!("{KEY_PREFIX}01234567{}", "a".repeat(56));
        let shared_b = format!("{KEY_PREFIX}01234567{}", "b".repeat(56));
        let subj_a = format!("{KEY_PREFIX}89abcdef{}", "a".repeat(56));
        let subj_b = format!("{KEY_PREFIX}89abcdef{}", "b".repeat(56));
        artifact.principals = [
            "k3",
            shared_b.as_str(),
            "k1",
            "01234567",
            shared_a.as_str(),
            "k2",
            "k1",
            shared_a.as_str(),
            "k0",
        ]
        .into_iter()
        .map(principal)
        .collect();
        artifact.principals[6].tokens = vec![1];
        artifact.principals[7].tokens = vec![2];
        artifact.subjects = vec![
            binding("s2", "k2"),
            binding(&subj_b, &shared_b),
            binding("s1", "k1"),
            binding(&subj_a, &shared_a),
            binding("s2", "k3"),
            binding(&subj_a, &shared_b),
            binding("s9", "absent"),
            binding("s0", "k0"),
        ];
        let linear_principal_for_subject = |subject: &str| {
            let binding = artifact.subjects.iter().find(|b| b.subject == subject)?;
            artifact
                .principals
                .iter()
                .find(|p| p.key == binding.principal)
        };
        let indexed = IndexedIdentity::from(artifact.clone());
        for subject in [
            "s0",
            "s1",
            "s2",
            "s9",
            "s5",
            "",
            "s",
            subj_a.as_str(),
            subj_b.as_str(),
            "89abcdef",
        ] {
            assert_eq!(
                indexed.principal_for_subject(subject),
                linear_principal_for_subject(subject),
                "{subject}"
            );
        }
        for key in [
            "k0",
            "k1",
            "k2",
            "k3",
            "k4",
            "absent",
            "",
            "01234567",
            shared_a.as_str(),
            shared_b.as_str(),
        ] {
            assert_eq!(
                indexed.principal(key),
                artifact.principals.iter().find(|p| p.key == key),
                "{key}"
            );
        }
        assert_eq!(indexed.principal("k1").unwrap().tokens, [0], "the first k1");
        assert_eq!(
            indexed.principal(&shared_a).unwrap().tokens,
            [0],
            "the first colliding-prefix key"
        );
        assert_eq!(*indexed, artifact);
        let empty = IndexedIdentity::from(IdentityArtifact {
            principals: Vec::new(),
            subjects: Vec::new(),
            ..artifact
        });
        assert!(empty.principal_for_subject("s0").is_none());
    }

    /// A source is withheld while it is carried or required and has not read
    /// both its permissions and its listing since the copy; the members and
    /// the directory read do not release one.
    #[test]
    fn a_source_is_withheld_until_its_permissions_and_listing_cleared() {
        let set = |entries: &[&str]| entries.iter().map(|e| (*e).to_owned()).collect();
        let mut recovery = Recovery {
            rights_as_of: DateTime::UNIX_EPOCH,
            copied_at: DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: set(&[
                "drive:permissions",
                "drive:reconcile",
                "drive:members",
                "directory",
            ]),
            cleared: set(&["drive:members", "directory"]),
            drop: set(&["drive", "old"]),
            accepted_at: None,
        };
        assert_eq!(recovery.withheld(), BTreeSet::from(["drive", "old"]));
        recovery.cleared.insert("drive:permissions".into());
        assert_eq!(recovery.withheld(), BTreeSet::from(["drive", "old"]));
        recovery.cleared.insert("drive:reconcile".into());
        assert_eq!(recovery.withheld(), BTreeSet::from(["old"]));
        // A carried source that is not required, such as one now fixed, stays
        // withheld: no read of it clears.
        recovery
            .cleared
            .extend(set(&["old:permissions", "old:reconcile"]));
        assert!(recovery.withheld().is_empty());
        // Non-ASCII names and oversized (unvalidated) names clear identically.
        let oversized = "x".repeat(crate::limits::MAX_ID_BYTES + 32);
        let mut edge = recovery.clone();
        edge.drop.insert("zdroj-ž".into());
        edge.drop.insert(oversized.clone());
        assert_eq!(
            edge.withheld(),
            BTreeSet::from(["zdroj-ž", oversized.as_str()])
        );
        edge.cleared.insert("zdroj-ž:permissions".into());
        edge.cleared.insert("zdroj-ž:reconcile".into());
        edge.cleared.insert(format!("{oversized}:permissions"));
        edge.cleared.insert(format!("{oversized}:reconcile"));
        assert!(edge.withheld().is_empty());

        let mut artifact: IdentityArtifact = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap();
        assert!(artifact.closed().is_none());
        artifact.recovery = Some(recovery.clone());
        assert!(artifact.closed().is_some());
        assert_eq!(artifact.validate(), Ok(()));
        for invalid in ["drive", "drive:content", "a:b:permissions", ":permissions"] {
            let mut broken = artifact.clone();
            broken
                .recovery
                .as_mut()
                .unwrap()
                .required
                .insert(invalid.into());
            assert!(broken.validate().is_err(), "{invalid}");
        }
        let mut broken = artifact.clone();
        broken.recovery.as_mut().unwrap().drop.insert("a:b".into());
        assert!(broken.validate().is_err());
        // A gate with a field this build does not know is refused, never
        // read as the gate it can parse.
        let mut unknown = serde_json::to_value(&artifact).unwrap();
        unknown["recovery"]["opened_by"] = serde_json::json!("future");
        let bytes = serde_json::to_vec(&unknown).unwrap();
        assert!(crate::version::parse_contract::<IdentityArtifact>(&bytes).is_err());
        unknown["recovery"]
            .as_object_mut()
            .unwrap()
            .remove("opened_by");
        let bytes = serde_json::to_vec(&unknown).unwrap();
        assert!(crate::version::parse_contract::<IdentityArtifact>(&bytes).is_ok());
        // So does one carried input with a field it does not know, or of a
        // kind it does not know: the whole artifact is refused.
        let input = serde_json::json!({
            "kind": "source", "id": "drive", "object": "members/drive-1-a.json",
            "digest": "sha256:00", "read_at": "1970-01-01T00:00:00Z",
        });
        unknown["recovery"]["carried"] = serde_json::json!([input.clone()]);
        let bytes = serde_json::to_vec(&unknown).unwrap();
        let parsed = crate::version::parse_contract::<IdentityArtifact>(&bytes).unwrap();
        assert_eq!(parsed.recovery.unwrap().carried.unwrap().len(), 1);
        // The stored inputs a copy would carry are checked by the same rule.
        let mut stored = serde_json::to_value(&artifact).unwrap();
        stored["inputs"] = serde_json::json!([input.clone()]);
        assert!(inputs_known_whole(&serde_json::to_vec(&stored).unwrap()));
        stored["inputs"][0]["condition"] = serde_json::json!("future");
        assert!(!inputs_known_whole(&serde_json::to_vec(&stored).unwrap()));
        for broken in [
            serde_json::json!({"condition": "future"}),
            serde_json::json!({"kind": "future"}),
        ] {
            let mut entry = input.clone();
            entry
                .as_object_mut()
                .unwrap()
                .extend(broken.as_object().unwrap().clone());
            unknown["recovery"]["carried"] = serde_json::json!([input.clone(), entry]);
            let bytes = serde_json::to_vec(&unknown).unwrap();
            assert!(
                crate::version::parse_contract::<IdentityArtifact>(&bytes).is_err(),
                "{broken}"
            );
        }
        recovery.accepted_at = Some(DateTime::UNIX_EPOCH);
        artifact.recovery = Some(recovery);
        assert!(artifact.closed().is_none(), "an accepted gate is open");
    }

    /// An unsorted list of groups or tokens is checked as before: a group
    /// outside the tokens, or a repeated one, is refused either way.
    #[test]
    fn group_membership_is_checked_sorted_or_not() {
        let mut artifact: IdentityArtifact = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap();
        let tokens = u32::try_from(artifact.tokens.len()).unwrap();
        assert!(tokens >= 2);
        for (held, groups, valid) in [
            (vec![0, 1], vec![1], true),
            (vec![1, 0], vec![1], true),
            (vec![0, 1], vec![0, 1], true),
            (vec![0, 1], vec![1, 0], true),
            (vec![1, 0], vec![1, 0], true),
            (vec![0, 1, 2], vec![0, 2], true),
            (vec![0, 2], vec![1], false),
            (vec![0, 1], vec![0, 1, 2], false),
            (vec![0, 1], vec![2], false),
            (vec![1, 0], vec![2], false),
            (vec![0, 0], vec![], false),
            (vec![0, 0], vec![0], false),
            (vec![0, 1], vec![1, 1], false),
            (vec![], vec![0], false),
        ] {
            artifact.principals[0].tokens = held.clone();
            artifact.principals[0].groups = groups.clone();
            assert_eq!(
                artifact.validate().is_ok(),
                valid,
                "tokens {held:?} groups {groups:?}"
            );
            // The reader parses the identity as indexed: the same checks hold.
            assert_eq!(
                IndexedIdentity::from(artifact.clone()).validate().is_ok(),
                valid,
                "indexed, tokens {held:?} groups {groups:?}"
            );
        }
    }
}

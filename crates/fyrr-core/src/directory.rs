//! Hashed directory inputs. Raw provider resources remain at the writer boundary.
use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

use crate::identity::{HashingScheme, KEY_PREFIX, TOKEN_PREFIX, hashed_bytes, is_hashed};
use crate::{Contract, SchemaVersion};

/// The directory-snapshot contract version written by this build.
pub(crate) const DIRECTORY_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(1, 1);

/// The default bound of the sealed SCIM state, as JSON; `identity.max_state_bytes`
/// sets it. Every SCIM change writes the whole state again.
pub(crate) const DEFAULT_MAX_STATE_BYTES: u64 = 16 * 1024 * 1024;
/// The default bound of a directory snapshot, as it is written;
/// `identity.max_snapshot_bytes` sets it.
pub(crate) const DEFAULT_MAX_SNAPSHOT_BYTES: u64 = 16 * 1024 * 1024;
/// The range either bound may be set to.
pub(crate) const MIN_DIRECTORY_BYTES: u64 = 1024 * 1024;
pub const MAX_DIRECTORY_BYTES: u64 = 256 * 1024 * 1024;
/// Users, groups, links, and the members of one group, in one snapshot.
const MAX_DIRECTORY_ENTRIES: usize = 100_000;
/// Group members, and user aliases and subjects, summed over a snapshot.
const MAX_DIRECTORY_EDGES: usize = 1_000_000;
/// Aliases, and subjects, of one user.
const MAX_USER_IDENTIFIERS: usize = 64;

/// Full canonical input, independently versioned from the serving artifact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DirectorySnapshot {
    pub schema_version: SchemaVersion,
    pub namespace: String,
    pub provider: String,
    pub built_at: DateTime<Utc>,
    pub hashing: HashingScheme,
    #[schemars(length(max = MAX_DIRECTORY_ENTRIES))]
    pub users: Vec<DirectoryUser>,
    /// Provider and operator groups use the same membership expansion.
    #[schemars(length(max = MAX_DIRECTORY_ENTRIES))]
    pub groups: Vec<DirectoryGroup>,
    #[serde(default)]
    #[schemars(length(max = MAX_DIRECTORY_ENTRIES))]
    pub links: Vec<AccountLink>,
    /// Encrypted provisioning resources, published atomically with this snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<DirectoryStatePointer>,
}

/// Immutable encrypted resource state needed by the SCIM writer, never the reader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectoryStatePointer {
    pub object: String,
    pub digest: String,
}

/// Canonical principal, its normalized e-mail aliases and issuer-scoped subjects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectoryUser {
    pub key: String,
    /// Hashed canonical user reader token.
    pub token: String,
    pub active: bool,
    #[serde(default)]
    #[schemars(length(max = MAX_USER_IDENTIFIERS))]
    pub aliases: Vec<String>,
    #[serde(default)]
    #[schemars(length(max = MAX_USER_IDENTIFIERS))]
    pub subjects: Vec<String>,
}

/// A hashed group token and direct canonical-user/group members.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectoryGroup {
    pub token: String,
    #[schemars(length(max = MAX_DIRECTORY_ENTRIES))]
    pub members: Vec<String>,
}

/// Explicit source account link; ambiguous links never grant access.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AccountLink {
    pub source: String,
    /// HMAC of the source's stable user ID, not its e-mail.
    pub user: String,
    pub principal: String,
}

impl Contract for DirectorySnapshot {
    const NAME: &'static str = "directory-snapshot";
    const VERSION: SchemaVersion = DIRECTORY_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }
    fn validate(&self) -> Result<(), String> {
        crate::limits::check_id("namespace", &self.namespace)?;
        crate::limits::check_id("provider", &self.provider)?;
        crate::limits::check_id("hashing.key_id", &self.hashing.key_id)?;
        if self.hashing.algorithm != "hmac-sha256"
            || self.users.len() > MAX_DIRECTORY_ENTRIES
            || self.groups.len() > MAX_DIRECTORY_ENTRIES
            || self.links.len() > MAX_DIRECTORY_ENTRIES
            || self.groups.iter().map(|g| g.members.len()).sum::<usize>() > MAX_DIRECTORY_EDGES
            || self
                .users
                .iter()
                .map(|u| u.aliases.len() + u.subjects.len())
                .sum::<usize>()
                > MAX_DIRECTORY_EDGES
        {
            return Err("directory bounds or hashing invalid".into());
        }
        if let Some(state) = &self.state {
            // `directory/state-<epoch>-<digest>.json`: a name of its own, not a path.
            let name = state.object.strip_prefix("directory/state-");
            if name.is_none_or(|name| name.is_empty() || name.contains('/') || name.contains(".."))
            {
                return Err("directory state path invalid".into());
            }
            crate::limits::check_id("state.object", &state.object)?;
            crate::limits::check_digest("state.digest", &state.digest)?;
        }
        let mut users = HashSet::with_capacity(self.users.len());
        let mut tokens = HashSet::with_capacity(self.users.len() + self.groups.len());
        for u in &self.users {
            let Some(token) = hashed_bytes(&u.token, TOKEN_PREFIX) else {
                return Err("directory user invalid".into());
            };
            let Some(key) = hashed_bytes(&u.key, KEY_PREFIX) else {
                return Err("directory user invalid".into());
            };
            if !tokens.insert(token)
                || !users.insert(key)
                || u.aliases.len() > MAX_USER_IDENTIFIERS
                || u.subjects.len() > MAX_USER_IDENTIFIERS
                || u.aliases
                    .iter()
                    .chain(&u.subjects)
                    .any(|v| !is_hashed(v, KEY_PREFIX))
            {
                return Err("directory user invalid".into());
            }
        }
        // One token set for users and groups: a repeated group token is refused
        // as any token that repeats.
        for g in &self.groups {
            let Some(token) = hashed_bytes(&g.token, TOKEN_PREFIX) else {
                return Err("directory group invalid".into());
            };
            if !tokens.insert(token)
                || g.members.len() > MAX_DIRECTORY_ENTRIES
                || g.members
                    .iter()
                    .any(|m| !is_hashed(m, KEY_PREFIX) && !is_hashed(m, TOKEN_PREFIX))
            {
                return Err("directory group invalid".into());
            }
        }
        for l in &self.links {
            crate::limits::check_id("links.source", &l.source)?;
            if !is_hashed(&l.user, KEY_PREFIX) || !is_hashed(&l.principal, KEY_PREFIX) {
                return Err("directory link invalid".into());
            }
        }
        Ok(())
    }
}

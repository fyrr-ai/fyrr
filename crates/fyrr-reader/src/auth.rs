//! Operator-pinned RS256 trust. Authentication errors expose only bounded codes.
use crate::error::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use fyrr_core::config::{ApiKeyRole, Config, OidcConfig, OidcProfile, is_api_key_secret};
use fyrr_core::identity::{ApiKeyGrant, ApiKeysArtifact};
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{AlgorithmParameters, JwkSet, KeyAlgorithm, KeyOperations, PublicKeyUse},
};
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};

pub use fyrr_core::config::MAX_BEARER_BYTES;

/// The bearer token of a request, for every route of the reader, the write
/// API and the writer's administration: one `Authorization` header of visible
/// ASCII, the scheme `Bearer` in any case (RFC 9110, section 11.1), one space
/// and a token of 1 to [`MAX_BEARER_BYTES`] bytes. Any other header, a second
/// one included, is no token.
pub fn bearer(headers: &axum::http::HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(axum::http::header::AUTHORIZATION).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty() && token.len() <= MAX_BEARER_BYTES)
        .then_some(token)
}

/// In-memory re-check of an admitted API key's held `api-keys.json` grant
/// before response emission or rerank dispatch. Reads no storage.
#[derive(Debug, Clone)]
pub(crate) struct ApiKeyGrantCheck {
    api_keys: crate::head_cache::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
    hash: String,
    roles: &'static [fyrr_core::config::ApiKeyRole],
    also: &'static [fyrr_core::config::ApiKeyRole],
    namespace: String,
    pub sources: Option<Arc<[String]>>,
}
impl ApiKeyGrantCheck {
    pub(crate) fn new(
        api_keys: crate::head_cache::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
        hash: String,
        roles: &'static [fyrr_core::config::ApiKeyRole],
        also: &'static [fyrr_core::config::ApiKeyRole],
        namespace: String,
    ) -> Result<Self> {
        let keys = api_keys.held_in_memory().ok_or(AuthorizationUnavailable)?;
        let sources = keys.sources(&hash).map(Arc::from);
        Ok(Self {
            sources,
            api_keys,
            hash,
            roles,
            also,
            namespace,
        })
    }
    /// Verifies against the held `api-keys.json` copy (0 storage reads) that
    /// the key is still present, the held copy is still young, and the grant
    /// still allows `roles`, `also`, and `namespace`.
    pub(crate) fn verify(&self) -> Result<()> {
        let Some(keys) = self.api_keys.held_in_memory() else {
            return Err(AuthorizationUnavailable);
        };
        let Some(grant) = keys.grant(&self.hash) else {
            return Err(AuthorizationUnavailable);
        };
        // A keys-only publication can narrow sources while a request runs.
        let allowed = keys.sources(&self.hash) == self.sources.as_deref()
            && grant.allows(self.roles, Some(&self.namespace))
            && (self.also.is_empty() || grant.allows(self.also, Some(&self.namespace)));
        if allowed {
            Ok(())
        } else {
            Err(AuthorizationUnavailable)
        }
    }
}

/// What a request re-checks, reading no storage, right before any of its
/// text leaves the process (a rerank payload, its answer): its token's expiry
/// and, for an API key, its held grant.
#[derive(Debug, Clone)]
pub(crate) struct RequestGrant {
    pub expires: i64,
    pub api_key: Option<ApiKeyGrantCheck>,
}
impl RequestGrant {
    pub(crate) fn verify(&self) -> Result<()> {
        if !unexpired(self.expires, fyrr_core::clock::now().timestamp()) {
            return Err(AuthorizationUnavailable);
        }
        self.api_key
            .as_ref()
            .map_or(Ok(()), ApiKeyGrantCheck::verify)
    }
}

/// API-key authentication state carried on an [`AuthenticatedSubject`].
#[derive(Clone)]
pub(crate) struct ApiKeyAuth {
    /// The key's deployment-wide hash, which the published keys name.
    pub hash: String,
    /// In-memory grant re-check attached once admission verifies the key.
    pub grant: Option<ApiKeyGrantCheck>,
}
impl ApiKeyAuth {
    pub(crate) fn new(hash: String) -> Self {
        Self { hash, grant: None }
    }
}

#[derive(Clone)]
pub(crate) struct AuthenticatedSubject {
    pub key: String,
    pub expires: i64,
    pub identity: Option<fyrr_core::publication::GenerationPointer>,
    /// What `identity` names, to compare with another object of its generation.
    pub admitted: Option<Arc<fyrr_core::identity::IndexedIdentity>>,
    /// The subject is the hash of an API-key secret, and this carries its
    /// deployment-wide hash (which the published keys name) and its in-memory
    /// grant re-check once admitted. The secret proves nothing until those
    /// keys list it and the published identity binds the subject, so admission
    /// looks it up even for requests that skip admission for OIDC subjects.
    pub api_key: Option<ApiKeyAuth>,
    /// Whether admitting this request read object storage: the head, the
    /// identity, or the namespace it opened.
    pub read_storage: bool,
}
impl AuthenticatedSubject {
    /// Once bound, a worker needs only the live grant through delivery.
    pub(crate) fn into_grant(self) -> RequestGrant {
        RequestGrant {
            expires: self.expires,
            api_key: self.api_key.and_then(|key| key.grant),
        }
    }
    pub(crate) fn api_key_hash(&self) -> Option<&str> {
        self.api_key.as_ref().map(|key| key.hash.as_str())
    }
}
/// RFC 7519 §4.1.3: `aud` is one string or an array of strings.
#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}
impl Audience {
    fn contains(&self, audience: &str) -> bool {
        match self {
            Self::One(value) => value == audience,
            Self::Many(values) => values.iter().any(|value| value == audience),
        }
    }
}
#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: Audience,
    sub: String,
    exp: i64,
    nbf: Option<i64>,
    scope: Option<String>,
    typ: Option<String>,
    #[serde(default)]
    scp: serde_json::Value,
    #[serde(default)]
    oid: serde_json::Value,
    #[serde(default)]
    uid: serde_json::Value,
}
impl Claims {
    fn subject(&self, oidc: &OidcConfig) -> Option<String> {
        let has_scope = |s: &str| s.split_whitespace().any(|s| s == oidc.scope);
        let Some(profile) = oidc.profile else {
            return (self.scope.as_deref().is_some_and(has_scope)
                && (!oidc.keycloak || self.typ.as_deref() == Some("Bearer")))
            .then(|| format!("oidc:{}:{}{}", self.iss.len(), self.iss, self.sub));
        };
        // Neither provider's ID token carries delegated scopes. Never
        // substitute scope, sub (which can be a login), or an email address.
        if self.typ.is_some() {
            return None;
        }
        let id = match profile {
            OidcProfile::Entra if has_scope(self.scp.as_str()?) => self.oid.as_str()?,
            OidcProfile::Okta => {
                let scopes = self.scp.as_array()?;
                if !scopes.iter().all(serde_json::Value::is_string)
                    || !scopes.iter().any(|s| s == &oidc.scope)
                {
                    return None;
                }
                self.uid.as_str()?
            }
            _ => return None,
        };
        profile.subject(&self.iss, id)
    }
}
/// How long keys are trusted after a successful fetch.
const JWKS_VALIDITY: Duration = Duration::from_secs(300);
/// The least time between two fetches.
const JWKS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
/// Requests that wait for a fetch of expired keys; each holds a request permit
/// while it waits, so the others are answered at once.
const MAX_REFRESH_WAITERS: usize = 16;
/// A moment on both clocks: the monotonic one may stand still while the
/// process is frozen, and the wall clock may be set back.
#[derive(Clone, Copy)]
struct Moment(Instant, DateTime<Utc>);
impl Moment {
    fn now() -> Self {
        Self(Instant::now(), fyrr_core::clock::now())
    }
    fn within(self, age: Duration) -> bool {
        let wall = fyrr_core::clock::now().signed_duration_since(self.1);
        self.0.elapsed() < age && wall.to_std().is_ok_and(|wall| wall < age)
    }
}
/// Every key ID of the trusted set, with its decoded key when the key can
/// verify a token. Unusable IDs stay known, as they were before decoding.
type SigningKeys = std::collections::BTreeMap<String, Option<DecodingKey>>;
struct Trust {
    keys: SigningKeys,
    fetched: Option<Moment>,
    attempted: Option<Moment>,
}
impl Trust {
    /// Keys that were too old once stay so, whatever the clocks say after that.
    fn fresh(&mut self) -> bool {
        self.fetched = self.fetched.filter(|at| at.within(JWKS_VALIDITY));
        self.fetched.is_some()
    }
    /// Whether a key of the set can verify a token.
    fn usable(&self) -> bool {
        self.keys.values().any(Option::is_some)
    }
}
/// Validates an API-key bearer's shape and returns its deployment-wide hash.
pub(crate) fn api_key_hash(config: &Config, token: &str) -> Result<String> {
    if !is_api_key_secret(token) {
        return Err(Unauthorized);
    }
    Ok(fyrr_storage::api_key_deployment_hash(config, token)?)
}
/// The subject of an API-key bearer, if its shape is right; the shape is checked
/// before anything is hashed. The subject says nothing about whether the key
/// exists: admission looks it up in the identity, so an unknown and a removed
/// key fail the same way.
pub(crate) fn api_key(
    config: &Config,
    namespace: &str,
    token: &str,
) -> Result<AuthenticatedSubject> {
    let deployment = api_key_hash(config, token)?;
    Ok(AuthenticatedSubject {
        read_storage: false,
        key: fyrr_storage::api_key_subject_in(config, namespace, token)?,
        expires: i64::MAX,
        identity: None,
        admitted: None,
        api_key: Some(ApiKeyAuth::new(deployment)),
    })
}
/// Checks an API key's deployment hash against `keys` for one of `roles` in
/// `namespace` (`None` for a route that names no namespace).
pub(crate) fn check_api_key<'a>(
    keys: &'a ApiKeysArtifact,
    hash: &str,
    roles: &[ApiKeyRole],
    namespace: Option<&str>,
) -> Result<&'a ApiKeyGrant> {
    let grant = keys.grant(hash).ok_or(Unauthorized)?;
    grant
        .allows(roles, namespace)
        .then_some(grant)
        .ok_or(Forbidden)
}
#[cfg(feature = "writer-support")]
type KeysRead = (
    tokio::time::Instant,
    Result<Arc<ApiKeysArtifact>, fyrr_storage::StorageError>,
);
/// The published API keys of the deployment, read on demand by the writer's
/// write API and administration routes, one read at a time.
#[cfg(feature = "writer-support")]
#[derive(Debug, Clone)]
pub struct PublishedKeys {
    last: Arc<Mutex<Option<KeysRead>>>,
    /// The last successful set only schedules reads. It never grants access.
    known: tokio::sync::watch::Sender<Option<Arc<ApiKeysArtifact>>>,
    waiters: Arc<Semaphore>,
}

#[cfg(feature = "writer-support")]
impl Default for PublishedKeys {
    fn default() -> Self {
        Self {
            last: Arc::default(),
            known: tokio::sync::watch::Sender::new(None),
            // Leave half the listener's 64 connections for other requests.
            waiters: Arc::new(Semaphore::new(32)),
        }
    }
}

#[cfg(feature = "writer-support")]
impl PublishedKeys {
    /// Checks the API-key bearer in `headers` (within [`crate::MAX_BEARER_BYTES`])
    /// for one of `roles` in `namespace` (`None` for a deployment-wide route),
    /// using a read that started after the request arrived.
    pub async fn check(
        &self,
        config: &Config,
        headers: &axum::http::HeaderMap,
        roles: &[ApiKeyRole],
        namespace: Option<&str>,
    ) -> Result<ApiKeyGrant> {
        self.check_with_scope(config, headers, roles, namespace)
            .await
            .map(|(grant, _)| grant)
    }

    /// As [`Self::check`], also returning whether this grant has admin
    /// access to the whole namespace, from the same published keys.
    pub async fn check_with_scope(
        &self,
        config: &Config,
        headers: &axum::http::HeaderMap,
        roles: &[ApiKeyRole],
        namespace: Option<&str>,
    ) -> Result<(ApiKeyGrant, bool)> {
        let token = bearer(headers).ok_or(Unauthorized)?;
        let hash = api_key_hash(config, token)?;
        let arrived = tokio::time::Instant::now();
        let mut published = self.known.subscribe();
        let unknown = |keys: &Option<Arc<ApiKeysArtifact>>| {
            keys.as_ref().is_none_or(|keys| keys.grant(&hash).is_none())
        };
        // Count unknown keys even while a storage read holds the lock.
        let waiting = if unknown(&published.borrow()) {
            Some(self.waiters.try_acquire().map_err(|_| Busy)?)
        } else {
            None
        };
        let keys = loop {
            let mut last = self.last.clone().lock_owned().await;
            if let Some((started, keys)) = &*last {
                if *started >= arrived {
                    break keys.clone()?;
                }
                let next = *started + Duration::from_secs(1);
                if waiting.is_some()
                    && tokio::time::Instant::now() < next
                    && unknown(&published.borrow_and_update())
                {
                    // A known key can start the next read sooner. Subscribe
                    // under the lock, but never sleep with the lock held.
                    drop(last);
                    let _ = tokio::time::timeout_at(next, published.changed()).await;
                    continue;
                }
            }
            let (store, root) = fyrr_storage::namespace_store(config)?;
            let path = fyrr_storage::deployment_root(&root).join(fyrr_storage::API_KEYS_FILE);
            let known = self.known.clone();
            // The read outlives its caller. Wake waiters on failure too, so
            // they share the error without authorizing from an older set.
            break tokio::spawn(async move {
                let started = tokio::time::Instant::now();
                let keys = fyrr_storage::read_contract(store.as_ref(), &path)
                    .await
                    .map(Arc::new);
                *last = Some((started, keys.clone()));
                known.send_modify(|current| {
                    if let Ok(keys) = &keys {
                        *current = Some(keys.clone());
                    }
                });
                keys
            })
            .await
            .map_err(|_| StorageUnavailable)??;
        };
        let grant = check_api_key(&keys, &hash, roles, namespace)?;
        // Writes address _api. Freeze and delete act on a whole namespace.
        let sources = keys.sources(&hash);
        if let Some(sources) = sources
            && (roles.contains(&ApiKeyRole::Admin)
                || !sources
                    .iter()
                    .any(|id| id == fyrr_core::connector::API_SOURCE_ID))
        {
            return Err(Forbidden);
        }
        let namespace_admin = sources.is_none() && grant.roles.contains(&ApiKeyRole::Admin);
        Ok((grant.clone(), namespace_admin))
    }
}
#[derive(Clone)]
pub(crate) struct Authenticator {
    config: Arc<Config>,
    oidc: OidcConfig,
    client: reqwest::Client,
    trust: Arc<Mutex<Trust>>,
    refresh: Arc<Mutex<()>>,
    waiters: Arc<Semaphore>,
}
impl Authenticator {
    /// Readiness needs fresh pinned trust with a key that can verify a
    /// token; uptime alone is insufficient.
    pub(crate) async fn ready(&self) -> bool {
        let fresh = self.trust.lock().await.fresh();
        if !fresh {
            self.refresh(true).await;
        }
        let mut trust = self.trust.lock().await;
        trust.fresh() && trust.usable()
    }
    /// Fetches the keys at most once per `JWKS_REFRESH_INTERVAL`. With `stale`
    /// keys the caller has nothing to verify with, so it waits for a fetch in
    /// flight and shares its result, unless `MAX_REFRESH_WAITERS` already
    /// wait; otherwise it never waits.
    async fn refresh(&self, stale: bool) {
        let (_waiting, refresh) = if stale {
            let Ok(waiting) = self.waiters.try_acquire() else {
                return;
            };
            (Some(waiting), self.refresh.clone().lock_owned().await)
        } else {
            // Unknown keys cannot queue refreshes or block verification of current keys.
            let Ok(refresh) = self.refresh.clone().try_lock_owned() else {
                return;
            };
            (None, refresh)
        };
        let mut trust = self.trust.lock().await;
        // A waiter that resumes late finds the keys a fetch it waited for stored.
        if (stale && trust.fresh())
            || trust
                .attempted
                .is_some_and(|at| at.within(JWKS_REFRESH_INTERVAL))
        {
            return;
        }
        trust.attempted = Some(Moment::now());
        drop(trust);
        // The fetch holds the refresh lock to its end, so a caller that stops
        // waiting (its deadline, a closed connection) leaves it to the others.
        let this = self.clone();
        let fetch = tokio::spawn(async move {
            let _refresh = refresh;
            let fetched = this.fetch_keys().await;
            // The fetch has ended and its result is not stored yet: a test moves
            // the clock only here (`fyrr_core::clock::park`, test builds only).
            while fyrr_core::clock::park_wanted("jwks") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if let Ok(keys) = fetched {
                let mut trust = this.trust.lock().await;
                trust.keys = keys;
                trust.fetched = Some(Moment::now());
            }
        });
        let _ = fetch.await;
    }
    pub(crate) fn new(config: &Arc<Config>) -> Result<Self> {
        let oidc = config.identity.oidc.clone().ok_or(ConfigurationInvalid)?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .connect_timeout(Duration::from_secs(1))
            .build()
            .map_err(|_| ConfigurationInvalid)?;
        Ok(Self {
            refresh: Arc::new(Mutex::new(())),
            waiters: Arc::new(Semaphore::new(MAX_REFRESH_WAITERS)),
            config: config.clone(),
            oidc,
            client,
            trust: Arc::new(Mutex::new(Trust {
                keys: SigningKeys::new(),
                fetched: None,
                attempted: None,
            })),
        })
    }
    /// Bind this handle to a single resource, keeping the shared signing
    /// keys and refresh limits. Both audience checks use the same pin.
    pub(crate) fn for_resource(mut self, resource: &reqwest::Url) -> Self {
        resource.as_str().clone_into(&mut self.oidc.audience);
        self
    }
    pub(crate) async fn authenticate(&self, token: &str) -> Result<AuthenticatedSubject> {
        self.verify(token, true).await
    }
    /// Before reading the call we have no deadline for a network refresh.
    /// Leave expired keys and possible rotations to admission.
    pub(crate) async fn authenticate_cached(&self, token: &str) -> Result<AuthenticatedSubject> {
        self.verify(token, false).await
    }
    async fn verify(&self, token: &str, refresh: bool) -> Result<AuthenticatedSubject> {
        if token.is_empty() || token.len() > MAX_BEARER_BYTES {
            return Err(Unauthorized);
        }
        let header = decode_header(token).map_err(|_| Unauthorized)?;
        let typ = match self.oidc.profile {
            Some(OidcProfile::Okta) => None,
            Some(OidcProfile::Entra) => Some("JWT"),
            None if self.oidc.keycloak => Some("JWT"),
            None => Some("at+jwt"),
        };
        if header.alg != Algorithm::RS256 || header.typ.as_deref() != typ {
            return Err(Unauthorized);
        }
        let kid = header
            .kid
            .as_deref()
            .filter(|id| valid_kid(id))
            .ok_or(Unauthorized)?;
        let mut trust = self.trust.lock().await;
        let fresh = trust.fresh();
        let known = trust.keys.contains_key(kid);
        drop(trust);
        if !fresh || !known {
            if !refresh {
                return Err(AuthorizationUnavailable);
            }
            self.refresh(!fresh).await;
        }
        let mut trust = self.trust.lock().await;
        // Fresh keys none of which can verify a token admit nobody.
        if !trust.fresh() || !trust.usable() {
            return Err(AuthorizationUnavailable);
        }
        let key = trust
            .keys
            .get(kid)
            .and_then(Option::as_ref)
            .cloned()
            .ok_or(Unauthorized)?;
        drop(trust);
        let claims = decode::<Claims>(token, &key, &validation(&self.oidc))
            .map_err(|_| Unauthorized)?
            .claims;
        if !times_valid(claims.exp, claims.nbf, fyrr_core::clock::now().timestamp()) {
            return Err(Unauthorized);
        }
        // `decode` has refused another issuer or audience already
        // (`library_refuses_another_issuer_or_audience`); this checks them
        // again, so the refusal does not rest on the library alone.
        if claims.iss != self.oidc.issuer
            || !claims.aud.contains(&self.oidc.audience)
            || claims.sub.is_empty()
            || claims.sub.len() > 512
        {
            return Err(Unauthorized);
        }
        let subject = claims.subject(&self.oidc).ok_or(Unauthorized)?;
        let key = fyrr_storage::hash_principal(&self.config, "key", &subject)?;
        Ok(AuthenticatedSubject {
            read_storage: false,
            key,
            expires: claims.exp,
            identity: None,
            admitted: None,
            api_key: None,
        })
    }
    async fn fetch_keys(&self) -> Result<SigningKeys> {
        let response = self
            .client
            .get(&self.oidc.jwks_url)
            .send()
            .await
            .map_err(|_| AuthorizationUnavailable)?;
        if !response.status().is_success() {
            return Err(AuthorizationUnavailable);
        }
        let bytes = crate::provider::bounded_body(response, 256 * 1024)
            .await
            .map_err(|_| AuthorizationUnavailable)?;
        let keys: JwkSet = serde_json::from_slice(&bytes).map_err(|_| AuthorizationUnavailable)?;
        // A set with no key that can verify a token admits nobody: it is
        // not trust, and readiness does not follow it.
        if keys.keys.len() > 16 || !keys.keys.iter().any(verifies_tokens) {
            return Err(AuthorizationUnavailable);
        }
        let mut ids = SigningKeys::new();
        for key in &keys.keys {
            let id = key
                .common
                .key_id
                .as_deref()
                .ok_or(AuthorizationUnavailable)?;
            if id.is_empty() || id.len() > 128 || ids.contains_key(id) {
                return Err(AuthorizationUnavailable);
            }
            ids.insert(id.to_owned(), signing_key(id, key));
        }
        Ok(ids)
    }
}

/// Whether `key` can verify a token: an RS256 signature key of 2048 to 4096
/// bits with the usual exponent.
fn verifies_tokens(key: &jsonwebtoken::jwk::Jwk) -> bool {
    let AlgorithmParameters::RSA(rsa) = &key.algorithm else {
        return false;
    };
    key.common
        .key_algorithm
        .is_none_or(|a| a == KeyAlgorithm::RS256)
        && key
            .common
            .public_key_use
            .as_ref()
            .is_none_or(|u| *u == PublicKeyUse::Signature)
        && key
            .common
            .key_operations
            .as_ref()
            .is_none_or(|ops| ops.contains(&KeyOperations::Verify))
        && (342..=683).contains(&rsa.n.len())
        && rsa.e == "AQAB"
}

/// The `kid` rule for a token's header and for a usable key.
fn valid_kid(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_graphic())
}

/// The key that verifies tokens naming `id`, decoded once when the set is
/// fetched; none when a token naming it could never verify.
fn signing_key(id: &str, key: &jsonwebtoken::jwk::Jwk) -> Option<DecodingKey> {
    let AlgorithmParameters::RSA(rsa) = &key.algorithm else {
        return None;
    };
    if !valid_kid(id) || !verifies_tokens(key) {
        return None;
    }
    let modulus = URL_SAFE_NO_PAD.decode(&rsa.n).ok()?;
    // JWK integers are unsigned and minimally encoded. A 256-byte modulus
    // must use its high bit to reach the 2048-bit minimum.
    if !(256..=512).contains(&modulus.len())
        || modulus[0] == 0
        || (modulus.len() == 256 && modulus[0] < 128)
        || modulus.last()? & 1 == 0
    {
        return None;
    }
    // `verifies_tokens` admits only the exponent 65537 ("AQAB").
    Some(DecodingKey::from_rsa_raw_components(&modulus, &[1, 0, 1]))
}

/// A token is expired when `exp <= now` (RFC 7519): the one rule for the
/// verification of a token and for every later check of its subject.
pub(crate) fn unexpired(exp: i64, now: i64) -> bool {
    exp > now
}

/// What `decode` checks of a token besides its signature: RS256, the
/// configured issuer and audience, and that `exp`, `sub`, `iss` and `aud` are
/// there. The times are checked by `times_valid`, on the clock every other
/// expiry of the reader uses; the library would read the system clock.
fn validation(oidc: &OidcConfig) -> Validation {
    let mut validation = Validation::new(Algorithm::RS256);
    validation.validate_exp = false;
    validation.validate_nbf = false;
    validation.set_issuer(&[oidc.issuer.as_str()]);
    validation.set_audience(&[oidc.audience.as_str()]);
    validation.set_required_spec_claims(&["exp", "sub", "iss", "aud"]);
    validation
}

/// The token times at `now`, without leeway: valid before `exp`, and from
/// `nbf` on.
fn times_valid(exp: i64, nbf: Option<i64>, now: i64) -> bool {
    unexpired(exp, now) && nbf.is_none_or(|nbf| nbf <= now)
}

#[cfg(test)]
mod time_tests {
    #[test]
    fn token_times_have_no_leeway() {
        let now = 1_000;
        assert!(!super::times_valid(now, None, now));
        assert!(super::times_valid(now + 1, None, now));
        assert!(!super::times_valid(now - 1, None, now));
        assert!(super::times_valid(now + 600, Some(now), now));
        assert!(!super::times_valid(now + 600, Some(now + 1), now));
    }

    #[test]
    fn keys_that_were_too_old_once_stay_so() {
        let at = |age| super::Moment(std::time::Instant::now(), fyrr_core::clock::now() - age);
        let second = chrono::Duration::seconds;
        let mut trust = super::Trust {
            keys: super::SigningKeys::new(),
            // Short of the validity by more than a loaded host may take
            // between this line and the check below.
            fetched: Some(at(second(290))),
            attempted: None,
        };
        assert!(trust.fresh());
        // A fetch in the future is of a wall clock that was set back.
        for age in [second(300), second(-1)] {
            trust.fetched = Some(at(age));
            assert!(!trust.fresh());
            assert!(trust.fetched.is_none());
        }
    }

    #[tokio::test]
    async fn shared_api_key_check_enforces_one_bearer_bound_and_grant() {
        use super::*;
        use axum::http::{HeaderMap, HeaderValue, header};

        let header = |value: &str| {
            let mut map = HeaderMap::new();
            map.insert(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
            map
        };
        let exact = "a".repeat(MAX_BEARER_BYTES);
        assert_eq!(
            bearer(&header(&format!("bEaReR {exact}"))),
            Some(exact.as_str())
        );
        assert_eq!(bearer(&header(&format!("Bearer {exact}a"))), None);
        assert_eq!(bearer(&header("Bearer ")), None);
        assert_eq!(bearer(&header("Basic abc")), None);
        let mut dup = header("Bearer one");
        dup.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer two"),
        );
        assert_eq!(bearer(&dup), None);

        let hash = format!("key:{}", "1".repeat(64));
        let other = format!("key:{}", "2".repeat(64));
        let artifact = ApiKeysArtifact {
            limited_keys: Vec::new(),
            schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
            keys: vec![ApiKeyGrant {
                subject: hash.clone(),
                roles: vec![ApiKeyRole::Write, ApiKeyRole::Admin],
                namespace_prefix: Some("team-".into()),
            }],
        };
        assert_eq!(
            check_api_key(&artifact, &hash, &[ApiKeyRole::Write], Some("team-a"))
                .unwrap()
                .namespace_prefix
                .as_deref(),
            Some("team-")
        );
        assert!(check_api_key(&artifact, &hash, &[ApiKeyRole::Admin], None).is_ok());
        assert_eq!(
            check_api_key(&artifact, &hash, &[ApiKeyRole::List], Some("team-a")),
            Err(Forbidden)
        );
        assert_eq!(
            check_api_key(&artifact, &hash, &[ApiKeyRole::Write], Some("other")),
            Err(Forbidden)
        );
        assert_eq!(
            check_api_key(&artifact, &other, &[ApiKeyRole::Write], Some("team-a")),
            Err(Unauthorized)
        );
    }

    /// An API key acting in another namespace is hashed as that namespace's own
    /// configuration hashes it, not as the configured one, and that is the
    /// subject a caller authenticates as there.
    #[test]
    fn an_api_key_is_hashed_in_the_namespace_it_acts_in() {
        use fyrr_storage::{api_key_subject, api_key_subject_in};
        let config = fyrr_core::config::parse(
            "[namespace]\nname='first'\n[storage]\nuri='s3://bucket'\n\
             [embedding]\nendpoint='https://embed.invalid'\n\
             [identity]\nhashing_key={env='PATH'}\n",
        )
        .unwrap()
        .config;
        let secret = format!("{}{}", fyrr_core::config::API_KEY_PREFIX, "a".repeat(43));
        let mut other = config.clone();
        other.namespace.name = "second".into();
        let elsewhere = api_key_subject_in(&config, "second", &secret).unwrap();
        assert_eq!(elsewhere, api_key_subject(&other, &secret).unwrap());
        assert_ne!(elsewhere, api_key_subject(&config, &secret).unwrap());
        assert_eq!(
            crate::auth::api_key(&config, "second", &secret)
                .unwrap()
                .key,
            elsewhere
        );
    }
}

#[cfg(test)]
mod refresh_tests {
    use super::*;
    use base64::Engine;
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;

    /// A key endpoint that answers each request only once the test adds a
    /// permit, with the status and key set of `answer`.
    struct Issuer {
        url: String,
        der: Vec<u8>,
        jwks: serde_json::Value,
        answer: Arc<std::sync::Mutex<(u16, serde_json::Value)>>,
        gate: Arc<Semaphore>,
        requests: Arc<AtomicUsize>,
    }
    impl Issuer {
        async fn start() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "fyrr-auth-{}-{}",
                std::process::id(),
                fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("key.pem");
            let generated = Command::new("openssl")
                .args(["genpkey", "-algorithm", "RSA", "-pkeyopt"])
                .args(["rsa_keygen_bits:2048", "-out"])
                .arg(&path)
                .output()
                .unwrap();
            assert!(generated.status.success());
            let modulus = Command::new("openssl")
                .args(["rsa", "-noout", "-modulus", "-in"])
                .arg(&path)
                .output()
                .unwrap();
            // Convert genpkey's unencrypted PKCS #8 to the PKCS #1 DER
            // that EncodingKey reads, with either OpenSSL or LibreSSL.
            let der = Command::new("openssl")
                .args(["pkcs8", "-nocrypt", "-outform", "DER", "-in"])
                .arg(&path)
                .output()
                .unwrap();
            assert!(der.status.success());
            std::fs::remove_dir_all(&dir).unwrap();
            let hex = String::from_utf8(modulus.stdout).unwrap();
            let n = hex::decode(hex.trim().strip_prefix("Modulus=").unwrap()).unwrap();
            let n = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(n);
            let jwks = serde_json::json!({"keys":[{"kty":"RSA","kid":"good","use":"sig",
                "key_ops":["verify"],"alg":"RS256","n":n,"e":"AQAB"}]});
            let answer = Arc::new(std::sync::Mutex::new((200, jwks.clone())));
            let gate = Arc::new(Semaphore::new(0));
            let requests = Arc::new(AtomicUsize::new(0));
            let (served, opened, counted) = (answer.clone(), gate.clone(), requests.clone());
            let router = axum::Router::new().route(
                "/jwks",
                axum::routing::get(move || {
                    let (served, opened, counted) =
                        (served.clone(), opened.clone(), counted.clone());
                    async move {
                        counted.fetch_add(1, Ordering::SeqCst);
                        opened.acquire().await.unwrap().forget();
                        let (status, body) = served.lock().unwrap().clone();
                        (
                            axum::http::StatusCode::from_u16(status).unwrap(),
                            axum::Json(body),
                        )
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            Self {
                url,
                der: der.stdout,
                jwks,
                answer,
                gate,
                requests,
            }
        }
        fn authenticator(&self) -> Authenticator {
            // The subject hash needs some hashing key; every process has PATH.
            let config = fyrr_core::config::parse(&format!(
                "[namespace]\nname='auth'\n[storage]\nuri='s3://auth'\n\
                 [embedding]\nendpoint='https://embed.invalid'\n\
                 [identity]\nhashing_key={{env='PATH'}}\n\
                 [identity.oidc]\nissuer='{0}'\naudience='fyrr'\njwks_url='{0}/jwks'\n",
                self.url
            ))
            .unwrap()
            .config;
            let mut auth = Authenticator::new(&Arc::new(config)).unwrap();
            // Only the test ends a fetch, never the client's timeout.
            auth.client = reqwest::Client::new();
            auth
        }
        fn token(&self, kid: &str) -> String {
            self.signed(&Self::header(kid), &self.claims("subject"))
        }
        fn header(kid: &str) -> jsonwebtoken::Header {
            let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
            header.typ = Some("at+jwt".into());
            header.kid = Some(kid.into());
            header
        }
        fn claims(&self, subject: &str) -> serde_json::Value {
            let now = fyrr_core::clock::now().timestamp();
            serde_json::json!({"iss":self.url,"aud":"fyrr","sub":subject,
                "scope":"fyrr:read","nbf":now - 1,"exp":now + 3600})
        }
        fn signed(&self, header: &jsonwebtoken::Header, claims: &serde_json::Value) -> String {
            let key = jsonwebtoken::EncodingKey::from_rsa_der(&self.der);
            jsonwebtoken::encode(header, claims, &key).unwrap()
        }
        fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }
        /// Until the endpoint has received `count` requests in all.
        async fn received(&self, count: usize) {
            let received = async {
                while self.requests() < count {
                    tokio::task::yield_now().await;
                }
            };
            tokio::time::timeout(Duration::from_secs(30), received)
                .await
                .expect("the key endpoint is asked");
        }
    }
    /// Keys fetched, and a fetch attempted, `age` ago.
    async fn age(auth: &Authenticator, age: Duration) {
        let old = Moment(
            Instant::now(),
            fyrr_core::clock::now() - chrono::TimeDelta::from_std(age).unwrap(),
        );
        let mut trust = auth.trust.lock().await;
        trust.fetched = Some(old);
        trust.attempted = Some(old);
    }
    /// `future`, which must end without help: a wait that never ends fails.
    async fn soon<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(30), future)
            .await
            .expect("ends without waiting for the key endpoint")
    }
    fn spawn(
        auth: &Authenticator,
        token: &str,
    ) -> tokio::task::JoinHandle<Result<AuthenticatedSubject>> {
        let (auth, token) = (auth.clone(), token.to_owned());
        tokio::spawn(async move { auth.authenticate(&token).await })
    }
    async fn joined(
        task: tokio::task::JoinHandle<Result<AuthenticatedSubject>>,
    ) -> Result<AuthenticatedSubject> {
        soon(task).await.unwrap()
    }
    /// Until `count` requests wait for a fetch of expired keys.
    async fn waiting(auth: &Authenticator, count: usize) {
        soon(async {
            while MAX_REFRESH_WAITERS - auth.waiters.available_permits() < count {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn requests_wait_for_the_refresh_of_expired_keys() {
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        let good = issuer.token("good");
        issuer.gate.add_permits(1);
        soon(auth.authenticate(&good)).await.unwrap();
        assert_eq!(issuer.requests(), 1);

        // While current keys are trusted, a fetch for an unknown key ID holds
        // no one: neither a known key nor another unknown one.
        age(&auth, JWKS_REFRESH_INTERVAL).await;
        let unknown = spawn(&auth, &issuer.token("unknown"));
        issuer.received(2).await;
        soon(auth.authenticate(&good)).await.unwrap();
        assert_eq!(
            soon(auth.authenticate(&issuer.token("other"))).await.err(),
            Some(Unauthorized)
        );
        issuer.gate.add_permits(1);
        assert_eq!(joined(unknown).await.err(), Some(Unauthorized));

        // With expired keys, the requests that arrive during the fetch wait
        // for it and share it.
        age(&auth, JWKS_VALIDITY).await;
        let first = spawn(&auth, &good);
        issuer.received(3).await;
        let waiters: Vec<_> = (0..3).map(|_| spawn(&auth, &good)).collect();
        waiting(&auth, 4).await;
        issuer.gate.add_permits(1);
        joined(first).await.unwrap();
        for waiter in waiters {
            joined(waiter).await.unwrap();
        }
        assert_eq!(issuer.requests(), 3, "one fetch for all of them");
        assert!(soon(auth.ready()).await);
    }

    /// A key set none of whose keys can verify a token is no trust: the
    /// reader is not ready on it, and is once the issuer publishes one.
    #[tokio::test]
    async fn a_key_set_without_a_signature_key_is_not_ready() {
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        let mut unusable = issuer.jwks.clone();
        unusable["keys"][0]["use"] = serde_json::json!("enc");
        *issuer.answer.lock().unwrap() = (200, unusable);
        issuer.gate.add_permits(1);
        assert!(!soon(auth.ready()).await);
        assert_eq!(issuer.requests(), 1);
        *issuer.answer.lock().unwrap() = (200, issuer.jwks.clone());
        age(&auth, JWKS_VALIDITY).await;
        issuer.gate.add_permits(1);
        assert!(soon(auth.ready()).await);
    }

    #[tokio::test]
    async fn requests_beyond_the_waiters_are_answered_at_once() {
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        let good = issuer.token("good");
        issuer.gate.add_permits(1);
        soon(auth.authenticate(&good)).await.unwrap();

        age(&auth, JWKS_VALIDITY).await;
        // The documented number, not the constant: a change of it fails here.
        let waiters: Vec<_> = (0..16).map(|_| spawn(&auth, &good)).collect();
        issuer.received(2).await;
        waiting(&auth, 16).await;
        assert_eq!(
            soon(auth.authenticate(&good)).await.err(),
            Some(AuthorizationUnavailable)
        );
        assert!(!soon(auth.ready()).await);
        issuer.gate.add_permits(1);
        for waiter in waiters {
            joined(waiter).await.unwrap();
        }
        assert_eq!(issuer.requests(), 2);
        assert_eq!(auth.waiters.available_permits(), MAX_REFRESH_WAITERS);
    }

    #[tokio::test]
    async fn a_request_that_stops_waiting_leaves_the_fetch_to_the_others() {
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        let good = issuer.token("good");
        issuer.gate.add_permits(1);
        soon(auth.authenticate(&good)).await.unwrap();

        age(&auth, JWKS_VALIDITY).await;
        let first = spawn(&auth, &good);
        issuer.received(2).await;
        let waiter = spawn(&auth, &good);
        waiting(&auth, 2).await;
        // The request that started the fetch ends, as at its deadline.
        first.abort();
        assert!(soon(first).await.err().is_some_and(|e| e.is_cancelled()));
        issuer.gate.add_permits(1);
        joined(waiter).await.unwrap();
        soon(auth.authenticate(&good)).await.unwrap();
        assert_eq!(issuer.requests(), 2);
        assert_eq!(auth.waiters.available_permits(), MAX_REFRESH_WAITERS);
    }

    /// A signed token is read up to 16 KiB and its subject up to 512 bytes;
    /// a longer one is refused, a token of the most is not.
    #[tokio::test]
    async fn a_token_and_its_subject_are_bounded() {
        const MOST: usize = 16 * 1024;
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        issuer.gate.add_permits(1);
        soon(auth.authenticate(&issuer.token("good")))
            .await
            .unwrap();
        let encoded = |bytes: usize| (4 * bytes).div_ceil(3);
        let signature = issuer.token("good").rsplit('.').next().unwrap().len();
        // A token of `length` bytes, padded by a claim. The signature is of a
        // fixed length, so the token's is known before it is signed; a header
        // field reaches the lengths the claims alone skip.
        let sized = |length: usize| {
            for cty in [None, Some("x"), Some("xy")] {
                let mut header = Issuer::header("good");
                header.cty = cty.map(str::to_owned);
                let mut claims = issuer.claims("subject");
                claims["pad"] = "".into();
                let fixed = encoded(serde_json::to_vec(&header).unwrap().len()) + 2 + signature;
                let bare = serde_json::to_vec(&claims).unwrap().len();
                if let Some(pad) = (0..length).find(|pad| fixed + encoded(bare + pad) == length) {
                    claims["pad"] = "p".repeat(pad).into();
                    let token = issuer.signed(&header, &claims);
                    assert_eq!(token.len(), length);
                    return token;
                }
            }
            unreachable!("no header reaches {length} bytes")
        };
        soon(auth.authenticate(&sized(MOST))).await.unwrap();
        assert_eq!(
            soon(auth.authenticate(&sized(MOST + 1))).await.err(),
            Some(Unauthorized)
        );
        let subject = |length: usize| {
            issuer.signed(&Issuer::header("good"), &issuer.claims(&"s".repeat(length)))
        };
        soon(auth.authenticate(&subject(512))).await.unwrap();
        assert_eq!(
            soon(auth.authenticate(&subject(513))).await.err(),
            Some(Unauthorized)
        );
        assert_eq!(issuer.requests(), 1, "the keys were fetched once");
    }

    /// A header of another type, or a key ID that is empty, too long or not
    /// printable, is refused at once: no key is fetched for it, though a
    /// fetch would be due for an unknown key ID.
    #[tokio::test]
    async fn a_malformed_header_is_refused_without_a_fetch() {
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        issuer.gate.add_permits(1);
        soon(auth.authenticate(&issuer.token("good")))
            .await
            .unwrap();
        age(&auth, JWKS_REFRESH_INTERVAL).await;
        let claims = issuer.claims("subject");
        let mut typed = Issuer::header("good");
        typed.typ = Some("JWT".into());
        assert_eq!(
            soon(auth.authenticate(&issuer.signed(&typed, &claims)))
                .await
                .err(),
            Some(Unauthorized),
            "typ JWT"
        );
        for kid in [String::new(), "k".repeat(129), "a b".into()] {
            let token = issuer.signed(&Issuer::header(&kid), &claims);
            assert_eq!(
                soon(auth.authenticate(&token)).await.err(),
                Some(Unauthorized),
                "kid {kid:?}"
            );
        }
        assert_eq!(issuer.requests(), 1);
    }

    /// `decode` alone refuses a token of another issuer or audience, though
    /// the reader checks both again after it. `aud` may be an array that holds
    /// the audience (RFC 7519 §4.1.3). A token without either, or with an
    /// `iss` array, whatever it holds, is refused by the type of the claims.
    #[tokio::test]
    async fn library_refuses_another_issuer_or_audience() {
        use jsonwebtoken::errors::ErrorKind;
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        issuer.gate.add_permits(1);
        let set: JwkSet = serde_json::from_value(issuer.jwks.clone()).unwrap();
        let key = DecodingKey::from_jwk(&set.keys[0]).unwrap();
        let validation = validation(&auth.oidc);
        let with = |name: &str, value: Option<serde_json::Value>| {
            let mut claims = issuer.claims("subject");
            match value {
                Some(value) => claims[name] = value,
                None => drop(claims.as_object_mut().unwrap().remove(name)),
            }
            issuer.signed(&Issuer::header("good"), &claims)
        };
        let iss = serde_json::Value::from(issuer.url.as_str());
        for (name, value) in [
            ("aud", serde_json::json!("fyrr")),
            ("aud", serde_json::json!(["fyrr"])),
            ("aud", serde_json::json!(["account", "fyrr"])),
        ] {
            let token = with(name, Some(value));
            decode::<Claims>(&token, &key, &validation).unwrap();
            soon(auth.authenticate(&token)).await.unwrap();
        }
        for (name, value) in [
            ("iss", serde_json::json!("https://other.invalid")),
            ("aud", serde_json::json!("other")),
            ("aud", serde_json::json!(["other", "account"])),
            ("aud", serde_json::json!([])),
        ] {
            let token = with(name, Some(value.clone()));
            let refused = decode::<Claims>(&token, &key, &validation)
                .map(drop)
                .unwrap_err();
            assert!(
                matches!(
                    (name, refused.kind()),
                    ("iss", ErrorKind::InvalidIssuer) | ("aud", ErrorKind::InvalidAudience)
                ),
                "{name} {value}: {refused:?}"
            );
            assert_eq!(
                soon(auth.authenticate(&token)).await.err(),
                Some(Unauthorized),
                "{name} {value}"
            );
        }
        for (name, value) in [
            ("iss", None),
            ("aud", None),
            ("iss", Some(serde_json::json!([iss]))),
            ("iss", Some(serde_json::json!(["https://other.invalid"]))),
        ] {
            let token = with(name, value.clone());
            let refused = decode::<Claims>(&token, &key, &validation)
                .map(drop)
                .unwrap_err();
            assert!(
                matches!(refused.kind(), ErrorKind::Json(_)),
                "{name} {value:?}: {refused:?}"
            );
            assert_eq!(
                soon(auth.authenticate(&token)).await.err(),
                Some(Unauthorized),
                "{name} {value:?}"
            );
        }
    }

    #[tokio::test]
    async fn expired_keys_fail_closed_when_their_refresh_fails() {
        let issuer = Issuer::start().await;
        let auth = issuer.authenticator();
        let good = issuer.token("good");
        issuer.gate.add_permits(1);
        soon(auth.authenticate(&good)).await.unwrap();

        age(&auth, JWKS_VALIDITY).await;
        *issuer.answer.lock().unwrap() = (503, serde_json::json!({}));
        let first = spawn(&auth, &good);
        issuer.received(2).await;
        let waiter = spawn(&auth, &good);
        waiting(&auth, 2).await;
        issuer.gate.add_permits(1);
        assert_eq!(joined(first).await.err(), Some(AuthorizationUnavailable));
        assert_eq!(joined(waiter).await.err(), Some(AuthorizationUnavailable));
        // No further fetch within the refresh interval, and readiness agrees.
        *issuer.answer.lock().unwrap() = (200, issuer.jwks.clone());
        issuer.gate.add_permits(1);
        assert_eq!(
            soon(auth.authenticate(&good)).await.err(),
            Some(AuthorizationUnavailable)
        );
        assert!(!soon(auth.ready()).await);
        assert_eq!(issuer.requests(), 2);
    }
}

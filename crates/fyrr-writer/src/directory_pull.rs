//! Complete bounded directory reads. A failed links refresh preserves prior links.
use crate::{PullCause, Result, WriterError};
use futures::StreamExt;
use fyrr_core::{
    Contract,
    config::{Config, DirectoryProvider},
    directory::{AccountLink, DirectoryGroup, DirectorySnapshot, DirectoryUser},
    identity::{HashingScheme, IdentityArtifact, IdentityInputKind},
};
use fyrr_storage::{Hasher, hash_principal, namespace_store};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

pub(crate) async fn current(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
) -> Result<Option<DirectorySnapshot>> {
    let identity = crate::io::identity(config, head).await?;
    stored(config, &identity).await
}

/// The directory snapshot that `identity` holds, if any. Its read validates it.
pub(crate) async fn stored(
    config: &Config,
    identity: &IdentityArtifact,
) -> Result<Option<DirectorySnapshot>> {
    let (store, root) = namespace_store(config)?;
    let Some(input) = crate::membership::inputs(identity)?
        .iter()
        .find(|i| i.kind == IdentityInputKind::Directory)
    else {
        return Ok(None);
    };
    let snapshot = crate::io::directory_snapshot(config, store.as_ref(), &root, input).await?;
    if snapshot.namespace != config.namespace.name {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    Ok(Some(snapshot))
}
pub(crate) fn base(config: &Config, provider: &str) -> DirectorySnapshot {
    DirectorySnapshot {
        schema_version: DirectorySnapshot::VERSION,
        namespace: config.namespace.name.clone(),
        provider: provider.into(),
        built_at: fyrr_core::clock::now(),
        hashing: HashingScheme {
            algorithm: "hmac-sha256".into(),
            key_id: "namespace-v1".into(),
        },
        users: Vec::new(),
        groups: Vec::new(),
        links: Vec::new(),
        state: None,
    }
}
pub(crate) fn checked_url(value: &str) -> Result<reqwest::Url> {
    fyrr_core::config::secure_url(value).ok_or(WriterError::DirectoryEndpointInvalid)
}
fn append(base: &reqwest::Url, parts: &[&str]) -> Result<reqwest::Url> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|()| WriterError::DirectoryEndpointInvalid)?
        .pop_if_empty()
        .extend(parts.iter().copied());
    Ok(url)
}
/// What one answer gave: its JSON, a failure, or a transient failure that is
/// tried again (with an optional server-supplied `Retry-After` delay).
enum Answer {
    Done(Result<Value>),
    Again(Option<std::time::Duration>),
}
/// Upper bound on an honoured `Retry-After` delay; the pull's `--timeout` also
/// bounds the whole read.
const MAX_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(30);
fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<std::time::Duration> {
    let seconds = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(std::time::Duration::from_secs(seconds).min(MAX_RETRY_AFTER))
}
async fn response_json(mut response: reqwest::Response) -> Answer {
    let status = response.status();
    if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Answer::Again(retry_after(response.headers()));
    }
    if !status.is_success() {
        let unauthorized = matches!(status.as_u16(), 401 | 403);
        return Answer::Done(Err(failed(match unauthorized {
            true => PullCause::Unauthorized,
            false => PullCause::Status,
        })));
    }
    if response
        .content_length()
        .is_some_and(|v| v > 2 * 1024 * 1024)
    {
        return Answer::Done(Err(failed(PullCause::BodyTooLarge)));
    }
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if bytes.len() + chunk.len() > 2 * 1024 * 1024 {
                    return Answer::Done(Err(failed(PullCause::BodyTooLarge)));
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            // `chunk()` only reads raw wire bytes (no JSON decoding); reqwest
            // classifies broken/truncated body streams as `Kind::Decode`.
            Err(_) => return Answer::Again(None),
        }
    }
    Answer::Done(serde_json::from_slice(&bytes).map_err(|_| failed(PullCause::BodyInvalid)))
}
/// A request whose send failed transiently (timeout, connect, request or body
/// transport error).
fn transient(error: &reqwest::Error) -> bool {
    error.is_timeout() || error.is_connect() || error.is_request() || error.is_body()
}
/// How often a request that failed transiently (a timeout, a failed or broken
/// connection, a 5xx or 429 answer) is tried again before the pull fails, the
/// first time after `RETRY_WAIT` (or `Retry-After` when sent) and then after
/// twice the previous wait. A retry reads what the request reads, so the checks
/// of the pull hold as they do for its first try; the pull's timeout bounds
/// them all.
const RETRIES: u32 = 3;
const RETRY_WAIT: std::time::Duration = std::time::Duration::from_millis(250);
/// The JSON that `request` answers, tried again on a transient failure.
async fn answer<F>(request: impl Fn() -> F) -> Result<Value>
where
    F: std::future::Future<Output = Result<(reqwest::RequestBuilder, Option<Instant>)>> + Send,
{
    let (mut tries, mut wait) = (0, RETRY_WAIT);
    let mut renewed = false;
    loop {
        let (request, expires) = request().await?;
        let answer = match request.send().await {
            // The token may have expired while this request was in flight. A 401
            // alone is insufficient. A second refusal ends this read.
            Ok(response)
                if !renewed
                    && response.status() == reqwest::StatusCode::UNAUTHORIZED
                    && expires.is_some_and(|at| Instant::now() >= at) =>
            {
                renewed = true;
                continue;
            }
            Ok(response) => response_json(response).await,
            Err(error) if transient(&error) => Answer::Again(None),
            Err(_) => Answer::Done(Err(failed(PullCause::RequestFailed))),
        };
        let delay = match answer {
            Answer::Done(result) => return result,
            Answer::Again(_) if tries == RETRIES => {
                return Err(failed(PullCause::RetriesExhausted));
            }
            Answer::Again(delay) => delay,
        };
        tries += 1;
        tokio::time::sleep(delay.unwrap_or(wait)).await;
        wait *= 2;
    }
}
/// Entries a page holds at most.
const PAGE: usize = 100;
struct KeycloakRead {
    client: reqwest::Client,
    base: reqwest::Url,
    credentials: Credentials,
}
enum Credentials {
    Bearer(String),
    Service(Box<ServiceAccount>),
}
struct ServiceAccount {
    endpoint: reqwest::Url,
    id: String,
    secret: String,
    // A pull shares one exchange, including a failed one, across concurrent pages.
    token: tokio::sync::Mutex<Option<Result<Token>>>,
}
struct Token {
    value: String,
    expires: Option<Instant>,
}
/// Conservative expiry deadline for an OAuth `expires_in` lifetime, measured
/// from `started` (just before the winning token request was sent) with a
/// bounded safety margin for `expires_in > 1` to absorb server-side whole-second
/// JWT truncation and small clock skew.
fn token_expiry(started: Instant, expires_in: u64) -> Option<Instant> {
    if expires_in == 0 {
        return None;
    }
    let margin = if expires_in > 1 {
        (expires_in / 10).clamp(1, 5)
    } else {
        0
    };
    started.checked_add(Duration::from_secs(expires_in - margin))
}
impl ServiceAccount {
    async fn exchange(&self, client: &reqwest::Client) -> Result<Token> {
        let started = std::sync::Mutex::new(Instant::now());
        let response = answer(|| async {
            *started.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
            let post = client.post(self.endpoint.clone()).form(&[
                ("grant_type", "client_credentials"),
                ("client_id", self.id.as_str()),
                ("client_secret", self.secret.as_str()),
            ]);
            Ok((post, None))
        })
        .await?;
        // Count only a positive lifetime supplied by the token endpoint, from
        // the start of the winning request with a bounded safety margin. Never
        // infer expiry from a refusal, a JWT or the wall clock.
        let started = *started.lock().unwrap_or_else(|e| e.into_inner());
        let expires = response["expires_in"]
            .as_u64()
            .and_then(|n| token_expiry(started, n));
        Ok(Token {
            value: text(&response, "access_token")?.to_owned(),
            expires,
        })
    }
}
impl std::fmt::Debug for KeycloakRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeycloakRead(<redacted>)")
    }
}
impl KeycloakRead {
    async fn get(&self, url: &reqwest::Url, query: &[(&str, &str)]) -> Result<Value> {
        answer(|| async {
            let get = self.client.get(url.clone()).query(query);
            let account = match &self.credentials {
                Credentials::Bearer(token) => return Ok((get.bearer_auth(token), None)),
                Credentials::Service(account) => account,
            };
            // Release the lock before the GET, including its body and retry delays.
            let mut slot = account.token.lock().await;
            let token = match slot.as_ref() {
                Some(Ok(token)) if token.expires.is_none_or(|at| Instant::now() < at) => token,
                Some(Err(error)) => return Err(*error),
                _ => slot
                    .insert(account.exchange(&self.client).await)
                    .as_ref()
                    .map_err(|e| *e)?,
            };
            Ok((get.bearer_auth(&token.value), token.expires))
        })
        .await
    }
    async fn count(&self, parts: &[&str]) -> Result<usize> {
        let url = append(&self.base, parts)?;
        let value = self.get(&url, &[("top", "false")]).await?;
        value
            .as_u64()
            .or_else(|| value["count"].as_u64())
            .filter(|n| *n <= 100_000)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(failed(PullCause::ShapeInvalid))
    }
    /// The page of `url` from entry `first` on, each entry kept with the fields
    /// in `keep` only. Keycloak's brief representation carries every field the
    /// pull reads (`USER_FIELDS`, `GROUP_FIELDS`).
    async fn page(&self, url: &reqwest::Url, first: usize, keep: &[&str]) -> Result<Vec<Value>> {
        let first = first.to_string();
        let max = PAGE.to_string();
        let value = self
            .get(
                url,
                &[
                    ("first", first.as_str()),
                    ("max", max.as_str()),
                    ("briefRepresentation", "true"),
                ],
            )
            .await?;
        let Value::Array(mut page) = value else {
            return Err(failed(PullCause::ShapeInvalid));
        };
        for entry in &mut page {
            kept(entry, keep);
        }
        if page.len() > PAGE {
            return Err(failed(PullCause::ShapeInvalid));
        }
        Ok(page)
    }
    /// Every page of `parts`, each entry kept with the fields in `keep` only:
    /// the pull reads no other, and a realm's full representations would be
    /// held for the whole pull.
    async fn pages(&self, parts: &[&str], keep: &[&str]) -> Result<Vec<Value>> {
        let mut url = append(&self.base, parts)?;
        // We walk every child page. Keycloak can skip counting each group's children.
        if matches!(parts, ["groups"] | ["groups", _, "children"]) {
            url.query_pairs_mut().append_pair("subGroupsCount", "false");
        }
        let mut result = Vec::new();
        loop {
            let page = self.page(&url, result.len(), keep).await?;
            let done = page.len() < PAGE;
            result.extend(page);
            if result.len() > 100_000 {
                return Err(WriterError::DirectoryPullLimit);
            }
            if done {
                return Ok(result);
            }
        }
    }
}
/// Reads in flight at once: the memberships of users, or the children of
/// groups. Each user's own reads stay in order.
const MEMBERSHIP_READS: usize = 16;
/// The groups of user `id` that Keycloak lists. They are checked against the
/// count of them read after the first page. A list that may not fit one page
/// is read again from its start instead, with the count read again after it.
///
/// Keycloak counts organization groups and leaves them out of the list. Fewer
/// groups than the count, on the first page or in all, therefore stand when
/// one more read of the whole list and of the count finds the same. Any
/// difference fails the pull as incomplete. So do more groups than the count
/// and a group listed twice.
async fn memberships(api: &KeycloakRead, id: &str) -> Result<BTreeSet<String>> {
    let url = append(&api.base, &["users", id, "groups"])?;
    let page = api.page(&url, 0, GROUP_FIELDS).await?;
    let count = api.count(&["users", id, "groups", "count"]).await?;
    let short = page.len() < count.min(PAGE);
    let ids = if page.len() == PAGE || count > PAGE {
        listed_again(api, id, count).await?
    } else {
        let mut ids = BTreeSet::new();
        add_listed(&mut ids, &page, count)?;
        ids
    };
    if (short || ids.len() < count) && listed_again(api, id, count).await? != ids {
        return Err(WriterError::DirectoryPullIncomplete);
    }
    Ok(ids)
}
/// Every group that Keycloak lists for user `id`, whose count was `count` before
/// and must be after. A page that is not full ends the list only past the count:
/// before it, the page may be short because groups were left out of it.
async fn listed_again(api: &KeycloakRead, id: &str, count: usize) -> Result<BTreeSet<String>> {
    let url = append(&api.base, &["users", id, "groups"])?;
    let mut ids = BTreeSet::new();
    let mut first = 0;
    loop {
        let page = api.page(&url, first, GROUP_FIELDS).await?;
        add_listed(&mut ids, &page, count)?;
        first += PAGE;
        if page.len() < PAGE && first >= count {
            break;
        }
    }
    if api.count(&["users", id, "groups", "count"]).await? != count {
        return Err(WriterError::DirectoryPullIncomplete);
    }
    Ok(ids)
}
/// Adds the groups of `page` to `ids`: each once, and at most `count` in all.
fn add_listed(ids: &mut BTreeSet<String>, page: &[Value], count: usize) -> Result<()> {
    for group in page {
        if !ids.insert(text(group, "id")?.to_owned()) || ids.len() > count {
            return Err(WriterError::DirectoryPullIncomplete);
        }
    }
    Ok(())
}
/// The users that Keycloak lists, whose count was `count` before.
///
/// Keycloak counts the users that it stores and lists those of a federated
/// directory such as LDAP as well. One that it does not store because imports
/// are off keeps its id, which begins with `f:`. One that it fails to store, or
/// that another failure rolls back, gets a new id in every read and has no other
/// request answered. When list and count differ, the whole list is therefore
/// read once more, and the users in both reads stand as the second has them.
///
/// No count covers the federated users, and when somebody leaves between two
/// pages, the next one can lack a user who was there all along. In the second
/// read every page therefore begins with the last user of the page before, and
/// both reads must list the same users, each once. Those that stand must include
/// as many stored ones as Keycloak counted. Anything else fails the pull, also
/// when LDAP answered only one of the reads: without its users, an address they
/// share with a local account would map.
async fn listed_users(api: &KeycloakRead, count: usize) -> Result<Vec<Value>> {
    let listed = api.pages(&["users"], USER_FIELDS).await?;
    if listed.len() == count {
        return Ok(listed);
    }
    let (ids, listed_first) = ids_and_keys(&listed)?;
    drop(listed);
    let url = append(&api.base, &["users"])?;
    let mut users = Vec::<Value>::new();
    loop {
        let read = users.len();
        let first = read.saturating_sub(1);
        let mut page = api.page(&url, first, USER_FIELDS).await?.into_iter();
        if let Some(last) = users.last() {
            let again = page.next();
            if again.as_ref().map(key).transpose()? != Some(key(last)?) {
                return Err(WriterError::DirectoryPullIncomplete);
            }
        }
        users.extend(page);
        if users.len() == read {
            break;
        }
        if users.len() > 100_000 {
            return Err(WriterError::DirectoryPullLimit);
        }
    }
    let (mut both, listed_again) = ids_and_keys(&users)?;
    both.retain(|id| ids.contains(id));
    let stored = both.iter().filter(|id| !id.starts_with("f:")).count();
    if listed_again != listed_first || stored != count {
        return Err(WriterError::DirectoryPullIncomplete);
    }
    users.retain(|user| user["id"].as_str().is_some_and(|id| both.contains(id)));
    Ok(users)
}
/// What tells in another page or read that a user is the same: the id of a
/// federated user, which names its provider, and the name of any other.
fn key(user: &Value) -> Result<&str> {
    let id = text(user, "id")?;
    if id.starts_with("f:") {
        return Ok(id);
    }
    text(user, "username")
}
/// The ids of `users`, each of which must be listed once, and their keys in order.
fn ids_and_keys(users: &[Value]) -> Result<(BTreeSet<String>, Vec<String>)> {
    let mut ids = BTreeSet::new();
    let mut keys = Vec::with_capacity(users.len());
    for user in users {
        if !ids.insert(text(user, "id")?.to_owned()) {
            return Err(WriterError::DirectoryPullIncomplete);
        }
        keys.push(key(user)?.to_owned());
    }
    keys.sort_unstable();
    Ok((ids, keys))
}
/// Reads the group tree level by level from `top`, reading the children of up
/// to `MEMBERSHIP_READS` groups at once while enforcing the 100,000 group cap,
/// duplicate/cycle rejection and the 1,000,000 edge limit as each page arrives.
async fn read_groups(
    api: &KeycloakRead,
    hasher: &Hasher<'_>,
    top: Vec<Value>,
    membership_count: &mut usize,
) -> Result<BTreeMap<String, DirectoryGroup>> {
    let mut groups = BTreeMap::<String, DirectoryGroup>::new();
    let mut seen = BTreeSet::<String>::new();
    let mut level = Vec::with_capacity(top.len());
    for raw in &top {
        let id = text(raw, "id")?.to_owned();
        seen_once(&mut seen, &id)?;
        level.push(id);
    }
    while !level.is_empty() {
        let mut reads = futures::stream::iter(level.into_iter().map(|id| async move {
            let children = api.pages(&["groups", &id, "children"], GROUP_FIELDS).await;
            (id, children)
        }))
        .buffered(MEMBERSHIP_READS);
        let mut next = Vec::new();
        while let Some((id, children)) = reads.next().await {
            let children = children?;
            *membership_count += children.len();
            if *membership_count > 1_000_000 {
                return Err(WriterError::DirectoryPullLimit);
            }
            let token = hasher.principal("tok", &format!("grp:keycloak:{id}"))?;
            let mut members = Vec::with_capacity(children.len());
            for child in &children {
                let child_id = text(child, "id")?.to_owned();
                seen_once(&mut seen, &child_id)?;
                members.push(hasher.principal("tok", &format!("grp:keycloak:{child_id}"))?);
                next.push(child_id);
            }
            groups.insert(id, DirectoryGroup { token, members });
        }
        level = next;
    }
    Ok(groups)
}
/// `entry` with the fields in `keep` alone, if it is an object; anything else as
/// it is, so that it fails where it failed before.
fn kept(entry: &mut Value, keep: &[&str]) {
    if let Value::Object(fields) = entry {
        fields.retain(|key, _| keep.contains(&key.as_str()));
    }
}
/// The fields of a Keycloak user that the pull reads.
const USER_FIELDS: &[&str] = &["id", "username", "email", "enabled", "emailVerified"];
/// The field of a Keycloak group that the pull reads.
const GROUP_FIELDS: &[&str] = &["id"];
fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && s.len() <= 4096)
        .ok_or(failed(PullCause::FieldInvalid))
}
/// Notes group `id` as read: at most 100,000 groups, each once.
fn seen_once(seen: &mut BTreeSet<String>, id: &str) -> Result<()> {
    if seen.len() >= 100_000 {
        return Err(failed(PullCause::GroupLimit));
    }
    if !seen.insert(id.to_owned()) {
        return Err(failed(PullCause::DuplicateId));
    }
    Ok(())
}
/// `directory_pull_failed`, with the cause the operator's log names.
const fn failed(cause: PullCause) -> WriterError {
    WriterError::DirectoryPull(cause)
}
/// Reads the Keycloak directory; `read_started` is the instant its snapshot
/// carries when it is published.
async fn keycloak(
    config: &Config,
    read_started: chrono::DateTime<chrono::Utc>,
) -> Result<DirectorySnapshot> {
    let settings = &config.identity.directory;
    let base_url = checked_url(
        settings
            .endpoint
            .as_deref()
            .ok_or(WriterError::DirectoryEndpointInvalid)?,
    )?;
    let realm = settings
        .keycloak_realm()
        .ok_or(WriterError::DirectoryEndpointInvalid)?;
    let issuer = settings
        .subject_issuer()
        .ok_or(WriterError::DirectoryEndpointInvalid)?;
    let _ = checked_url(&issuer)?;
    if settings.verified_domains.is_empty() {
        return Err(WriterError::DirectoryVerifiedDomainsRequired);
    }
    let credential = crate::secrets::resolve(
        config,
        settings
            .credentials
            .as_ref()
            .ok_or(WriterError::CredentialUnavailable)?,
    )
    .await?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|_| failed(PullCause::ClientUnavailable))?;
    let credentials = if let Some(id) = &settings.client_id {
        Credentials::Service(Box::new(ServiceAccount {
            endpoint: append(
                &base_url,
                &["realms", realm, "protocol", "openid-connect", "token"],
            )?,
            id: id.clone(),
            secret: credential,
            token: tokio::sync::Mutex::default(),
        }))
    } else {
        Credentials::Bearer(credential)
    };
    let api = KeycloakRead {
        client,
        base: append(&base_url, &["admin", "realms", realm])?,
        credentials,
    };
    let user_count = api.count(&["users", "count"]).await?;
    let group_count = api.count(&["groups", "count"]).await?;
    // A directory whose snapshot cannot fit is not read page by page first.
    if least_snapshot_bytes(config, &issuer, read_started, user_count, group_count)?
        > config.identity.max_snapshot_bytes.as_u64()
    {
        return Err(WriterError::DirectoryPullLimit);
    }
    let users = listed_users(&api, user_count).await?;
    let mut snapshot = base(config, "keycloak");
    let user_keys = keycloak_users(config, &issuer, &users, &mut snapshot)?;
    drop(users);
    let top = api.pages(&["groups"], GROUP_FIELDS).await?;
    let mut membership_count = 0usize;
    let hasher = Hasher::new(config);
    let mut groups = read_groups(&api, &hasher, top, &mut membership_count).await?;
    if groups.len() != group_count {
        return Err(WriterError::DirectoryPullIncomplete);
    }
    // Users are read `MEMBERSHIP_READS` at a time and judged in their order:
    // the first user that fails, in that order, fails the pull with the error
    // it fails with alone.
    let mut reads = futures::stream::iter(user_keys.into_iter().map(|(id, key)| {
        let api = &api;
        async move { (key, memberships(api, &id).await) }
    }))
    .buffered(MEMBERSHIP_READS);
    while let Some((key, read)) = reads.next().await {
        let ids = read?;
        membership_count += ids.len();
        if membership_count > 1_000_000 {
            return Err(WriterError::DirectoryPullLimit);
        }
        for group_id in ids {
            groups
                .get_mut(&group_id)
                .ok_or(failed(PullCause::UnknownGroup))?
                .members
                .push(key.clone());
        }
    }
    drop(reads);
    if api.count(&["users", "count"]).await? != user_count
        || api.count(&["groups", "count"]).await? != group_count
    {
        return Err(WriterError::DirectoryPullIncomplete);
    }
    snapshot.groups = groups.into_values().collect();
    snapshot
        .validate()
        .map_err(|_| failed(PullCause::SnapshotInvalid))?;
    Ok(snapshot)
}
/// The configured snapshot file, its `built_at` as the file states it: the
/// instant the machine that built it read the directory, by its clock.
async fn read_snapshot(config: &Config) -> Result<DirectorySnapshot> {
    use std::io::Read;
    let path = config
        .identity
        .directory
        .snapshot_file
        .as_ref()
        .ok_or(WriterError::DirectorySnapshotUnavailable)?;
    let path = path.clone();
    let limit = config.identity.max_snapshot_bytes.as_u64();
    let bytes = tokio::task::spawn_blocking(move || {
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .map_err(|_| WriterError::DirectorySnapshotUnavailable)?
            .take(limit.saturating_add(1))
            .read_to_end(&mut bytes)
            .map_err(|_| WriterError::DirectorySnapshotUnavailable)?;
        Ok::<_, WriterError>(bytes)
    })
    .await
    .map_err(|_| WriterError::DirectorySnapshotUnavailable)??;
    if bytes.len() as u64 > limit {
        return Err(WriterError::DirectoryPullLimit);
    }
    let mut snapshot: DirectorySnapshot =
        fyrr_core::parse_contract(&bytes).map_err(|_| WriterError::DirectorySnapshotInvalid)?;
    let latest = crate::directory::add_skew(
        fyrr_core::clock::now(),
        config.identity.directory.max_clock_skew.as_duration(),
    );
    if snapshot.built_at > latest {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    // Stored with the fields this build knows.
    snapshot.schema_version = snapshot.schema_version.min(DirectorySnapshot::VERSION);
    snapshot.state = None;
    Ok(snapshot)
}
/// Why `writer status` did not read the `built_at` of the snapshot file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SnapshotUnverified {
    NotConfigured,
    Missing,
    NotAFile,
    Unreadable,
    TooLarge,
    Invalid,
}

/// The `built_at` of the configured snapshot file, as `writer status` looks
/// at it: a regular file alone, so a FIFO is neither waited on nor drained,
/// and a pull reads what it holds. Otherwise why it was not read.
pub(crate) async fn snapshot_built_at(
    config: &Config,
) -> std::result::Result<chrono::DateTime<chrono::Utc>, SnapshotUnverified> {
    let path = config
        .identity
        .directory
        .snapshot_file
        .clone()
        .ok_or(SnapshotUnverified::NotConfigured)?;
    let limit = config.identity.max_snapshot_bytes.as_u64();
    let max_clock_skew = config.identity.directory.max_clock_skew.as_duration();
    tokio::task::spawn_blocking(move || {
        let bytes = regular_file(&path, limit)?;
        let snapshot = fyrr_core::parse_contract::<DirectorySnapshot>(&bytes)
            .map_err(|_| SnapshotUnverified::Invalid)?;
        if snapshot.built_at > crate::directory::add_skew(fyrr_core::clock::now(), max_clock_skew) {
            return Err(SnapshotUnverified::Invalid);
        }
        Ok(snapshot.built_at)
    })
    .await
    .unwrap_or(Err(SnapshotUnverified::Unreadable))
}

#[cfg(test)]
thread_local! {
    /// Run by [`regular_file`] between the pin and the read, on its thread.
    static PINNED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// The bytes of the file at `path` when it is a regular file, at most
/// `limit`. On Linux open the pinned regular inode through O_PATH.
/// On Darwin reject special files before opening, open nonblocking in
/// case of a concurrent replacement, then verify and read the same fd.
fn regular_file(
    path: &std::path::Path,
    limit: u64,
) -> std::result::Result<Vec<u8>, SnapshotUnverified> {
    use SnapshotUnverified::{Missing, NotAFile, TooLarge, Unreadable};
    use rustix::fs::{FileType, Mode, OFlags};
    use std::io::Read;
    #[cfg(target_os = "linux")]
    use std::os::fd::AsRawFd;
    let failure = |errno| {
        if errno == rustix::io::Errno::NOENT {
            Missing
        } else {
            Unreadable
        }
    };
    #[cfg(target_os = "macos")]
    let flags = {
        let stat = rustix::fs::stat(path).map_err(failure)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(NotAFile);
        }
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY
    };
    #[cfg(target_os = "linux")]
    let flags = OFlags::PATH;
    let pin = rustix::fs::open(path, flags | OFlags::CLOEXEC, Mode::empty()).map_err(failure)?;
    let stat = rustix::fs::fstat(&pin).map_err(|_| Unreadable)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(NotAFile);
    }
    #[cfg(test)]
    if let Some(pinned) = PINNED.with_borrow_mut(Option::take) {
        pinned();
    }
    #[cfg(target_os = "macos")]
    let file = std::fs::File::from(pin);
    #[cfg(target_os = "linux")]
    let file = std::fs::File::open(format!("/proc/self/fd/{}", pin.as_raw_fd()))
        .map_err(|_| Unreadable)?;
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|_| Unreadable)?;
    if bytes.len() as u64 > limit {
        return Err(TooLarge);
    }
    Ok(bytes)
}
/// Read the complete file off the executor. Never pass a path, field value or
/// parser diagnostic through the writer's error boundary.
fn read_links(
    config: &Config,
    path: std::path::PathBuf,
) -> tokio::task::JoinHandle<Result<Vec<AccountLink>>> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Link {
        source: String,
        account: String,
        person: String,
    }
    let config = config.clone();
    tokio::task::spawn_blocking(move || {
        let invalid = WriterError::DirectoryLinksInvalid;
        let bytes = regular_file(&path, config.identity.max_snapshot_bytes.as_u64())
            .map_err(|_| invalid)?;
        let rows: Vec<Link> = serde_json::from_slice(&bytes).map_err(|_| invalid)?;
        if rows.len() > 100_000 {
            return Err(invalid);
        }
        let hasher = Hasher::new(&config);
        rows.into_iter()
            .map(|row| {
                for id in [&row.source, &row.account, &row.person] {
                    fyrr_core::limits::check_id("link", id).map_err(|_| invalid)?;
                }
                Ok(AccountLink {
                    source: row.source,
                    user: hasher.principal("key", &row.account)?,
                    principal: hasher.principal("key", &row.person.to_lowercase())?,
                })
            })
            .collect()
    })
}

/// Keep only grants common to both directories while the links are unavailable.
/// Start with the old rows so the result fits wherever the old snapshot did.
/// Inactive rows and ambiguous names must stay: dropping one owner can itself
/// grant a verified address or a sign-in subject to the remaining owner.
fn revocations(old: &DirectorySnapshot, next: &DirectorySnapshot) -> DirectorySnapshot {
    fn owners(snapshot: &DirectorySnapshot) -> BTreeMap<(bool, &str), Option<&str>> {
        let mut owners = BTreeMap::new();
        for user in &snapshot.users {
            for (subject, id) in std::iter::once(&user.key)
                .chain(&user.aliases)
                .map(|id| (false, id))
                .chain(user.subjects.iter().map(|id| (true, id)))
            {
                let key = Some(user.key.as_str());
                let owner = owners.entry((subject, id.as_str())).or_insert(key);
                if *owner != key {
                    *owner = None;
                }
            }
        }
        owners
    }
    let before = owners(old);
    let after = owners(next);
    let mut result = old.clone();
    result.built_at = next.built_at;
    let active: BTreeSet<_> = next
        .users
        .iter()
        .filter(|u| u.active)
        .map(|u| (&u.key, &u.token))
        .collect();
    for user in &mut result.users {
        let keep = |id: &str, subject| {
            let name = (subject, id);
            before[&name].is_none() || after.get(&name) == Some(&Some(user.key.as_str()))
        };
        user.active &= active.contains(&(&user.key, &user.token)) && keep(&user.key, false);
        user.aliases.retain(|id| keep(id, false));
        user.subjects.retain(|id| keep(id, true));
    }
    let groups: BTreeMap<_, _> = next.groups.iter().map(|g| (&g.token, &g.members)).collect();
    result.groups.retain_mut(|group| {
        let Some(members) = groups.get(&group.token) else {
            return false;
        };
        let allowed: BTreeSet<_> = members.iter().collect();
        group.members.retain(|m| allowed.contains(m));
        true
    });
    result
}

/// The first SCIM publication (including confirmation of an empty copy)
/// must use the configured file. Only an unconfigured file means no links.
pub(crate) async fn initial_links(config: &Config) -> Result<Vec<AccountLink>> {
    match &config.identity.directory.links_file {
        Some(path) => read_links(config, path.clone())
            .await
            .map_err(|_| WriterError::DirectoryLinksInvalid)?,
        None => Ok(Vec::new()),
    }
}

/// SCIM owns the users, groups and resource pointer. An unchanged file takes
/// no lease. Fence a change against any publication since before the file read.
async fn scim_links(config: &Config, timeout: Duration) -> Result<Value> {
    let head = fyrr_storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let links = tokio::time::timeout(timeout, initial_links(config))
        .await
        .map_err(|_| WriterError::DirectoryLinksInvalid)??;
    let prior = crate::directory::Prior::read(config, &head).await?;
    if prior
        .snapshot
        .as_ref()
        .is_some_and(|s| s.provider != "scim")
    {
        return Err(WriterError::DirectoryOfAnotherProvider);
    }
    // A copy must wait for actual provisioning or operator confirmation.
    if (prior.awaiting_directory() && prior.snapshot.as_ref().is_none_or(|s| s.state.is_none()))
        || prior
            .snapshot
            .as_ref()
            .map_or(&[][..], |s| s.links.as_slice())
            == links
    {
        return Ok(crate::directory::Published::Unchanged {
            generation: head.identity.generation,
        }
        .report(config));
    }
    crate::lease::LeaseGuard::with_unscanned(config, |lease| async move {
        let current = lease.head().await?;
        if current.incarnation != head.incarnation || current.identity != head.identity {
            return Err(WriterError::DirectorySnapshotStale);
        }
        let mut snapshot = prior
            .snapshot
            .clone()
            .unwrap_or_else(|| base(config, "scim"));
        snapshot.links = links;
        snapshot.built_at = fyrr_core::clock::now();
        crate::directory::publish_read(config, &snapshot, &lease, Some(prior), None)
            .await
            .map(|p| p.report(config))
    })
    .await
}

pub(crate) async fn pull(config: &Config, timeout: std::time::Duration) -> Result<Value> {
    Ok(pull_until(config, timeout, None).await?.unwrap_or_default())
}
/// A pull whose read `stop` ends: then none, and nothing is published. A stop
/// never ends the publication, whose errors are returned as without one; the
/// lease is released either way.
pub(crate) async fn pull_until(
    config: &Config,
    timeout: std::time::Duration,
    stop: Option<&tokio_util::sync::CancellationToken>,
) -> Result<Option<Value>> {
    pull_during(config, timeout, stop, |_, _| std::future::ready(())).await
}

/// Lend the pull's lease to the local committer for the duration of a Keycloak read.
/// Once the read ends, finish any group already in progress before taking the head
/// from which to publish the directory. Both steps use the same fencing token.
pub(crate) async fn pull_during<F: std::future::Future<Output = ()>>(
    config: &Config,
    timeout: std::time::Duration,
    stop: Option<&tokio_util::sync::CancellationToken>,
    writes: impl FnOnce(
        std::sync::Arc<crate::lease::LeaseGuard>,
        tokio_util::sync::CancellationToken,
    ) -> F,
) -> Result<Option<Value>> {
    let settings = &config.identity.directory;
    if settings.provider == DirectoryProvider::Scim && settings.links_file.is_some() {
        // A push can land between the file read and acquiring the lease.
        // Retry with both inputs fresh, never replay the earlier file.
        for attempt in 0.. {
            if stop.is_some_and(|s| s.is_cancelled()) {
                return Ok(None);
            }
            match scim_links(config, timeout).await {
                Err(WriterError::DirectorySnapshotStale | WriterError::CommitterBusy)
                    if attempt < 2 =>
                {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                result => return result.map(Some),
            }
        }
    }
    // The namespace lease is held from before the read until its publication, so
    // an older read can never publish after a newer one and restore a grant that
    // the newer one revoked.
    let result = crate::lease::LeaseGuard::with_unscanned(config, |lease| async move {
        let read_started = fyrr_core::clock::now();
        let links = settings
            .links_file
            .clone()
            .map(|path| read_links(config, path));
        let read = async {
            match config.identity.directory.provider {
                DirectoryProvider::Keycloak => keycloak(config, read_started).await,
                DirectoryProvider::Snapshot => read_snapshot(config).await,
                _ => Err(WriterError::DirectoryPullUnsupported),
            }
        };
        let reading = async {
            let read = tokio::time::timeout(timeout, read);
            match stop {
                Some(stop) => tokio::select! {
                    read = read => Some(read),
                    () = stop.cancelled() => None,
                },
                None => Some(read.await),
            }
        };
        let result = if config.identity.directory.provider == DirectoryProvider::Keycloak {
            let done = tokio_util::sync::CancellationToken::new();
            let (result, ()) = tokio::join!(
                biased;
                async {
                    let result = reading.await;
                    done.cancel();
                    result
                },
                writes(lease.clone(), done.clone()),
            );
            result
        } else {
            reading.await
        };
        let Some(read) = result else { return Ok(None) };
        let mut snapshot = read.map_err(|_| WriterError::DirectoryPullTimeout)??;
        // When the directory was read where it comes from: a Keycloak read
        // when it started, a snapshot file when it was built, by its
        // builder's clock.
        let made_at = match config.identity.directory.provider {
            DirectoryProvider::Snapshot => snapshot.built_at,
            _ => read_started,
        };
        // The directory input carries the instant the read started.
        snapshot.built_at = read_started;
        let mut prior = None;
        if settings.provider == DirectoryProvider::Keycloak || links.is_some() {
            let previous = crate::directory::Prior::read(config, &lease.head().await?).await?;
            if let Some(task) = links {
                let loaded = match tokio::time::timeout(timeout, task).await {
                    Ok(Ok(Ok(new))) => {
                        snapshot.links = new;
                        fyrr_core::limits::json_len(&snapshot, fyrr_core::limits::Json::Contract)
                            as u64
                            <= config.identity.max_snapshot_bytes.as_u64()
                    }
                    _ => false,
                };
                if !loaded {
                    // With no baseline there are no grants to revoke. A partial
                    // refresh can never clear the copy's recovery gate.
                    if let Some(old) = &previous.snapshot {
                        if old.namespace != snapshot.namespace || old.hashing != snapshot.hashing {
                            return Err(WriterError::DirectorySnapshotInvalid);
                        }
                        let limited = revocations(old, &snapshot);
                        crate::directory::publish_read(
                            config,
                            &limited,
                            &lease,
                            Some(previous),
                            None,
                        )
                        .await?;
                    }
                    return Err(WriterError::DirectoryLinksInvalid);
                }
            } else if let Some(old) = &previous.snapshot {
                snapshot.links.clone_from(&old.links);
            }
            prior = Some(previous);
        }
        let published =
            crate::directory::publish_read(config, &snapshot, &lease, prior, Some(made_at)).await?;
        Ok(Some(published.report(config)))
    })
    .await;
    if matches!(result, Ok(Some(_))) {
        crate::failures::pulled(config, stop.is_none()).await;
    }
    result
}

pub(crate) fn corporate(config: &Config, email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    let bad = |c: char| c.is_whitespace() || c.is_control();
    if local.is_empty()
        || domain.is_empty()
        || domain.contains('@')
        || local.chars().any(bad)
        || domain.chars().any(bad)
    {
        return false;
    }
    config
        .identity
        .directory
        .verified_domains
        .iter()
        .any(|v| v.eq_ignore_ascii_case(domain))
}

/// The least a Keycloak snapshot of `users` users and `groups` groups takes, as
/// it is written: each user enabled, with its one subject and no alias, each
/// group without members. Keys, tokens and subjects are hashes of one length.
fn least_snapshot_bytes(
    config: &Config,
    issuer: &str,
    read_started: chrono::DateTime<chrono::Utc>,
    users: usize,
    groups: usize,
) -> Result<u64> {
    let (user, group) = least_shapes(
        hash_principal(config, "key", "a@b")?,
        hash_principal(config, "tok", "usr:a@b")?,
        crate::directory::subject_key(config, issuer, "a")?,
        hash_principal(config, "tok", "grp:a")?,
    );
    Ok(least_published(
        config,
        read_started,
        &user,
        &group,
        users,
        groups,
    ))
}

/// The least size of the snapshot of a pull that started at `read_started`, as
/// it is published: that instant is the one it carries, and its digits count.
fn least_published(
    config: &Config,
    read_started: chrono::DateTime<chrono::Utc>,
    user: &DirectoryUser,
    group: &DirectoryGroup,
    users: usize,
    groups: usize,
) -> u64 {
    let mut sample = base(config, "keycloak");
    sample.built_at = read_started;
    least_size(sample, user, group, users, groups)
}

/// The smallest user and group a pull writes, of these hashes.
fn least_shapes(
    key: String,
    token: String,
    subject: String,
    group: String,
) -> (DirectoryUser, DirectoryGroup) {
    let user = DirectoryUser {
        key,
        token,
        // `true` is the shorter of the two.
        active: true,
        aliases: Vec::new(),
        subjects: vec![subject],
    };
    let group = DirectoryGroup {
        token: group,
        members: Vec::new(),
    };
    (user, group)
}

/// What `sample` takes with `users` copies of `user` and `groups` of `group`,
/// less what the first of each adds beyond the others by opening its list.
fn least_size(
    mut sample: DirectorySnapshot,
    user: &DirectoryUser,
    group: &DirectoryGroup,
    users: usize,
    groups: usize,
) -> u64 {
    let size = |sample: &DirectorySnapshot| fyrr_core::write_contract(sample).len() as u64;
    let empty = size(&sample);
    sample.users = vec![user.clone()];
    let one = size(&sample);
    sample.users.push(user.clone());
    let per_user = size(&sample) - one;
    sample.users.clear();
    sample.groups = vec![group.clone()];
    let one = size(&sample);
    sample.groups.push(group.clone());
    let per_group = size(&sample) - one;
    empty
        .saturating_add(per_user.saturating_mul(users as u64))
        .saturating_add(per_group.saturating_mul(groups as u64))
}

/// The directory users of `users`. An address belongs to the one enabled account
/// that has it verified. An address that several of them have belongs to none.
fn keycloak_users(
    config: &Config,
    issuer: &str,
    users: &[Value],
    snapshot: &mut DirectorySnapshot,
) -> Result<BTreeMap<String, String>> {
    let mut user_keys = BTreeMap::new();
    let mut ids = BTreeSet::new();
    let hasher = Hasher::new(config);
    let enabled = |raw: &Value| raw["enabled"].as_bool() == Some(true);
    // The verified corporate address of an account.
    let address = |raw: &Value| {
        raw["email"]
            .as_str()
            .filter(|_| raw["emailVerified"].as_bool() == Some(true))
            .filter(|e| e.len() <= 4096)
            .filter(|e| corporate(config, e))
            .map(str::to_lowercase)
    };
    let mut accounts = BTreeMap::<String, usize>::new();
    for email in users.iter().filter(|raw| enabled(raw)).filter_map(address) {
        *accounts.entry(email).or_default() += 1;
    }
    for raw in users {
        let id = text(raw, "id")?;
        if !ids.insert(id) {
            return Err(failed(PullCause::DuplicateId));
        }
        let (principal, active, aliases) = match address(raw) {
            Some(email) if enabled(raw) && accounts[&email] == 1 => (email, true, Vec::new()),
            // Preserve the verified corporate email of a disabled account, or
            // of one that shares it with another enabled account, as an alias
            // so `DirectoryResolver` still detects collisions on that email,
            // without colliding on `key` or `token`.
            Some(email) => (
                format!("unmapped-keycloak:{id}"),
                false,
                vec![hasher.principal("key", &email)?],
            ),
            None => (format!("unmapped-keycloak:{id}"), false, Vec::new()),
        };
        let key = hasher.principal("key", &principal)?;
        user_keys.insert(id.to_owned(), key.clone());
        snapshot.users.push(DirectoryUser {
            key,
            token: hasher.principal("tok", &format!("usr:{principal}"))?,
            active,
            aliases,
            subjects: vec![crate::directory::subject_key_with(&hasher, issuer, id)?],
        });
    }
    Ok(user_keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `USER_FIELDS` hold the fields `keycloak_users` reads: a user in Keycloak's
    /// full representation gives the same directory user with the other fields
    /// dropped, and one that is not active, disabled or unverified, too.
    #[test]
    fn a_user_with_the_kept_fields_alone_is_the_same_user() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='kc'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [identity]\nhashing_key={env='PATH'}\n",
        )
        .unwrap()
        .config;
        let mut config = config;
        config.identity.directory.verified_domains = vec!["example.test".into()];
        let issuer = "https://keycloak.example.test/realms/r";
        let full = |enabled: bool, verified: bool| {
            serde_json::json!({
                "id": "0b5c1b4e-0000-4000-8000-000000000001",
                "username": "ada@example.test",
                "firstName": "Ada",
                "lastName": "Lovelace",
                "email": "Ada@Example.test",
                "emailVerified": verified,
                "enabled": enabled,
                "attributes": {"department": ["math"], "locale": ["en"]},
                "createdTimestamp": 1_764_900_000_000_u64,
                "totp": false,
                "disableableCredentialTypes": [],
                "requiredActions": [],
                "notBefore": 0,
                "access": {"view": true, "manage": true},
            })
        };
        for (enabled, verified) in [(true, true), (false, true), (true, false)] {
            let whole = full(enabled, verified);
            let mut filtered = whole.clone();
            kept(&mut filtered, USER_FIELDS);
            assert!(filtered.as_object().unwrap().len() < whole.as_object().unwrap().len());
            let read = |user: Value| {
                let mut snapshot = base(&config, "keycloak");
                let keys = keycloak_users(&config, issuer, &[user], &mut snapshot).unwrap();
                (keys, snapshot.users)
            };
            let (keys, users) = read(filtered);
            assert_eq!((&keys, &users), (&read(whole.clone()).0, &read(whole).1));
            assert_eq!(users[0].active, enabled && verified);
        }
    }

    /// The least size of a directory of enabled users and empty groups is not
    /// over what it takes: one that fits exactly is not refused.
    #[test]
    fn the_least_size_of_a_directory_is_never_over_what_it_takes() {
        use chrono::TimeZone;
        let (config, _) = crate::lease::tests::local_config("least-size");
        // Hashes of their fixed lengths.
        let hash = |prefix: &str| format!("{prefix}:{}", "0".repeat(64));
        let (user, group) = least_shapes(hash("key"), hash("tok"), hash("sub"), hash("tok"));
        // As a pull writes them, built here apart from the sample: enabled users
        // with one subject, groups without members.
        let pulled = DirectoryUser {
            key: hash("key"),
            token: hash("tok"),
            active: true,
            aliases: Vec::new(),
            subjects: vec![hash("sub")],
        };
        let empty = DirectoryGroup {
            token: hash("tok"),
            members: Vec::new(),
        };
        // A pull that started on a whole second publishes no fractional digits;
        // the clock of the estimate would have nine.
        let read_started = chrono::Utc.timestamp_opt(1_796_000_000, 0).unwrap();
        for (users, groups) in [(5_000, 0), (5_000, 300), (0, 300)] {
            // What `pull` publishes: the snapshot read, with the instant it started.
            let mut published = base(&config, "keycloak");
            published.users = vec![pulled.clone(); users];
            published.groups = vec![empty.clone(); groups];
            published.built_at = read_started;
            let size = fyrr_core::write_contract(&published).len() as u64;
            let least = least_published(&config, read_started, &user, &group, users, groups);
            // A directory that fits its bound exactly is not refused.
            assert!(least <= size, "{users}, {groups}: {least} over {size}");
            // Short only by what the first of each list adds.
            assert!(
                size - least < 64,
                "{users}, {groups}: {least} far under {size}"
            );
        }
    }

    #[tokio::test]
    async fn collection_limit_allows_exact_capacity() {
        use axum::{Json, Router, http::Uri, routing::get};
        for capacity in [100_000usize, 100_001] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let app = Router::new().route(
                "/",
                get(move |uri: Uri| async move {
                    let query: BTreeMap<_, _> =
                        reqwest::Url::parse(&format!("http://localhost{uri}"))
                            .unwrap()
                            .query_pairs()
                            .into_owned()
                            .collect();
                    let first: usize = query["first"].parse().unwrap();
                    Json(vec![Value::Null; capacity.saturating_sub(first).min(100)])
                }),
            );
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let api = KeycloakRead {
                client: reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(5))
                    .build()
                    .unwrap(),
                base: format!("http://{address}").parse().unwrap(),
                credentials: Credentials::Bearer("fixture-token".into()),
            };
            let result = api.pages(&[], &[]).await;
            server.abort();
            let _ = server.await;
            if capacity == 100_000 {
                assert_eq!(result.unwrap().len(), capacity);
            } else {
                assert!(matches!(result, Err(WriterError::DirectoryPullLimit)));
            }
        }
    }
    /// Pages are accumulated in order with the kept fields only, a partial
    /// final page ends the pull, and a page that is not an array of at most 100
    /// fails it.
    #[tokio::test]
    async fn pages_keep_order_across_a_final_partial_page() {
        use axum::{Json, Router, http::Uri, routing::get};
        for (total, oversized, expected) in [(250usize, false, Ok(250)), (250, true, Err(()))] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let app = Router::new().route(
                "/",
                get(move |uri: Uri| async move {
                    let query: BTreeMap<_, _> =
                        reqwest::Url::parse(&format!("http://localhost{uri}"))
                            .unwrap()
                            .query_pairs()
                            .into_owned()
                            .collect();
                    let first: usize = query["first"].parse().unwrap();
                    let size = if oversized && first == 100 { 101 } else { 100 };
                    let entries: Vec<Value> = (first..total.min(first + size))
                        .map(
                            |n| serde_json::json!({"id":format!("u{n:03}"),"attributes":{"n":[n]}}),
                        )
                        .collect();
                    Json(entries)
                }),
            );
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let api = KeycloakRead {
                client: reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(5))
                    .build()
                    .unwrap(),
                base: format!("http://{address}").parse().unwrap(),
                credentials: Credentials::Bearer("fixture-token".into()),
            };
            let result = api.pages(&[], &["id"]).await;
            server.abort();
            let _ = server.await;
            match expected {
                Ok(count) => {
                    let result = result.unwrap();
                    assert!(result.iter().all(|v| v.as_object().unwrap().len() == 1));
                    let ids: Vec<String> = result
                        .iter()
                        .map(|v| v["id"].as_str().unwrap().to_owned())
                        .collect();
                    let order: Vec<String> = (0..count).map(|n| format!("u{n:03}")).collect();
                    assert_eq!(ids, order);
                }
                Err(()) => assert_eq!(result, Err(failed(PullCause::ShapeInvalid))),
            }
        }
    }
    /// A Keycloak API on loopback whose answers `answer` gives from the path and
    /// the query, and the client of it.
    async fn api_of(
        answer: impl Fn(&str, &BTreeMap<String, String>) -> (u16, Value) + Clone + Send + Sync + 'static,
    ) -> (KeycloakRead, tokio::task::JoinHandle<()>) {
        use axum::{Json, Router, http::StatusCode, http::Uri};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new().fallback(move |uri: Uri| {
            let answer = answer.clone();
            async move {
                let query: BTreeMap<_, _> = reqwest::Url::parse(&format!("http://localhost{uri}"))
                    .unwrap()
                    .query_pairs()
                    .into_owned()
                    .collect();
                let (status, body) = answer(uri.path(), &query);
                (StatusCode::from_u16(status).unwrap(), Json(body))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let api = KeycloakRead {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .build()
                .unwrap(),
            base: format!("http://{address}").parse().unwrap(),
            credentials: Credentials::Bearer("fixture-token".into()),
        };
        (api, server)
    }

    /// A user's one page is checked against one count read after it, and a list
    /// that does not fit a page is read again before another count. A list that
    /// holds fewer groups than the count stands when a second read of both finds
    /// the same. Anything else that disagrees fails the pull as incomplete.
    ///
    /// A list of users as long as its count is read once. Of any other the users
    /// in two reads stand, with the fields of the second, if both list the same
    /// and those that Keycloak stores are as many as it counted.
    #[tokio::test]
    async fn memberships_and_users_are_checked_against_their_counts() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        // The entries `ids` of read `walk`. Those from 300 on are LDAP users who
        // are not stored, from 600 on users under a new id in each `request`.
        // Those from 900 on are left out of their page, as an organization group
        // would be if Keycloak left it out after paging, and as a user who is
        // gone from LDAP is.
        let page = |ids: &[usize], first: usize, walk: usize, request: usize| {
            let end = ids.len().min(first + 100);
            let page = ids[first.min(end)..end].iter().filter(|n| **n < 900);
            page.map(|n| {
                let id = match n {
                    0..300 => format!("g{n:03}"),
                    300..600 => format!("f:ldap:{n}"),
                    _ => format!("{n}-{request}"),
                };
                serde_json::json!({"id": id, "username": (n % 100).to_string(), "email": walk})
            })
            .collect::<Value>()
        };
        let to = |held: usize| (0..held).collect::<Vec<_>>();
        // 99 groups, one that is left out, and 50 more on the second page.
        let short_first = [to(99), vec![900], (100..150).collect()].concat();
        // The two pages of groups 0 to 100 when the user leaves 0 and joins 101
        // between them.
        let swapped = [to(100), vec![101]].concat();
        let incomplete = Err(WriterError::DirectoryPullIncomplete);
        // One stored user and LDAP users 300 to 399, of whom 300 left after the
        // first page: the next one begins too late for 399.
        let left = [vec![0], (300..399).collect()].concat();
        // The same of users, whose list is checked against one count before it.
        let users = [
            (vec![to(3)], vec![3], Ok(3), 1),
            // LDAP users that are not stored, on one page and on several.
            (vec![vec![0, 1, 300]], vec![2], Ok(3), 3),
            (
                vec![[to(130), (300..420).collect()].concat()],
                vec![130],
                Ok(250),
                7,
            ),
            // A user whom Keycloak fails to store.
            (vec![vec![0, 1, 600]], vec![2], Ok(2), 3),
            // LDAP answered only one of the reads, and another LDAP with the same
            // names the other one.
            (vec![vec![0, 300], vec![0]], vec![1], incomplete, 3),
            (vec![vec![0, 300], vec![0, 400]], vec![1], incomplete, 3),
            (
                vec![vec![0, 300], vec![0, 300, 301]],
                vec![1],
                incomplete,
                3,
            ),
            // The same with one whom Keycloak fails to store.
            (vec![vec![0, 600], vec![0]], vec![1], incomplete, 3),
            // One left between the pages of the first read.
            (
                vec![left.clone(), [vec![0], (301..400).collect()].concat()],
                vec![1],
                incomplete,
                4,
            ),
            // The same between the pages of both reads.
            (
                vec![left.clone(), left, [vec![0], (301..400).collect()].concat()],
                vec![1],
                incomplete,
                4,
            ),
            // The first read ended at a page that is not full before the last one.
            (vec![short_first.clone()], vec![149], incomplete, 4),
            // Fewer or more stored ones than the count, and one stored anew.
            (vec![vec![0, 300]], vec![3], incomplete, 3),
            (vec![vec![0, 1, 300]], vec![1], incomplete, 3),
            (vec![vec![0, 300, 600]], vec![2], incomplete, 3),
            // Listed twice in the first read, and in the second.
            (vec![vec![0, 0, 1]], vec![2], incomplete, 1),
            (vec![vec![0, 600], vec![0, 0]], vec![1], incomplete, 3),
        ];
        // (groups at each read of the list from its start, counts in order,
        // expected, pages read); the last list answers every later read, and the
        // next one the pages that begin with the last entry of the page before.
        let cases = [
            (vec![to(0)], vec![0], Ok(0), 1),
            (vec![to(2)], vec![2], Ok(2), 1),
            (vec![to(150)], vec![150, 150], Ok(150), 3),
            (vec![to(150)], vec![150, 149], incomplete, 3),
            (vec![to(100)], vec![100, 100], Ok(100), 3),
            // One left after the first page, before the count.
            (vec![to(100), to(99)], vec![99, 99], Ok(99), 2),
            // Fewer than the count, twice alike.
            (vec![to(0)], vec![1, 1], Ok(0), 2),
            (vec![to(2)], vec![3, 3], Ok(2), 2),
            (vec![to(150)], vec![151, 151, 151], Ok(150), 5),
            (vec![short_first], vec![150, 150, 150], Ok(149), 5),
            // Fewer than the count, and the second read differs.
            (vec![to(0), to(1)], vec![1, 1], incomplete, 2),
            (vec![to(2), vec![0, 2]], vec![3, 3], incomplete, 2),
            (vec![to(2)], vec![3, 2], incomplete, 2),
            (
                vec![to(150), to(149), to(150)],
                vec![150, 150, 150],
                incomplete,
                5,
            ),
            // Two joined between the first page and the count. The next read is
            // as long as the count, but its pages do not belong together.
            (
                vec![to(99), swapped, (1..102).collect()],
                vec![101, 101, 101],
                incomplete,
                5,
            ),
            // More than the count, and a group listed twice.
            (vec![to(2)], vec![1], incomplete, 1),
            (vec![to(101)], vec![100], incomplete, 3),
            (vec![vec![1, 1]], vec![2], incomplete, 1),
        ];
        let groups = cases.len();
        for (at, (lists, counts, expected, pages)) in cases.into_iter().chain(users).enumerate() {
            let expected_counts = counts.len();
            let walks = std::sync::Arc::new(AtomicUsize::new(0));
            let paged = std::sync::Arc::new(AtomicUsize::new(0));
            let counted = std::sync::Arc::new(AtomicUsize::new(0));
            let (api, server) = api_of({
                let (walks, paged, counted) = (walks.clone(), paged.clone(), counted.clone());
                move |path, query| {
                    if path.ends_with("/count") {
                        let n = counted.fetch_add(1, Ordering::SeqCst);
                        return (200, serde_json::json!({ "count": counts[n] }));
                    }
                    let request = paged.fetch_add(1, Ordering::SeqCst);
                    let first: usize = query["first"].parse().unwrap();
                    if first == 0 {
                        walks.fetch_add(1, Ordering::SeqCst);
                    }
                    let walk = walks.load(Ordering::SeqCst);
                    let list = (walk + usize::from(!first.is_multiple_of(100))).min(lists.len());
                    (200, page(&lists[list - 1], first, walk, request))
                }
            })
            .await;
            let read = if at < groups {
                memberships(&api, "u").await.map(|ids| ids.len())
            } else {
                let count = api.count(&["users", "count"]).await.unwrap();
                let users = listed_users(&api, count).await;
                users.map(|users| {
                    let last = walks.load(Ordering::SeqCst);
                    assert!(users.iter().all(|user| user["email"] == last), "case {at}");
                    users.len()
                })
            };
            server.abort();
            assert_eq!(read, expected, "case {at}");
            assert_eq!(paged.load(Ordering::SeqCst), pages, "pages of case {at}");
            let counted = counted.load(Ordering::SeqCst);
            assert_eq!(counted, expected_counts, "counts of case {at}");
        }
    }

    /// The concurrent group children walk builds nested groups in order and
    /// rejects duplicate children (two parents naming the same child) and cycles.
    #[tokio::test]
    async fn group_children_walk_reads_levels_and_rejects_duplicates_and_cycles() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='kc-groups'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [identity]\nhashing_key={env='PATH'}\n",
        )
        .unwrap()
        .config;
        let hasher = Hasher::new(&config);
        let entry = |id: &str| serde_json::json!({"id": id});
        // Valid two-level tree: g0 -> [g0c0, g0c1], g1 -> [g1c0].
        let (api, server) = api_of(move |path, query| match path {
            _ if query.get("subGroupsCount").map(String::as_str) != Some("false") => {
                (400, Value::Null)
            }
            "/groups" => (200, serde_json::json!([entry("g0"), entry("g1")])),
            "/groups/g0/children" => (200, serde_json::json!([entry("g0c0"), entry("g0c1")])),
            "/groups/g1/children" => (200, serde_json::json!([entry("g1c0")])),
            _ => (200, serde_json::json!([])),
        })
        .await;
        let mut edges = 0;
        let top = api.pages(&["groups"], GROUP_FIELDS).await.unwrap();
        let groups = read_groups(&api, &hasher, top, &mut edges).await.unwrap();
        server.abort();
        assert_eq!(groups.len(), 5);
        assert_eq!(edges, 3);
        // Duplicate child under two parents in one level fails immediately.
        let (api, server) = api_of(move |path, _| match path {
            "/groups/g0/children" | "/groups/g1/children" => {
                (200, serde_json::json!([entry("shared")]))
            }
            _ => (200, serde_json::json!([])),
        })
        .await;
        let mut edges = 0;
        let dup = read_groups(&api, &hasher, vec![entry("g0"), entry("g1")], &mut edges).await;
        server.abort();
        assert_eq!(dup.unwrap_err(), failed(PullCause::DuplicateId));
        // Cycle back to an ancestor fails immediately.
        let (api, server) = api_of(move |path, _| match path {
            "/groups/g0/children" => (200, serde_json::json!([entry("g0c0")])),
            "/groups/g0c0/children" => (200, serde_json::json!([entry("g0")])),
            _ => (200, serde_json::json!([])),
        })
        .await;
        let mut edges = 0;
        let cyc = read_groups(&api, &hasher, vec![entry("g0")], &mut edges).await;
        server.abort();
        assert_eq!(cyc.unwrap_err(), failed(PullCause::DuplicateId));
    }

    /// A request that fails transiently (5xx, 429, broken response body) is
    /// tried `RETRIES` times more and then fails the pull; any other failure
    /// fails it at once, and `Retry-After` delays are parsed and capped.
    #[tokio::test]
    async fn a_transient_failure_is_tried_again_before_it_fails_the_pull() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (status, failures, expected, requests) in [
            (503, 3, Ok(7), 4),
            (429, 1, Ok(7), 2),
            (500, 4, Err(failed(PullCause::RetriesExhausted)), 4),
            (404, 1, Err(failed(PullCause::Status)), 1),
            (401, 1, Err(failed(PullCause::Unauthorized)), 1),
            (401, 2, Err(failed(PullCause::Unauthorized)), 1),
            (403, 1, Err(failed(PullCause::Unauthorized)), 1),
        ] {
            let seen = std::sync::Arc::new(AtomicUsize::new(0));
            let (api, server) = api_of({
                let seen = seen.clone();
                move |_, _| {
                    if seen.fetch_add(1, Ordering::SeqCst) < failures {
                        (status, serde_json::json!({"error": "fixture"}))
                    } else {
                        (200, serde_json::json!(7))
                    }
                }
            })
            .await;
            let count = api.count(&["users", "count"]).await;
            assert_eq!(count, expected, "{status} x{failures}");
            assert_eq!(
                seen.load(Ordering::SeqCst),
                requests,
                "{status} x{failures}"
            );
            if status == 401 {
                // In contrast to a plain refusal, expiry during this request
                // allows a single retry. Supply the deadline without a sleep.
                seen.store(0, Ordering::SeqCst);
                let response = answer(|| async {
                    Ok((api.client.get(api.base.clone()), Some(Instant::now())))
                })
                .await;
                assert_eq!(seen.load(Ordering::SeqCst), 2);
                if failures == 1 {
                    assert_eq!(response, Ok(serde_json::json!(7)));
                } else {
                    assert_eq!(response, Err(failed(PullCause::Unauthorized)));
                }
            }
            server.abort();
        }
        // A whole wave of pages shares the exchange, even when it fails.
        // A refusal before the new token expires must not trigger another.
        for issued in [true, false] {
            let exchanges = std::sync::Arc::new(AtomicUsize::new(0));
            let (mut api, server) = api_of({
                let exchanges = exchanges.clone();
                move |path, _| {
                    if path == "/token" {
                        exchanges.fetch_add(1, Ordering::SeqCst);
                        if !issued {
                            return (401, Value::Null);
                        }
                        (
                            200,
                            serde_json::json!({"access_token":"new","expires_in":60}),
                        )
                    } else {
                        (401, Value::Null)
                    }
                }
            })
            .await;
            api.credentials = Credentials::Service(Box::new(ServiceAccount {
                endpoint: api.base.join("/token").unwrap(),
                id: "fixture".into(),
                secret: "fixture".into(),
                token: tokio::sync::Mutex::new(Some(Ok(Token {
                    value: "old".into(),
                    expires: Some(Instant::now()),
                }))),
            }));
            let calls = (0..MEMBERSHIP_READS).map(|_| api.count(&["users", "count"]));
            for result in futures::future::join_all(calls).await {
                assert_eq!(result, Err(failed(PullCause::Unauthorized)));
            }
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
            server.abort();
        }
        // Token expiry is measured from the winning request's start (not after
        // response receipt or before retry waits) with a bounded safety margin
        // for lifetimes > 1s.
        let base_time = Instant::now();
        assert_eq!(token_expiry(base_time, 0), None);
        assert_eq!(
            token_expiry(base_time, 1),
            Some(base_time + Duration::from_secs(1))
        );
        assert_eq!(
            token_expiry(base_time, 2),
            Some(base_time + Duration::from_secs(1))
        );
        assert_eq!(
            token_expiry(base_time, 3),
            Some(base_time + Duration::from_secs(2))
        );
        assert_eq!(
            token_expiry(base_time, 60),
            Some(base_time + Duration::from_secs(55))
        );
        let token_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token_addr = token_listener.local_addr().unwrap();
        let token_attempts = std::sync::Arc::new(AtomicUsize::new(0));
        let token_server = tokio::spawn({
            let token_attempts = token_attempts.clone();
            async move {
                while let Ok((mut stream, _)) = token_listener.accept().await {
                    let attempt = token_attempts.fetch_add(1, Ordering::SeqCst);
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    if attempt == 0 {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                            )
                            .await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        let body = r#"{"access_token":"tok","expires_in":1}"#;
                        let reply = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(reply.as_bytes()).await;
                    }
                }
            }
        });
        let account = ServiceAccount {
            endpoint: format!("http://{token_addr}/token").parse().unwrap(),
            id: "fixture".into(),
            secret: "fixture".into(),
            token: tokio::sync::Mutex::new(None),
        };
        let token_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let before = Instant::now();
        let token = account.exchange(&token_client).await.unwrap();
        let after = Instant::now();
        token_server.abort();
        let expires = token.expires.unwrap();
        assert_eq!(token_attempts.load(Ordering::SeqCst), 2);
        assert!(
            expires >= before + Duration::from_millis(200) + Duration::from_secs(1),
            "expiry must be measured from the winning retry, not before retry backoff"
        );
        assert!(
            expires <= after + Duration::from_secs(1) - Duration::from_millis(100),
            "expiry must be measured from request start, not response receipt"
        );
        // Broken body stream after 200 headers is retried and succeeds on the next try.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn({
            let seen = seen.clone();
            async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let attempt = seen.fetch_add(1, Ordering::SeqCst);
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    if attempt == 0 {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\nConnection: close\r\n\r\n{\"cou",
                            )
                            .await;
                    } else {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n7",
                            )
                            .await;
                    }
                }
            }
        });
        let api = KeycloakRead {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .build()
                .unwrap(),
            base: format!("http://{address}").parse().unwrap(),
            credentials: Credentials::Bearer("fixture-token".into()),
        };
        assert_eq!(api.count(&["users", "count"]).await, Ok(7));
        assert_eq!(seen.load(Ordering::SeqCst), 2);
        server.abort();
        // `Retry-After` parsing and cap.
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, "2".parse().unwrap());
        assert_eq!(
            retry_after(&headers),
            Some(std::time::Duration::from_secs(2))
        );
        headers.insert(reqwest::header::RETRY_AFTER, "999".parse().unwrap());
        assert_eq!(retry_after(&headers), Some(MAX_RETRY_AFTER));
        headers.insert(
            reqwest::header::RETRY_AFTER,
            "not-a-number".parse().unwrap(),
        );
        assert_eq!(retry_after(&headers), None);
    }

    /// A Keycloak pull checks its settings before any request: an empty realm
    /// names no endpoint, and without verified domains no user could be kept.
    /// A snapshot file that cannot be opened is unavailable.
    #[tokio::test]
    async fn a_pull_refuses_what_it_cannot_read_before_any_request() {
        let (mut config, root) = crate::lease::tests::local_config("directory-settings");
        let directory = &mut config.identity.directory;
        directory.provider = DirectoryProvider::Keycloak;
        // Nothing listens on the port: a request would fail otherwise.
        directory.endpoint = Some("http://127.0.0.1:9".into());
        directory.realm = Some(String::new());
        directory.verified_domains = vec!["example.test".into()];
        let started = fyrr_core::clock::now();
        assert!(matches!(
            keycloak(&config, started).await,
            Err(WriterError::DirectoryEndpointInvalid)
        ));
        config.identity.directory.realm = Some("r".into());
        config.identity.directory.verified_domains.clear();
        assert!(matches!(
            keycloak(&config, started).await,
            Err(WriterError::DirectoryVerifiedDomainsRequired)
        ));
        config.identity.directory.snapshot_file = Some(root.join("missing.json"));
        assert!(matches!(
            read_snapshot(&config).await,
            Err(WriterError::DirectorySnapshotUnavailable)
        ));
    }

    fn make_fifo(path: &std::path::Path) {
        assert!(
            std::process::Command::new("mkfifo")
                .args(["-m", "600"])
                .arg(path)
                .status()
                .unwrap()
                .success()
        );
    }

    /// A pull under the namespace lease refuses a provider it does not read,
    /// and ends a read that outlasts its timeout.
    #[tokio::test]
    async fn a_pull_refuses_an_unread_provider_and_a_read_past_its_timeout() {
        let (mut config, root) = crate::lease::tests::local_config("directory-pull");
        crate::lease::tests::put_head(&config).await;
        config.identity.directory.provider = DirectoryProvider::Scim;
        assert_eq!(
            pull_until(&config, std::time::Duration::from_secs(5), None).await,
            Err(WriterError::DirectoryPullUnsupported)
        );
        // A pipe without a writer: the read waits until one opens it.
        let path = root.join("snapshot.fifo");
        make_fifo(&path);
        config.identity.directory.provider = DirectoryProvider::Snapshot;
        config.identity.directory.snapshot_file = Some(path.clone());
        let pulled = pull_until(&config, std::time::Duration::from_millis(20), None).await;
        // Ends the read the timeout left waiting.
        drop(std::fs::OpenOptions::new().write(true).open(&path).unwrap());
        assert_eq!(pulled, Err(WriterError::DirectoryPullTimeout));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[allow(clippy::print_stdout)] // Report the observed timeout boundary.
    #[tokio::test]
    async fn snapshot_blocked_read_does_not_block_the_runtime_deadline() {
        use std::io::Write;
        let (mut config, root) = crate::lease::tests::local_config("snapshot-blocking");
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("snapshot.fifo");
        make_fifo(&path);
        config.identity.directory.snapshot_file = Some(path.clone());
        let bytes = fyrr_core::write_contract(&base(&config, "snapshot"));
        let writer = std::thread::spawn(move || {
            let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(200));
            // The blocking read may outlive its caller's deadline. It must still
            // terminate normally when the operating system supplies the bytes.
            file.write_all(&bytes).unwrap();
        });
        let start = std::time::Instant::now();
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(20), read_snapshot(&config))
                .await;
        let observed = start.elapsed();
        writer.join().unwrap();
        std::fs::remove_dir_all(root).unwrap();
        println!(
            "snapshot-runtime: timeout={}, elapsed_us={}",
            result.is_err(),
            observed.as_micros()
        );
        assert!(
            result.is_err(),
            "a synchronous read prevented the runtime timeout"
        );
    }

    /// `writer status` looks at a regular snapshot file alone: a FIFO whose
    /// writer waits for a pull is answered at once and not drained, and a
    /// missing file is named.
    #[tokio::test]
    async fn status_looks_at_a_regular_snapshot_file_alone() {
        use std::io::Write;
        let (mut config, root) = crate::lease::tests::local_config("snapshot-status");
        std::fs::create_dir_all(&root).unwrap();
        config.identity.directory.snapshot_file = Some(root.join("missing.json"));
        assert_eq!(
            snapshot_built_at(&config).await,
            Err(SnapshotUnverified::Missing)
        );
        let snapshot = base(&config, "snapshot");
        let bytes = fyrr_core::write_contract(&snapshot);
        let file = root.join("snapshot.json");
        std::fs::write(&file, &bytes).unwrap();
        config.identity.directory.snapshot_file = Some(file);
        assert_eq!(snapshot_built_at(&config).await, Ok(snapshot.built_at));

        let path = root.join("snapshot.fifo");
        make_fifo(&path);
        config.identity.directory.snapshot_file = Some(path.clone());
        let writer = std::thread::spawn(move || {
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .write_all(&bytes)
                .unwrap();
        });
        let looked = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            snapshot_built_at(&config),
        )
        .await;
        assert_eq!(looked, Ok(Err(SnapshotUnverified::NotAFile)));
        let pulled = read_snapshot(&config).await.unwrap();
        assert_eq!(
            pulled.built_at, snapshot.built_at,
            "the pull reads it whole"
        );
        writer.join().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A FIFO put at the snapshot path after status pinned the regular file
    /// there is never opened: status reads the file it pinned, which it could
    /// not if it opened the path again, and the FIFO's writer gives the pull
    /// its whole snapshot.
    #[tokio::test]
    async fn status_never_opens_a_fifo_swapped_in_after_the_pin() {
        use std::io::Write;
        let (config, root) = crate::lease::tests::local_config("snapshot-swap");
        std::fs::create_dir_all(&root).unwrap();
        let pinned = base(&config, "snapshot");
        let path = root.join("snapshot.json");
        std::fs::write(&path, fyrr_core::write_contract(&pinned)).unwrap();
        let fifo = root.join("snapshot.fifo");
        make_fifo(&fifo);
        let mut sent = base(&config, "snapshot");
        sent.built_at = pinned.built_at + chrono::TimeDelta::seconds(1);
        let bytes = fyrr_core::write_contract(&sent);
        let (writer_sender, writer) = std::sync::mpsc::channel();
        let swapped = path.clone();
        PINNED.set(Some(Box::new(move || {
            std::fs::rename(&fifo, &swapped).unwrap();
            let writing = std::thread::spawn(move || {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(swapped)
                    .and_then(|mut file| file.write_all(&bytes))
            });
            writer_sender.send(writing).unwrap();
        })));
        let read = regular_file(&path, u64::MAX).unwrap();
        assert_eq!(
            fyrr_core::parse_contract::<DirectorySnapshot>(&read)
                .unwrap()
                .built_at,
            pinned.built_at,
            "the pinned file"
        );
        let mut config = config;
        config.identity.directory.snapshot_file = Some(path);
        let pulled =
            tokio::time::timeout(std::time::Duration::from_secs(30), read_snapshot(&config))
                .await
                .expect("the FIFO's writer still waits for the pull")
                .unwrap();
        assert_eq!(pulled.built_at, sent.built_at);
        writer.recv().unwrap().join().unwrap().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A snapshot file stamped beyond `clock::now() + max_clock_skew` is
    /// rejected with `DirectorySnapshotInvalid` and cannot clear a closed
    /// recovery gate, while one within `max_clock_skew` is accepted.
    #[tokio::test]
    async fn future_snapshot_beyond_clock_skew_is_rejected_and_cannot_clear_gate() {
        crate::secrets::tests::THREAD_KEYS.with_borrow_mut(|keys| {
            keys.insert("FYRR_PULL_SKEW_ENC_KEY".into(), "cd".repeat(32));
        });
        let (mut config, root_dir) = crate::lease::tests::local_config("future-snapshot");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        config.identity.encryption_key = Some(fyrr_core::config::SecretRef {
            env: "FYRR_PULL_SKEW_ENC_KEY".into(),
        });
        config.identity.directory.provider = DirectoryProvider::Snapshot;
        config.identity.directory.max_clock_skew = fyrr_core::units::ConfigDuration::from_secs(60);
        let file = root_dir.join("snapshot.json");
        config.identity.directory.snapshot_file = Some(file.clone());
        crate::commit::create(&config).await.unwrap();

        // Install a closed recovery gate waiting for `directory`.
        let (store, root) = namespace_store(&config).unwrap();
        let mut head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let mut identity = (*crate::io::identity_in(&config, store.as_ref(), &root, &head)
            .await
            .unwrap())
        .clone();
        let now = fyrr_core::clock::now();
        identity.recovery = Some(fyrr_core::identity::Recovery {
            rights_as_of: now,
            copied_at: now,
            carried: Some(Vec::new()),
            required: BTreeSet::from([fyrr_core::identity::RECOVERY_DIRECTORY.to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: None,
        });
        head.identity = crate::prepare::put_generation(
            store.as_ref(),
            &root,
            "identity",
            head.identity.generation + 1,
            &identity,
        )
        .await
        .unwrap();
        head.recovering = true;
        crate::lease::cas_put(
            store.as_ref(),
            &root.join("head.json"),
            &head,
            object_store::PutMode::Overwrite,
        )
        .await
        .unwrap();

        let skew = chrono::TimeDelta::seconds(60);
        // Strictly beyond `now + max_clock_skew`: rejected everywhere and gate stays closed.
        let mut too_far = base(&config, "snapshot");
        too_far.built_at = fyrr_core::clock::now() + skew + chrono::TimeDelta::seconds(5);
        std::fs::write(&file, fyrr_core::write_contract(&too_far)).unwrap();
        assert_eq!(
            read_snapshot(&config).await,
            Err(WriterError::DirectorySnapshotInvalid)
        );
        assert_eq!(
            snapshot_built_at(&config).await,
            Err(SnapshotUnverified::Invalid)
        );
        assert_eq!(
            pull_until(&config, std::time::Duration::from_secs(5), None).await,
            Err(WriterError::DirectorySnapshotInvalid)
        );
        let after_refused = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        assert!(after_refused.recovering);
        assert_eq!(after_refused.identity, head.identity);

        // `directory::prepare` also rejects a future `made_at` beyond `max_clock_skew` directly.
        let mut stamped_now = base(&config, "snapshot");
        stamped_now.built_at = fyrr_core::clock::now();
        let future_made_at = fyrr_core::clock::now() + skew + chrono::TimeDelta::seconds(5);
        let prepared = crate::lease::LeaseGuard::with_unscanned(&config, |lease| {
            let config = &config;
            let snapshot = &stamped_now;
            async move {
                crate::directory::prepare(config, snapshot, &lease, None, Some(future_made_at))
                    .await
            }
        })
        .await;
        assert_eq!(prepared.err(), Some(WriterError::DirectorySnapshotInvalid));

        // Within `max_clock_skew`: accepted by both `read_snapshot` and `pull_until`,
        // while the closed gate remains uncleared (`made_at <= copied_at + skew`).
        // Derive from `now` (`copied_at`) so the assertion never races wall-clock time.
        let mut within = base(&config, "snapshot");
        within.built_at = now + skew - chrono::TimeDelta::seconds(5);
        std::fs::write(&file, fyrr_core::write_contract(&within)).unwrap();
        assert_eq!(snapshot_built_at(&config).await, Ok(within.built_at));
        assert_eq!(
            read_snapshot(&config).await.unwrap().built_at,
            within.built_at
        );
        pull_until(&config, std::time::Duration::from_secs(5), None)
            .await
            .unwrap()
            .unwrap();
        let after_within = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        assert!(after_within.recovering);
        std::fs::remove_dir_all(root_dir).ok();
    }

    /// `corporate` requires a single `@` with non-empty local and domain parts
    /// free of ASCII whitespace and control characters, and `keycloak_users`
    /// keeps disabled, unverified, non-corporate and shared emails from colliding
    /// on `key` or `token`.
    #[test]
    fn corporate_requires_a_strict_single_at_email_and_keycloak_avoids_inactive_collisions() {
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='kc-corp'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [identity]\nhashing_key={env='PATH'}\n",
        )
        .unwrap()
        .config;
        config.identity.directory.verified_domains = vec!["example.test".into()];

        for (email, expected) in [
            ("ada@example.test", true),
            ("Ada@EXAMPLE.TEST", true),
            ("ådå@example.test", true),
            ("@example.test", false),
            ("ada@", false),
            ("a@b@example.test", false),
            ("ada @example.test", false),
            ("ada@example.test ", false),
            ("ada\t@example.test", false),
            ("ada\n@example.test", false),
            ("ada@example\r.test", false),
            ("ada\0@example.test", false),
            ("ada\u{00a0}@example.test", false),
            ("ada@other.test", false),
            ("ada", false),
        ] {
            assert_eq!(corporate(&config, email), expected, "{email:?}");
        }

        let issuer = "https://keycloak.example.test/realms/r";
        let user = |id: &str, email: &str, enabled: bool, verified: bool| {
            serde_json::json!({
                "id": id,
                "email": email,
                "enabled": enabled,
                "emailVerified": verified,
            })
        };
        let raw = vec![
            user("u1", "Ada@Example.test", true, true),
            user("u2", "ada@example.test", false, true),
            user("u3", "ada@example.test", true, false),
            user("u4", "bob@personal.org", true, true),
            user("u5", "bob@personal.org", true, true),
            user("u6", "x@y@example.test", true, true),
            user("u7", "  grace@example.test ", true, true),
            user("u8", "Grace@Example.test", true, true),
            user("u9", "grace@example.test", true, false),
        ];
        let mut snapshot = base(&config, "keycloak");
        let keys = keycloak_users(&config, issuer, &raw, &mut snapshot).unwrap();
        snapshot.validate().unwrap();
        assert_eq!(keys.len(), 9);
        let hasher = Hasher::new(&config);
        let ada_key = hasher.principal("key", "ada@example.test").unwrap();
        let grace_key = hasher.principal("key", "grace@example.test").unwrap();
        assert_eq!(snapshot.users[0].key, ada_key);
        assert_eq!(
            snapshot.users[0].token,
            hasher.principal("tok", "usr:ada@example.test").unwrap()
        );
        assert!(snapshot.users[0].active);
        // Disabled account with verified corporate email keeps a unique key/token
        // and retains the verified email hash as an alias for collision detection.
        assert!(!snapshot.users[1].active);
        assert_eq!(snapshot.users[1].aliases, vec![ada_key.clone()]);
        // Unverified, non-corporate, malformed and whitespace-padded emails stay inactive with no alias.
        for idx in [2, 3, 4, 5, 6, 8] {
            assert!(!snapshot.users[idx].active, "idx={idx}");
            assert!(snapshot.users[idx].aliases.is_empty(), "idx={idx}");
        }
        assert!(snapshot.users[7].active);
        assert_eq!(snapshot.users[7].key, grace_key);

        // Resolver refuses ambiguous verified corporate email shared between active `u1`
        // and disabled-verified `u2`, while resolving unambiguous `grace@example.test` (`u8`).
        let active: BTreeSet<&str> = snapshot
            .users
            .iter()
            .filter(|u| u.active)
            .map(|u| u.key.as_str())
            .collect();
        let resolver = crate::directory::DirectoryResolver::new(&snapshot, &active);
        assert_eq!(
            resolver
                .account(
                    &hasher,
                    "github",
                    "gh-ada",
                    Some("ada@example.test"),
                    fyrr_core::connector::EmailVerification::VerifiedCorporate,
                )
                .unwrap(),
            None
        );
        assert_eq!(
            resolver
                .account(
                    &hasher,
                    "github",
                    "gh-grace",
                    Some("grace@example.test"),
                    fyrr_core::connector::EmailVerification::VerifiedCorporate,
                )
                .unwrap(),
            Some(grace_key)
        );

        // An address that two enabled accounts have verified maps to neither, and
        // the others stay as they are. It maps again once one of them is disabled.
        let mut shared = raw;
        shared.push(user("u10", "ADA@example.test", true, true));
        for (enabled, mapped) in [(true, false), (false, true)] {
            shared[9]["enabled"] = enabled.into();
            let mut read = base(&config, "keycloak");
            keycloak_users(&config, issuer, &shared, &mut read).unwrap();
            read.validate().unwrap();
            assert_eq!(read.users[1..9], snapshot.users[1..], "{enabled}");
            assert_eq!(read.users[0] == snapshot.users[0], mapped, "{enabled}");
            for at in if mapped { vec![9] } else { vec![0, 9] } {
                assert!(!read.users[at].active, "{enabled}, {at}");
                assert_eq!(read.users[at].aliases, [ada_key.as_str()]);
            }
        }
    }
}

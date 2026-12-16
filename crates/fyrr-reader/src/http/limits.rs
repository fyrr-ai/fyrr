//! Request rate limits: per user, group and API key, and for control traffic.
use super::*;

const MAX_CONTROL_KEYS: usize = 1024;
const MAX_CONTROL_REQUESTS_PER_MINUTE: u32 = 30;
const MAX_CONTROL_ATTEMPTS_PER_SECOND: u32 = 32;
const MAX_TRACKED_RATE_KEYS: usize = 32768;
const CONTROL_ATTEMPT_WINDOW: Duration = Duration::from_secs(1);

// Verified fingerprints let exhausted subjects be refused before signature work.
pub(super) struct ControlLimits {
    pub(super) subjects: Windows<String, u32>,
    pub(super) tokens: Windows<[u8; 32], String>,
    pub(super) attempts: (Instant, u32),
}
impl ControlLimits {
    pub(super) fn before_auth(&mut self, token: [u8; 32]) -> bool {
        self.subjects.expire(Instant::now());
        self.tokens.expire(Instant::now());
        if self.tokens.get(&token).is_some_and(|(_, subject)| {
            self.subjects
                .get(subject)
                .is_some_and(|(_, n)| *n >= MAX_CONTROL_REQUESTS_PER_MINUTE)
        }) {
            return false;
        }
        if self.attempts.0.elapsed() >= CONTROL_ATTEMPT_WINDOW {
            self.attempts = (Instant::now(), 0);
        }
        if self.attempts.1 >= MAX_CONTROL_ATTEMPTS_PER_SECOND {
            return false;
        }
        self.attempts.1 += 1;
        true
    }
    pub(super) fn authenticated(&mut self, token: [u8; 32], subject: &str) -> bool {
        if !self.subjects.contains_key(subject) && self.subjects.len() >= MAX_CONTROL_KEYS {
            return false;
        }
        if self.tokens.len() < MAX_CONTROL_KEYS {
            self.tokens
                .insert(token, Instant::now(), subject.to_owned());
        }
        let (_, count) = self
            .subjects
            .or_insert(subject.to_owned(), Instant::now(), 0);
        if *count >= MAX_CONTROL_REQUESTS_PER_MINUTE {
            return false;
        }
        *count += 1;
        true
    }
}

/// Namespace routes charge the key before opening a namespace. On MCP
/// the key, principal and groups spend their allowances together.
pub(super) async fn count_principal(
    state: &HttpState,
    deadline: tokio::time::Instant,
    api_key: Option<&str>,
    principal: String,
    groups: Vec<String>,
) -> Result<(), Response> {
    let h = state.http();
    // Admission bounds the keys of a subject by `identity.max_tokens_per_user`.
    let mut keys = vec![(format!("user:{principal}"), h.user_requests_per_minute)];
    keys.extend(api_key.map(|id| subject_limit(state, id)));
    keys.extend(
        groups
            .into_iter()
            .map(|g| (format!("group:{g}"), h.group_requests_per_minute)),
    );
    let mut limits = timeout_at(deadline, state.limits.lock()).await?;
    // `charge` refuses only with `RateLimited` or `AuthorizationUnavailable`,
    // which `refusal` answers alike for every caller.
    charge(&mut limits, keys).map_err(|code| refusal(state, false, code))
}

fn subject_limit(state: &HttpState, id: &str) -> (String, u32) {
    (
        format!("subject:{id}"),
        state.http().user_requests_per_minute,
    )
}

/// Count the deployment-wide API key hash or OIDC subject before opening.
pub(super) async fn spend(state: &HttpState, id: &str) -> Result<(), ReaderError> {
    let mut limits = state.limits.lock().await;
    charge(&mut limits, [subject_limit(state, id)])
}

/// Check the entire set before incrementing any counter.
fn charge(
    limits: &mut Windows<String, u32>,
    keys: impl AsRef<[(String, u32)]> + IntoIterator<Item = (String, u32)>,
) -> Result<(), ReaderError> {
    limits.expire(Instant::now());
    let charges = keys.as_ref();
    if limits.len()
        + charges
            .iter()
            .filter(|(k, _)| !limits.contains_key(k))
            .count()
        > MAX_TRACKED_RATE_KEYS
    {
        return Err(AuthorizationUnavailable);
    }
    if charges
        .iter()
        .any(|(k, cap)| limits.get(k).is_some_and(|(_, n)| n >= cap))
    {
        return Err(RateLimited);
    }
    for (key, _) in keys {
        limits.or_insert(key, Instant::now(), 0).1 += 1;
    }
    Ok(())
}

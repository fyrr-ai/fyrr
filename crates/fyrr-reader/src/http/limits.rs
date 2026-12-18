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
    pub(super) fn authenticated(&mut self, token: [u8; 32], subject: &str) -> Result<()> {
        if !self.subjects.contains_key(subject) && self.subjects.len() >= MAX_CONTROL_KEYS {
            return Err(Busy);
        }
        if self.tokens.len() < MAX_CONTROL_KEYS {
            self.tokens
                .insert(token, Instant::now(), subject.to_owned());
        }
        let (_, count) = self
            .subjects
            .or_insert(subject.to_owned(), Instant::now(), 0);
        if *count >= MAX_CONTROL_REQUESTS_PER_MINUTE {
            return Err(RateLimited);
        }
        *count += 1;
        Ok(())
    }
}

/// Namespace routes charge the key before opening a namespace. On MCP
/// the key, principal and groups spend their allowances together.
#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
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
    // `charge` refuses only with `RateLimited` or `Busy`,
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
    if charges
        .iter()
        .any(|(k, cap)| limits.get(k).is_some_and(|(_, n)| n >= cap))
    {
        return Err(RateLimited);
    }
    if limits.len()
        + charges
            .iter()
            .filter(|(k, _)| !limits.contains_key(k))
            .count()
        > MAX_TRACKED_RATE_KEYS
    {
        return Err(Busy);
    }
    for (key, _) in keys {
        limits.or_insert(key, Instant::now(), 0).1 += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_table_still_serves_tracked_callers_with_quota() {
        let now = Instant::now();
        let full = |capacity: usize| {
            let mut table = Windows::default();
            for n in 0..capacity {
                table.insert(n.to_string(), now, 1);
            }
            table
        };
        let mut limits = full(MAX_TRACKED_RATE_KEYS);
        let pair = || [("0".to_owned(), 2), ("new".to_owned(), 2)];
        assert_eq!(charge(&mut limits, pair()), Err(Busy));
        assert!(!limits.contains_key("new"));
        assert_eq!(charge(&mut limits, [("0".to_owned(), 2)]), Ok(()));
        assert_eq!(charge(&mut limits, pair()), Err(RateLimited));

        let mut control = ControlLimits {
            subjects: full(MAX_CONTROL_KEYS),
            tokens: Windows::default(),
            attempts: (now, 0),
        };
        assert_eq!(control.authenticated([0; 32], "new"), Err(Busy));
        assert_eq!(control.authenticated([1; 32], "0"), Ok(()));
        control
            .subjects
            .insert("0".into(), now, MAX_CONTROL_REQUESTS_PER_MINUTE);
        assert_eq!(control.authenticated([1; 32], "0"), Err(RateLimited));
    }
}

//! The subjects and principals of the configured API keys.

use super::grants::UserTokens;
use crate::{Result, WriterError};
use fyrr_core::config::{
    ApiKeyConfig, ApiKeyRole, Config, ProcessEnvironment, is_api_key_secret, prefix_allows,
};
use fyrr_core::identity::SubjectBinding;
use fyrr_reader::storage::{api_key_deployment_hash, api_key_principal, api_key_subject};
use std::collections::BTreeSet;

/// Each API key whose secret is set and well formed, with its subject hash in
/// this namespace and its deployment-wide hash. A key without a usable secret
/// is left out, so the reader refuses it and one bad variable does not stop the
/// others. Two keys with one secret fail: either could act as the other.
pub(crate) fn usable_api_keys(config: &Config) -> Result<Vec<(&ApiKeyConfig, String, String)>> {
    let mut usable: Vec<(&ApiKeyConfig, String, String)> = Vec::new();
    for key in &config.identity.api_keys {
        let Ok(secret) = key.key.resolve(&ProcessEnvironment) else {
            continue;
        };
        if !is_api_key_secret(secret.expose()) {
            continue;
        }
        let subject = api_key_subject(config, secret.expose())?;
        if usable.iter().any(|(_, other, _)| *other == subject) {
            return Err(WriterError::ConfigurationInvalid);
        }
        let deployment = api_key_deployment_hash(config, secret.expose())?;
        usable.push((key, subject, deployment));
    }
    Ok(usable)
}

/// A subject binding per API key that reads in this namespace, and the key's
/// own principal with its grants. Only keyed hashes are published: the subject
/// is the HMAC of the secret, the principal the HMAC of the name, each in a
/// MAC domain of its own. A key without the `read` role, or limited to other
/// namespaces, has no grants here.
pub(super) fn api_key_bindings(
    config: &Config,
    grants: &mut UserTokens,
    tokens: &dyn Fn(&[String]) -> Result<BTreeSet<String>>,
) -> Result<Vec<SubjectBinding>> {
    let mut bound: Vec<SubjectBinding> = Vec::new();
    for (key, subject, _) in usable_api_keys(config)? {
        if !key.roles.contains(&ApiKeyRole::Read)
            || !prefix_allows(key.namespace_prefix.as_deref(), &config.namespace.name)
        {
            continue;
        }
        let principal = api_key_principal(config, &key.name)?;
        grants
            .entry(principal.clone())
            .or_default()
            .extend(tokens(&key.readers)?);
        bound.push(SubjectBinding { subject, principal });
    }
    Ok(bound)
}

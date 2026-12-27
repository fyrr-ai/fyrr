//! The effective values of a configuration for `fyrr config show`, with
//! their origins and secrets redacted, and the secret references it holds.

use serde_json::Value;

use super::defaults::derive_defaults;
use super::secret::{as_secret_ref, collect_secret_refs, secret_like};
use super::{Config, Environment, Issue, LoadedConfig, ProcessEnvironment};
use crate::publication::NamespaceSettings;

/// Where an effective value came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Default,
    File,
    Env,
}

impl Origin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::File => "file",
            Self::Env => "env",
        }
    }
}

/// One effective configuration value for `fyrr config show`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveValue {
    pub path: String,
    /// TOML rendering; a secret shows only `env:NAME (set|unset)`.
    pub value: String,
    pub origin: Origin,
}

impl LoadedConfig {
    /// Every secret reference whose variable is unset and needs the environment.
    pub fn missing_secrets(&self, env: &dyn Environment) -> Vec<Issue> {
        let mut found = Vec::new();
        collect_secret_refs("", &toml::Value::Table(self.effective_table()), &mut found);
        let mut issues = Vec::new();
        for (path, secret) in found {
            if self.config.writer.credentials.contains_key(&secret.env)
                && uses_writer_credentials(&path)
            {
                continue;
            }
            if let Err(issue) = secret.resolve(env) {
                issues.push(Issue::error(path, issue.message));
            }
        }
        issues
    }

    /// The settings the file sets that differ from `recorded`, those its namespace
    /// was created with, which apply instead of the file's. An attribute index is
    /// none of them: a write request changes it.
    pub fn fixed_settings_that_differ(&self, recorded: &NamespaceSettings) -> Vec<String> {
        // `config` may hold the recorded settings already, `raw` never does.
        let Ok(mut config) = self.raw.clone().try_into::<Config>() else {
            return Vec::new();
        };
        derive_defaults(&mut config, &self.raw);
        let mut differ = Vec::new();
        // Its endpoint and credential are not fixed, whether there is one is.
        if recorded.rerank.is_none() && config.namespace.rerank.take().is_some() {
            differ.push("namespace.rerank".to_owned());
        }
        let Some(applied) = config.with_settings(recorded) else {
            return differ;
        };
        let values = |config| {
            let raw = self.raw.clone();
            LoadedConfig { config, raw }.effective_values(&ProcessEnvironment)
        };
        let applied = values(applied);
        differ.extend(
            values(config)
                .into_iter()
                .filter(|value| {
                    value.origin == Origin::File
                        && !value.path.starts_with("namespace.attribute_indexes")
                        && !applied.contains(value)
                })
                .map(|value| value.path),
        );
        differ
    }

    fn effective_table(&self) -> toml::Table {
        if let Ok(table) = toml::Table::try_from(&self.config) {
            return table;
        }
        // A programmatically assembled provider table can hold JSON null.
        // Keep its siblings and array indexes visible for secret checks.
        match serde_json::to_value(&self.config).map(effective_toml) {
            Ok(toml::Value::Table(table)) => table,
            _ => toml::Table::new(),
        }
    }

    /// Every effective value with its origin, in file order of sections.
    pub fn effective_values(&self, env: &dyn Environment) -> Vec<EffectiveValue> {
        let mut values = Vec::new();
        let raw = toml::Value::Table(self.raw.clone());
        walk_effective(
            "",
            &toml::Value::Table(self.effective_table()),
            Some(&raw),
            Context::default(),
            env,
            &mut values,
        );
        for value in &mut values {
            if value.path == "identity.stdio_user"
                || value.path.starts_with("identity.stdio_readers")
                || (value.path.starts_with("identity.api_keys[")
                    && value.path.ends_with(".readers"))
            {
                value.value = "<redacted: identity>".into();
            }
        }
        values
    }
}

fn uses_writer_credentials(path: &str) -> bool {
    matches!(
        path,
        "identity.directory.credentials" | "writer.serve.admin.operator_token"
    ) || path
        .strip_prefix("sources[")
        .and_then(|path| path.split_once("]."))
        .is_some_and(|(_, field)| {
            matches!(field.split(['.', '[']).next(), Some("scope" | "settings"))
        })
}

fn effective_toml(value: Value) -> toml::Value {
    match value {
        Value::Object(table) => toml::Value::Table(
            table
                .into_iter()
                .map(|(key, value)| (key, effective_toml(value)))
                .collect(),
        ),
        Value::Array(items) => toml::Value::Array(items.into_iter().map(effective_toml).collect()),
        leaf => toml::Value::try_from(leaf)
            .unwrap_or_else(|_| toml::Value::String("<invalid: no TOML representation>".into())),
    }
}

pub(super) fn join(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_owned()
    } else {
        format!("{prefix}.{key}")
    }
}

/// Where a value sits: inside a source's opaque `scope`/`settings`, and
/// under a secret-like key there.
#[derive(Debug, Clone, Copy, Default)]
struct Context {
    opaque: bool,
    secret: bool,
}

/// Rendering of a value the inline-secret check refuses.
pub const REDACTED: &str = "<redacted: inline secret>";

fn walk_effective(
    path: &str,
    value: &toml::Value,
    raw: Option<&toml::Value>,
    context: Context,
    env: &dyn Environment,
    out: &mut Vec<EffectiveValue>,
) {
    if let Some(secret) = as_secret_ref(value) {
        let state = if env.var(&secret.env).is_some_and(|value| !value.is_empty()) {
            "set"
        } else {
            "unset"
        };
        out.push(EffectiveValue {
            path: path.to_owned(),
            value: format!("env:{} ({state})", secret.env),
            origin: Origin::Env,
        });
        return;
    }
    let source_entry = path.starts_with("sources[") && path.ends_with(']') && !path.contains('.');
    match value {
        toml::Value::Table(table) if !table.is_empty() => {
            for (key, inner) in table {
                let opaque =
                    context.opaque || (source_entry && (key == "scope" || key == "settings"));
                let child = Context {
                    opaque,
                    secret: context.secret || (context.opaque && secret_like(key)),
                };
                let raw_inner = raw.and_then(|raw| raw.get(key));
                walk_effective(&join(path, key), inner, raw_inner, child, env, out);
            }
        }
        // An array holding a table anywhere (also mixed with scalars or nested
        // in inner arrays) is walked element by element, so a secret-like key
        // inside it is redacted like any other.
        toml::Value::Array(items) if items.iter().any(holds_table) => {
            for (index, inner) in items.iter().enumerate() {
                let raw_inner = raw.and_then(|raw| raw.get(index));
                walk_effective(
                    &format!("{path}[{index}]"),
                    inner,
                    raw_inner,
                    context,
                    env,
                    out,
                );
            }
        }
        leaf => out.push(EffectiveValue {
            path: path.to_owned(),
            value: if (context.secret && !matches!(leaf, toml::Value::Boolean(_)))
                || has_url_credentials(leaf)
                || (is_operator_url_path(path) && leaf.as_str().is_some_and(has_sensitive_url_part))
            {
                REDACTED.to_owned()
            } else {
                leaf.to_string()
            },
            origin: if raw.is_some() {
                Origin::File
            } else {
                Origin::Default
            },
        }),
    }
}

/// Operator-pinned URL fields where queries and fragments are always rejected,
/// so any query or fragment (such as `?access_token=…` or a signed URL) is
/// redacted fail-closed in diagnostics.
fn is_operator_url_path(path: &str) -> bool {
    if path.ends_with(".pre_index.endpoint") {
        return true;
    }
    matches!(
        path,
        "storage.uri"
            | "storage.endpoint"
            | "embedding.endpoint"
            | "namespace.rerank.endpoint"
            | "identity.directory.endpoint"
            | "identity.directory.issuer"
            | "identity.oidc.jwks_url"
            | "identity.oidc.issuer"
            | "identity.oidc.authorization_server"
            | "reader.http.public_url"
    )
}

/// Whether an operator URL string carries credentials, a query or a fragment,
/// including schemeless or malformed values that `url::Url::parse` refuses.
pub(super) fn has_sensitive_url_part(text: &str) -> bool {
    text.contains(['?', '#'])
        || has_url_userinfo(text)
        || text
            .split(['/', '\\'])
            .next()
            .is_some_and(|head| head.contains('@'))
}

fn has_url_userinfo(text: &str) -> bool {
    url::Url::parse(text).is_ok_and(|url| !url.username().is_empty() || url.password().is_some())
        || authority_after_scheme(text).is_some_and(authority_has_userinfo_in)
}

fn is_secret_query_key(key: &str) -> bool {
    let key = key.trim();
    if secret_like(key) {
        return true;
    }
    let lowered = key.to_ascii_lowercase();
    lowered.contains("api-key")
        || matches!(
            lowered.as_str(),
            "sig" | "signature" | "x-amz-signature" | "auth" | "authorization"
        )
}

fn has_secret_params(params: &str, require_value: bool) -> bool {
    params.split(['&', ';']).any(|pair| {
        let raw_key = if require_value {
            let Some((key, _)) = pair.split_once('=') else {
                return false;
            };
            key
        } else {
            pair.split('=').next().unwrap_or_default()
        };
        url::form_urlencoded::parse(raw_key.as_bytes())
            .next()
            .is_some_and(|(key, _)| is_secret_query_key(&key))
    })
}

fn string_has_url_credentials(text: &str) -> bool {
    if let Ok(url) = url::Url::parse(text) {
        return !url.username().is_empty()
            || url.password().is_some()
            || url
                .query()
                .is_some_and(|query| has_secret_params(query, false))
            || url
                .fragment()
                .is_some_and(|fragment| has_secret_params(fragment, true));
    }
    let Some(after_scheme) = authority_after_scheme(text) else {
        return false;
    };
    if authority_has_userinfo_in(after_scheme) {
        return true;
    }
    let (before_fragment, fragment) = match after_scheme.split_once('#') {
        Some((before, fragment)) => (before, Some(fragment)),
        None => (after_scheme, None),
    };
    let query = before_fragment.split_once('?').map(|(_, query)| query);
    query.is_some_and(|query| has_secret_params(query, false))
        || fragment.is_some_and(|fragment| has_secret_params(fragment, true))
}

fn has_url_credentials(value: &toml::Value) -> bool {
    match value {
        toml::Value::String(text) => string_has_url_credentials(text),
        toml::Value::Array(items) => items.iter().any(has_url_credentials),
        _ => false,
    }
}

fn authority_after_scheme(text: &str) -> Option<&str> {
    let trimmed = text.trim();
    trimmed
        .strip_prefix("//")
        .or_else(|| trimmed.split_once("://").map(|(_, rest)| rest))
}

fn authority_has_userinfo_in(after_scheme: &str) -> bool {
    let authority = after_scheme
        .split(['/', '?', '#', '\\'])
        .next()
        .unwrap_or(after_scheme);
    authority.contains('@')
}

fn holds_table(value: &toml::Value) -> bool {
    match value {
        toml::Value::Table(_) => true,
        toml::Value::Array(items) => items.iter().any(holds_table),
        _ => false,
    }
}

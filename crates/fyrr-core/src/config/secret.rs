//! Secret references: `{ env = "VAR" }` in place of a secret, the
//! environment that resolves them, and the refusal of secrets written inline.

use std::fmt;

use schemars::JsonSchema;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use super::Issue;
use super::effective::join;

/// A reference to a secret in the environment: `{ env = "VAR_NAME" }`.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct SecretRef {
    pub env: String,
}

/// A resolved secret. Its value is never formatted.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(pub(super) String);

impl Secret {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

impl fmt::Debug for SecretRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecretRef(env:{})", self.env)
    }
}

pub(super) const SECRET_IN_FILE: &str =
    "secrets are never stored in the config file; write { env = \"VAR_NAME\" } instead";

/// Environment variable names a secret reference may use.
const ENV_NAME: &str = "[A-Z_][A-Z0-9_]*";

/// Whether `name` is an environment variable name a secret reference may use.
pub fn valid_env_name(name: &str) -> bool {
    !name.is_empty()
        && !name.as_bytes()[0].is_ascii_digit()
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

/// The longest credential variable name the provider host takes.
pub(crate) const HOST_ENV_NAME_MAX: usize = 256;

/// Why the provider host refuses a stored credential under `name`, or `None`.
/// `PATH`, `VIRTUAL_ENV`, `PYTHON*` and `LD_*` would change which interpreter,
/// modules or libraries the host runs, and a longer name is over its limit.
pub fn host_env_refusal(name: &str) -> Option<&'static str> {
    if name.len() > HOST_ENV_NAME_MAX {
        Some("a name delivered to the provider host is at most 256 bytes")
    } else if matches!(name, "PATH" | "VIRTUAL_ENV")
        || name.starts_with("PYTHON")
        || name.starts_with("LD_")
    {
        Some(
            "PATH, VIRTUAL_ENV and names starting with PYTHON or LD_ cannot be delivered to \
             the provider host: they would change what it runs",
        )
    } else {
        None
    }
}

/// The environment references (`{ env = "NAME" }`) in a provider's `settings`
/// or `scope`, as (path, name): the one walk that `config check` and the writer
/// worker, which delivers the stored credentials, both use.
pub fn env_references(path: &str, map: &Map<String, Value>, found: &mut Vec<(String, String)>) {
    if let Some(name) = env_name(map) {
        found.push((path.to_owned(), name.to_owned()));
    } else {
        for (key, child) in map {
            value_env_references(&format!("{path}.{key}"), child, found);
        }
    }
}

fn value_env_references(path: &str, value: &Value, found: &mut Vec<(String, String)>) {
    match value {
        Value::Object(map) => env_references(path, map, found),
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                value_env_references(&format!("{path}[{index}]"), child, found);
            }
        }
        _ => {}
    }
}

impl<'de> Deserialize<'de> for SecretRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SecretVisitor;

        // Every non-table form is refused with the same message, so the
        // offending value is never echoed.
        macro_rules! refuse {
            ($($name:ident: $type:ty),*) => {$(
                fn $name<E: de::Error>(self, _: $type) -> Result<SecretRef, E> {
                    Err(E::custom(SECRET_IN_FILE))
                }
            )*};
        }

        impl<'de> Visitor<'de> for SecretVisitor {
            type Value = SecretRef;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("{ env = \"VAR_NAME\" }")
            }

            refuse!(visit_str: &str, visit_i64: i64, visit_u64: u64, visit_f64: f64, visit_bool: bool);

            fn visit_seq<A: de::SeqAccess<'de>>(self, _: A) -> Result<SecretRef, A::Error> {
                Err(de::Error::custom(SECRET_IN_FILE))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<SecretRef, A::Error> {
                let mut env = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key != "env" || env.is_some() {
                        return Err(de::Error::custom(
                            "a secret reference has exactly one key: env",
                        ));
                    }
                    // Deserialize the value as raw data so an unexpected type
                    // is refused without its value in the message.
                    let value: Value = map.next_value()?;
                    match value {
                        Value::String(name) if valid_env_name(&name) => env = Some(name),
                        _ => {
                            return Err(de::Error::custom(format!(
                                "env must name an environment variable ({ENV_NAME})"
                            )));
                        }
                    }
                }
                env.map(|env| SecretRef { env })
                    .ok_or_else(|| de::Error::custom("a secret reference needs env"))
            }
        }

        deserializer.deserialize_any(SecretVisitor)
    }
}

impl JsonSchema for SecretRef {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SecretRef".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A secret taken from the environment variable `env`; never the secret itself.",
            "type": "object",
            "properties": { "env": { "type": "string", "pattern": format!("^{ENV_NAME}$") } },
            "required": ["env"],
            "additionalProperties": false
        })
    }
}

/// Reads environment variables; tests pass a fake.
pub trait Environment {
    fn var(&self, name: &str) -> Option<String>;
}

/// The process environment.
#[derive(Debug, Clone, Copy)]
pub struct ProcessEnvironment;

impl Environment for ProcessEnvironment {
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
}

impl<F: Fn(&str) -> Option<String>> Environment for F {
    fn var(&self, name: &str) -> Option<String> {
        self(name)
    }
}

impl SecretRef {
    /// Resolves the secret; a missing or empty variable is an error naming the
    /// variable only.
    pub fn resolve(&self, env: &dyn Environment) -> Result<Secret, Issue> {
        match env.var(&self.env) {
            Some(value) if !value.is_empty() => Ok(Secret(value)),
            _ => Err(Issue::error(
                format!("env:{}", self.env),
                format!("environment variable {} is not set", self.env),
            )),
        }
    }
}

const SECRET_KEY_MARKERS: [&str; 8] = [
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "private_key",
    "credential",
];

pub(super) fn secret_like(key: &str) -> bool {
    let lowered = key.to_ascii_lowercase();
    SECRET_KEY_MARKERS
        .iter()
        .any(|marker| lowered.contains(marker))
}

/// Opaque provider tables must not hold secrets inline: a string or number
/// under a secret-like key, or anywhere inside a table under one, is refused
/// (its value is never echoed). `config show` redacts the same paths.
pub(super) fn find_inline_secrets_in_object(
    path: &str,
    object: &Map<String, Value>,
    inherited: bool,
    found: &mut Vec<(String, String)>,
) {
    if !is_secret_ref_object(object) {
        for (key, value) in object {
            find_inline_secrets(
                &format!("{path}.{key}"),
                value,
                inherited || secret_like(key),
                found,
            );
        }
    }
}

fn find_inline_secrets(
    path: &str,
    value: &Value,
    inherited: bool,
    found: &mut Vec<(String, String)>,
) {
    match value {
        Value::Object(object) => find_inline_secrets_in_object(path, object, inherited, found),
        Value::Array(items) => {
            for (index, value) in items.iter().enumerate() {
                find_inline_secrets(&format!("{path}[{index}]"), value, inherited, found);
            }
        }
        Value::String(_) | Value::Number(_) if inherited => {
            found.push((path.into(), SECRET_IN_FILE.into()));
        }
        _ => {}
    }
}

pub fn is_secret_ref_object(object: &Map<String, Value>) -> bool {
    env_name(object).is_some()
}

fn env_name(object: &Map<String, Value>) -> Option<&str> {
    let name = object.get("env")?.as_str()?;
    (object.len() == 1 && valid_env_name(name)).then_some(name)
}

pub(super) fn as_secret_ref(value: &toml::Value) -> Option<SecretRef> {
    let table = value.as_table()?;
    let name = table.get("env")?.as_str()?;
    (table.len() == 1 && valid_env_name(name)).then(|| SecretRef {
        env: name.to_owned(),
    })
}

pub(super) fn collect_secret_refs(
    path: &str,
    value: &toml::Value,
    found: &mut Vec<(String, SecretRef)>,
) {
    if let Some(secret) = as_secret_ref(value) {
        found.push((path.to_owned(), secret));
        return;
    }
    match value {
        toml::Value::Table(table) => {
            for (key, inner) in table {
                collect_secret_refs(&join(path, key), inner, found);
            }
        }
        toml::Value::Array(items) => {
            for (index, inner) in items.iter().enumerate() {
                collect_secret_refs(&format!("{path}[{index}]"), inner, found);
            }
        }
        _ => {}
    }
}

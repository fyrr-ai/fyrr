//! Reading a configuration file: the problems it can have, and its parse
//! into the types with the defaults that follow from the file.

use std::fmt;
use std::path::Path;

use super::Config;
use super::defaults::derive_defaults;
use super::secret::SECRET_IN_FILE;

/// One configuration problem, located by its dotted key path or file position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issue {
    pub severity: Severity,
    pub path: String,
    pub message: String,
}

/// Errors fail `fyrr config check`; warnings are printed only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    Error,
    Warning,
}

impl Issue {
    pub fn error(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            severity: Severity::Error,
            path: path.into(),
            message: message.into(),
        }
    }

    pub fn warning(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            severity: Severity::Warning,
            ..Self::error(path, message)
        }
    }
}

impl fmt::Display for Issue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let severity = match self.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
        };
        write!(f, "{severity}: {}: {}", self.path, self.message)
    }
}

/// A parsed configuration with the raw file table, for value origins.
#[derive(Clone)]
pub struct LoadedConfig {
    pub config: Config,
    pub(super) raw: toml::Table,
}

impl fmt::Debug for LoadedConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoadedConfig")
            .field("config", &self.config)
            .field("raw", &"<redacted>")
            .finish()
    }
}

/// Reads and parses a configuration file. The error names the file and a
/// position, never quoting file content.
pub fn load(path: &Path) -> Result<LoadedConfig, Issue> {
    let text = std::fs::read_to_string(path).map_err(|error| {
        Issue::error(
            path.display().to_string(),
            format!("cannot read: {}", error.kind()),
        )
    })?;
    parse(&text).map_err(|issue| Issue {
        path: format!("{}:{}", path.display(), issue.path),
        ..issue
    })
}

/// Parses configuration text (no cross-field validation; see
/// [`LoadedConfig::validate`]).
pub fn parse(text: &str) -> Result<LoadedConfig, Issue> {
    let raw: toml::Table = toml::from_str(text).map_err(|error| toml_issue(text, &error))?;
    let mut config: Config = toml::from_str(text).map_err(|error| toml_issue(text, &error))?;
    derive_defaults(&mut config, &raw);
    Ok(LoadedConfig { config, raw })
}

pub(super) fn toml_issue(text: &str, error: &toml::de::Error) -> Issue {
    let position = error.span().map_or_else(
        || "1:1".to_owned(),
        |span| {
            let before = &text[..span.start.min(text.len())];
            let line = before.matches('\n').count() + 1;
            let column = before.len() - before.rfind('\n').map_or(0, |at| at + 1) + 1;
            format!("{line}:{column}")
        },
    );
    // `message()` excludes toml's source snippet, which could quote a secret.
    Issue::error(position, without_values(error.message().trim()))
}

/// Removes file values from a deserialization message. Serde and toml
/// messages read `<what was found>, expected <what the schema wants>`: the
/// first part can quote the value (`invalid type: string "…"`, `unknown
/// variant `…``), the expectation comes from the types. A value may itself
/// contain quotes, backticks or `, expected `, so the message is split at the
/// last `, expected ` and the found part is cut at its first quote character;
/// nothing after an opening quote is kept. Key names (`unknown field `x``)
/// and fyrr's own fixed messages are kept whole.
pub(super) fn without_values(message: &str) -> String {
    let keeps_key = [
        "unknown field",
        "missing field",
        "duplicate field",
        "duplicate key",
    ]
    .iter()
    .any(|prefix| message.starts_with(prefix));
    if keeps_key || message == SECRET_IN_FILE {
        return message.to_owned();
    }
    let (found, expected) = match message.rsplit_once(", expected ") {
        Some((found, expected)) => (found, Some(expected)),
        None => (message, None),
    };
    let found = match found.find(['"', '`', '\'']) {
        Some(quote) => format!("{}…", &found[..quote]),
        None => found.to_owned(),
    };
    match expected {
        Some(expected) => format!("{found}, expected {expected}"),
        None => found,
    }
}

/// The schema's `minimum`/`maximum` message for an integer outside `min..=max`.
pub(super) fn range_issue(value: u64, min: u64, max: u64) -> Option<String> {
    if (min..=max).contains(&value) {
        None
    } else if max == u64::MAX {
        Some(format!("must be at least {min}"))
    } else {
        Some(format!("must be between {min} and {max}"))
    }
}

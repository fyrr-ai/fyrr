//! Storage-independent fyrr contracts, configuration and MCP tool schemas.
//! Nothing here touches S3 or Lance.

#![cfg_attr(
    not(test),
    warn(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::cast_possible_truncation,
        unreachable_pub,
        clippy::manual_let_else,
        clippy::map_unwrap_or,
        clippy::semicolon_if_nothing_returned,
        clippy::ignored_unit_patterns,
        clippy::assigning_clones,
        clippy::format_push_string,
        clippy::items_after_statements,
    )
)]

pub mod attributes;
pub mod clock;
pub mod config;
pub mod connector;
pub mod directory;
pub mod envelope;
pub mod http_api;
pub mod identity;
pub mod knobs;
pub mod layout;
pub mod limits;
pub mod mcp;
pub mod pages;
pub mod provider;
pub mod publication;
pub mod schemas;
pub mod secret;
#[cfg(any(test, feature = "test-clock", feature = "testgen"))]
pub mod testgen;
pub mod units;
pub mod version;

pub use version::{Contract, ContractError, SchemaVersion, parse_contract, write_contract};

/// Parses serialized text directly from the deserializer's string buffer.
fn deserialize_text<'de, D, T, E>(
    deserializer: D,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    E: std::fmt::Display,
{
    use serde::de::{Error, Unexpected, Visitor};

    struct TextVisitor<F>(F);

    impl<'de, F, T, E> Visitor<'de> for TextVisitor<F>
    where
        F: FnOnce(&str) -> Result<T, E>,
        E: std::fmt::Display,
    {
        type Value = T;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string")
        }

        fn visit_str<D: Error>(self, text: &str) -> Result<T, D> {
            (self.0)(text).map_err(D::custom)
        }

        fn visit_bytes<D: Error>(self, bytes: &[u8]) -> Result<T, D> {
            let text = str::from_utf8(bytes)
                .map_err(|_| D::invalid_value(Unexpected::Bytes(bytes), &self))?;
            self.visit_str(text)
        }
    }

    deserializer.deserialize_str(TextVisitor(parse))
}

/// Process exit codes of the `fyrr` binary.
pub mod exit {
    /// A command or check failed (also: partial failure of a sync).
    pub const FAILURE: u8 = 1;
    /// Usage error (clap uses the same code).
    pub const USAGE: u8 = 2;
    /// The command is unavailable in this build or slice.
    pub const UNAVAILABLE: u8 = 69;
    /// A namespace committer already holds the lease; retry later.
    pub const BUSY: u8 = 75;
    /// The configuration is invalid.
    pub const CONFIG: u8 = 78;
}

//! The codes of the bundled connectors' own errors, which an operator may see.

use serde::{Deserialize, Deserializer, Serialize};

const LISTED: &str = include_str!("../../../../connectors/src/fyrr_connectors/failure_codes.txt");

/// One of the listed codes: never the text of a peer, only what this fyrr was
/// built with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct FailureCode(&'static str);

impl FailureCode {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        LISTED.lines().find(|code| *code == text).map(Self)
    }

    pub(crate) const fn as_str(self) -> &'static str {
        self.0
    }
}

impl<'de> Deserialize<'de> for FailureCode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?)
            .ok_or_else(|| serde::de::Error::custom("unlisted code"))
    }
}

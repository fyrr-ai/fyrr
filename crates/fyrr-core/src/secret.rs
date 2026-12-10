//! Versioned authenticated-encryption envelope; plaintext lives only in the writer.
use crate::limits::lowercase_hex;
use crate::{Contract, SchemaVersion};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The encrypted-secret contract version written by this build.
pub(crate) const SECRET_CONTRACT_VERSION: SchemaVersion = SchemaVersion::new(1, 0);

/// The most hexadecimal ciphertext, or stored envelope bytes, that a sealed
/// plaintext of at most `plaintext_max` bytes takes: two characters a byte, the
/// tag and the envelope's other fields, with room to spare.
pub const fn ciphertext_max(plaintext_max: u64) -> u64 {
    plaintext_max
        .saturating_mul(2)
        .saturating_add(2 * 1024 * 1024)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EncryptedSecret {
    pub schema_version: SchemaVersion,
    pub algorithm: String,
    pub key_id: String,
    pub nonce: String,
    pub ciphertext: String,
}
impl std::fmt::Debug for EncryptedSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EncryptedSecret(<redacted>)")
    }
}
impl Contract for EncryptedSecret {
    const NAME: &'static str = "encrypted-secret";
    const VERSION: SchemaVersion = SECRET_CONTRACT_VERSION;

    fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }
    fn validate(&self) -> Result<(), String> {
        if self.algorithm != "aes-256-gcm"
            || !lowercase_hex(&self.key_id, 64)
            || !lowercase_hex(&self.nonce, 24)
            || self.ciphertext.len() < 32
            // The writer holds one to the bounds it is configured with.
            || self.ciphertext.len() as u64
                > ciphertext_max(crate::directory::MAX_DIRECTORY_BYTES)
            || !self.ciphertext.len().is_multiple_of(2)
            || !lowercase_hex(&self.ciphertext, self.ciphertext.len())
        {
            return Err("encrypted envelope invalid".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ciphertext_max;

    #[test]
    fn the_ciphertext_bound_saturates_instead_of_overflowing() {
        assert_eq!(ciphertext_max(0), 2 * 1024 * 1024);
        assert_eq!(ciphertext_max(10), 20 + 2 * 1024 * 1024);
        assert_eq!(ciphertext_max(u64::MAX), u64::MAX);
    }
}

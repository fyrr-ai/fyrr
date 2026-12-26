//! AES-256-GCM writer storage, bound to namespace and object path. No plaintext fallback.
use crate::{Result, WriterError};
use fyrr_core::config::{Config, ProcessEnvironment, SecretRef};
use fyrr_core::secret::{EncryptedSecret, ciphertext_max};
use fyrr_core::{Contract, parse_contract, write_contract};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Serialize, de::DeserializeOwned};

/// The environment the encryption key is read from: the process's. A unit
/// test may set a key for its own thread instead of the process environment,
/// which other tests read concurrently.
#[cfg(not(test))]
fn environment() -> ProcessEnvironment {
    ProcessEnvironment
}
#[cfg(test)]
fn environment() -> impl fyrr_core::config::Environment {
    |name: &str| {
        tests::THREAD_KEYS
            .with_borrow(|keys| keys.get(name).cloned())
            .or_else(|| std::env::var(name).ok())
    }
}

/// Overwrites every byte of `bytes` with zero using volatile writes and a
/// compiler fence so LLVM cannot dead-store-eliminate the wipe.
#[allow(unsafe_code)]
fn wipe_bytes(bytes: &mut [u8]) {
    for byte in bytes {
        // SAFETY: `byte` is a valid, aligned, exclusively borrowed `&mut u8`.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

/// RAII guard that wipes its byte buffer on drop, including early `?` returns.
pub(crate) struct SecretBytes<T: AsMut<[u8]>>(pub(crate) T);

impl<T: AsMut<[u8]>> SecretBytes<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T: AsRef<[u8]> + AsMut<[u8]>> std::ops::Deref for SecretBytes<T> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<T: AsMut<[u8]>> Drop for SecretBytes<T> {
    fn drop(&mut self) {
        wipe_bytes(self.0.as_mut());
    }
}

fn key(config: &Config) -> Result<(aead::LessSafeKey, String)> {
    let secret = config
        .identity
        .encryption_key
        .as_ref()
        .ok_or(WriterError::EncryptionKeyMissing)?
        .resolve(&environment())
        .map_err(|_| WriterError::EncryptionKeyMissing)?;
    let mut bytes = SecretBytes([0u8; 32]);
    hex::decode_to_slice(secret.expose().as_bytes(), &mut bytes.0)
        .map_err(|_| WriterError::EncryptionKeyInvalid)?;
    let id = fyrr_core::limits::digest(&bytes)[7..].to_owned();
    let key = aead::UnboundKey::new(&aead::AES_256_GCM, &bytes)
        .map_err(|_| WriterError::EncryptionKeyInvalid)?;
    Ok((aead::LessSafeKey::new(key), id))
}
fn aad(config: &Config, path: &Path, version: fyrr_core::SchemaVersion) -> String {
    format!(
        "fyrr-encrypted-secret:{}:{}:{}:{}",
        version,
        config.namespace.name.len(),
        config.namespace.name,
        path
    )
}
/// The most a sealed credential or connector membership batch holds.
pub const SEAL_MAX: u64 = 16 * 1024 * 1024;
/// The most the SCIM state or a directory snapshot may hold when it is read:
/// the largest bound they may be set to, so that a bound lowered under what is
/// stored never makes it unreadable.
pub const DIRECTORY_READ_MAX: u64 = fyrr_core::directory::MAX_DIRECTORY_BYTES;
/// Seals `plaintext`, at most `max` bytes.
pub(crate) fn seal(
    config: &Config,
    path: &Path,
    plaintext: &[u8],
    max: u64,
) -> Result<EncryptedSecret> {
    if plaintext.len() as u64 > max {
        return Err(WriterError::SecretInputTooLarge);
    }
    let (key, key_id) = key(config)?;
    let mut nonce = [0; 12];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| WriterError::EncryptionUnavailable)?;
    let mut bytes = SecretBytes(Vec::with_capacity(
        plaintext.len().saturating_add(aead::AES_256_GCM.tag_len()),
    ));
    bytes.0.extend_from_slice(plaintext);
    key.seal_in_place_append_tag(
        aead::Nonce::assume_unique_for_key(nonce),
        aead::Aad::from(aad(config, path, EncryptedSecret::VERSION).as_bytes()),
        &mut bytes.0,
    )
    .map_err(|_| WriterError::EncryptionUnavailable)?;
    Ok(EncryptedSecret {
        schema_version: EncryptedSecret::VERSION,
        algorithm: "aes-256-gcm".into(),
        key_id,
        nonce: hex::encode(nonce),
        ciphertext: hex::encode(&*bytes),
    })
}
/// Whether `config` has a usable encryption key, before anything is sealed.
pub(crate) fn check_key(config: &Config) -> Result<()> {
    key(config).map(drop)
}
pub fn open(config: &Config, path: &Path, envelope: &EncryptedSecret) -> Result<Vec<u8>> {
    envelope
        .validate()
        .map_err(|_| WriterError::EncryptedInputInvalid)?;
    Ok(open_validated(config, path, envelope)?.to_vec())
}

/// Both parse_contract on stored bytes and open on caller-supplied values
/// have checked the envelope, including every ciphertext digit.
fn open_validated(
    config: &Config,
    path: &Path,
    envelope: &EncryptedSecret,
) -> Result<SecretBytes<Vec<u8>>> {
    let (key, id) = key(config)?;
    if envelope.key_id != id {
        return Err(WriterError::EncryptionKeyRotated);
    }
    let nonce: [u8; 12] = hex::decode(&envelope.nonce)
        .map_err(|_| WriterError::EncryptedInputInvalid)?
        .try_into()
        .map_err(|_| WriterError::EncryptedInputInvalid)?;
    // A validated ciphertext has an even number of lowercase hex digits.
    // Decode without checking the alphabet again for each pair.
    let digit = |b: u8| if b <= b'9' { b - b'0' } else { b - b'a' + 10 };
    let (pairs, _) = envelope.ciphertext.as_bytes().as_chunks::<2>();
    let mut bytes = SecretBytes(
        pairs
            .iter()
            .map(|&[hi, lo]| digit(hi) << 4 | digit(lo))
            .collect::<Vec<_>>(),
    );
    let plaintext = key
        .open_in_place(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad(config, path, envelope.schema_version).as_bytes()),
            &mut bytes.0,
        )
        .map_err(|_| WriterError::EncryptedInputInvalid)?;
    let len = plaintext.len();
    bytes.0.truncate(len);
    Ok(bytes)
}
/// The envelope of a sealed object of at most `max` plaintext bytes: a larger
/// one is refused by its metadata size before streaming, and again on each
/// streamed chunk so a store that under-reports `meta.size` cannot exceed
/// `ciphertext_max(max)`.
pub(crate) async fn parse_sealed(
    object: object_store::GetResult,
    max: u64,
) -> Result<EncryptedSecret> {
    use futures::TryStreamExt;
    let limit = ciphertext_max(max);
    if object.meta.size > limit || object.range.end.saturating_sub(object.range.start) > limit {
        return Err(WriterError::EncryptedInputInvalid);
    }
    let raw = if matches!(object.payload, object_store::GetResultPayload::File(_, _)) {
        // LocalFileSystem's `into_stream()` loops empty chunks on premature EOF
        // in object_store 0.14.2; read bounded local files directly via `bytes()`.
        let bytes = object.bytes().await?;
        if bytes.len() as u64 > limit {
            return Err(WriterError::EncryptedInputInvalid);
        }
        bytes
    } else {
        let mut raw = Vec::new();
        let mut stream = object.into_stream();
        while let Some(chunk) = stream.try_next().await? {
            if (raw.len() as u64).saturating_add(chunk.len() as u64) > limit {
                return Err(WriterError::EncryptedInputInvalid);
            }
            raw.extend_from_slice(&chunk);
        }
        raw.into()
    };
    parse_contract(&raw).map_err(|_| WriterError::EncryptedInputInvalid)
}
/// The plaintext of a sealed object of at most `max` bytes.
pub async fn read_bytes(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    max: u64,
) -> Result<Vec<u8>> {
    Ok(read_plaintext(config, store, path, max).await?.to_vec())
}

/// Parse directly from the decryption buffer and wipe it on drop.
async fn read_plaintext(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    max: u64,
) -> Result<SecretBytes<Vec<u8>>> {
    let envelope = parse_sealed(store.get(path).await?, max).await?;
    open_validated(config, path, &envelope)
}
/// Decryption does not replace the existing version and semantic contract checks.
pub async fn read<T: Contract>(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    max: u64,
) -> Result<T> {
    parse_contract(&read_plaintext(config, store, path, max).await?)
        .map_err(|_| WriterError::EncryptedInputInvalid)
}
/// Private SCIM resource state is JSON; published inputs use the contract reader.
pub(crate) async fn read_json<T: DeserializeOwned>(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    max: u64,
) -> Result<T> {
    serde_json::from_slice(&read_plaintext(config, store, path, max).await?)
        .map_err(|_| WriterError::EncryptedInputInvalid)
}
/// Seals `value`, at most `max` bytes as JSON, and writes it once.
pub async fn put<T: Serialize>(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    value: &T,
    max: u64,
) -> Result<()> {
    let plaintext = serde_json::to_vec(value).map_err(|_| WriterError::EncryptedInputInvalid)?;
    put_plaintext(config, store, path, &plaintext, max).await
}
/// Seals `plaintext`, the JSON of a value, at most `max` bytes, and writes it once.
pub(crate) async fn put_plaintext(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    plaintext: &[u8],
    max: u64,
) -> Result<()> {
    let envelope = seal(config, path, plaintext, max)?;
    match store
        .put_opts(
            path,
            write_contract(&envelope).into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => {
            if read_bytes(config, store, path, max).await? == plaintext {
                Ok(())
            } else {
                Err(WriterError::ImmutableObjectConflict)
            }
        }
        Err(error) => Err(error.into()),
    }
}
/// What the stored credential at `path` is, against `secret`.
enum Held {
    Same,
    /// Another value, of this version.
    Other(object_store::UpdateVersion),
    Missing,
}

/// Reads the credential at `path` once. One of a newer schema, or sealed with
/// a previous key, is refused.
async fn held(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    secret: &fyrr_core::config::Secret,
) -> Result<Held> {
    match store.get(path).await {
        Ok(object) => {
            let version = crate::lease::version_of(&object.meta);
            let held = parse_sealed(object, SEAL_MAX).await?;
            crate::lease::rewritten::<EncryptedSecret>(held.schema_version)?;
            let plaintext = open_validated(config, path, &held)?;
            Ok(match &*plaintext == secret.expose().as_bytes() {
                true => Held::Same,
                false => Held::Other(version),
            })
        }
        Err(object_store::Error::NotFound { .. }) => Ok(Held::Missing),
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

fn credential_path(root: &Path, name: &str) -> Path {
    fyrr_storage::object_path(
        root,
        &format!(
            "credentials/{}.json",
            &fyrr_reader::embedding::digest(name.as_bytes())[7..]
        ),
    )
}
pub(crate) async fn credential_put(
    config: &Config,
    name: &str,
    from: &str,
) -> Result<serde_json::Value> {
    credential_put_from(config, name, from, &ProcessEnvironment).await
}

pub(crate) async fn credential_put_from(
    config: &Config,
    name: &str,
    from: &str,
    environment: &dyn fyrr_core::config::Environment,
) -> Result<serde_json::Value> {
    if name.is_empty()
        || name.len() > 256
        || from.len() > 256
        || !fyrr_core::config::valid_env_name(from)
    {
        return Err(WriterError::CredentialReferenceInvalid);
    }
    let secret = SecretRef { env: from.into() }
        .resolve(environment)
        .map_err(|_| WriterError::CredentialUnavailable)?;
    crate::lease::LeaseGuard::with_unscanned(config, |lease| async move {
        async {
            let (store, root) = fyrr_storage::namespace_store(config)?;
            let path = credential_path(&root, name);
            // Refuse old envelopes after rotation, even if a fresh source secret is supplied.
            let mut mode = match held(config, store.as_ref(), &path, &secret).await? {
                Held::Same => return Ok(serde_json::json!({"stored":true,"changed":false})),
                Held::Other(version) => PutMode::Update(version),
                Held::Missing => PutMode::Create,
            };
            let envelope = seal(config, &path, secret.expose().as_bytes(), SEAL_MAX)?;
            // Each write is only over what was read. A refused one reads again: our
            // value is there when only the reply was lost, and a writer that the
            // stored head still names writes over what another, whose lease ran
            // out, wrote meanwhile. One that it no longer names leaves the next
            // holder's value.
            for retries in (0..=2).rev() {
                if retries == 2 {
                    let _ = lease.head().await?;
                } else {
                    lease.held_in_storage().await?;
                }
                match crate::lease::cas_put(store.as_ref(), &path, &envelope, mode).await {
                    Ok(_) => break,
                    Err(
                        object_store::Error::Precondition { .. }
                        | object_store::Error::AlreadyExists { .. },
                    ) => {}
                    Err(_) => return Err(WriterError::StorageUnavailable),
                }
                mode = match held(config, store.as_ref(), &path, &secret).await? {
                    Held::Same => break,
                    Held::Other(_) | Held::Missing if retries == 0 => {
                        return Err(WriterError::LeaseLost);
                    }
                    Held::Other(version) => PutMode::Update(version),
                    Held::Missing => PutMode::Create,
                };
            }
            Ok(serde_json::json!({"stored":true,"changed":true}))
        }
        .await
    })
    .await
}

pub(crate) async fn stored_credential(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    name: &str,
) -> Result<String> {
    String::from_utf8(read_bytes(config, store, &credential_path(root, name), SEAL_MAX).await?)
        .map_err(|_| WriterError::CredentialInvalid)
}

pub(crate) async fn resolve(config: &Config, reference: &SecretRef) -> Result<String> {
    if let Some(name) = config.writer.credentials.get(&reference.env) {
        let (store, root) = fyrr_storage::namespace_store(config)?;
        stored_credential(config, store.as_ref(), &root, name).await
    } else {
        reference
            .resolve(&ProcessEnvironment)
            .map(|s| s.expose().to_owned())
            .map_err(|_| WriterError::CredentialUnavailable)
    }
}
/// What a source's provider host gets of the environment: the names its
/// `settings` and `scope` reference.
#[derive(Debug, Default)]
pub(crate) struct Credentials {
    /// The referenced stored credentials, as (environment variable, value),
    /// sent to the host after it starts.
    pub(crate) stored: Vec<(String, String)>,
    /// The other referenced names, which the host inherits from the worker.
    pub(crate) inherited: Vec<String>,
}

/// The environment references of `source`, for its provider process's
/// environment. Invoked only inside the already isolated worker, before any
/// provider runs.
pub(crate) fn worker_credentials(
    config: &Config,
    source: &str,
    runtime: &tokio::runtime::Runtime,
) -> Result<Credentials> {
    let mut credentials = Credentials::default();
    // A source that is not configured has nothing to pass on: its sync
    // reports it as invalid before any host starts.
    let Some(source) = config.sources.iter().find(|s| s.id == source) else {
        return Ok(credentials);
    };
    let mut found = Vec::new();
    for table in [&source.settings, &source.scope] {
        fyrr_core::config::env_references("", table, &mut found);
    }
    let referenced: std::collections::BTreeSet<_> =
        found.into_iter().map(|(_, name)| name).collect();
    for env in referenced {
        if config.writer.credentials.contains_key(&env) {
            let value = runtime.block_on(resolve(config, &SecretRef { env: env.clone() }))?;
            credentials.stored.push((env, value));
        } else {
            credentials.inherited.push(env);
        }
    }
    Ok(credentials)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    thread_local! {
        /// Environment variables that this thread's encryption key is read
        /// from before the process environment.
        pub(crate) static THREAD_KEYS: std::cell::RefCell<std::collections::BTreeMap<String, String>> =
            const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
    }

    /// A sealed object whose metadata is over its bound is refused from the
    /// metadata alone: its body is never read.
    #[tokio::test]
    async fn a_sealed_object_over_its_bound_is_refused_without_reading_it() {
        use futures::StreamExt;
        let size = 40 * 1024 * 1024;
        let body = futures::stream::poll_fn(|_| -> std::task::Poll<Option<_>> {
            panic!("the body of an object over its bound was read")
        })
        .boxed();
        let object = object_store::GetResult {
            payload: object_store::GetResultPayload::Stream(body),
            meta: object_store::ObjectMeta {
                location: Path::from("members/large.json"),
                last_modified: fyrr_core::clock::now(),
                size,
                e_tag: None,
                version: None,
            },
            range: 0..size,
            attributes: Default::default(),
            extensions: Default::default(),
        };
        assert!(matches!(
            parse_sealed(object, SEAL_MAX).await,
            Err(WriterError::EncryptedInputInvalid)
        ));
    }

    /// A sealed credential or membership batch larger than 16 MiB seals to is
    /// refused by its size, as before the directory bounds; the SCIM state and
    /// a snapshot are read up to the largest bound they may be set to.
    #[tokio::test]
    async fn a_sealed_object_is_refused_by_its_size_before_it_is_read() {
        let store = object_store::memory::InMemory::new();
        let path = Path::from("members/large.json");
        let envelope = EncryptedSecret {
            schema_version: EncryptedSecret::VERSION,
            algorithm: "aes-256-gcm".into(),
            key_id: "0".repeat(64),
            nonce: "0".repeat(24),
            ciphertext: "0".repeat(usize::try_from(ciphertext_max(SEAL_MAX) + 2).unwrap()),
        };
        store
            .put(&path, write_contract(&envelope).into())
            .await
            .unwrap();
        let read = async |max| parse_sealed(store.get(&path).await.unwrap(), max).await;
        assert!(matches!(
            read(SEAL_MAX).await,
            Err(WriterError::EncryptedInputInvalid)
        ));
        assert_eq!(read(DIRECTORY_READ_MAX).await.unwrap(), envelope);
    }

    /// Stores `value` as the credential that the variable `env` names in
    /// `config`, as `fyrr writer credentials put` does, so that no test depends
    /// on the process environment.
    pub(crate) async fn store_credential(config: &mut Config, env: &str, value: &str) {
        let name = env.to_lowercase();
        config.writer.credentials.insert(env.into(), name.clone());
        let (store, root) = fyrr_storage::namespace_store(config).unwrap();
        let path = credential_path(&root, &name);
        let sealed = seal(config, &path, value.as_bytes(), SEAL_MAX).unwrap();
        store
            .put(&path, write_contract(&sealed).into())
            .await
            .unwrap();
    }

    /// A namespace on local storage whose encryption key is the variable `name`,
    /// set for this thread to `value`, or left unset.
    fn sealing(name: &str, value: Option<&str>) -> Config {
        THREAD_KEYS.with_borrow_mut(|keys| {
            keys.remove(name);
            if let Some(value) = value {
                keys.insert(name.into(), value.into());
            }
        });
        let (mut config, _) = crate::lease::tests::local_config("secret-codes");
        config.identity.encryption_key = Some(SecretRef { env: name.into() });
        config
    }

    /// Each way the key can be wrong has its own code, and a secret is refused
    /// before it is sealed when it is over its bound.
    #[test]
    fn a_secret_is_refused_by_its_key_and_by_its_size_with_a_code_each() {
        let path = Path::from("secrets/probe.json");
        let (mut unconfigured, _) = crate::lease::tests::local_config("secret-codes");
        unconfigured.identity.encryption_key = None;
        for (config, code) in [
            (unconfigured, WriterError::EncryptionKeyMissing),
            (
                sealing("FYRR_CODES_UNSET", None),
                WriterError::EncryptionKeyMissing,
            ),
            (
                sealing("FYRR_CODES_NOT_HEX", Some("not hex")),
                WriterError::EncryptionKeyInvalid,
            ),
            (
                sealing("FYRR_CODES_SHORT", Some(&"ab".repeat(16))),
                WriterError::EncryptionKeyInvalid,
            ),
        ] {
            assert_eq!(seal(&config, &path, b"x", SEAL_MAX).unwrap_err(), code);
        }
        let keyed = sealing("FYRR_CODES_KEY", Some(&"ab".repeat(32)));
        assert_eq!(
            seal(&keyed, &path, &[0; 9], 8).unwrap_err(),
            WriterError::SecretInputTooLarge
        );
        seal(&keyed, &path, &[0; 8], 8).unwrap();
    }

    /// What was sealed under one key is not opened under another: the key was
    /// rotated, and the envelope names that rather than a corrupt input.
    #[test]
    fn a_secret_sealed_under_another_key_is_refused_as_rotated() {
        let path = Path::from("secrets/probe.json");
        let first = sealing("FYRR_CODES_FIRST", Some(&"ab".repeat(32)));
        let second = sealing("FYRR_CODES_SECOND", Some(&"cd".repeat(32)));
        let envelope = seal(&first, &path, b"secret", SEAL_MAX).unwrap();
        assert_eq!(open(&first, &path, &envelope).unwrap(), b"secret");
        assert_eq!(
            open(&second, &path, &envelope).unwrap_err(),
            WriterError::EncryptionKeyRotated
        );
        // A trailing half-byte cannot be discarded, even when the complete
        // pairs still authenticate. Validation also precedes key selection.
        let mut malformed = envelope;
        malformed.ciphertext.push('0');
        for config in [&first, &second] {
            assert_eq!(
                open(config, &path, &malformed).unwrap_err(),
                WriterError::EncryptedInputInvalid
            );
        }
    }

    /// A credential is named by its reference and its source, and what the
    /// store holds under it is text.
    #[tokio::test]
    async fn a_credential_without_a_reference_or_that_is_not_text_is_refused() {
        let config = sealing("FYRR_CODES_CREDENTIALS", Some(&"ab".repeat(32)));
        let too_long_name = "n".repeat(257);
        let too_long_env = "A".repeat(257);
        for (name, from) in [
            ("", "FYRR_X"),
            ("name", ""),
            (too_long_name.as_str(), "FYRR_X"),
            ("name", "lower"),
            ("name", "1BAD"),
            ("name", "A=B"),
            ("name", "A-B"),
            ("name", too_long_env.as_str()),
        ] {
            assert_eq!(
                credential_put(&config, name, from).await.unwrap_err(),
                WriterError::CredentialReferenceInvalid,
                "{name:?} {from:?}"
            );
        }
        let mut config = config;
        config
            .writer
            .credentials
            .insert("FYRR_STORED".into(), "stored".into());
        let (store, root) = fyrr_storage::namespace_store(&config).unwrap();
        let path = credential_path(&root, "stored");
        let sealed = seal(&config, &path, &[0xff, 0xfe], SEAL_MAX).unwrap();
        store
            .put(&path, write_contract(&sealed).into())
            .await
            .unwrap();
        let stored = SecretRef {
            env: "FYRR_STORED".into(),
        };
        assert_eq!(
            resolve(&config, &stored).await.unwrap_err(),
            WriterError::CredentialInvalid
        );
    }

    #[test]
    fn secret_bytes_guard_wipes_on_normal_and_early_error_drop() {
        let mut normal = [0xAAu8; 32];
        {
            let guard = SecretBytes(&mut normal[..]);
            assert_eq!(&*guard, &[0xAAu8; 32]);
        }
        assert_eq!(normal, [0u8; 32]);

        let mut early = [0x55u8; 32];
        let failed: std::result::Result<(), ()> = (|| {
            let _guard = SecretBytes(&mut early[..]);
            Err(())?;
            Ok(())
        })();
        assert!(failed.is_err());
        assert_eq!(early, [0u8; 32]);
    }
}

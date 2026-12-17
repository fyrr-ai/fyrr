//! Disposable bodies for one selection. Only a complete, authenticated record
//! may replace the parsed envelope. The log remains the authority on retry.
use crate::{Result, scratch};
use fyrr_core::{config::Config, envelope::PreparedEnvelope};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use std::{fs::File, os::unix::fs::FileExt, sync::Arc};

struct FileKey {
    file: File,
    key: aead::LessSafeKey,
}

impl FileKey {
    fn new(config: &Config) -> Option<Self> {
        let mut bytes = [0; 32];
        SystemRandom::new().fill(&mut bytes).ok()?;
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, &bytes).ok()?;
        Some(Self {
            file: scratch::unlinked_file(config).ok()?,
            key: aead::LessSafeKey::new(key),
        })
    }
}

#[derive(Default)]
pub(crate) struct Spill {
    file: Option<Arc<FileKey>>,
    offset: u64,
    failed: bool,
}

#[derive(Clone)]
pub(super) struct Record {
    file: Arc<FileKey>,
    offset: u64,
    len: usize,
}

impl Record {
    // The position is authenticated by using it as the nonce. Each file
    // has a fresh key and we never retry a failed append under that key.
    fn nonce(&self) -> aead::Nonce {
        let mut bytes = [0; 12];
        bytes[4..].copy_from_slice(&self.offset.to_be_bytes());
        aead::Nonce::assume_unique_for_key(bytes)
    }

    pub(super) fn read(self) -> Result<PreparedEnvelope> {
        let mut bytes = vec![0; self.len];
        self.file
            .file
            .read_exact_at(&mut bytes, self.offset)
            .map_err(|_| scratch::UNAVAILABLE)?;
        let plain = self
            .file
            .key
            .open_in_place(self.nonce(), aead::Aad::empty(), &mut bytes)
            .map_err(|_| scratch::UNAVAILABLE)?;
        fyrr_core::parse_contract(plain).map_err(|_| scratch::UNAVAILABLE)
    }
}

impl Spill {
    pub(super) fn append(&mut self, config: &Config, raw: &[u8]) -> Option<Record> {
        if self.failed {
            return None;
        }
        // On any failure keep this and subsequent bodies in memory. Earlier
        // records still own their file and never overlap a partial write.
        self.failed = true;
        if self.file.is_none() {
            self.file = Some(Arc::new(FileKey::new(config)?));
        }
        let record = Record {
            file: self.file.as_ref()?.clone(),
            offset: self.offset,
            len: raw.len().checked_add(aead::AES_256_GCM.tag_len())?,
        };
        let mut bytes = Vec::with_capacity(record.len);
        bytes.extend_from_slice(raw);
        record
            .file
            .key
            .seal_in_place_append_tag(record.nonce(), aead::Aad::empty(), &mut bytes)
            .ok()?;
        record.file.file.write_all_at(&bytes, self.offset).ok()?;
        self.offset = self.offset.checked_add(record.len as u64)?;
        self.failed = false;
        Some(record)
    }
}

#[test]
fn failed_appends_preserve_earlier_records_and_reads_authenticate_position() {
    use std::os::unix::fs::MetadataExt;
    let (config, _) = crate::lease::tests::local_config("spill");
    let raw = std::fs::read_to_string(
        crate::repo().join("fixtures/contracts/prepared-envelope/content.json"),
    )
    .unwrap()
    .replace(".000000Z", ".123456789Z");
    let raw = raw.as_bytes();
    let expected: PreparedEnvelope = fyrr_core::parse_contract(raw).unwrap();
    let mut spill = Spill::default();
    let first = spill.append(&config, raw).unwrap();
    let second = spill.append(&config, raw).unwrap();
    let file = &first.file.file;
    assert_eq!(file.metadata().unwrap().nlink(), 0);
    let mut ciphertext = vec![0; first.len];
    file.read_exact_at(&mut ciphertext, 0).unwrap();
    assert!(!ciphertext.windows(raw.len()).any(|w| w == raw));

    let mut full = FileKey::new(&config).unwrap();
    full.file = File::options().write(true).open("/dev/full").unwrap();
    spill.file = Some(Arc::new(full));
    assert!(spill.append(&config, raw).is_none());
    assert!(spill.failed);
    assert_eq!(first.clone().read().unwrap(), expected);
    assert_eq!(second.clone().read().unwrap(), expected);

    file.write_all_at(&ciphertext, second.offset).unwrap();
    assert_eq!(second.read(), Err(scratch::UNAVAILABLE));
    file.set_len(first.len as u64 - 1).unwrap();
    assert_eq!(first.read(), Err(scratch::UNAVAILABLE));
}

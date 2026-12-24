//! Immutable and generation objects a preparation writes, and the files it binds.

use crate::{Result, WriterError};
use fyrr_core::envelope::*;
use fyrr_core::{Contract, write_contract};
use fyrr_reader::embedding::digest;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, path::Path};

pub async fn put_immutable<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
    value: &T,
) -> Result<()> {
    value
        .validate()
        .map_err(|_| WriterError::PublicationInvalid)?;
    put_encoded(store, path, write_contract(value)).await
}

/// Puts `bytes`, the encoding of a checked contract, once: an object that is
/// already there must hold exactly these bytes.
pub(super) async fn put_encoded(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Vec<u8>,
) -> Result<()> {
    // One buffer: the payload shares it, and the comparison reads it.
    let payload = object_store::PutPayload::from(bytes);
    match store
        .put_opts(
            path,
            payload.clone(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. })
        | Err(object_store::Error::Precondition { .. }) => {
            let existing = store.get(path).await?.bytes().await?;
            // A payload made from one buffer is one part.
            if payload.as_ref() == std::slice::from_ref(&existing) {
                Ok(())
            } else {
                Err(WriterError::ImmutableObjectConflict)
            }
        }
        Err(error) if fyrr_storage::conditional_put_unimplemented(&error) => {
            Err(WriterError::Storage(crate::StorageCause::NotImplemented))
        }
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

/// The key, relative to the namespace root, and the digest of a generation.
pub(crate) fn generation_object<T: Contract>(
    kind: &str,
    generation: u64,
    value: &T,
) -> (String, String) {
    named(kind, generation, &write_contract(value))
}

/// The key and the digest of a generation encoded as `bytes`.
pub(super) fn named(kind: &str, generation: u64, bytes: &[u8]) -> (String, String) {
    let digest = digest(bytes);
    (format!("{kind}/{generation}-{}.json", &digest[7..]), digest)
}

pub(crate) async fn put_generation<T: Contract>(
    store: &dyn ObjectStore,
    root: &Path,
    kind: &str,
    generation: u64,
    value: &T,
) -> Result<fyrr_core::publication::GenerationPointer> {
    value
        .validate()
        .map_err(|_| WriterError::PublicationInvalid)?;
    // Encoded once: the digest names the bytes that are put.
    let bytes = write_contract(value);
    let (object, digest) = named(kind, generation, &bytes);
    put_encoded(store, &fyrr_storage::object_path(root, &object), bytes).await?;
    Ok(fyrr_core::publication::GenerationPointer {
        generation,
        object,
        digest,
    })
}

/// The files at `paths` of the namespace's dataset, with their sizes and
/// digests, and the digest that binds them in their order. With `written`, the
/// dataset's URI, a file this process wrote is taken as its recorder digested
/// it on its way to storage; any other is read back.
pub(crate) async fn bind_files(
    store: &dyn ObjectStore,
    root: &Path,
    paths: &[String],
    written: Option<&str>,
) -> object_store::Result<(Vec<FileRef>, String)> {
    let mut files = Vec::new();
    let mut bound = Vec::new();
    for path in paths {
        let recorded = written.and_then(|uri| fyrr_storage::written::take_under(uri, path));
        let (file_digest, size_bytes) = match recorded {
            Some(written) => (written.digest, written.size),
            None => {
                let location = fyrr_storage::object_path(root, &format!("dataset.lance/{path}"));
                streamed_digest(store, &location).await?
            }
        };
        bound.extend_from_slice(file_digest.as_bytes());
        files.push(FileRef {
            path: path.clone(),
            size_bytes,
            digest: file_digest,
        });
    }
    Ok((files, digest(&bound)))
}

/// What a read of a file takes at a time: the file is hashed as it is read,
/// never held whole.
pub(super) const DIGEST_CHUNK_BYTES: usize = 64 * 1024;

#[cfg(test)]
tokio::task_local! {
    /// Paths fetched by [`streamed_digest`] inside a test task.
    pub(crate) static STREAMED_DIGEST_READS: std::cell::RefCell<Vec<String>>;
}

/// Object-store identity captured from the `GET` that computed a staged file's
/// digest, used to pin subsequent reads to the exact same object version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjectPin {
    pub(crate) e_tag: Option<String>,
    pub(crate) version: Option<String>,
    pub(crate) size: u64,
}

/// Store tag used on `object_store::Error::Generic` when local scratch-copy
/// I/O fails, so callers retry (`StorageUnavailable`) instead of permanently
/// rejecting a valid connector envelope.
pub(crate) const SCRATCH_COPY_STORE: &str = "fyrr staged copy";

/// The digest ([`fyrr_core::pages`]), length, and version identity of the
/// object at `location`, read with one `GET` and hashed part by part. When
/// `copy` is `Some((file, offset))`, the exact verified bytes are
/// simultaneously written at `offset` in that shared unlinked scratch file so
/// later scans can verify byte-for-byte equality using a single file descriptor
/// and zero heap buffering. A read that ends before the length the `GET`
/// answered fails, as a whole read did.
pub(crate) async fn streamed_digest_pinned(
    store: &dyn ObjectStore,
    location: &Path,
    copy: Option<(std::sync::Arc<std::fs::File>, u64)>,
) -> object_store::Result<(String, u64, ObjectPin)> {
    use futures::TryStreamExt;
    #[cfg(test)]
    let _ = STREAMED_DIGEST_READS.try_with(|reads| reads.borrow_mut().push(location.to_string()));
    let read = store.get(location).await?;
    if read.range.start != 0 || read.range.end != read.meta.size {
        return Err(object_store::Error::Generic {
            store: "fyrr staged file",
            source: format!(
                "unexpected range {:?} for {} byte object",
                read.range, read.meta.size
            )
            .into(),
        });
    }
    let expected = read.meta.size;
    let pin = ObjectPin {
        e_tag: read.meta.e_tag.clone(),
        version: read.meta.version.clone(),
        size: expected,
    };
    let short = |read: u64| object_store::Error::Generic {
        store: "fyrr staged file",
        source: format!("{read} of {expected} bytes read").into(),
    };
    let (digest, read) = match read.payload {
        object_store::GetResultPayload::File(file, path) => {
            let start = read.range.start;
            tokio::task::spawn_blocking(move || {
                use std::io::{Read, Seek, SeekFrom};
                use std::os::unix::fs::FileExt;
                let failed = |error: std::io::Error| object_store::Error::Generic {
                    store: "fyrr staged file",
                    source: format!("{}: {error}", path.display()).into(),
                };
                let mut file = file;
                let mut dst_offset = copy.as_ref().map_or(0, |(_, off)| *off);
                file.seek(SeekFrom::Start(start)).map_err(failed)?;
                let mut file = file.take(expected);
                let (mut hash, mut read) = (fyrr_core::pages::Table::new(), 0u64);
                let mut buffer = vec![0; DIGEST_CHUNK_BYTES];
                loop {
                    let n = match file.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(n) => n,
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(failed(error)),
                    };
                    hash.update(&buffer[..n]);
                    if let Some((dst, _)) = copy.as_ref() {
                        dst.write_all_at(&buffer[..n], dst_offset)
                            .map_err(|error| object_store::Error::Generic {
                                store: SCRATCH_COPY_STORE,
                                source: Box::new(error),
                            })?;
                        dst_offset += n as u64;
                    }
                    read += n as u64;
                }
                Ok((hash.finish(), read))
            })
            .await
            .map_err(|error| object_store::Error::Generic {
                store: "fyrr staged file",
                source: Box::new(error),
            })??
        }
        object_store::GetResultPayload::Stream(mut stream) => {
            let mut dst_offset = copy.as_ref().map_or(0, |(_, off)| *off);
            let (mut hash, mut read) = (fyrr_core::pages::Table::new(), 0u64);
            while let Some(part) = stream.try_next().await? {
                hash.update(&part);
                let part_len = part.len() as u64;
                if let Some((dst, _)) = copy.as_ref() {
                    let dst = dst.clone();
                    let off = dst_offset;
                    tokio::task::spawn_blocking(move || {
                        use std::os::unix::fs::FileExt;
                        dst.write_all_at(&part, off)
                    })
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: SCRATCH_COPY_STORE,
                        source: Box::new(error),
                    })?
                    .map_err(|error| object_store::Error::Generic {
                        store: SCRATCH_COPY_STORE,
                        source: Box::new(error),
                    })?;
                    dst_offset += part_len;
                }
                read += part_len;
            }
            (hash.finish(), read)
        }
    };
    if read != expected {
        return Err(short(read));
    }
    Ok((digest, read, pin))
}

/// The digest ([`fyrr_core::pages`]) and length of the object at `location`,
/// read with one `GET` and hashed part by part.
pub(crate) async fn streamed_digest(
    store: &dyn ObjectStore,
    location: &Path,
) -> object_store::Result<(String, u64)> {
    let (digest, size, _) = streamed_digest_pinned(store, location, None).await?;
    Ok((digest, size))
}

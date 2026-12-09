use super::*;

impl Display for MirrorStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("fyrr immutable mirror")
    }
}

impl WrappingObjectStore for MirrorStore {
    fn wrap(&self, store_prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(self.wrapped(store_prefix, original))
    }
    fn wrap_paginated(
        &self,
        _: &str,
        _: Arc<dyn PaginatedListStore>,
    ) -> Option<Arc<dyn PaginatedListStore>> {
        None
    }
}

#[async_trait::async_trait]
impl ObjectStore for MirrorStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.get_immutable(location, options, true, None).await
    }
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(Self::readonly())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(Self::readonly())
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        Box::pin(futures::stream::once(async { Err(Self::readonly()) }))
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let counters = self.counters.read().expect("counter scope lock").clone();
        self.record(&counters, Io::Request, 1);
        self.target().list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let counters = self.counters.read().expect("counter scope lock").clone();
        self.record(&counters, Io::Request, 1);
        self.target().list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(Self::readonly())
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> Result<()> {
        Err(Self::readonly())
    }
}

/// A whole fill of a pinned file: its manifest size, and whether room may be
/// made by evicting unpinned files.
#[derive(Clone, Copy)]
pub(super) struct Fill {
    size: u64,
    evict: bool,
}

impl MirrorStore {
    /// Removes a complete copy and its nodes; the caller holds the global locks.
    pub(super) fn discard_blob(&self, file: &std::path::Path) -> Result<()> {
        crate::sync::lock(&self.shared.checked_whole).remove(file);
        crate::sync::lock(&self.shared.unindexed).remove(file);
        Self::remove_partial(&file.with_extension("nodes")).map_err(|_| Self::failure())?;
        Self::remove_partial(file).map_err(|_| Self::failure())
    }
    /// This mirror reading through `original` under the Lance `store_prefix`.
    pub(super) fn wrapped(&self, store_prefix: &str, original: Arc<dyn ObjectStore>) -> Self {
        let mut store = self.clone();
        store.target = Some(original);
        store.prefix = store_prefix.into();
        store
    }
    /// Fills the complete file of `location`: a verified copy answers at once,
    /// otherwise the whole object is downloaded. An object that cannot be kept
    /// is answered by a head rather than a download nobody reads.
    /// `size` is what the pinned manifest states: the room for it is reserved
    /// before the request, evicting unpinned files only if `evict`, and an
    /// object of another size is refused before any byte is kept. Without room
    /// the answer is the manifest's head, no request having been made.
    pub(super) async fn fill(&self, location: &Path, size: u64, evict: bool) -> Result<GetResult> {
        let options = GetOptions {
            head: true,
            ..Default::default()
        };
        self.get_immutable(location, options, false, Some(Fill { size, evict }))
            .await
    }
    /// A read through the mirror, by any path, and its one exit: of a file
    /// whose pinned manifest states its size, it serves exactly those bytes or
    /// fails. A range must lie within that size (one past it is refused, not
    /// clipped), the answer must state that size and the requested range, and
    /// a streamed body must end at exactly the requested length.
    async fn get_immutable(
        &self,
        location: &Path,
        options: GetOptions,
        paged: bool,
        fill: Option<Fill>,
    ) -> Result<GetResult> {
        let stated = self
            .blob_name(&self.prefix, location.as_ref())
            .and_then(|name| self.manifest_size(&self.shared.directory.join(name)));
        let Some(size) = stated else {
            return self.answer(location, options, paged, fill).await;
        };
        let range = match &options.range {
            Some(range) => Self::within(range, size)?,
            None => 0..size,
        };
        let head = options.head;
        let result = self.answer(location, options, paged, fill).await?;
        Self::exact(result, size, range, head)
    }
    /// `range` of an object of `size` bytes, refused when it reaches past the end.
    fn within(range: &GetRange, size: u64) -> Result<std::ops::Range<u64>> {
        let inside = match range {
            GetRange::Bounded(range) => range.end <= size,
            GetRange::Offset(_) => true,
            GetRange::Suffix(length) => *length <= size,
        };
        range
            .as_range(size)
            .ok()
            .filter(|_| inside)
            .ok_or_else(|| Error::Generic {
                store: "fyrr immutable mirror",
                source: "the range reaches past the end of the object".into(),
            })
    }
    /// `result`, if it is the object of `size` bytes and, unless a head, of
    /// `range`. A streamed body fails when it ends before or past the range's
    /// length; a file of the mirror is read with `read_range`, which fails on
    /// a short file.
    fn exact(
        mut result: GetResult,
        size: u64,
        range: std::ops::Range<u64>,
        head: bool,
    ) -> Result<GetResult> {
        if result.meta.size != size || (!head && result.range != range) {
            return Err(Self::failure());
        }
        if head || !matches!(result.payload, GetResultPayload::Stream(_)) {
            return Ok(result);
        }
        let GetResultPayload::Stream(body) = std::mem::replace(
            &mut result.payload,
            GetResultPayload::Stream(futures::stream::empty().boxed()),
        ) else {
            unreachable!("a streamed payload was matched");
        };
        let length = range.end - range.start;
        let exact = futures::stream::unfold(Some((body, 0_u64)), move |state| async move {
            let (mut body, seen) = state?;
            match body.next().await {
                Some(Ok(chunk)) => {
                    let seen = seen.saturating_add(chunk.len() as u64);
                    if seen > length {
                        Some((Err(Self::failure()), None))
                    } else {
                        Some((Ok(chunk), Some((body, seen))))
                    }
                }
                Some(Err(error)) => Some((Err(error), None)),
                None if seen != length => Some((Err(Self::failure()), None)),
                None => None,
            }
        });
        result.payload = GetResultPayload::Stream(exact.boxed());
        Ok(result)
    }
    /// The answer of [`Self::get_immutable`], checked there. With `paged`, a
    /// head of a pinned `data/` or `_indices/` file is answered from the
    /// manifest and a ranged read of one is served in pages, or downloads a
    /// small file whole when it fits; without it, a miss downloads the
    /// complete file.
    async fn answer(
        &self,
        location: &Path,
        options: GetOptions,
        paged: bool,
        fill: Option<Fill>,
    ) -> Result<GetResult> {
        // Test-only gate on a real native data-file read, including mirror hits.
        #[cfg(test)]
        if !options.head && location.as_ref().contains("/data/") {
            self.shared.sample_read.wait_once().await;
        }
        let counters = self.counters.read().expect("counter scope lock").clone();
        if !self.immutable(location)
            || options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_modified_since.is_some()
            || options.if_unmodified_since.is_some()
            || options.version.is_some()
        {
            return self.pass_through(location, options, &counters).await;
        }
        if self.absent_version_manifest(location.as_ref()) {
            return Err(Error::NotFound {
                path: location.to_string(),
                source: "not a version manifest of the publication".into(),
            });
        }
        let Some(name) = self.blob_name(&self.prefix, location.as_ref()) else {
            return self.pass_through(location, options, &counters).await;
        };
        let file = self.shared.directory.join(name);
        // Nothing authenticates a copy of a path the publication states no
        // digest for: it is read past the mirror, and none is kept.
        let Some(digest) = self.expected_digest(&file) else {
            return self.pass_through(location, options, &counters).await;
        };
        let size = self
            .manifest_size(&file)
            .filter(|_| paged && self.ranged_class(location));
        if let Some(size) = size
            && options.head
        {
            return Ok(Self::head_result(location, &file, size));
        }
        // A copy dropped as corrupt is read again whole and checked, or not
        // at all.
        let refetch = crate::sync::lock(&self.shared.refetch).contains(&file);
        // A fill is answered without a request instead.
        if !refetch && crate::sync::lock(&self.shared.oversized).contains(&file) && fill.is_none() {
            return self.pass_through(location, options, &counters).await;
        }
        // Nothing here holds a lock, so a copy without valid nodes may be
        // built them again first. The digest names the length, so a copy
        // opened against it has the stated one.
        let evict = fill.is_none_or(|fill| fill.evict);
        if let Some(opened) = self
            .open_or_rebuild(&file, Some(&digest), self.manifest_size(&file), evict)
            .await
            .map_err(|_| Self::failure())?
        {
            let result = self.blob_result(location, options, opened)?;
            self.record(&counters, Io::Hit, 1);
            return Ok(result);
        }
        // A build of nodes that found the copy changed dropped it as corrupt.
        let refetch = refetch || crate::sync::lock(&self.shared.refetch).contains(&file);
        // A sound copy of another length than the publication states, its
        // nodes naming that length, is stale: it goes, so that a range of
        // the file is read in pages as main reads it. One without such nodes
        // is damaged and downloaded again whole below.
        if let Some(stated) = self.manifest_size(&file)
            && let Some(stale) = self
                .open_blob(&file, None)
                .await
                .map_err(|_| Self::failure())?
            && stale.metadata.len() != stated
        {
            // The copy there now, this one or one put in its place, goes if
            // it is stale too, as main discards it.
            let _locked = self.locked().await.map_err(|_| Self::failure())?;
            let now = Self::file_fingerprint(&file).map_err(|_| Self::failure())?;
            if now.is_some_and(|now| now.size != stated) {
                self.discard_blob(&file)?;
            }
        }
        // A complete file of the stated length that failed verification, or
        // one dropped as corrupt, is downloaded again whole.
        #[cfg(test)]
        self.shared.range_decisions.fetch_add(1, Ordering::SeqCst);
        let unverified = refetch || file.symlink_metadata().is_ok();
        // A small data file is downloaded whole when the mirror has room for
        // it; otherwise, as a larger one, in pages or past the mirror.
        if let (Some(size), Some(range), false) = (size, &options.range, unverified)
            && (size > self.shared.whole_bytes || !self.whole_fits(&file, size).await?)
        {
            // Kept nowhere: neither whole with its nodes nor in pages.
            let whole = size.saturating_add(nodes::nodes_len(size));
            if whole > self.shared.max_bytes && !self.pages_fit(size) {
                Self::remember_oversized(&self.shared.oversized, file);
                return self.pass_through(location, options, &counters).await;
            }
            // Pages come first; an object that fits the mirror whole but not
            // with its page map is downloaded whole below.
            if self.pages_fit(size) {
                let range = range.as_range(size).map_err(|source| Error::Generic {
                    store: "fyrr immutable mirror",
                    source: Box::new(source),
                })?;
                return self
                    .read_pages(location, range, size, &file, &counters)
                    .await;
            }
        }
        let object = self
            .download_lock(&file)
            .await
            .map_err(|_| Self::failure())?;
        // Every pinned file has the size its manifest states, of any class:
        // one of another size is refused before any byte is kept.
        let stated = self.manifest_size(&file);
        let result = self
            .populate(location, options, &counters, file, stated, fill)
            .await;
        object.finish().await.map_err(|_| Self::failure())?;
        result
    }
    // The caller retains a per-object flock through every population outcome.
    async fn populate(
        &self,
        location: &Path,
        options: GetOptions,
        counters: &IoCounters,
        file: PathBuf,
        stated: Option<u64>,
        fill: Option<Fill>,
    ) -> Result<GetResult> {
        // A fill states the size of the publication it warms; otherwise the
        // pinned manifest does.
        let expected = fill.map(|f| f.size).or(stated);
        let digest = self.expected_digest(&file);
        // A copy dropped as corrupt is read again whole and checked, or not
        // at all: never past the mirror.
        let refetch = crate::sync::lock(&self.shared.refetch).contains(&file);
        let temporary = file.with_extension("partial");
        let temporary_nodes = file.with_extension("npartial");
        let mut locked = self.locked().await.map_err(|_| Self::failure())?;
        // Under the locks a missing or invalid trailer only filters: a build
        // here would wait on the download lock the caller holds.
        if let Some(opened) = self
            .open_blob(&file, digest.as_deref())
            .await
            .map_err(|_| Self::failure())?
        {
            let result = self.blob_result(location, options, opened)?;
            self.record(counters, Io::Hit, 1);
            return Ok(result);
        } else if file.symlink_metadata().is_ok() {
            // A complete copy that failed verification is replaced: its room is
            // released before the download reserves its own. The download flock
            // is ours, so no other process publishes this object meanwhile.
            self.discard_blob(&file)?;
        }
        // An object of a known size, a fill's or a pinned file's, reserves its
        // room here, checked and taken under the locks before any request, as
        // the partial file's length; only a fill that may evict, or a read,
        // evicts unpinned files for it. Without room a fill answers with the
        // manifest's head and a read goes past the mirror: no request is made
        // for a body nobody keeps. The download flock is ours, so a partial of
        // this name is dead.
        let mut reserved = None;
        // A read or an evicting fill of an object whose pages hold at least
        // its size reserves nothing before its request: after valid headers
        // it replaces the pages and makes room below, as main does, so a
        // request that fails leaves them to serve. A fill that may not evict
        // counts them, as main does, and without room answers from the head.
        if let Some(size) = expected {
            Self::remove_partial(&temporary).map_err(|_| Self::failure())?;
            Self::remove_partial(&temporary_nodes).map_err(|_| Self::failure())?;
            let evict = fill.is_none_or(|fill| fill.evict);
            let whole = size.saturating_add(nodes::nodes_len(size));
            // Pages of the whole object free its room once they are replaced:
            // the room taken then, with them gone, is exact.
            let paged_room = evict
                && std::fs::symlink_metadata(file.with_extension("sparse"))
                    .is_ok_and(|sparse| sparse.len() >= size);
            let room = if whole > self.shared.max_bytes {
                // Kept nowhere: neither whole nor, for a ranged class, in pages.
                if !(self.ranged_class(location) && self.pages_fit(size)) {
                    Self::remember_oversized(&self.shared.oversized, file.clone());
                }
                false
            } else if paged_room {
                true
            } else {
                let room;
                (locked, room) = self.room(locked, whole, evict).await?;
                room
            };
            if !room {
                if fill.is_some() {
                    return Ok(Self::head_result(location, &file, size));
                }
                if refetch {
                    return Err(Self::failure());
                }
                drop(locked);
                return self.pass_through(location, options, counters).await;
            }
            if !paged_room {
                // A partial that is left by a failed, cancelled or finished download
                // is removed with its download lock, under the host lock.
                reserved = Some(Self::reserve_download(&file, size)?);
            }
        }
        drop(locked);
        self.record(counters, Io::Request, 1);
        let download = self.target().get(location).await?;
        let metadata = download.meta.clone();
        // A pinned data file has the size its manifest states, as in pages.
        if expected.is_some_and(|size| size != metadata.size) {
            return Err(Self::failure());
        }
        let whole = metadata
            .size
            .saturating_add(nodes::nodes_len(metadata.size));
        if whole > self.shared.max_bytes {
            if !(self.ranged_class(location) && self.pages_fit(metadata.size)) {
                Self::remember_oversized(&self.shared.oversized, file);
            }
            if refetch {
                return Err(Self::failure());
            }
            return self.pass_through(location, options, counters).await;
        }
        let (mut output, nodes) = if let Some(reserved) = reserved {
            reserved
        } else {
            let locked = self.locked().await.map_err(|_| Self::failure())?;
            Self::remove_partial(&temporary).map_err(|_| Self::failure())?;
            Self::remove_partial(&temporary_nodes).map_err(|_| Self::failure())?;
            // The complete file supersedes any pages of the same object. Their
            // room counts as free only for a copy that fits once they are
            // gone; one without room leaves them to serve.
            let paged = |file: &std::path::Path| -> u64 {
                ["sparse", "map"]
                    .iter()
                    .filter_map(|extension| file.with_extension(extension).symlink_metadata().ok())
                    .map(|meta| meta.len())
                    .sum()
            };
            let held = paged(&file);
            let (mut locked, mut room) =
                self.room(locked, whole.saturating_sub(held), true).await?;
            // An eviction that took the pages themselves freed their room
            // for others: the copy needs it again.
            let left = paged(&file);
            if room && left < held {
                (locked, room) = self.room(locked, whole.saturating_sub(left), true).await?;
            }
            if !room {
                if refetch {
                    return Err(Self::failure());
                }
                drop(locked);
                return self.pass_through(location, options, counters).await;
            }
            self.remove_pages(&file).map_err(|_| Self::failure())?;
            Self::reserve_download(&file, metadata.size)?
        };
        let mut nodes = nodes::NodesWriter::new(nodes, metadata.size);
        let mut stream = download.into_stream();
        let mut written = 0u64;
        let mut batch = Vec::new();
        let mut batched = 0;
        loop {
            let chunk = stream.next().await.transpose()?;
            let ended = chunk.is_none();
            if let Some(chunk) = chunk {
                written = written
                    .checked_add(chunk.len() as u64)
                    .ok_or_else(Self::failure)?;
                if written > metadata.size {
                    return Err(Self::failure());
                }
                batched += chunk.len();
                batch.push(chunk);
            }
            if !batch.is_empty() && (ended || batched >= Self::WRITE_BATCH) {
                (output, nodes) = self
                    .write_chunks(output, nodes, std::mem::take(&mut batch))
                    .await?;
                self.record(counters, Io::Bytes, batched as u64);
                batched = 0;
            }
            if ended {
                break;
            }
        }
        if written != metadata.size {
            return Err(Self::failure());
        }
        #[cfg(test)]
        tests::pause("downloaded");
        let blob_written = CachedFile::of(&output.metadata().map_err(|_| Self::failure())?);
        let lock = self.shared.lock.clone().lock_owned().await;
        let host = self.host_lock().await.map_err(|_| Self::failure())?;
        let mirror = self.clone();
        let blob = file.clone();
        // Off the runtime, as the writes above; the locks go with it, so a
        // caller that gives up meanwhile does not release them before the
        // blob is published.
        let root = tokio::task::spawn_blocking(
            move || -> std::io::Result<Option<(String, CachedFile)>> {
                // Dropped in reverse: the host lock goes first, so a task of this
                // process that takes the in-process lock next finds it free.
                let _lock = lock;
                let _host = host;
                let (root, nodes) = nodes.finish()?;
                let nodes_written = CachedFile::of(&nodes.metadata()?);
                // A copy of other bytes than the publication names is not kept.
                if digest.as_ref().is_some_and(|digest| *digest != root) {
                    return Ok(None);
                }
                // Both files are recoverable: a restart removes an idle partial,
                // and nodes without their blob.
                #[cfg(test)]
                tests::pause("nodes");
                #[cfg(test)]
                mirror.shared.write_hold.wait(true);
                std::fs::rename(&temporary_nodes, blob.with_extension("nodes"))?;
                #[cfg(test)]
                tests::pause("renamed_nodes");
                std::fs::rename(&temporary, &blob)?;
                // Pages a concurrent read kept meanwhile are superseded too.
                mirror.remove_pages(&blob)?;
                #[cfg(test)]
                {
                    tests::pause("published");
                    if mirror.shared.unpublish_nodes.swap(false, Ordering::SeqCst) {
                        std::fs::remove_file(blob.with_extension("nodes"))?;
                    }
                    if mirror
                        .shared
                        .alter_published_nodes
                        .swap(false, Ordering::SeqCst)
                    {
                        let nodes = Self::private_file(&blob.with_extension("nodes"), false)?;
                        let mut first = [0];
                        nodes.read_exact_at(&mut first, 0)?;
                        nodes.write_all_at(&[first[0] ^ 1], 0)?;
                    }
                }
                Ok(Some((root, nodes_written)))
            },
        )
        .await
        .map_err(|_| Self::failure())?
        .map_err(|_| Self::failure())?;
        let Some((root, nodes_written)) = root else {
            Self::digest_mismatch(&file);
            return Err(Self::failure());
        };
        // Still under the download lock, so this open only filters too: nodes
        // removed since they were renamed fail this read, whose retry builds
        // them again with no lock held.
        let opened = self
            .open_blob(&file, Some(&root))
            .await
            .map_err(|_| Self::failure())?
            .ok_or_else(|| {
                #[cfg(test)]
                self.shared.published_misses.fetch_add(1, Ordering::SeqCst);
                Self::failure()
            })?;
        // Every byte of it was hashed up to the digest as it arrived.
        crate::sync::lock(&self.shared.refetch).remove(&file);
        // Only as written: a copy or nodes changed since are checked again.
        if let Some((blob_now, nodes_now)) = opened.fingerprints()
            && blob_now.same_bytes(&blob_written)
            && nodes_now.same_bytes(&nodes_written)
        {
            crate::sync::lock(&self.shared.checked_whole).insert(file, (blob_now, nodes_now));
        }
        self.blob_result(location, options, opened)
    }

    /// Logs, once per blob and process, a download whose bytes are not the
    /// ones its publication names.
    pub(super) fn digest_mismatch(file: &std::path::Path) {
        static LOGGED: std::sync::Mutex<std::collections::BTreeSet<PathBuf>> =
            std::sync::Mutex::new(std::collections::BTreeSet::new());
        if crate::sync::lock(&LOGGED).insert(file.to_owned()) {
            let name = file.file_name().unwrap_or_default().to_string_lossy();
            crate::telemetry::emit(format_args!(
                "telemetry event=mirror_digest_mismatch blob={name}"
            ));
        }
    }

    /// The partial file of a download of `size` bytes and the partial nodes
    /// it builds, both created at their full lengths, which reserves their
    /// room across all processes; the caller holds the global locks and the
    /// download lock.
    fn reserve_download(
        file: &std::path::Path,
        size: u64,
    ) -> Result<(std::fs::File, std::fs::File)> {
        let create = |path: PathBuf, len: u64| -> std::io::Result<std::fs::File> {
            let output = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
                .open(path)?;
            output.set_len(len)?;
            Ok(output)
        };
        let output = create(file.with_extension("partial"), size).map_err(|_| Self::failure())?;
        let nodes = create(file.with_extension("npartial"), nodes::nodes_len(size))
            .map_err(|_| Self::failure())?;
        Ok((output, nodes))
    }

    /// Bytes of a download written and hashed at once.
    const WRITE_BATCH: usize = 256 * 1024;

    /// Writes `chunks` to a download's partial file and its nodes, off the
    /// runtime: a write to a busy disk can take a second, which would hold up
    /// every other request of the runtime meanwhile.
    async fn write_chunks(
        &self,
        mut output: std::fs::File,
        mut nodes: nodes::NodesWriter,
        chunks: Vec<axum::body::Bytes>,
    ) -> Result<(std::fs::File, nodes::NodesWriter)> {
        #[cfg(test)]
        let hold = self.shared.write_hold.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<_> {
            #[cfg(test)]
            hold.wait(false);
            for chunk in &chunks {
                output.write_all(chunk)?;
                nodes.update(chunk)?;
            }
            Ok((output, nodes))
        })
        .await
        .map_err(|_| Self::failure())?
        .map_err(|_| Self::failure())
    }

    fn remember_oversized(
        oversized: &std::sync::Mutex<std::collections::BTreeSet<PathBuf>>,
        file: PathBuf,
    ) {
        let mut oversized = crate::sync::lock(oversized);
        // Bound derived metadata independently of the file and memory caches.
        if oversized.len() >= 4096 {
            oversized.clear();
        }
        oversized.insert(file);
    }
    /// Complete files and page files, counted against the byte budget at their
    /// apparent length.
    pub(super) fn counted(name: &str) -> bool {
        [".blob", ".nodes", ".sparse", ".map"]
            .iter()
            .any(|suffix| Self::cache_name(name, suffix))
    }

    // The caller holds global locks; active partial lengths reserve incoming bytes.
    //
    // Every change to the counted bytes (a partial's reservation, its rename, an
    // eviction, a sweep) happens under those same locks, in this or another
    // process, so a count taken here is exact. It is kept up to date from the
    // names the kernel reports changed, by any process, and the directory is
    // listed only when no report is at hand: on the first count, or after a
    // report was lost. Every counted file is made at its final length and
    // never grows in place (a `.blob` has the size of the object its name
    // addresses, a `.partial` is reserved at the full length of its download,
    // `.sparse` and `.map` at the lengths their pages need), so a name
    // reported unchanged keeps its size. Only the evicting path below scans
    // the directory and the leases, and not again while nothing it found has
    // changed.
    /// Whether `incoming` bytes fit, evicting unpinned files for them when
    /// `evict`, on the blocking pool under `locked`, which it hands back.
    pub(super) async fn room(
        &self,
        locked: Locked,
        incoming: u64,
        evict: bool,
    ) -> Result<(Locked, bool)> {
        let (locked, room) = self
            .under(locked, move |mirror| {
                if evict {
                    mirror.make_room(incoming)
                } else {
                    #[cfg(test)]
                    mirror.shared.walk_hold.wait(false);
                    Ok(mirror.used_bytes()?.saturating_add(incoming) <= mirror.shared.max_bytes)
                }
            })
            .await
            .map_err(|_| Self::failure())?;
        Ok((locked, room?))
    }
    pub(super) fn make_room(&self, incoming: u64) -> Result<bool> {
        if self.used_bytes()?.saturating_add(incoming) <= self.shared.max_bytes {
            return Ok(true);
        }
        if let Some(used) = crate::sync::lock(&self.shared.usage).full_scan() {
            self.shared.reported.set(used);
            return Ok(used.saturating_add(incoming) <= self.shared.max_bytes);
        }
        self.make_room_by_eviction(incoming)
    }

    /// Whether a small data file of `size` fits next to what the mirror
    /// holds, without evicting: a mirror at its budget, even with unpinned
    /// files of an older generation, reads it in pages, which may evict, and
    /// warming copies it later. One already read in pages stays in pages until
    /// warming replaces them, without a scan of the mirror. Population checks
    /// the room again.
    async fn whole_fits(&self, file: &std::path::Path, size: u64) -> Result<bool> {
        let whole = size.saturating_add(nodes::nodes_len(size));
        if whole > self.shared.max_bytes || file.with_extension("sparse").symlink_metadata().is_ok()
        {
            return Ok(false);
        }
        // `used_bytes` records sizes and removes dead partials: global locks.
        let locked = self.locked().await.map_err(|_| Self::failure())?;
        Ok(self.room(locked, whole, false).await?.1)
    }
    // Apparent bytes of every counted file (`.blob`, `.nodes`, `.partial`,
    // `.npartial`, `.sparse` and `.map`). A dead partial stays counted until the eviction path or a sweep
    // removes it, which only makes this count conservative.
    pub(super) fn used_bytes(&self) -> Result<u64> {
        watch::Usage::refresh(&self.shared.directory, &self.shared.usage);
        let (changed, mut sizes) = {
            let mut usage = crate::sync::lock(&self.shared.usage);
            (usage.begin_count(), std::mem::take(&mut usage.sizes))
        };
        let counted = match changed {
            Some(names) => names
                .iter()
                .try_for_each(|name| self.examine(name, &mut sizes)),
            None => self.list(&mut sizes),
        };
        let mut usage = crate::sync::lock(&self.shared.usage);
        usage.sizes = sizes;
        if counted.is_err() {
            usage.count_failed();
        }
        counted?;
        let used = usage.sizes.values().map(|&(_, size)| size).sum();
        self.shared.reported.set(used);
        Ok(used)
    }
    /// Brings the size of `name`, reported changed, up to date: a dead
    /// partial is removed, as a listing removes it.
    fn examine(&self, name: &str, sizes: &mut BTreeMap<String, (u64, u64)>) -> Result<()> {
        #[cfg(test)]
        self.shared.room_probes.stats.fetch_add(1, Ordering::SeqCst);
        let path = self.shared.directory.join(name);
        let meta = match path.symlink_metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                sizes.remove(name);
                return Ok(());
            }
            Err(_) => return Err(Self::failure()),
        };
        if !Self::owned_private_file(&meta) {
            return Err(Self::failure());
        }
        if Self::partial_name(name) {
            let lock = Self::private_file(&path.with_extension("download"), true)
                .map_err(|_| Self::failure())?;
            match lock.try_lock() {
                Ok(()) => {
                    Self::remove_partial(&path).map_err(|_| Self::failure())?;
                    Self::remove_partial(&path.with_extension("download"))
                        .map_err(|_| Self::failure())?;
                    sizes.remove(name);
                    return Ok(());
                }
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(_) => return Err(Self::failure()),
            }
        }
        // Its inode may be one a removed file had: its length is read again.
        sizes.insert(name.to_owned(), (meta.ino(), meta.len()));
        Ok(())
    }
    // Lists every counted file, statting only those not seen before under the
    // same name and inode.
    fn list(&self, known: &mut BTreeMap<String, (u64, u64)>) -> Result<()> {
        #[cfg(test)]
        self.shared
            .room_probes
            .listings
            .fetch_add(1, Ordering::SeqCst);
        let mut seen = BTreeMap::new();
        for entry in std::fs::read_dir(&self.shared.directory).map_err(|_| Self::failure())? {
            let entry = entry.map_err(|_| Self::failure())?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let partial = Self::partial_name(&name);
            if !partial && !Self::counted(&name) {
                continue;
            }
            let inode = std::os::unix::fs::DirEntryExt::ino(&entry);
            if let Some(&(known_inode, size)) = known.get(&name)
                && known_inode == inode
            {
                seen.insert(name, (inode, size));
                continue;
            }
            #[cfg(test)]
            self.shared.room_probes.stats.fetch_add(1, Ordering::SeqCst);
            let path = entry.path();
            if partial {
                let lock = Self::private_file(&path.with_extension("download"), true)
                    .map_err(|_| Self::failure())?;
                match lock.try_lock() {
                    Ok(()) => {
                        Self::remove_partial(&path).map_err(|_| Self::failure())?;
                        Self::remove_partial(&path.with_extension("download"))
                            .map_err(|_| Self::failure())?;
                        continue;
                    }
                    Err(std::fs::TryLockError::WouldBlock) => {}
                    Err(_) => return Err(Self::failure()),
                }
            }
            // A partial that a cancelled download removed is not there to count.
            let meta = match path.symlink_metadata() {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(Self::failure()),
            };
            if !Self::owned_private_file(&meta) {
                return Err(Self::failure());
            }
            seen.insert(name, (inode, meta.len()));
        }
        *known = seen;
        Ok(())
    }

    // The exact accounting: idle partials are removed, unpinned blobs are
    // evicted oldest first until the incoming bytes fit.
    fn make_room_by_eviction(&self, incoming: u64) -> Result<bool> {
        #[cfg(test)]
        self.shared.room_probes.scans.fetch_add(1, Ordering::SeqCst);
        #[cfg(test)]
        self.shared.walk_hold.wait(false);
        let (pinned_files, mut held) = self.live_leases().map_err(|_| Self::failure())?;
        let mut entries = Vec::new();
        let mut used = 0;
        for entry in std::fs::read_dir(&self.shared.directory).map_err(|_| Self::failure())? {
            let entry = entry.map_err(|_| Self::failure())?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if Self::partial_name(&name) {
                let path = entry.path();
                let lock = Self::private_file(&path.with_extension("download"), true)
                    .map_err(|_| Self::failure())?;
                match lock.try_lock() {
                    Ok(()) => {
                        Self::remove_partial(&path).map_err(|_| Self::failure())?;
                        Self::remove_partial(&path.with_extension("download"))
                            .map_err(|_| Self::failure())?;
                    }
                    Err(std::fs::TryLockError::WouldBlock) => {
                        held.push(path.with_extension("download"));
                        let metadata = match path.symlink_metadata() {
                            Ok(metadata) => metadata,
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(_) => return Err(Self::failure()),
                        };
                        if !Self::owned_private_file(&metadata) {
                            return Err(Self::failure());
                        }
                        used += metadata.len();
                    }
                    Err(_) => return Err(Self::failure()),
                }
                continue;
            }
            if !Self::counted(&name) {
                continue;
            }
            let meta = match entry.path().symlink_metadata() {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(Self::failure()),
            };
            if !Self::owned_private_file(&meta) {
                return Err(Self::failure());
            }
            used += meta.len();
            // A map is evicted with its sparse file and nodes with their
            // blob; either alone if the other is not there.
            if Self::cache_name(&name, ".map") && entry.path().with_extension("sparse").exists() {
                continue;
            }
            if Self::cache_name(&name, ".nodes") && entry.path().with_extension("blob").exists() {
                continue;
            }
            entries.push((
                meta.modified().map_err(|_| Self::failure())?,
                entry.path(),
                meta.len(),
            ));
        }
        entries.sort_by_key(|entry| entry.0);
        for (_, path, size) in entries {
            if used + incoming <= self.shared.max_bytes {
                break;
            }
            let blob = path.with_extension("blob");
            // Nodes without their blob serve nothing, pinned or not.
            if path.extension().is_some_and(|e| e == "nodes") {
                std::fs::remove_file(&path).map_err(|_| Self::failure())?;
                crate::metrics::add(&crate::metrics::MIRROR_EVICTIONS, &[], 1);
                used = used.saturating_sub(size);
                continue;
            }
            let pinned = blob
                .file_name()
                .is_some_and(|name| pinned_files.contains(&name.to_string_lossy().to_string()));
            if pinned {
                continue;
            }
            if path.extension().is_some_and(|e| e != "blob") {
                let held: u64 = ["sparse", "map"]
                    .iter()
                    .filter_map(|e| blob.with_extension(e).symlink_metadata().ok())
                    .map(|meta| meta.len())
                    .sum();
                self.remove_pages(&blob).map_err(|_| Self::failure())?;
                crate::metrics::add(&crate::metrics::MIRROR_EVICTIONS, &[], 1);
                used = used.saturating_sub(held);
                continue;
            }
            let nodes = path.with_extension("nodes");
            let nodes_size = nodes.symlink_metadata().map_or(0, |meta| meta.len());
            Self::remove_partial(&nodes).map_err(|_| Self::failure())?;
            std::fs::remove_file(path).map_err(|_| Self::failure())?;
            crate::metrics::add(&crate::metrics::MIRROR_EVICTIONS, &[], 1);
            used = used.saturating_sub(size + nodes_size);
        }
        self.shared.reported.set(used);
        let fits = used + incoming <= self.shared.max_bytes;
        if !fits {
            // Every unpinned file is gone. Its own removals taken in, the
            // scan stands until something it found changes.
            watch::Usage::refresh(&self.shared.directory, &self.shared.usage);
            crate::sync::lock(&self.shared.usage).record_full(used, held);
        }
        Ok(fits)
    }
}

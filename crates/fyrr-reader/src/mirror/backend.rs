use super::*;
use axum::body::Bytes;
use std::os::unix::fs::FileExt;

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
        self.get_immutable(location, options, None).await
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<Bytes>> {
        self.get_immutable_ranges(location, ranges).await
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
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let counters = self.counters.read().expect("counter scope lock").clone();
        self.record(&counters, Io::Request, 1);
        self.target().list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.record_listing();
        self.target().list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(Self::readonly())
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> Result<()> {
        Err(Self::readonly())
    }
}

/// A whole fill of a pinned file: its manifest size and digest, and whether
/// room may be made by evicting unpinned files.
#[derive(Clone)]
pub(super) struct Fill {
    expected: Expected,
    evict: bool,
}

/// How to serve a range after the local copy missed.
enum ColdRead {
    Whole,
    Pages(u64),
    Direct,
}

impl MirrorStore {
    /// A complete copy whose length or page-tree digest is not what the pinned
    /// manifest (or an explicit fill) states.
    fn stale_blob(
        metadata: &std::fs::Metadata,
        verified_digest: &str,
        expected: Option<&Expected>,
    ) -> bool {
        expected.is_some_and(|expected| {
            expected.size != metadata.len() || expected.digest != verified_digest
        })
    }
    /// Removes a complete copy and its checksum; the caller holds the global locks.
    fn discard_blob(&self, file: &std::path::Path) -> Result<()> {
        Self::remove_partial(&file.with_extension("checksum")).map_err(|_| Self::failure())?;
        Self::remove_partial(&file.with_extension("proof")).map_err(|_| Self::failure())?;
        self.shared
            .verified
            .write()
            .expect("verified lock")
            .remove(file);
        let removed = Self::remove_partial(file).map_err(|_| Self::failure());
        OpenBlobs::shared().evict(file);
        removed
    }
    /// Open a verified copy matching `expected` when given (`None` skips the
    /// manifest check). Missing, unverified and stale copies are misses.
    async fn current_blob(
        &self,
        file: &std::path::Path,
        expected: Option<&Expected>,
    ) -> Result<Option<(Arc<std::fs::File>, std::fs::Metadata)>> {
        while let Some((opened, metadata, verified_digest)) = self
            .open_verified_blob(file)
            .await
            .map_err(|_| Self::failure())?
        {
            if !Self::stale_blob(&metadata, &verified_digest, expected) {
                return Ok(Some((opened, metadata)));
            }
            // Drop any cached descriptor so only `opened` retains the stale
            // inode while waiting for the locks.
            OpenBlobs::shared().evict(file);
            // Keep the stale inode open until both locks are held. If another
            // reader replaced it, check the replacement on the next iteration.
            let _lock = self.shared.lock.lock().await;
            let _host = self.host_lock().await.map_err(|_| Self::failure())?;
            if file
                .symlink_metadata()
                .is_ok_and(|now| now.ino() == metadata.ino())
            {
                self.discard_blob(file)?;
                break;
            }
            drop(opened);
        }
        Ok(None)
    }
    /// Only pinned objects of a pageable class have a known `paged_size`.
    async fn cold_route(
        &self,
        file: &std::path::Path,
        paged_size: Option<u64>,
    ) -> Result<ColdRead> {
        let Some(size) = paged_size else {
            return Ok(ColdRead::Whole);
        };
        // Replace a complete but unverified file in full.
        if file.symlink_metadata().is_ok()
            || (size <= self.shared.whole_bytes && self.whole_fits(file, size).await?)
        {
            return Ok(ColdRead::Whole);
        }
        if size > self.shared.max_bytes {
            Self::remember_oversized(&self.shared.oversized, file.to_path_buf());
            return Ok(ColdRead::Direct);
        }
        // The extra page map can put an otherwise fitting file over budget.
        Ok(if self.pages_fit(size) {
            ColdRead::Pages(size)
        } else {
            ColdRead::Whole
        })
    }
    async fn pass_through_range(
        &self,
        location: &Path,
        range: std::ops::Range<u64>,
        counters: &IoCounters,
    ) -> Result<Bytes> {
        self.pass_through(
            location,
            GetOptions {
                range: Some(range.into()),
                ..Default::default()
            },
            counters,
        )
        .await?
        .bytes()
        .await
    }
    /// Reads multiple validated ranges from one open blob in a single
    /// blocking pass, collapsing contiguous or overlapping ranges. A blob
    /// without a proof has already been verified in full.
    pub(super) fn read_blob_ranges(
        file: &std::fs::File,
        ranges: &[std::ops::Range<u64>],
        proof: Option<&proof::Proof>,
    ) -> Result<Vec<Bytes>> {
        let mut sorted: Vec<std::ops::Range<u64>> = ranges.to_vec();
        sorted.sort_unstable_by_key(|r| r.start);
        let mut merged: Vec<std::ops::Range<u64>> = Vec::with_capacity(sorted.len());
        for r in sorted {
            match merged.last_mut() {
                Some(last) if r.start <= last.end => {
                    last.end = last.end.max(r.end);
                }
                _ => merged.push(r),
            }
        }
        let mut fetched = Vec::with_capacity(merged.len());
        for span in &merged {
            if let Some(proof) = proof {
                fetched.push(proof.read(file, span).ok_or_else(Self::failure)?);
                continue;
            }
            let len = usize::try_from(span.end.saturating_sub(span.start))
                .map_err(|_| Self::failure())?;
            let mut buf = vec![0; len];
            file.read_exact_at(&mut buf, span.start)
                .map_err(|_| Self::failure())?;
            fetched.push(Bytes::from(buf));
        }
        ranges
            .iter()
            .map(|r| {
                let idx = merged
                    .partition_point(|span| span.start <= r.start)
                    .checked_sub(1)
                    .ok_or_else(Self::failure)?;
                let base = merged[idx].start;
                let from =
                    usize::try_from(r.start.saturating_sub(base)).map_err(|_| Self::failure())?;
                let to =
                    usize::try_from(r.end.saturating_sub(base)).map_err(|_| Self::failure())?;
                Ok(fetched[idx].slice(from..to))
            })
            .collect()
    }
    /// Answers `get_ranges` respecting [`range::COALESCE_GAP`] (64 KiB) rather
    /// than `object_store`'s 1 MiB default, serving warm blobs and paged files
    /// in a single open/`spawn_blocking` pass while preserving output order.
    async fn get_immutable_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let counters = self.counters.read().expect("counter scope lock").clone();
        let direct = || {
            object_store::coalesce_ranges(
                ranges,
                |range| self.pass_through_range(location, range, &counters),
                object_store::OBJECT_STORE_COALESCE_DEFAULT,
            )
        };
        if !self.immutable(location) {
            return direct().await;
        }
        if self.absent_version_manifest(location.as_ref()) {
            return Err(Error::NotFound {
                path: location.to_string(),
                source: "not a version manifest of the publication".into(),
            });
        }
        let Some(blob) = self.resolve_blob(&self.prefix, location.as_ref()) else {
            return direct().await;
        };
        let file = &blob.path;
        let expected = blob.expected.as_ref();
        let stated = expected.map(|e| e.size);
        if let Some(size) = stated {
            for r in ranges {
                if r.start == r.end {
                    if r.start > size {
                        return Err(Error::Generic {
                            store: "fyrr immutable mirror",
                            source: "the range reaches past the end of the object".into(),
                        });
                    }
                } else {
                    Self::within(&GetRange::Bounded(r.clone()), size)?;
                }
            }
        }
        if ranges.iter().any(|r| r.start == r.end) {
            let mut out = vec![Bytes::new(); ranges.len()];
            let (positions, non_empty): (Vec<usize>, Vec<std::ops::Range<u64>>) = ranges
                .iter()
                .enumerate()
                .filter(|(_, r)| r.start != r.end)
                .map(|(i, r)| (i, r.clone()))
                .unzip();
            if non_empty.is_empty() {
                if let Some(expected) = expected
                    && expected.size == 0
                    && expected.digest != fyrr_core::pages::digest(b"")
                {
                    Self::digest_mismatch(blob.name());
                    return Err(Self::failure());
                }
                return Ok(out);
            }
            let fetched = Box::pin(self.get_immutable_ranges(location, &non_empty)).await?;
            for (pos, bytes) in positions.into_iter().zip(fetched) {
                out[pos] = bytes;
            }
            return Ok(out);
        }
        let coalesce = |gap| {
            object_store::coalesce_ranges(ranges, |range| self.get_range(location, range), gap)
        };
        if self.oversized(file) {
            return coalesce(object_store::OBJECT_STORE_COALESCE_DEFAULT).await;
        }
        if let Some((_, bytes)) = self.proved_ranges(file, expected, ranges).await {
            self.record(&counters, Io::Hit, 1);
            return Ok(bytes);
        }
        if let Some((opened, metadata)) = self.current_blob(blob.whole(), expected).await? {
            let resolved: Vec<std::ops::Range<u64>> = ranges
                .iter()
                .map(|r| {
                    GetRange::Bounded(r.clone())
                        .as_range(metadata.len())
                        .map_err(|source| Error::Generic {
                            store: "fyrr immutable mirror",
                            source: Box::new(source),
                        })
                })
                .collect::<Result<_>>()?;
            let total: u64 = resolved.iter().fold(0u64, |acc, r| {
                acc.saturating_add(r.end.saturating_sub(r.start))
            });
            let inline = if total <= Self::INLINE_READ_LIMIT {
                resolved
                    .iter()
                    .map(|r| {
                        let size = usize::try_from(r.end.saturating_sub(r.start)).ok()?;
                        if size == 0 {
                            Some(axum::body::Bytes::new())
                        } else {
                            Self::try_read_nowait(&opened, r.start, size)
                        }
                    })
                    .collect::<Option<Vec<_>>>()
            } else {
                None
            };
            let result = match inline {
                Some(bytes) => bytes,
                None => tokio::task::spawn_blocking(move || {
                    Self::read_blob_ranges(&opened, &resolved, None)
                })
                .await
                .map_err(|_| Self::failure())??,
            };
            self.record(&counters, Io::Hit, 1);
            return Ok(result);
        }
        let size = stated.filter(|_| self.ranged_class(location));
        match self.cold_route(file, size).await? {
            ColdRead::Direct => coalesce(object_store::OBJECT_STORE_COALESCE_DEFAULT).await,
            ColdRead::Whole => coalesce(range::COALESCE_GAP).await,
            ColdRead::Pages(size) => {
                self.read_pages_ranges(location, ranges, size, file, &counters)
                    .await
            }
        }
    }
    /// Count one logical listing, including when S3 takes several pages.
    pub(crate) fn record_listing(&self) {
        let counters = self.counters.read().expect("counter scope lock").clone();
        self.record(&counters, Io::Request, 1);
    }
    /// This mirror reading through `original` under the Lance `store_prefix`.
    pub(super) fn wrapped(&self, store_prefix: &str, original: Arc<dyn ObjectStore>) -> Self {
        let mut store = self.clone();
        store.target = Some(original);
        store.prefix = store_prefix.into();
        store
    }
    /// Fills the complete file of `location`: a verified copy matching `size`
    /// and `digest` answers at once, otherwise the whole object is downloaded
    /// and checked against both before publishing. An object that cannot be
    /// kept is answered by a head rather than a download nobody reads.
    /// `size` and `digest` are what the pinned manifest states: the room for it
    /// is reserved before the request, evicting unpinned files only if `evict`,
    /// an object of another size is refused before any byte is kept, and one of
    /// another digest is refused before `.blob` is published. Without room the
    /// answer is the manifest's head, no request having been made.
    pub(super) async fn fill(
        &self,
        location: &Path,
        size: u64,
        digest: &str,
        evict: bool,
    ) -> Result<GetResult> {
        let options = GetOptions {
            head: true,
            ..Default::default()
        };
        self.get_immutable(
            location,
            options,
            Some(Fill {
                expected: Expected {
                    size,
                    digest: digest.to_owned(),
                },
                evict,
            }),
        )
        .await
    }
    /// A read through the mirror, by any path, and its one exit: of a file
    /// whose pinned manifest states its size and digest, it serves those bytes
    /// or fails. A range must lie within that size (one past it is refused, not
    /// clipped), the answer must state that size and the requested range, a
    /// streamed body must end at exactly the requested length, and a whole-file
    /// streamed body (such as a pass-through when the mirror has no room) must
    /// match the manifest's page-tree digest.
    async fn get_immutable(
        &self,
        location: &Path,
        options: GetOptions,
        fill: Option<Fill>,
    ) -> Result<GetResult> {
        let resolved = self.resolve_blob(&self.prefix, location.as_ref());
        let blob = resolved.as_deref();
        let Some(
            key @ Blob {
                expected: Some(expected),
                ..
            },
        ) = blob
        else {
            return Ok(self.answer(location, blob, options, fill).await?.0);
        };
        let range = match &options.range {
            Some(range) => Self::within(range, expected.size)?,
            None => 0..expected.size,
        };
        let head = options.head;
        let (result, verified) = self.answer(location, blob, options, fill).await?;
        let whole_digest = (!head && !verified && range == (0..expected.size))
            .then(|| (key.name().to_owned(), expected.digest.clone()));
        Self::exact(result, expected.size, range, head, whole_digest)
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
    /// `range`. Unverified whole-file pass-through answers (both streamed and
    /// local file payloads) are streamed through off-runtime page-tree digest
    /// verification against `whole_digest`, refusing the final chunk on
    /// mismatch so callers reading `length` bytes never finish without seeing
    /// the error and in-place overwrites after `get()` are still caught
    /// (earlier chunks of a multi-chunk stream may still stream before the
    /// final chunk arrives). Mirror blobs and paged whole-file reads are
    /// already verified before reaching here.
    fn exact(
        mut result: GetResult,
        size: u64,
        range: std::ops::Range<u64>,
        head: bool,
        whole_digest: Option<(String, String)>,
    ) -> Result<GetResult> {
        enum HashStep {
            More(fyrr_core::pages::Table),
            Done(String),
        }
        if result.meta.size != size || (!head && result.range != range) {
            return Err(Self::failure());
        }
        if head {
            return Ok(result);
        }
        if matches!(result.payload, GetResultPayload::File(..)) {
            let Some((blob, expected)) = whole_digest else {
                return Ok(result);
            };
            let GetResultPayload::File(file, _) = std::mem::replace(
                &mut result.payload,
                GetResultPayload::Stream(futures::stream::empty().boxed()),
            ) else {
                unreachable!("a file payload was matched");
            };
            let exact = futures::stream::unfold(
                Some((file, 0_u64, Some(fyrr_core::pages::Table::new()))),
                move |state| {
                    let blob = blob.clone();
                    let expected = expected.clone();
                    async move {
                        let (file, offset, mut table) = state?;
                        if offset >= size {
                            if let Some(table) = table
                                && table.finish() != expected
                            {
                                Self::digest_mismatch(&blob);
                                return Some((Err(Self::failure()), None));
                            }
                            return None;
                        }
                        let mut table = table.take()?;
                        let want =
                            usize::try_from((size - offset).min(64 * 1024)).unwrap_or(64 * 1024);
                        let Ok(step) = tokio::task::spawn_blocking(move || {
                            let mut buf = vec![0_u8; want];
                            let count = loop {
                                match file.read_at(&mut buf, offset) {
                                    Ok(count) => break count,
                                    Err(error)
                                        if error.kind() == std::io::ErrorKind::Interrupted =>
                                    {
                                        continue;
                                    }
                                    Err(error) => return Err(error),
                                }
                            };
                            if count == 0 {
                                return Ok(None);
                            }
                            buf.truncate(count);
                            table.update(&buf);
                            let next = offset.saturating_add(count as u64);
                            let step = if next == size {
                                let mut extra = [0_u8; 1];
                                let trailing = loop {
                                    match file.read_at(&mut extra, size) {
                                        Ok(n) => break n,
                                        Err(error)
                                            if error.kind() == std::io::ErrorKind::Interrupted =>
                                        {
                                            continue;
                                        }
                                        Err(error) => return Err(error),
                                    }
                                };
                                if trailing != 0 {
                                    return Ok(None);
                                }
                                HashStep::Done(table.finish())
                            } else {
                                HashStep::More(table)
                            };
                            Ok(Some((file, next, Bytes::from(buf), step)))
                        })
                        .await
                        else {
                            return Some((Err(Self::failure()), None));
                        };
                        match step {
                            Ok(Some((file, next, chunk, HashStep::Done(computed)))) => {
                                if computed != expected {
                                    Self::digest_mismatch(&blob);
                                    return Some((Err(Self::failure()), None));
                                }
                                Some((Ok(chunk), Some((file, next, None))))
                            }
                            Ok(Some((file, next, chunk, HashStep::More(table)))) => {
                                Some((Ok(chunk), Some((file, next, Some(table)))))
                            }
                            _ => Some((Err(Self::failure()), None)),
                        }
                    }
                },
            );
            result.payload = GetResultPayload::Stream(exact.fuse().boxed());
            return Ok(result);
        }
        let GetResultPayload::Stream(body) = std::mem::replace(
            &mut result.payload,
            GetResultPayload::Stream(futures::stream::empty().boxed()),
        ) else {
            unreachable!("a streamed payload was matched");
        };
        let length = range.end - range.start;
        let table =
            whole_digest.map(|(blob, expected)| (blob, expected, fyrr_core::pages::Table::new()));
        let exact = futures::stream::unfold(Some((body, 0_u64, table)), move |state| async move {
            let (mut body, seen, mut table) = state?;
            match body.next().await {
                Some(Ok(chunk)) => {
                    let seen = seen.saturating_add(chunk.len() as u64);
                    if seen > length {
                        Some((Err(Self::failure()), None))
                    } else if let Some((blob, expected, mut table)) = table.take() {
                        let complete = seen == length;
                        let hashed = chunk.clone();
                        let Ok(step) = tokio::task::spawn_blocking(move || {
                            table.update(&hashed);
                            if complete {
                                HashStep::Done(table.finish())
                            } else {
                                HashStep::More(table)
                            }
                        })
                        .await
                        else {
                            return Some((Err(Self::failure()), None));
                        };
                        match step {
                            HashStep::Done(computed) => {
                                if computed != expected {
                                    Self::digest_mismatch(&blob);
                                    return Some((Err(Self::failure()), None));
                                }
                                Some((Ok(chunk), Some((body, seen, None))))
                            }
                            HashStep::More(table) => {
                                Some((Ok(chunk), Some((body, seen, Some((blob, expected, table))))))
                            }
                        }
                    } else {
                        Some((Ok(chunk), Some((body, seen, None))))
                    }
                }
                Some(Err(error)) => Some((Err(error), None)),
                None if seen != length => Some((Err(Self::failure()), None)),
                None => {
                    if let Some((blob, expected, table)) = table
                        && table.finish() != expected
                    {
                        Self::digest_mismatch(&blob);
                        return Some((Err(Self::failure()), None));
                    }
                    None
                }
            }
        });
        result.payload = GetResultPayload::Stream(exact.fuse().boxed());
        Ok(result)
    }
    /// Serve a read and report whether it was verified. A fill always needs
    /// the complete file. Other reads may use a manifest head or pages.
    async fn answer(
        &self,
        location: &Path,
        blob: Option<&Blob>,
        options: GetOptions,
        fill: Option<Fill>,
    ) -> Result<(GetResult, bool)> {
        let counters = self.counters.read().expect("counter scope lock").clone();
        if !self.immutable(location)
            || options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_modified_since.is_some()
            || options.if_unmodified_since.is_some()
            || options.version.is_some()
        {
            return Ok((
                self.pass_through(location, options, &counters).await?,
                false,
            ));
        }
        if self.absent_version_manifest(location.as_ref()) {
            return Err(Error::NotFound {
                path: location.to_string(),
                source: "not a version manifest of the publication".into(),
            });
        }
        let Some(blob) = blob else {
            return Ok((
                self.pass_through(location, options, &counters).await?,
                false,
            ));
        };
        let file = &blob.path;
        let stated = blob.expected.as_ref();
        let size = stated
            .map(|e| e.size)
            .filter(|_| fill.is_none() && self.ranged_class(location));
        if let Some(size) = size
            && options.head
        {
            return Ok((Self::head_result(location, file, size), true));
        }
        // A fill is answered without a request instead.
        if self.oversized(file) && fill.is_none() {
            return Ok((
                self.pass_through(location, options, &counters).await?,
                false,
            ));
        }
        if let (Some(size), Some(range)) = (size, &options.range)
            && let Ok(range) = range.as_range(size)
            && range != (0..size)
            && let Some((metadata, bytes)) = self
                .proved_ranges(file, stated, std::slice::from_ref(&range))
                .await
        {
            let result = GetResult {
                meta: Self::blob_meta(location, &metadata)?,
                range,
                payload: GetResultPayload::Stream(
                    futures::stream::iter(bytes.into_iter().map(Ok)).boxed(),
                ),
                attributes: Default::default(),
                extensions: Default::default(),
            };
            self.record(&counters, Io::Hit, 1);
            return Ok((result, true));
        }
        let expected = fill.as_ref().map(|f| &f.expected).or(stated);
        let whole = blob.whole();
        if let Some((opened, metadata)) = self.current_blob(whole, expected).await? {
            let result = Self::blob_result(location, options, opened, metadata)?;
            self.record(&counters, Io::Hit, 1);
            return Ok((result, true));
        }
        if let Some(range) = &options.range {
            match self.cold_route(file, size).await? {
                ColdRead::Direct => {
                    return Ok((
                        self.pass_through(location, options, &counters).await?,
                        false,
                    ));
                }
                ColdRead::Pages(size) => {
                    let range = range.as_range(size).map_err(|source| Error::Generic {
                        store: "fyrr immutable mirror",
                        source: Box::new(source),
                    })?;
                    return Ok((
                        self.read_pages(location, range, size, file, &counters)
                            .await?,
                        true,
                    ));
                }
                ColdRead::Whole => {}
            }
        }
        let file = whole.clone();
        let object = self
            .download_lock(&file)
            .await
            .map_err(|_| Self::failure())?;
        // Every pinned file has the size and digest its manifest states, of any
        // class: one of another size is refused before any byte is kept, and
        // one of another digest before `.blob` is published.
        let stated = stated.cloned();
        let result = self
            .populate(location, options, &counters, file, stated, fill)
            .await;
        object.finish().await.map_err(|_| Self::failure())?;
        let (answer, verified, writeback) = result?;
        if let Some(output) = writeback {
            // Keep the warm slot until the disk catches up, so a large fill
            // cannot leave gigabytes of dirty pages behind at warm_ready.
            // The verified blob is already readable and both locks are free.
            #[cfg(test)]
            let hold = self.shared.test.writeback.clone();
            tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                hold.wait_for_release()?;
                output.sync_data()
            })
            .await
            .map_err(|_| Self::failure())?
            .map_err(|_| Self::failure())?;
        }
        Ok((answer, verified))
    }

    // The caller retains a per-object flock through every population outcome.
    async fn populate(
        &self,
        location: &Path,
        options: GetOptions,
        counters: &IoCounters,
        file: PathBuf,
        stated: Option<Expected>,
        fill: Option<Fill>,
    ) -> Result<(GetResult, bool, Option<std::fs::File>)> {
        // A fill states the size and digest of the publication it warms;
        // otherwise the pinned manifest does.
        let expected = fill.as_ref().map(|f| &f.expected).or(stated.as_ref());
        let expected_size = expected.map(|e| e.size);
        let temporary = file.with_extension("partial");
        let mut locked = self.locked().await.map_err(|_| Self::failure())?;
        if let Some((opened, metadata, verified_digest)) = self
            .open_verified_blob(&file)
            .await
            .map_err(|_| Self::failure())?
        {
            if !Self::stale_blob(&metadata, &verified_digest, expected) {
                drop(locked);
                let result = Self::blob_result(location, options, opened, metadata)?;
                self.record(counters, Io::Hit, 1);
                return Ok((result, true, None));
            }
            drop(opened);
            self.discard_blob(&file)?;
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
        // for a body nobody keeps.
        let mut reserved = None;
        // A read or an evicting fill of an object whose pages hold at least
        // its size reserves nothing before its request: after valid headers
        // it replaces the pages and makes room below, as main does, so a
        // request that fails leaves them to serve. A fill that may not evict
        // counts them, as main does, and without room answers from the head.
        if let Some(size) = expected_size {
            let evict = fill.as_ref().is_none_or(|fill| fill.evict);
            // Pages are sparse: what they hold of the disk may be far less than
            // the file needs, so the disk must have room beside them.
            let paged_room = evict && Self::paged(&file, size) && self.disk_fits(size);
            let room = if size > self.shared.max_bytes {
                Self::remember_oversized(&self.shared.oversized, file.clone());
                false
            } else if paged_room {
                true
            } else {
                // A partial that is left by a failed, cancelled or finished download
                // is removed with its download lock, under the host lock.
                (locked, reserved) = self.reserve(locked, &temporary, size, evict, false).await?;
                reserved.is_some()
            };
            if !room {
                if fill.is_some() {
                    return Ok((Self::head_result(location, &file, size), true, None));
                }
                drop(locked);
                return Ok((
                    self.pass_through(location, options, counters).await?,
                    false,
                    None,
                ));
            }
        }
        drop(locked);
        self.record(counters, Io::Request, 1);
        let download = self.target().get(location).await?;
        let metadata = download.meta.clone();
        // A pinned data file has the size its manifest states, as in pages.
        if expected_size.is_some_and(|size| size != metadata.size) {
            return Err(Self::failure());
        }
        if metadata.size > self.shared.max_bytes {
            Self::remember_oversized(&self.shared.oversized, file);
            return Ok((
                self.pass_through(location, options, counters).await?,
                false,
                None,
            ));
        }
        let mut output = if let Some(reserved) = reserved {
            reserved
        } else {
            let locked = self.locked().await.map_err(|_| Self::failure())?;
            // The complete file supersedes any pages of the same object, which
            // serve on if it finds no room.
            let (locked, reserved) = self
                .reserve(locked, &temporary, metadata.size, true, true)
                .await?;
            drop(locked);
            let Some(output) = reserved else {
                if fill.is_some() {
                    let head = Self::head_result(location, &file, metadata.size);
                    return Ok((head, true, None));
                }
                return Ok((
                    self.pass_through(location, options, counters).await?,
                    false,
                    None,
                ));
            };
            output
        };
        let mut stream = download.into_stream();
        let mut hash = proof::Hash::new(metadata.size, || expected.is_some());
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
            // The last bytes wait for the end of the body: the read timeout of
            // the client runs on while they are written, and a slow write would
            // fail a complete download.
            if !batch.is_empty()
                && (ended || (batched >= Self::WRITE_BATCH && written < metadata.size))
            {
                (output, hash) = self
                    .write_chunks(output, hash, std::mem::take(&mut batch))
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
        let (computed_digest, parts) = hash.table.finish_sidecar();
        if expected.is_some_and(|expected| expected.digest != computed_digest) {
            if let Some(name) = file.file_name().and_then(|name| name.to_str()) {
                Self::digest_mismatch(name);
            }
            drop(output);
            return Err(Self::failure());
        }
        #[cfg(test)]
        tests::pause("downloaded");
        let locked = self.locked().await.map_err(|_| Self::failure())?;
        let mirror = self.clone();
        let blob = file.clone();
        // Off the runtime, as the writes above; the locks go with it, so a
        // caller that gives up meanwhile does not release them before the
        // blob is published.
        let output = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
            let _budget = hash.budget;
            let checksum = blob.with_extension("checksum");
            // Readers never trust a checksum until it matches the complete immutable blob.
            let mut proof = Self::private_file(&checksum, true)?;
            proof.set_len(0)?;
            proof.rewind()?;
            write!(proof, "{computed_digest}")?;
            // Both files are recoverable. Restart verifies their size and checksum.
            #[cfg(test)]
            tests::pause("proof");
            #[cfg(test)]
            mirror.shared.test.write_hold.wait(true);
            std::fs::rename(&temporary, &blob)?;
            OpenBlobs::shared().evict(&blob);
            // Pages a concurrent read kept meanwhile are superseded too.
            mirror.remove_pages(&blob)?;
            #[cfg(test)]
            tests::pause("published");
            let fingerprint = CachedFile::of(&output.metadata()?);
            mirror
                .shared
                .verified
                .write()
                .expect("verified lock")
                .insert(blob.clone(), (fingerprint.clone(), computed_digest.into()));
            if let Some(parts) = parts {
                mirror.save_proof(&blob, parts, Some(locked), &fingerprint);
            }
            Ok(output)
        })
        .await
        .map_err(|_| Self::failure())?
        .map_err(|_| Self::failure())?;
        let (opened, metadata, verified_digest) = self
            .open_verified_blob(&file)
            .await
            .map_err(|_| Self::failure())?
            .ok_or_else(Self::failure)?;
        if Self::stale_blob(&metadata, &verified_digest, expected) {
            return Err(Self::failure());
        }
        // Only a new large background download needs pacing. Request-time
        // fills (including authorization) never wait for writeback.
        let writeback =
            (fill.is_some_and(|f| f.evict) && metadata.len() >= 1 << 20).then_some(output);
        Ok((
            Self::blob_result(location, options, opened, metadata)?,
            true,
            writeback,
        ))
    }

    /// Bytes of a download written and hashed at once.
    pub(super) const WRITE_BATCH: usize = 256 * 1024;

    /// Writes `chunks` to a download's partial file and updates its page-tree
    /// digest, off the runtime: a write to a busy disk can take a second, which
    /// would hold up every other request of the runtime meanwhile.
    async fn write_chunks(
        &self,
        mut output: std::fs::File,
        mut hash: proof::Hash,
        chunks: Vec<axum::body::Bytes>,
    ) -> Result<(std::fs::File, proof::Hash)> {
        #[cfg(test)]
        let hold = self.shared.test.write_hold.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<_> {
            #[cfg(test)]
            hold.wait(false);
            for chunk in &chunks {
                output.write_all(chunk)?;
                hash.table.update(chunk);
            }
            Ok((output, hash))
        })
        .await
        .map_err(|_| Self::failure())?
        .map_err(|_| Self::failure())
    }

    fn oversized(&self, file: &std::path::Path) -> bool {
        self.shared
            .oversized
            .read()
            .expect("oversized lock")
            .contains(file)
    }
    fn remember_oversized(oversized: &RwLock<std::collections::BTreeSet<PathBuf>>, file: PathBuf) {
        let mut oversized = oversized.write().expect("oversized lock");
        // Bound derived metadata independently of the file and memory caches.
        if oversized.len() >= 4096 {
            oversized.clear();
        }
        oversized.insert(file);
    }
    /// Complete files, page files and proofs count against the budget at their
    /// apparent length.
    pub(super) fn counted(name: &str) -> bool {
        [".blob", ".sparse", ".map", ".proof"]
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
    // `.sparse` and `.map` at the lengths their pages need and `.proof` at the
    // length of the page tree), so a name
    // reported unchanged keeps its size. Only the evicting path below scans
    // the directory and the leases, and not again while nothing it found has
    // changed.
    /// Whether `incoming` more counted bytes fit the budget and `written` of
    /// them the disk now, evicting unpinned files for them when `evict`, on
    /// the blocking pool under `locked`, which it hands back.
    pub(super) async fn room(
        &self,
        locked: Locked,
        incoming: u64,
        written: u64,
        evict: bool,
    ) -> Result<(Locked, bool)> {
        let (locked, room) = self
            .under(locked, move |mirror| {
                if evict {
                    mirror.make_room(incoming, written)
                } else {
                    #[cfg(test)]
                    mirror.shared.test.walk_hold.wait(false);
                    mirror.fits_without_eviction(incoming, written)
                }
            })
            .await
            .map_err(|_| Self::failure())?;
        Ok((locked, room?))
    }
    /// Whether the object kept as `file` has pages that count at least `size`.
    fn paged(file: &std::path::Path, size: u64) -> bool {
        std::fs::symlink_metadata(file.with_extension("sparse"))
            .is_ok_and(|pages| pages.len() >= size)
    }
    /// The partial of a download of `size` bytes, at that length, which
    /// reserves its room across all processes, and with its blocks taken, so
    /// that a disk that fills up meanwhile cannot fail the download. `None`
    /// where the budget or the disk has no room.
    ///
    /// With `replace` it takes the place of the object's pages, which count
    /// as its room in the budget and go once it has its blocks. Both happen in
    /// one step under the locks, which a caller that gives up does not
    /// interrupt, and if the pages cannot go the partial does. Only a crash in
    /// that step, or a disk that removes neither, leaves both to be counted.
    pub(super) async fn reserve(
        &self,
        locked: Locked,
        partial: &std::path::Path,
        size: u64,
        evict: bool,
        replace: bool,
    ) -> Result<(Locked, Option<std::fs::File>)> {
        let counted = if replace && Self::paged(partial, size) {
            0
        } else {
            size
        };
        let (locked, room) = self.room(locked, counted, size, evict).await?;
        if !room {
            return Ok((locked, None));
        }
        let partial = partial.to_owned();
        let (locked, reserved) = self
            .under(locked, move |mirror| {
                let reserved = Self::allocate(&partial, size);
                #[cfg(test)]
                mirror.shared.test.reserve_hold.wait(false);
                let replaced = if replace && reserved.is_ok() {
                    mirror.remove_pages(&partial.with_extension("blob"))
                } else {
                    Ok(())
                };
                if reserved.is_err() || replaced.is_err() {
                    let _ = Self::remove_partial(&partial);
                }
                replaced.map(|()| reserved.ok())
            })
            .await
            .map_err(|_| Self::failure())?;
        Ok((locked, reserved.map_err(|_| Self::failure())?))
    }
    fn allocate(partial: &std::path::Path, size: u64) -> std::io::Result<std::fs::File> {
        use rustix::{fs, io::Errno};
        let output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(partial)?;
        if size > 0 {
            match rustix::io::retry_on_intr(|| {
                fs::fallocate(&output, fs::FallocateFlags::empty(), 0, size)
            }) {
                Err(full @ (Errno::NOSPC | Errno::DQUOT)) => return Err(full.into()),
                // Not every file system or sandbox lets a file take its blocks.
                Err(_) => output.set_len(size)?,
                Ok(()) => {}
            }
        }
        Ok(output)
    }
    /// The bytes the mirror's disk has free, without end where it does not
    /// say: some file systems report no size at all.
    pub(super) fn disk_free(&self) -> u64 {
        #[cfg(test)]
        if let Some(free) = self.shared.test.disk.free() {
            return free;
        }
        rustix::fs::statvfs(&self.shared.directory)
            .ok()
            .filter(|disk| disk.f_blocks > 0)
            .map_or(u64::MAX, |disk| disk.f_bavail.saturating_mul(disk.f_frsize))
    }
    /// Whether the disk takes `written` more bytes above its reserve.
    pub(super) fn disk_fits(&self, written: u64) -> bool {
        self.disk_free() >= written.saturating_add(self.shared.disk_reserve)
    }
    /// What this mirror could hold with everything else evicted from it. Page
    /// files are counted at their length but give back only their blocks: one
    /// `stat` for each, asked at most once for a failed warming.
    pub(crate) fn capacity(&self) -> u64 {
        let holes = crate::sync::lock(&self.shared.usage)
            .sizes
            .iter()
            .filter(|(name, _)| Self::cache_name(name, ".sparse") || Self::cache_name(name, ".map"))
            .fold(0_u64, |holes, (name, &(_, size))| {
                let page_file = self.shared.directory.join(name);
                let blocks = page_file
                    .symlink_metadata()
                    .map_or(0, |m| Self::allocated(&m));
                holes.saturating_add(size.saturating_sub(blocks))
            });
        let held = self
            .shared
            .reported
            .0
            .load(Ordering::Relaxed)
            .saturating_sub(holes);
        self.disk_free()
            .saturating_sub(self.shared.disk_reserve)
            .saturating_add(held)
            .min(self.shared.max_bytes)
    }
    /// Whether `incoming` bytes fit the budget next to `used`, and `written`
    /// of them a disk with `free` bytes, above its reserve.
    pub(super) fn fits(&self, used: u64, incoming: u64, free: u64, written: u64) -> bool {
        used.saturating_add(incoming) <= self.shared.max_bytes
            && free >= written.saturating_add(self.shared.disk_reserve)
    }
    /// What removing a file gives back to the disk: its blocks, as pages are
    /// sparse.
    fn allocated(meta: &std::fs::Metadata) -> u64 {
        meta.blocks().saturating_mul(512)
    }
    /// Optional proofs give way even to a non-evicting fill. No cached data
    /// or pinned blob loses room to a proof, even across processes.
    fn fits_without_eviction(&self, incoming: u64, written: u64) -> Result<bool> {
        let mut used = self.used_bytes()?;
        let mut free = self.disk_free();
        if !self.fits(used, incoming, free, written) {
            for (name, &(_, size)) in &crate::sync::lock(&self.shared.usage).sizes {
                if Self::cache_name(name, ".proof") {
                    let proof = self.shared.directory.join(name);
                    let blocks = proof.symlink_metadata().map_or(0, |m| Self::allocated(&m));
                    free = free.saturating_add(blocks);
                    Self::remove_partial(&proof).map_err(|_| Self::failure())?;
                    used = used.saturating_sub(size);
                    if self.fits(used, incoming, free, written) {
                        break;
                    }
                }
            }
            self.shared.reported.set(used);
        }
        Ok(self.fits(used, incoming, free, written))
    }
    pub(super) fn make_room(&self, incoming: u64, written: u64) -> Result<bool> {
        if self.fits_without_eviction(incoming, written)? {
            return Ok(true);
        }
        if let Some(used) = crate::sync::lock(&self.shared.usage).full_scan() {
            self.shared.reported.set(used);
            return Ok(self.fits(used, incoming, self.disk_free(), written));
        }
        self.make_room_by_eviction(incoming, written)
    }

    /// Whether a small data file of `size` fits next to what the mirror
    /// holds, without evicting: a mirror at its budget, even with unpinned
    /// files of an older generation, reads it in pages, which may evict, and
    /// warming copies it later. One already read in pages stays in pages until
    /// warming replaces them, without a scan of the mirror. Population checks
    /// the room again.
    async fn whole_fits(&self, file: &std::path::Path, size: u64) -> Result<bool> {
        if size > self.shared.max_bytes || file.with_extension("sparse").symlink_metadata().is_ok()
        {
            return Ok(false);
        }
        // `used_bytes` records sizes and removes dead partials: global locks.
        let locked = self.locked().await.map_err(|_| Self::failure())?;
        Ok(self.room(locked, size, size, false).await?.1)
    }
    // Apparent bytes of every counted file and reservation. A dead
    // partial stays counted until the eviction path or a sweep
    // removes it, which only makes this count conservative.
    pub(super) fn used_bytes(&self) -> Result<u64> {
        OpenBlobs::shared().prune(&self.shared.directory);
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
        let used = usage
            .sizes
            .values()
            .fold(0_u64, |acc, &(_, size)| acc.saturating_add(size));
        self.shared.reported.set(used);
        Ok(used)
    }
    /// Brings the size of `name`, reported changed, up to date: a dead
    /// partial is removed, as a listing removes it.
    fn examine(&self, name: &str, sizes: &mut BTreeMap<String, (u64, u64)>) -> Result<()> {
        #[cfg(test)]
        self.shared
            .test
            .room_probes
            .stats
            .fetch_add(1, Ordering::SeqCst);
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
        if Self::cache_name(name, ".partial") {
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
            .test
            .room_probes
            .listings
            .fetch_add(1, Ordering::SeqCst);
        let mut seen = BTreeMap::new();
        for entry in std::fs::read_dir(&self.shared.directory).map_err(|_| Self::failure())? {
            let entry = entry.map_err(|_| Self::failure())?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let partial = Self::cache_name(&name, ".partial");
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
            self.shared
                .test
                .room_probes
                .stats
                .fetch_add(1, Ordering::SeqCst);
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
    // evicted oldest first until the incoming bytes fit. The disk is asked
    // once and what each removal gives back is added: some file systems free
    // the blocks later, and would seem to need every file gone.
    pub(super) fn make_room_by_eviction(&self, incoming: u64, written: u64) -> Result<bool> {
        OpenBlobs::shared().prune(&self.shared.directory);
        #[cfg(test)]
        self.shared
            .test
            .room_probes
            .scans
            .fetch_add(1, Ordering::SeqCst);
        #[cfg(test)]
        self.shared.test.walk_hold.wait(false);
        let (pinned_files, mut held) = self.live_leases(|_| {}).map_err(|_| Self::failure())?;
        let mut entries = Vec::new();
        let mut used = 0_u64;
        for entry in std::fs::read_dir(&self.shared.directory).map_err(|_| Self::failure())? {
            let entry = entry.map_err(|_| Self::failure())?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if Self::cache_name(&name, ".partial") {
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
                        used = used.saturating_add(metadata.len());
                    }
                    Err(_) => return Err(Self::failure()),
                }
                continue;
            }
            if Self::cache_name(&name, ".proof") {
                Self::remove_partial(&entry.path()).map_err(|_| Self::failure())?;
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
            used = used.saturating_add(meta.len());
            // A map is evicted with its sparse file, or alone if it has none.
            if Self::cache_name(&name, ".map") && entry.path().with_extension("sparse").exists() {
                continue;
            }
            entries.push((
                meta.modified().map_err(|_| Self::failure())?,
                entry.path(),
                meta.len(),
                Self::allocated(&meta),
            ));
        }
        entries.sort_by_key(|entry| entry.0);
        let mut free = self.disk_free();
        for (_, path, size, blocks) in entries {
            if self.fits(used, incoming, free, written) {
                break;
            }
            let blob = path.with_extension("blob");
            let pinned = blob
                .file_name()
                .is_some_and(|name| pinned_files.contains(&name.to_string_lossy().to_string()));
            if pinned {
                continue;
            }
            if path.extension().is_some_and(|e| e != "blob") {
                let (held, blocks) = ["sparse", "map"]
                    .iter()
                    .filter_map(|e| blob.with_extension(e).symlink_metadata().ok())
                    .fold((0_u64, 0_u64), |(held, blocks), meta| {
                        (
                            held.saturating_add(meta.len()),
                            blocks.saturating_add(Self::allocated(&meta)),
                        )
                    });
                self.remove_pages(&blob).map_err(|_| Self::failure())?;
                crate::metrics::add(&crate::metrics::MIRROR_EVICTIONS, &[], 1);
                used = used.saturating_sub(held);
                free = free.saturating_add(blocks);
                continue;
            }
            Self::remove_partial(&path.with_extension("checksum")).map_err(|_| Self::failure())?;
            self.shared
                .verified
                .write()
                .expect("verified lock")
                .remove(&path);
            std::fs::remove_file(&path).map_err(|_| Self::failure())?;
            OpenBlobs::shared().evict(&path);
            crate::metrics::add(&crate::metrics::MIRROR_EVICTIONS, &[], 1);
            used = used.saturating_sub(size);
            free = free.saturating_add(blocks);
        }
        OpenBlobs::shared().prune(&self.shared.directory);
        self.shared.reported.set(used);
        let fits = self.fits(used, incoming, free, written);
        if !fits {
            // Every unpinned file is gone. Its own removals taken in, the
            // scan stands until something it found changes.
            watch::Usage::refresh(&self.shared.directory, &self.shared.usage);
            crate::sync::lock(&self.shared.usage).record_full(used, held);
        }
        Ok(fits)
    }
}

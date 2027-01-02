use super::*;

pub(super) struct SharedFetch {
    pub(super) keys: RecordBatch,
    pub(super) payload: Option<RecordBatch>,
}

impl PreparedReader {
    /// A namespace deleted and created again reaches the same Lance versions,
    /// so the MAC also covers the incarnation. Several HTTP subjects can act as
    /// one principal, so over HTTP it covers the subject, in its own domain.
    /// The payload of a `search` cursor is no JSON object, so neither tool
    /// takes the other's.
    pub(crate) fn cursor_mac_input(&self, payload: &str) -> String {
        let incarnation = &self.manifest.incarnation;
        match self.http_subject() {
            // A subject key has a fixed length.
            Some(subject) => format!("fyrr-fetch-http-1:{incarnation}:{subject}:{payload}"),
            None => format!("fyrr-fetch-2:{incarnation}:{payload}"),
        }
    }
    fn encode_cursor(&self, cursor: &FetchCursor) -> Result<String> {
        let payload = serde_json::to_string(cursor).map_err(|_| StorageUnavailable)?;
        let mac = hash_principal(
            &self.namespace.config,
            "cursor",
            &self.cursor_mac_input(&payload),
        )?;
        let encoded = format!("{payload}.{}", &mac[7..]);
        if encoded.len() > fyrr_core::limits::mcp::MAX_CURSOR_BYTES {
            return Err(InvalidArgument);
        }
        Ok(encoded)
    }
    pub(super) fn decode_cursor(&self, value: &str) -> Result<FetchCursor> {
        let (payload, signature) = value.rsplit_once('.').ok_or(StaleCursor)?;
        fyrr_storage::verify_hash(
            &self.namespace.config,
            "cursor",
            &self.cursor_mac_input(payload),
            &hex::decode(signature).map_err(|_| StaleCursor)?,
        )?;
        let cursor: FetchCursor = serde_json::from_str(payload).map_err(|_| StaleCursor)?;
        let subject = self.principal()?;
        if cursor.namespace != self.published().name()
            || cursor.subject != subject
            || cursor.content_version != self.manifest.lance_version
            || !crate::auth::unexpired(cursor.expires, fyrr_core::clock::now().timestamp())
            || self
                .head
                .content
                .as_ref()
                .is_none_or(|p| p.lance_version != cursor.content_version)
        {
            return Err(StaleCursor);
        }
        Ok(cursor)
    }
    pub async fn fetch(&mut self, args: &FetchInput) -> Result<FetchOutput> {
        args.validate().map_err(|_| InvalidArgument)?;
        let (start, before, telemetry, _pin) = self.request_prologue(true).await?;
        let outcome = self.fetch_admitted(args, telemetry).await;
        let stage = Instant::now();
        let counters = self.mirror.counters();
        if self.refresh_authorization().await? {
            return Err(AuthorizationUnavailable);
        }
        let mut result = outcome?;
        self.stage(
            &mut result.metadata.telemetry,
            "output_authorization",
            stage,
            counters,
        );
        self.finish_metadata(&mut result.metadata, start, before);
        Ok(result)
    }
    pub(super) async fn fetch_admitted(
        &self,
        args: &FetchInput,
        mut telemetry: Telemetry,
    ) -> Result<FetchOutput> {
        let cursor = if let Some(value) = &args.cursor {
            self.decode_cursor(value)?
        } else {
            FetchCursor {
                namespace: self.published().name().to_owned(),
                subject: self.principal()?,
                content_version: self.manifest.lance_version,
                expires: fyrr_core::clock::now().timestamp() + 900,
                selector: if let Some(documents) = args.documents.clone() {
                    FetchSelector::Documents {
                        documents,
                        index: 0,
                    }
                } else if let Some(uri) = &args.uri {
                    FetchSelector::Uri(uri.trim().to_owned())
                } else {
                    FetchSelector::SourceRoot {
                        source: args.source_id.clone().ok_or(InvalidArgument)?,
                        root: args.root_id.clone().ok_or(InvalidArgument)?,
                    }
                },
                position: CursorPosition::default(),
            }
        };
        if let FetchSelector::Documents { documents, index } = &cursor.selector {
            let (documents, index) = (documents.clone(), *index);
            return self
                .fetch_documents(cursor, documents, index, telemetry)
                .await;
        }
        let lookup = match (&cursor.selector, &args.window) {
            (FetchSelector::SourceRoot { root, .. }, window) => {
                self.document_locator(root, window.as_ref())
            }
            (FetchSelector::Uri(uri), None) => {
                if self.manifest.document_layout().uri_is_root {
                    self.document_locator(uri, None)
                } else {
                    format!("source_uri={}", sql(uri))
                }
            }
            (FetchSelector::Uri(_), Some(_)) | (FetchSelector::Documents { .. }, _) => {
                return Err(StaleCursor);
            }
        };
        let lookup = self.fetch_index_mask(&lookup, &mut telemetry).await?;
        let (mut result, next) = self
            .fetch_page(
                &cursor.selector,
                args.window.as_ref(),
                &cursor.position,
                telemetry,
                FetchPageLimits {
                    records: FETCH_MAX_RECORDS as usize,
                    bytes: FETCH_MAX_CONTENT_BYTES as usize,
                    list: false,
                },
                &lookup,
                None,
            )
            .await?;
        if let Some(position) = next {
            result.next_cursor = Some(self.encode_cursor(&FetchCursor { position, ..cursor })?);
        }
        Ok(result)
    }

    /// A single-record document needs only its root to locate a window.
    /// The authorized page still checks the exact selector and record.
    fn document_locator(&self, root: &str, window: Option<&FetchWindow>) -> String {
        if !self.manifest.document_layout().one_record_per_document
            && let Some(window) = window
        {
            format!(
                "(root_id={} AND record_id={})",
                sql(root),
                sql(&window.record_id)
            )
        } else {
            format!("root_id={}", sql(root))
        }
    }

    /// The page of `documents` from `index` on, where `cursor` stands.
    async fn fetch_documents(
        &self,
        mut cursor: FetchCursor,
        documents: Vec<FetchDocument>,
        mut index: usize,
        mut telemetry: Telemetry,
    ) -> Result<FetchOutput> {
        let validation = FetchInput {
            documents: Some(documents.clone()),
            uri: None,
            source_id: None,
            root_id: None,
            cursor: None,
            window: None,
            deadline_ms: None,
        };
        validation.validate().map_err(|_| StaleCursor)?;
        if index >= documents.len() {
            return Err(StaleCursor);
        }
        // Resolve only opaque IDs from selective root/record indexes once for
        // the list. Broad source/grant indexes otherwise materialize hundreds
        // of thousands of IDs for every document, even with a root index.
        let lookup = documents[index..]
            .iter()
            .map(|document| self.document_locator(&document.root_id, document.window.as_ref()))
            .collect::<Vec<_>>()
            .join(" OR ");
        let lookup = self.fetch_index_mask(&lookup, &mut telemetry).await?;
        // Share one authorized identity query for small first-page lists. The
        // bound keeps identity scratch small; wide roots and cursors retain the
        // ordinary sorted, limited scan path.
        let first = index == 0 && cursor.position.after.0.is_empty();
        let shared_keys = self
            .shared_document_keys(&documents, first, &lookup, &mut telemetry)
            .await?;
        let mut result = FetchOutput {
            documents: vec![],
            next_cursor: None,
            document_changed: false,
            window: None,
            metadata: self.metadata(telemetry),
        };
        let mut records = 0;
        let mut bytes = 0;
        while index < documents.len() {
            if records == FETCH_MAX_RECORDS as usize || bytes == FETCH_MAX_CONTENT_BYTES as usize {
                break;
            }
            let document = &documents[index];
            // Each lookup uses the current request's authorization predicate and mask,
            // including documents first reached on a continuation page.
            let (page, next) = self
                .fetch_page(
                    &FetchSelector::SourceRoot {
                        source: document.source_id.clone(),
                        root: document.root_id.clone(),
                    },
                    document.window.as_ref(),
                    &cursor.position,
                    result.metadata.telemetry.clone(),
                    FetchPageLimits {
                        records: FETCH_MAX_RECORDS as usize - records,
                        bytes: FETCH_MAX_CONTENT_BYTES as usize - bytes,
                        list: true,
                    },
                    &lookup,
                    shared_keys.as_ref(),
                )
                .await?;
            let omitted = result.metadata.omitted_bytes;
            result.metadata = page.metadata;
            result.metadata.omitted_bytes += omitted;
            for mut fetched in page.documents {
                records += fetched.records.len();
                bytes += fetched.records.iter().map(|r| r.text.len()).sum::<usize>();
                fetched.document_changed = Some(page.document_changed);
                result.document_changed |= page.document_changed;
                fetched.window.clone_from(&page.window);
                result.documents.push(fetched);
            }
            if let Some(next) = next {
                cursor.position = next;
                break;
            }
            index += 1;
            cursor.position = CursorPosition::default();
        }
        if index < documents.len() {
            cursor.selector = FetchSelector::Documents { documents, index };
            result.next_cursor = Some(self.encode_cursor(&cursor)?);
        }
        Ok(result)
    }

    pub(super) async fn fetch_index_mask(
        &self,
        predicate: &str,
        telemetry: &mut Telemetry,
    ) -> Result<RowAddrMask> {
        self.authorization()?;
        let start = Instant::now();
        let counters = self.mirror.counters();
        let mut scan = self.dataset.scan();
        // No document columns, sort or limit before row admission. An index
        // match is only a locator, never permission to read the row.
        scan.empty_project().map_err(|_| IncompatibleIndex)?;
        scan.filter(predicate)
            .map_err(|_| IncompatibleIndex)?
            .with_row_id()
            .batch_size(4096)
            .batch_readahead(1);
        let mut stream = scan
            .try_into_stream()
            .await
            .map_err(|_| Self::scan_failed(&scan))?;
        let (mut allowed, mut admitted) = (RowAddrTreeMap::new(), 0u64);
        let mut matches = 0;
        while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            matches += batch.num_rows();
            if matches > 65_536 {
                // A broad locator falls back to the resident admitted mask.
                // This is slower, but bounds the new mask without truncating
                // raw matches before authorization or starving allowed rows.
                self.stage(telemetry, "fetch_lookup", start, counters);
                // Rows only the grant admits are counted; this fallback counts none.
                Self::mask_measured("fetch", start, 0);
                return Ok(self.selected_rows().as_ref().clone());
            }
            admitted += crate::search::row_masks::admit_selected(
                &mut allowed,
                ids(&batch)?.values(),
                self.selected_rows(),
            );
        }
        self.stage(telemetry, "fetch_lookup", start, counters);
        Self::mask_measured("fetch", start, admitted);
        Ok(RowAddrMask::from_allowed(allowed))
    }
    async fn shared_document_keys(
        &self,
        documents: &[FetchDocument],
        first: bool,
        lookup: &RowAddrMask,
        telemetry: &mut Telemetry,
    ) -> Result<Option<SharedFetch>> {
        if !first
            || !lookup
                .iter_addrs()
                .is_some_and(|rows| rows.take(129).count() <= 128)
        {
            return Ok(None);
        }
        let start = Instant::now();
        let counters = self.mirror.counters();
        let scan = self.locator_scan(&self.request_predicate()?, lookup)?;
        let keys = scan
            .try_into_batch()
            .await
            .map_err(|_| Self::scan_failed(&scan))?;
        self.stage(telemetry, "fetch_lookup", start, counters);

        let mut payload = None;
        if documents.len() > 1 && (2..=FETCH_MAX_RECORDS as usize).contains(&keys.num_rows()) {
            let sources = strings(&keys, "source_id")?;
            let roots = strings(&keys, "root_id")?;
            let records = strings(&keys, "record_id")?;
            let metadata = strings(&keys, "metadata_json")?;
            // Only hydrate a whole list up front if every row is a requested
            // record (all of a document, or the one its window names) and
            // every byte of those records fits on this page.
            let bytes = (0..keys.num_rows()).try_fold(0usize, |total, row| {
                let requested = documents.iter().any(|d| {
                    d.source_id == sources.value(row)
                        && d.root_id == roots.value(row)
                        && d.window
                            .as_ref()
                            .is_none_or(|w| w.record_id == records.value(row))
                });
                requested.then_some(())?;
                total.checked_add(super::page::text_size(metadata.value(row))?)
            });
            if bytes.is_some_and(|n| n <= FETCH_MAX_CONTENT_BYTES as usize) {
                payload = Some(
                    self.fetch_payload(ids(&keys)?.values(), false, telemetry)
                        .await?,
                );
            }
        }
        Ok(Some(SharedFetch { keys, payload }))
    }
}

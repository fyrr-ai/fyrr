//! Reauthorize every page. A CLI page can end well before the reader's page.
use super::{Error, MAX_REPLY, MAX_SOURCE, link, post};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fyrr_core::http_api::{Consistency, FetchRequest};
use fyrr_core::limits::{Json, digest_json, json_len, mcp::FETCH_MAX_DOCUMENTS};
use fyrr_core::mcp::{
    FetchDocument, FetchInput, FetchOutput, FetchWindow, FetchedDocument, FetchedRecord,
    MCP_CONTRACT_VERSION,
};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, crypto};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

// Five windows, both sides, four bytes per character, stay below /fetch's 64 KiB.
const RADIUS: u32 = 1500;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum Input {
    Reference { evidence_ref: String },
    Batch { evidence_refs: Vec<String> },
    Source { uri: String },
    File { file_uri: String },
    Continue { cursor: String },
    Definition(DefinitionInput),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DefinitionInput {
    pub(super) file_uri: String,
    pub(super) definition: String,
    #[serde(default)]
    read_all: bool,
}

/// This reply, or only its status if it is too long to print with a newline.
pub(super) fn bounded(reply: Value) -> Value {
    if json_len(&reply, Json::Compact) < MAX_REPLY {
        return reply;
    }
    let status = if reply["items"][0]["status"] == "ambiguous" {
        "ambiguous"
    } else {
        "incomplete"
    };
    json!({"items":[{"status":status}]})
}

fn document(namespace: &str, token: &str) -> Option<FetchDocument> {
    type Location = (String, String, String, String, String, u32);
    let bytes = URL_SAFE_NO_PAD.decode(token.strip_prefix("v1.")?).ok()?;
    let (name, source_id, root_id, record_id, revision, start): Location =
        serde_json::from_slice(&bytes).ok()?;
    (name == namespace).then_some(FetchDocument {
        source_id,
        root_id,
        window: Some(FetchWindow {
            record_id,
            revision,
            start,
            end: None,
            context: Some(RADIUS),
        }),
    })
}

#[derive(Clone, Serialize, Deserialize)]
struct Page {
    fetch: FetchInput,
    publication: String,
    expires: i64,
    remaining: u8,
    // A URI page can contain several records. Resume by revision, never by
    // array index: intervening permission changes can remove earlier records.
    revision: Option<String>,
    skip: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<FilePin>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct FilePin {
    document: String,
    // Only while replaying the same HTTP page. A changed set of visible
    // records invalidates the prefix even if the resume record survived.
    records: Option<String>,
}

fn signed(url: &url::Url, payload: &str) -> String {
    format!("fyrr-context-read-1:{url}:{payload}")
}

impl Page {
    fn token(&self, url: &url::Url, key: &str) -> Option<String> {
        let mut payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).ok()?);
        if self.file.is_some() {
            // Older clients must not resume a file as an ordinary URI.
            payload.insert_str(0, "file:");
        }
        let mac = crypto::sign(
            signed(url, &payload).as_bytes(),
            &EncodingKey::from_secret(key.as_bytes()).ok()?,
            Algorithm::HS256,
        )
        .ok()?;
        Some(format!("{payload}.{mac}"))
    }
}

fn start(
    input: Input,
    prepare: Option<super::Definition>,
    namespace: &str,
    url: &url::Url,
    key: &str,
) -> Result<(Page, Option<Box<dyn super::Lookup>>), Error> {
    let mut lookup = None;
    let now = fyrr_core::clock::now().timestamp();
    let mut page = Page {
        fetch: FetchInput {
            documents: None,
            uri: None,
            source_id: None,
            root_id: None,
            window: None,
            cursor: None,
            deadline_ms: None,
        },
        publication: String::new(),
        expires: now + 900,
        remaining: 64,
        revision: None,
        skip: 0,
        file: None,
    };
    match input {
        Input::Continue { cursor } => {
            let (payload, mac) = cursor
                .split_once('.')
                .filter(|_| cursor.len() <= MAX_REPLY)
                .ok_or(Error::Invalid)?;
            if !crypto::verify(
                mac,
                signed(url, payload).as_bytes(),
                &DecodingKey::from_secret(key.as_bytes()).map_err(|_| Error::Config)?,
                Algorithm::HS256,
            )
            .map_err(|_| Error::Invalid)?
            {
                return Err(Error::Stale);
            }
            page = serde_json::from_slice(
                &URL_SAFE_NO_PAD
                    .decode(payload.strip_prefix("file:").unwrap_or(payload))
                    .map_err(|_| Error::Invalid)?,
            )
            .map_err(|_| Error::Invalid)?;
            if page.expires <= now || !(1..64).contains(&page.remaining) {
                return Err(Error::Stale);
            }
        }
        Input::Definition(DefinitionInput {
            file_uri,
            definition,
            read_all,
        }) => {
            if !read_all {
                page.remaining = 1;
            }
            lookup = Some(
                prepare
                    .and_then(|f| f(&file_uri, definition, page.remaining))
                    .ok_or(Error::Invalid)?,
            );
            page.fetch.uri = Some(file_uri);
        }
        Input::Source { uri } => page.fetch.uri = Some(uri),
        Input::File { file_uri } => {
            page.fetch.uri = Some(file_uri);
            page.file = Some(FilePin::default());
        }
        Input::Reference { evidence_ref } => {
            page.fetch.documents = Some(vec![
                document(namespace, &evidence_ref).ok_or(Error::Invalid)?,
            ]);
        }
        Input::Batch { evidence_refs } => {
            page.fetch.documents = Some(
                evidence_refs
                    .iter()
                    .map(|s| document(namespace, s))
                    .collect::<Option<_>>()
                    .ok_or(Error::Invalid)?,
            );
        }
    }
    Ok((page, lookup))
}

fn text_bytes(doc: &FetchedDocument) -> u64 {
    doc.records.iter().map(|r| r.text.len() as u64).sum()
}

/// The size that the file has at least, when a cursor says that more follows.
/// A connector map can end early, so the file may still be longer.
fn known_bytes(doc: &FetchedDocument, omitted: u64) -> u64 {
    let sections = doc
        .connector_map
        .as_ref()
        .and_then(|map| map.get("sections")?.as_array());
    let mapped = sections
        .into_iter()
        .flatten()
        .filter_map(|section| section["source_span"]["end_byte"].as_u64())
        .max();
    text_bytes(doc)
        .saturating_add(omitted.max(1))
        .max(mapped.unwrap_or_default())
}

/// Join the file's remaining pages. The reader authorizes each one again.
/// A page that does not continue the file leaves `next_cursor` set, and the
/// lookup then withholds the result.
async fn finish(
    mut file: FetchOutput,
    requests: u8,
    lookup: &dyn super::Lookup,
    mut request: FetchRequest,
    url: &url::Url,
    key: &str,
) -> Result<FetchOutput, Error> {
    for _ in 1..requests {
        let ([doc], Some(cursor)) = (file.documents.as_mut_slice(), &file.next_cursor) else {
            break;
        };
        let meta = &file.metadata;
        if !lookup.possible(doc)
            || meta.schema_version != MCP_CONTRACT_VERSION
            || meta.stale_version
            || !meta.degraded.is_empty()
            || file.document_changed
            || file.window.is_some()
            || known_bytes(doc, meta.omitted_bytes) > MAX_SOURCE
        {
            break;
        }
        request.fetch.uri = None;
        request.fetch.cursor = Some(cursor.clone());
        if request.fetch.validate().is_err() {
            break;
        }
        let mut page: FetchOutput = post(url.clone(), key, &request).await?;
        if page.metadata.publication_id != meta.publication_id {
            return Err(Error::Stale);
        }
        if let [next] = page.documents.as_mut_slice() {
            // A short map can hide the size until this page has arrived.
            if text_bytes(doc) + text_bytes(next) > MAX_SOURCE {
                break;
            }
            let mut records = std::mem::take(&mut doc.records);
            let mut rows = std::mem::take(&mut next.records).into_iter();
            let (Some(last), Some(row)) = (records.last_mut(), rows.next()) else {
                break;
            };
            // Only a record that the byte limit cut can go on in the next page.
            let continues = if meta.omitted_bytes > 0 {
                // The omitted bytes are the rest of that record, here or cut again.
                let cut = if rows.len() == 0 {
                    page.metadata.omitted_bytes
                } else {
                    0
                };
                last.text.push_str(&row.text);
                (&last.record_id, &last.revision, &last.record_uri)
                    == (&row.record_id, &row.revision, &row.record_uri)
                    && meta.omitted_bytes.checked_sub(row.text.len() as u64) == Some(cut)
            } else {
                let new = records.iter().all(|r| r.record_id != row.record_id);
                records.push(row);
                new
            };
            if !continues || doc != next {
                break;
            }
            records.extend(rows);
            next.records = records;
        }
        file = page;
    }
    Ok(file)
}

pub(super) async fn run(
    input: Input,
    prepare: Option<super::Definition>,
    namespace: &str,
    url: url::Url,
    key: &str,
) -> Result<Value, Error> {
    let stale = || json!({"items":[{"status":"stale_cursor"}]});
    let (mut page, lookup) = match start(input, prepare, namespace, &url, key) {
        Err(Error::Stale) => return Ok(stale()),
        other => other?,
    };
    // /fetch accepts each document once. Keep distinct windows of the same
    // document in separate requests, and join the replies in input order.
    let docs = page.fetch.documents.take();
    let count = docs.as_ref().map_or(1, Vec::len);
    if !(1..=FETCH_MAX_DOCUMENTS as usize).contains(&count) {
        return Err(Error::Invalid);
    }
    let request = FetchRequest {
        fetch: page.fetch.clone(),
        consistency: Some(Consistency::Strong),
    };
    let mut requests = vec![request.clone()];
    let mut slots = vec![0; count];
    if let Some(docs) = &docs {
        for (index, target) in docs.iter().enumerate() {
            if docs[..index].contains(target) {
                return Err(Error::Invalid);
            }
            let slot = docs[..index]
                .iter()
                .filter(|d| d.source_id == target.source_id && d.root_id == target.root_id)
                .count();
            if slot == requests.len() {
                requests.push(request.clone());
            }
            requests[slot]
                .fetch
                .documents
                .get_or_insert_default()
                .push(target.clone());
            slots[index] = slot;
        }
    }
    for request in &requests {
        request.fetch.validate().map_err(|_| Error::Invalid)?;
    }
    let mut outputs: Vec<FetchOutput> = match futures::future::try_join_all(
        requests
            .iter()
            .map(|request| post(url.clone(), key, request)),
    )
    .await
    {
        Err(Error::Stale) => return Ok(stale()),
        other => other?,
    };
    if let Some(lookup) = lookup {
        let first = outputs.swap_remove(0);
        let file = match finish(first, page.remaining, &*lookup, request, &url, key).await {
            Err(Error::Stale) => return Ok(stale()),
            other => other?,
        };
        let reply = lookup.answer(&file);
        // Never clip an ambiguous candidate set or a signature. Reserve the newline.
        return Ok(bounded(reply));
    }
    page.remaining -= 1;
    let mut items = Vec::new();
    for (index, slot) in slots.into_iter().enumerate() {
        let output = &outputs[slot];
        if !page.publication.is_empty() && page.publication != output.metadata.publication_id {
            return Ok(stale());
        }
        let mut next = page.clone();
        next.publication.clone_from(&output.metadata.publication_id);
        if next.file.is_some() {
            return next.file_reply(output, &url, key).ok_or(Error::Reader);
        }
        let mut records = output
            .documents
            .iter()
            .flat_map(|d| d.records.iter().map(move |r| (d, r)));
        let selected = if let Some(docs) = &docs {
            let target = &docs[index];
            next.fetch.documents = Some(vec![target.clone()]);
            let doc = output
                .documents
                .iter()
                .find(|d| d.source_id == target.source_id && d.root_id == target.root_id);
            if doc.is_some_and(|d| d.document_changed == Some(true)) {
                items.push(json!({"status":"changed"}));
                continue;
            }
            doc.and_then(|d| Some((d, d.records.first()?)))
        } else {
            records.find(|(_, r)| page.revision.as_ref().is_none_or(|rev| *rev == r.revision))
        };
        let Some((doc, record)) = selected else {
            items.push(json!({"status":"unavailable"}));
            continue;
        };
        let following = if docs.is_none() {
            records.next().map(|(_, r)| r.revision.clone())
        } else {
            None
        };
        // Divide the remaining bytes fairly, counting the comma and newline.
        let used = json_len(&items, Json::Compact) + b"{\"items\":}".len() + 2;
        let budget = (MAX_REPLY - used) / (count - index);
        items.push(
            next.item((&url, key), output, (doc, record), following, budget)
                .ok_or(Error::Reader)?,
        );
    }
    Ok(json!({"items":items}))
}

impl Page {
    fn item(
        self,
        (url, key): (&url::Url, &str),
        output: &FetchOutput,
        (doc, record): (&FetchedDocument, &FetchedRecord),
        following: Option<String>,
        budget: usize,
    ) -> Option<Value> {
        let window = self
            .fetch
            .documents
            .as_ref()
            .and_then(|docs| docs.first()?.window.as_ref());
        let mut more = false;
        let skip = if let Some(window) = window {
            let served = doc.window.as_ref()?;
            if record.record_id != window.record_id || record.revision != window.revision {
                return None;
            }
            // /fetch clips a symmetric context at EOF. Drop the left side and
            // keep one character of lookahead to avoid an empty final page.
            more = served.end == window.start.checked_add(RADIUS)?;
            usize::try_from(window.start.checked_sub(served.start)?).ok()?
        } else {
            self.skip
        };
        let mut text: String = record.text.chars().skip(skip).collect();
        if more {
            text.pop();
        }
        let mut item = json!({
            "status":"ok", "committed_at":output.metadata.committed_at,
            "record_id":record.record_id, "revision":record.revision,
        });
        if let Some(date) = doc.updated_at {
            item["updated_at"] = json!(date);
        }
        if let Some(uri) = link(record.record_uri.as_deref(), &doc.source_uri) {
            item["uri"] = json!(uri);
        }
        let mut cut = more;
        loop {
            let mut next = self.clone();
            let count = text.chars().count();
            let continued = if cut {
                if let Some(docs) = &mut next.fetch.documents {
                    let window = docs.first_mut()?.window.as_mut()?;
                    window.start = window.start.checked_add(u32::try_from(count).ok()?)?;
                } else {
                    next.revision = Some(record.revision.clone());
                    next.skip += count;
                }
                true
            } else if let Some(rev) = &following {
                next.revision = Some(rev.clone());
                next.skip = 0;
                true
            } else if let Some(cursor) = &output.next_cursor {
                next.fetch.uri = None;
                next.fetch.cursor = Some(cursor.clone());
                next.revision = None;
                next.skip = 0;
                true
            } else {
                false
            };
            item["truncated"] = json!(continued);
            if continued {
                if self.remaining == 0 {
                    item["status"] = json!("incomplete");
                } else {
                    item["next_cursor"] = json!(next.token(url, key)?);
                }
            }
            item["text"] = json!(text);
            let excess = json_len(&item, Json::Compact).saturating_sub(budget);
            if excess == 0 {
                return Some(item);
            }
            cut = true;
            super::trim(&mut text, excess);
            if text.is_empty() {
                return Some(json!({"status":"incomplete","truncated":true}));
            }
        }
    }

    fn file_reply(mut self, output: &FetchOutput, url: &url::Url, key: &str) -> Option<Value> {
        let pin = self.file.as_mut()?;
        let status = |name| Some(json!({"items":[{"status":name}]}));
        if output.metadata.stale_version || output.document_changed {
            return status("stale_cursor");
        }
        if output.metadata.omitted_bytes > 0 && output.next_cursor.is_none() {
            return status("incomplete");
        }
        let [doc] = output.documents.as_slice() else {
            return status(if output.documents.is_empty() {
                "unavailable"
            } else {
                "ambiguous"
            });
        };
        let document = digest_json(
            &(&doc.source_id, &doc.root_id, &doc.source_uri),
            Json::Compact,
        );
        if !pin.document.is_empty() && pin.document != document {
            return status("ambiguous");
        }
        let records = digest_json(&doc.records, Json::Compact);
        if pin
            .records
            .as_ref()
            .is_some_and(|expected| *expected != records)
        {
            return status("stale_cursor");
        }
        let Some(start) = doc.records.iter().position(|record| {
            self.revision
                .as_ref()
                .is_none_or(|rev| *rev == record.revision)
        }) else {
            return status("unavailable");
        };
        // An HTTP cut resumes at the first fragment of the next response.
        if pin.records.is_none() && start != 0 {
            return status("stale_cursor");
        }
        pin.document = document;
        pin.records = Some(records);
        let source = link(None, &doc.source_uri);
        let mut parts = Vec::new();
        for (i, record) in doc.records[start..].iter().enumerate() {
            let mut text = record.text.as_str();
            if i == 0 && self.skip > 0 {
                let Some((offset, _)) = text.char_indices().nth(self.skip) else {
                    return status("stale_cursor");
                };
                text = &text[offset..];
            }
            let mut part = json!({
                "record_id":record.record_id, "revision":record.revision, "text":text,
            });
            if let Some(uri) = link(record.record_uri.as_deref(), &doc.source_uri)
                && Some(uri) != source
            {
                part["uri"] = json!(uri);
            }
            parts.push(part);
        }
        // The envelope includes the brackets. Count the escaped parts once
        // and subtract each discarded tail instead of re-encoding every prefix.
        let mut part_bytes = json_len(&parts, Json::Compact) - 2;
        let mut item =
            json!({"status":"ok", "committed_at":output.metadata.committed_at, "parts":[]});
        if let Some(date) = doc.updated_at {
            item["updated_at"] = json!(date);
        }
        if let Some(uri) = source {
            item["uri"] = json!(uri);
        }

        // Try whole records first. The last one can fit without a cursor
        // even when a shorter prefix with a cursor would not.
        let mut cut = false;
        loop {
            let end = start + parts.len();
            let mut next = self.clone();
            next.skip = 0;
            let more = if cut {
                let text = parts[0]["text"].as_str()?;
                next.skip = self.skip.checked_add(text.chars().count())?;
                next.revision = Some(doc.records[start].revision.clone());
                true
            } else if let Some(record) = doc.records.get(end) {
                next.revision = Some(record.revision.clone());
                true
            } else if let Some(cursor) = &output.next_cursor {
                next.fetch.uri = None;
                next.fetch.cursor = Some(cursor.clone());
                next.file.as_mut()?.records = None;
                next.revision = (output.metadata.omitted_bytes > 0)
                    .then(|| doc.records[end - 1].revision.clone());
                true
            } else {
                false
            };
            item["truncated"] = json!(more);
            if more {
                if self.remaining == 0 {
                    item["status"] = json!("incomplete");
                } else {
                    item["next_cursor"] = json!(next.token(url, key)?);
                }
            }
            let size = part_bytes + json_len(&item, Json::Compact) + b"{\"items\":[]}\n".len();
            if size <= MAX_REPLY {
                item["parts"] = Value::Array(parts);
                return Some(json!({"items":[item]}));
            }
            if parts.len() > 1 {
                part_bytes -= json_len(&parts.pop()?, Json::Compact) + 1;
                continue;
            }
            // A local cut replaces the inner cursor. Size that token before
            // trimming the rest, since it can be much shorter.
            let Value::String(text) = &mut parts[0]["text"] else {
                return None;
            };
            super::trim(text, if cut { size - MAX_REPLY } else { 1 });
            if text.is_empty() {
                return Some(json!({"items":[{"status":"incomplete","truncated":true}]}));
            }
            part_bytes = json_len(&parts[0], Json::Compact);
            cut = true;
        }
    }
}

use crate::error::*;
use crate::generation::pages;
use fyrr_core::limits::{Json, json_len};
use fyrr_core::mcp::{SearchHit, SearchOutput, Truncation};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A scan owns its result pages until the transport takes them. Keep the
/// high water mark across replacements, but count only the live extrema
/// when reserving for the next one.
#[derive(Debug)]
pub(crate) struct AggregateBytes {
    pub(crate) claim: OwnedSemaphorePermit,
    live: usize,
}

impl AggregateBytes {
    pub(crate) fn new(pool: &Arc<Semaphore>) -> Result<Self> {
        // Hash slots, scan scratch, metadata and the single ungrouped row.
        let live = 16 * 1024;
        let claim = pool
            .clone()
            .try_acquire_many_owned(pages(live))
            .map_err(|_| Busy)?;
        Ok(Self { claim, live })
    }

    pub(crate) fn reserve(&mut self, bytes: usize) -> Result<()> {
        self.live += bytes;
        let need = pages(self.live);
        let held = u32::try_from(self.claim.num_permits()).map_err(|_| Busy)?;
        if need > held {
            let more = self
                .claim
                .semaphore()
                .clone()
                .try_acquire_many_owned(need - held)
                .map_err(|_| Busy)?;
            self.claim.merge(more);
        }
        Ok(())
    }

    pub(crate) fn release(&mut self, bytes: usize) {
        self.live -= bytes;
    }

    /// Reserve the exact JSON size before allocating. Once the groups are
    /// gone, only the encoded buffer lives on in the HTTP body.
    pub(crate) fn encode_json(&mut self, value: impl Serialize) -> Result<Vec<u8>> {
        let len = fyrr_core::limits::try_json_len(&value).map_err(|_| StorageUnavailable)?;
        self.reserve(len)?;
        let mut bytes = Vec::with_capacity(len);
        serde_json::to_writer(&mut bytes, &value).map_err(|_| StorageUnavailable)?;
        drop(value);
        self.claim = self
            .claim
            .split(pages(len) as usize)
            .ok_or(StorageUnavailable)?;
        Ok(bytes)
    }

    /// The SDK keeps the structured value and its compact text together,
    /// then writes both into one growing JSON-RPC buffer. Allow twice the
    /// text length for String capacity and the old and doubled wire buffers
    /// during growth. The fixed envelope fits in a page, excluding the ID.
    pub(crate) fn reserve_mcp(&mut self, value: &impl Serialize, id: usize) -> Result<()> {
        let mut size = McpSize::default();
        serde_json::to_writer(&mut size, value).map_err(|_| StorageUnavailable)?;
        let wire = 4096 + id + 2 * size.json + size.escapes;
        self.reserve(2 * size.json + 3 * wire)
    }
}

/// Compact JSON contains no unescaped control characters. Embedding it
/// as MCP text adds one backslash per quote and backslash.
#[derive(Default)]
struct McpSize {
    json: usize,
    escapes: usize,
}

impl std::io::Write for McpSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.json += bytes.len();
        self.escapes += bytes.iter().filter(|&&b| matches!(b, b'"' | b'\\')).count();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn serialized_json<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| StorageUnavailable)?;
    #[cfg(test)]
    BUDGET_SERIALIZED_BYTES.with(|count| count.set(count.get() + bytes.len()));
    Ok(bytes)
}

fn serialized_len<T: Serialize>(value: &T) -> Result<usize> {
    let len = json_len(value, Json::Compact);
    #[cfg(test)]
    BUDGET_SERIALIZED_BYTES.with(|count| count.set(count.get() + len));
    Ok(len)
}

#[cfg(test)]
thread_local! {
    static BUDGET_SERIALIZED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How an answer is sent, which decides what the response budget counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Sent {
    /// An MCP tool result: the structured JSON and its text copy, an escaped
    /// JSON string of the same answer.
    Mcp,
    /// An HTTP or CLI JSON answer: the structured JSON alone.
    Json,
}

/// Size of the MCP tool result, including its text and structured JSON copies.
fn response_len(output: &SearchOutput) -> Result<usize> {
    let value = serde_json::to_value(output).map_err(|_| StorageUnavailable)?;
    let mut result = rmcp::model::CallToolResult::structured(value);
    result.result_type = None;
    serialized_len(&result)
}

/// Size of the answer as `sent` sends it.
fn answer_len(output: &SearchOutput, sent: Sent) -> Result<usize> {
    match sent {
        Sent::Mcp => response_len(output),
        Sent::Json => serialized_len(output),
    }
}

/// The bytes of a hit: its JSON, which `omitted_bytes` counts when it is
/// dropped, and what it adds to the answer as sent.
#[derive(Clone, Copy, Debug)]
struct HitSize {
    json: usize,
    sent: usize,
}

/// A hit appears as JSON, and in an MCP tool result also inside a JSON string
/// in the text copy. The escaped string is counted, not kept.
fn hit_size(hit: &SearchHit, sent: Sent) -> Result<HitSize> {
    let json = serialized_json(hit)?;
    if sent == Sent::Json {
        return Ok(HitSize {
            json: json.len(),
            sent: json.len(),
        });
    }
    let text = std::str::from_utf8(&json).map_err(|_| StorageUnavailable)?;
    Ok(HitSize {
        json: json.len(),
        sent: json.len() + json_len(text, Json::Compact) - 2,
    })
}

/// The answer without its hits: the envelope with its counters.
fn envelope_len(output: &SearchOutput, sent: Sent) -> Result<usize> {
    let empty = SearchOutput {
        hits: Vec::new(),
        truncated: output.truncated.clone(),
        metadata: output.metadata.clone(),
    };
    answer_len(&empty, sent)
}

/// The answer's size from its envelope and the sent bytes of its `hits` hits.
/// Each separating comma appears once in each copy of the answer.
fn sized_response_len(envelope: usize, hit_bytes: usize, hits: usize, sent: Sent) -> usize {
    let copies = match sent {
        Sent::Mcp => 2,
        Sent::Json => 1,
    };
    envelope + hit_bytes + copies * hits.saturating_sub(1)
}

/// Trim authorized, ranked hits after telemetry is finalized. Each query keeps
/// four hits while another still has a tail; text goes next, then the floor yields.
/// Every size check includes the counters and the whole answer as `sent` sends
/// it. Hit sizes are kept so trimming does not serialize a hit again, and the
/// envelope is sized again only after its counters changed.
pub(crate) fn fit_response(output: &mut SearchOutput, max: usize, sent: Sent) -> Result<()> {
    use fyrr_core::limits::mcp::RESPONSE_MIN_HITS_PER_QUERY;
    let mut sizes: Vec<_> = output
        .hits
        .iter()
        .map(|hit| hit_size(hit, sent))
        .collect::<Result<_, _>>()?;
    let had_hits = !output.hits.is_empty();
    let mut hit_bytes: usize = sizes.iter().map(|size| size.sent).sum();
    let mut envelope = envelope_len(output, sent)?;
    let fits =
        |envelope, hit_bytes, hits| sized_response_len(envelope, hit_bytes, hits, sent) <= max;
    if fits(envelope, hit_bytes, output.hits.len()) {
        return Ok(());
    }
    output.truncated = Some(Truncation {
        text_dropped: 0,
        hits_dropped: 0,
    });
    envelope = envelope_len(output, sent)?;
    let mut remaining = BTreeMap::<Option<u32>, usize>::new();
    for hit in &output.hits {
        *remaining.entry(hit.query_index).or_default() += 1;
    }
    for index in (0..output.hits.len()).rev() {
        if fits(envelope, hit_bytes, output.hits.len()) {
            return Ok(());
        }
        let left = remaining.entry(output.hits[index].query_index).or_default();
        if *left <= RESPONSE_MIN_HITS_PER_QUERY {
            continue;
        }
        *left -= 1;
        let size = sizes.remove(index);
        drop_hit(output, index, size.json)?;
        hit_bytes -= size.sent;
        envelope = envelope_len(output, sent)?;
    }
    for index in (0..output.hits.len()).rev() {
        if fits(envelope, hit_bytes, output.hits.len()) {
            return Ok(());
        }
        let hit = &mut output.hits[index];
        if hit.excerpt.is_none() && hit.content.is_none() {
            continue;
        }
        let excerpt = hit.excerpt.take();
        let content = hit.content.take();
        let size = hit_size(hit, sent)?;
        // Short content can cost as much as or less than the JSON null.
        if size.sent >= sizes[index].sent {
            hit.excerpt = excerpt;
            hit.content = content;
            continue;
        }
        let bytes = excerpt.map_or(0, |e| e.text.len()) + content.map_or(0, |c| c.len());
        output.metadata.omitted_bytes = output.metadata.omitted_bytes.saturating_add(bytes as u64);
        let count = &mut output
            .truncated
            .as_mut()
            .ok_or(StorageUnavailable)?
            .text_dropped;
        *count = count.saturating_add(1);
        hit_bytes = hit_bytes - sizes[index].sent + size.sent;
        sizes[index] = size;
        envelope = envelope_len(output, sent)?;
    }
    while !fits(envelope, hit_bytes, output.hits.len()) {
        let Some(index) = output.hits.len().checked_sub(1) else {
            return Err(Busy);
        };
        let size = sizes.remove(index);
        drop_hit(output, index, size.json)?;
        hit_bytes -= size.sent;
        envelope = envelope_len(output, sent)?;
    }
    // A page that loses every hit is an error: an empty result reads as the end
    // of a listing, and as no match for a search.
    if had_hits && output.hits.is_empty() {
        return Err(Busy);
    }
    Ok(())
}

/// Drops the hit at `index`, of `bytes` bytes of JSON.
fn drop_hit(output: &mut SearchOutput, index: usize, bytes: usize) -> Result<()> {
    output.hits.remove(index);
    output.metadata.omitted_bytes = output.metadata.omitted_bytes.saturating_add(bytes as u64);
    let count = &mut output
        .truncated
        .as_mut()
        .ok_or(StorageUnavailable)?
        .hits_dropped;
    *count = count.saturating_add(1);
    Ok(())
}

#[cfg(test)]
mod tests;

use crate::error::*;
use crate::generation::pages;
use fyrr_core::limits::{Json, json_len};
use fyrr_core::mcp::{IdentifierMatches, SearchHit, SearchOutput, Truncation};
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
    /// A compact MCP tool result: plain text alone, without `structuredContent`.
    McpCompact,
    /// An HTTP or CLI JSON answer: the structured JSON alone.
    Json,
}

/// JSON-escaped length of `compact::HIT_SEPARATOR` (`"\n---\n"` -> `\n---\n`).
const COMPACT_SEPARATOR_JSON_BYTES: usize = 7;

/// Size of the MCP tool result, including its text and structured JSON copies.
fn response_len(output: &SearchOutput) -> Result<usize> {
    let value = serde_json::to_value(output).map_err(|_| StorageUnavailable)?;
    let mut result = rmcp::model::CallToolResult::structured(value);
    result.result_type = None;
    serialized_len(&result)
}

/// Size of a compact MCP tool result wrapping `text` alone.
fn compact_result_len(text: String) -> Result<usize> {
    let mut result =
        rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(text)]);
    result.result_type = None;
    serialized_len(&result)
}

/// Size of the answer as `sent` sends it.
fn answer_len(output: &SearchOutput, sent: Sent) -> Result<usize> {
    match sent {
        Sent::Mcp => response_len(output),
        Sent::McpCompact => compact_result_len(crate::serve::compact::format_search(output)),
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

/// A hit appears as JSON, in structured MCP also inside a JSON string in the
/// text copy, and in compact MCP as a JSON-escaped plain-text block.
fn hit_size(rank: usize, hit: &SearchHit, sent: Sent) -> Result<HitSize> {
    match sent {
        Sent::Json => {
            let len = serialized_len(hit)?;
            Ok(HitSize {
                json: len,
                sent: len,
            })
        }
        Sent::Mcp => {
            let json = serialized_json(hit)?;
            let text = std::str::from_utf8(&json).map_err(|_| StorageUnavailable)?;
            Ok(HitSize {
                json: json.len(),
                sent: json.len() + json_len(text, Json::Compact) - 2,
            })
        }
        Sent::McpCompact => {
            let json = serialized_len(hit)?;
            let formatted = crate::serve::compact::format_search_hit(rank, hit);
            Ok(HitSize {
                json,
                sent: json_len(&formatted, Json::Compact) - 2,
            })
        }
    }
}

/// The answer without its hits: the envelope with its counters.
fn envelope_len(output: &SearchOutput, sent: Sent) -> Result<usize> {
    if sent == Sent::McpCompact {
        return if output.hits.is_empty() {
            compact_result_len(crate::serve::compact::format_search(output))
        } else {
            compact_result_len(crate::serve::compact::format_search_notices(output))
        };
    }
    let empty = SearchOutput {
        hits: Vec::new(),
        truncated: output.truncated.clone(),
        identifier: output.identifier.clone(),
        metadata: output.metadata.clone(),
    };
    answer_len(&empty, sent)
}

/// The answer's size from its envelope and the sent bytes of its `hits` hits.
/// Each separating comma or compact hit divider appears between consecutive hits.
fn sized_response_len(envelope: usize, hit_bytes: usize, hits: usize, sent: Sent) -> usize {
    let separator = match sent {
        Sent::Mcp => 2,
        Sent::McpCompact => COMPACT_SEPARATOR_JSON_BYTES,
        Sent::Json => 1,
    };
    envelope + hit_bytes + separator * hits.saturating_sub(1)
}

/// Remove the tracked hit size at `index`, updating `hit_bytes` and any compact
/// rank digits shortened by shifting later hits left.
fn remove_hit_size(
    sizes: &mut Vec<HitSize>,
    hit_bytes: &mut usize,
    index: usize,
    sent: Sent,
) -> usize {
    let size = sizes.remove(index);
    *hit_bytes -= size.sent;
    if sent == Sent::McpCompact {
        let mut power = 10usize;
        while power - 2 < sizes.len() {
            let shifted = power - 2;
            if shifted >= index {
                sizes[shifted].sent -= 1;
                *hit_bytes -= 1;
            }
            let Some(next) = power.checked_mul(10) else {
                break;
            };
            power = next;
        }
    }
    size.json
}

/// Bounded JSON writer that stops immediately once the serialized output
/// would exceed `max`, avoiding allocating an unbounded buffer on overflow.
struct BoundedJson {
    buf: Vec<u8>,
    max: usize,
    overflowed: bool,
}

impl std::io::Write for BoundedJson {
    fn write(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(chunk.len()) > self.max {
            self.overflowed = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "response budget exceeded",
            ));
        }
        self.buf.extend_from_slice(chunk);
        Ok(chunk.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Serialize a JSON search answer once when it fits `max`, stopping without
/// allocating past `max` and falling back to [`fit_response`] only on overflow.
pub(crate) fn encode_json_response(
    output: &mut SearchOutput,
    max: Option<usize>,
) -> Result<Vec<u8>> {
    let Some(max) = max else {
        return serialized_json(output);
    };
    let mut writer = BoundedJson {
        buf: Vec::new(),
        max,
        overflowed: false,
    };
    match serde_json::to_writer(&mut writer, output) {
        Ok(()) => {
            #[cfg(test)]
            BUDGET_SERIALIZED_BYTES.with(|count| count.set(count.get() + writer.buf.len()));
            Ok(writer.buf)
        }
        Err(_) if writer.overflowed => {
            #[cfg(test)]
            BUDGET_SERIALIZED_BYTES.with(|count| count.set(count.get() + writer.buf.len()));
            drop(writer);
            fit_response(output, max, Sent::Json)?;
            serialized_json(output)
        }
        Err(_) => Err(StorageUnavailable),
    }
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
        .enumerate()
        .map(|(index, hit)| hit_size(index + 1, hit, sent))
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
    // The next cursor would pass over the lines that are dropped here.
    if let Some(identifier) = &mut output.identifier {
        *identifier = IdentifierMatches::new(true, None);
    }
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
        let json = remove_hit_size(&mut sizes, &mut hit_bytes, index, sent);
        drop_hit(output, index, json)?;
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
        let lines = hit.lines.take();
        let size = hit_size(index + 1, hit, sent)?;
        // Short content can cost as much as or less than the JSON null.
        if size.sent >= sizes[index].sent {
            hit.excerpt = excerpt;
            hit.content = content;
            hit.lines = lines;
            continue;
        }
        let bytes = match lines {
            Some(lines) => lines.iter().map(|line| line.text.len()).sum(),
            None => excerpt.map_or(0, |e| e.text.len()) + content.map_or(0, |c| c.len()),
        };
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
        let json = remove_hit_size(&mut sizes, &mut hit_bytes, index, sent);
        drop_hit(output, index, json)?;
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

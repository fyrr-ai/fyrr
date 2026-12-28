//! What a change weighs against the writer's bounds, and what is quarantined.

use crate::{Result, WriterError};
use arrow_array::{ArrayRef, ListArray};
use fyrr_core::config::{Config, PermissionsMode};
use fyrr_core::connector::{ChangeOp, DocumentChange};
use fyrr_core::envelope::*;

/// A change with the verdict it is written by: why it is quarantined, if it is.
/// It is judged once, when it is made, and every later step reads the verdict:
/// the quota of its source, what a read stages, what it sends to embed and the
/// rows it writes.
#[derive(Debug)]
pub struct Judged {
    pub(crate) change: Box<DocumentChange>,
    pub(crate) verdict: Option<&'static str>,
}

impl Judged {
    pub fn new(
        config: &Config,
        source: &fyrr_core::config::SourceConfig,
        change: DocumentChange,
    ) -> Self {
        let verdict = quarantine_reason(config, source, &change);
        Self {
            change: Box::new(change),
            verdict,
        }
    }
}

/// Why `change` is quarantined, if it is: what [`Judged::new`] judges it by.
pub(super) fn quarantine_reason(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    change: &DocumentChange,
) -> Option<&'static str> {
    let text_bytes = change
        .sections
        .iter()
        .map(|s| s.text.len() as u64)
        .sum::<u64>();
    let Ok((work, estimate, column)) = weigh_change(config, source, change) else {
        return Some(WriterError::DocumentInvalid.as_str());
    };
    // A delete carries only its ID: it is never quarantined for its size.
    if change.op != ChangeOp::Delete
        && (work > fyrr_storage::group_max_rows()
            || column > crate::apply::COLUMN_BYTES
            || estimate.saturating_add(BASE_BYTES) > config.writer.commit.group_max_bytes.as_u64()
            || text_bytes > config.writer.document_max_bytes.as_u64())
    {
        return Some("document_oversized");
    }
    let mut locations = std::collections::BTreeSet::new();
    let duplicate_section = change.sections.iter().any(|s| {
        !locations.insert(s.location.as_ref().map(|location| {
            let fyrr_core::connector::Location { kind, label, index } = location;
            (kind.as_str(), label.as_deref(), *index)
        }))
    });
    if change.validate().is_err()
        || duplicate_section
        || change.sections.iter().any(|s| {
            s.text.is_empty()
                || s.text.contains('\0')
                // A vector is the record of one chunk, of the namespace's dimension.
                // `s.text` is non-empty here, so `chunks(&s.text).len() != 1` iff
                // its UTF-8 byte length exceeds `MAX_BYTES`.
                || s.vector.as_ref().is_some_and(|vector| {
                    s.text.len() > crate::chunk::MAX_BYTES
                        || fyrr_reader::embedding::validate(
                            vector,
                            config.embedding.vector_dimensions(),
                            config.namespace.settings.dense_element,
                        )
                        .is_err()
                })
        })
    {
        return Some(WriterError::DocumentInvalid.as_str());
    }
    None
}

/// An unchanged observation carries no text or fragments, but keeps the same
/// pending presence of a replacement without rewriting the same revision.
pub enum ContentChange {
    /// A replacement or a delete, with the condition the stored document must meet.
    Write(Judged, Option<fyrr_core::mcp::Filter>),
    Present(EnvelopeDocument),
    /// Deletes and patches of the documents that match a filter, which the
    /// committer finds when it applies the envelope.
    Where(Box<fyrr_core::envelope::FilterWrites>),
}
impl std::fmt::Debug for ContentChange {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Write(..) => "ContentChange::Write",
            Self::Present(_) => "ContentChange::Present",
            Self::Where(_) => "ContentChange::Where",
        })
    }
}

/// The records one change writes and its estimated size, the unit of an envelope's bounds.
/// The rows of `change`, its bytes in an envelope, and those of the widest column of
/// strings of its rows, as [`weigh_change`] bounds it.
pub(super) fn weigh(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    change: &ContentChange,
) -> Result<(u64, u64, u64)> {
    match change {
        ContentChange::Write(judged, condition) => {
            let (work, estimate, column) = weigh_change(config, source, &judged.change)?;
            let condition = match condition {
                Some(condition) => json_bytes(condition)?,
                None => 0,
            };
            Ok((work, estimate + condition, column))
        }
        // The documents it matches are not known yet: only the committer's
        // check of the records it really writes can refuse them.
        ContentChange::Where(writes) => Ok((1, json_bytes(writes)?, 0)),
        ContentChange::Present(document) => {
            let encoded = json_bytes(document)?;
            // The records a patch writes are weighed once for all patches of
            // an envelope, in `check_atomic`.
            let row = if document.intent == DocumentIntent::Patch {
                0
            } else {
                record_estimate(config)
            };
            Ok((1, encoded + row, 0))
        }
    }
}

/// The private connector-map entry consumed by the writer before publication.
pub(super) fn account_roles(
    accounts: &serde_json::Value,
) -> impl Iterator<Item = (&'static str, &str)> {
    ["author", "assignee"].into_iter().flat_map(move |role| {
        accounts
            .get(role)
            .and_then(|a| a.as_array())
            .into_iter()
            .flatten()
            .filter_map(move |account| Some((role, account.as_str()?)))
    })
}

pub(super) fn weigh_change(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    change: &DocumentChange,
) -> Result<(u64, u64, u64)> {
    let encoded = json_bytes(change)?;
    // Every record of the document holds its connector map.
    let map = match change
        .metadata
        .as_ref()
        .and_then(|m| m.connector_map.as_ref())
    {
        Some(map) => json_bytes(map)?,
        None => 0,
    };
    // A short account ID expands to a full token on each record.
    let account_bytes = change
        .metadata
        .as_ref()
        .and_then(|m| m.connector_map.as_ref())
        .and_then(|m| m.get("_fyrr_accounts"))
        .map_or(0, |accounts| {
            account_roles(accounts).count() as u64 * (TOKEN_BYTES + "@assignee=".len() as u64)
        });
    let (mut work, mut column) = (1, 0u64);
    if change.op != ChangeOp::Delete {
        work = 0;
        // Every record holds the metadata of the document with its rights: the token of
        // each reader and container, and the ID of each container.
        let distinct =
            |ids: &[String]| ids.iter().collect::<std::collections::BTreeSet<_>>().len() as u64;
        let tokens = distinct(&change.readers) + distinct(&change.containers);
        let metadata = RECORD_METADATA_BYTES
            + json_bytes(&change.metadata).unwrap_or(0)
            + [&change.source_revision, &change.permission_revision]
                .into_iter()
                .flatten()
                .map(|revision| 2 * revision.len() as u64)
                .sum::<u64>()
            + TOKEN_BYTES * tokens
            + json_bytes(&change.containers)?;
        let fixed = source.permissions == PermissionsMode::Fixed;
        let attributes = json_bytes(&change.attributes)? + account_bytes;
        for section in &change.sections {
            let records = if section.text.is_empty() {
                0
            } else if section.text.len() <= crate::chunk::MAX_BYTES {
                1
            } else {
                crate::chunk::chunks(&section.text).len() as u64
            };
            // The readers of a row: the source's where they are fixed, and the
            // containers of the document, unless the section states its own, which
            // are in the metadata, too.
            let (own, mut readers, containers) = match &section.readers {
                Some(own) => (own.len() as u64, own.len(), 0),
                None => (0, change.readers.len(), change.containers.len()),
            };
            if fixed {
                readers = source.readers.len();
            }
            let readers = (readers + containers) as u64;
            let link = match super::record_uri(&source.provider, change, section) {
                Some(uri) => json_bytes(uri)? + br#","_fyrr_record_uri":"#.len() as u64,
                None => 0,
            };
            let widest = (metadata.saturating_sub(map) + TOKEN_BYTES * own + link)
                .max(TOKEN_BYTES * readers)
                .max(attributes);
            work += records;
            column = column.saturating_add(records.saturating_mul(widest));
        }
    }
    Ok((
        work,
        encoded + work.saturating_mul(record_estimate(config).saturating_add(map + account_bytes)),
        column,
    ))
}

/// The bytes of `value` as compact JSON, counted as they are written: a
/// document is weighed with no copy of its text and vectors.
pub(super) fn json_bytes<T: serde::Serialize + ?Sized>(value: &T) -> Result<u64> {
    fyrr_core::limits::try_json_len(value)
        .map(|len| len as u64)
        .map_err(|_| WriterError::DocumentInvalid)
}

/// A hashed reader as JSON, and the metadata of a record but for what its document
/// states: IDs, digests, counts and names.
pub(super) const TOKEN_BYTES: u64 = "\"tok:\",".len() as u64 + 64;
pub(super) const RECORD_METADATA_BYTES: u64 = 512;

/// What a record adds to the size of an envelope besides its change. A
/// multi-vector attribute adds none: a record holds as many vectors as it
/// carries, which [`listed_bytes`] counts.
pub(crate) fn record_estimate(config: &Config) -> u64 {
    let dimensions = u64::from(config.embedding.vector_dimensions())
        + config
            .namespace
            .settings
            .vectors
            .values()
            .filter(|vector| !vector.multi)
            .map(|vector| u64::from(vector.dimensions))
            .sum::<u64>();
    2048 + dimensions * config.namespace.settings.dense_element.bytes()
}

/// What the lists of the multi-vector attributes in `attributes` hold: the
/// vectors the rows carry, not the room a null row would take.
pub(super) fn listed_bytes(config: &Config, attributes: &[(String, ArrayRef)]) -> u64 {
    config
        .namespace
        .settings
        .vectors
        .iter()
        .filter(|(_, spec)| spec.multi)
        .filter_map(|(name, spec)| {
            let (_, column) = attributes.iter().find(|(named, _)| named == name)?;
            let lists = column.as_any().downcast_ref::<ListArray>()?;
            Some(lists.values().len() as u64 * u64::from(spec.dimensions))
        })
        .sum::<u64>()
        .saturating_mul(config.namespace.settings.dense_element.bytes())
}

/// Of each multi-vector attribute in `attributes`, the most vectors one row
/// carries; none of an attribute whose rows carry none.
pub(crate) fn longest_lists(
    config: &Config,
    attributes: &[(String, ArrayRef)],
) -> std::collections::BTreeMap<String, u64> {
    config
        .namespace
        .settings
        .vectors
        .iter()
        .filter(|(_, spec)| spec.multi)
        .filter_map(|(name, _)| {
            let (_, column) = attributes.iter().find(|(named, _)| named == name)?;
            let lists = column.as_any().downcast_ref::<ListArray>()?;
            let offsets = lists.value_offsets();
            let longest = offsets.windows(2).map(|row| row[1] - row[0]).max()?;
            Some((name.clone(), u64::try_from(longest).ok()?)).filter(|(_, n)| *n > 0)
        })
        .collect()
}

/// What an envelope weighs before its first change.
pub(crate) const BASE_BYTES: u64 = 16384;

/// What the committer may write for a patched document: its record with the
/// text and every attribute at the largest its type holds, and what any record
/// takes besides. The stored record is what the patch keeps, so this is an upper
/// bound for all but a record with very many readers, which the committer
/// refuses when it is written.
pub(crate) fn patch_bound(config: &Config) -> u64 {
    patch_bytes(
        &config.namespace.settings.attributes,
        record_estimate(config),
    )
}
/// The part of `bound` that an envelope of `taken` bytes may weigh within
/// `max`. The estimate only groups envelopes: a patch is never refused for it
/// alone, and the committer refuses the rows that really overrun the limit.
pub(crate) fn within(bound: u64, max: u64, taken: u64) -> u64 {
    bound.min(max.saturating_sub(taken))
}
pub(super) fn patch_bytes(attributes: &fyrr_core::attributes::AttributeSchema, record: u64) -> u64 {
    let attributes: u64 = attributes.values().map(|kind| value_bytes(*kind)).sum();
    crate::chunk::MAX_BYTES as u64 + attributes + record
}
/// The most a value of the type `kind` takes in its column.
pub(super) fn value_bytes(kind: fyrr_core::attributes::AttributeType) -> u64 {
    use fyrr_core::attributes::{AttributeType as T, ElementType as E};
    match kind {
        T::String | T::Bytes => fyrr_core::limits::schema::MAX_VALUE_BYTES as u64,
        T::Int | T::Float | T::Datetime | T::Uint => 8,
        T::Uuid => 16,
        T::Bool => 1,
        // An element takes at least 2 bytes of a row, so a row holds at most
        // `ROW_MAX_BYTES / 2` of them. Strings share the row's bytes besides.
        T::Array(element) => {
            let count = crate::write_api::ROW_MAX_BYTES as u64 / 2;
            match element {
                E::String => crate::write_api::ROW_MAX_BYTES as u64 + 4 * count,
                element => count * value_bytes(element.scalar()),
            }
        }
    }
}

/// Whether `changes` fit the bounds of a single page, which one envelope must.
pub fn check_atomic(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: &[ContentChange],
    attributes: &[(String, ArrayRef)],
) -> Result<()> {
    check_atomic_with_max_rows(
        config,
        source,
        changes,
        attributes,
        fyrr_storage::group_max_rows(),
    )
}

fn check_atomic_with_max_rows(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: &[ContentChange],
    attributes: &[(String, ArrayRef)],
    max_rows: u64,
) -> Result<()> {
    let mut rows = 0u64;
    let mut bytes = BASE_BYTES.saturating_add(listed_bytes(config, attributes));
    let mut column = 0u64;
    let mut upsert = 0;
    for change in changes {
        let (work, estimate, widest) = weigh(config, source, change)?;
        if let ContentChange::Write(judged, _) = change
            && judged.change.op == ChangeOp::Upsert
        {
            // Bound copies before allocating them. Fixed-size vectors are
            // already counted per record by record_estimate.
            if work > 1 {
                for (name, values) in attributes {
                    if config
                        .namespace
                        .settings
                        .vectors
                        .get(name)
                        .is_some_and(|v| !v.multi)
                    {
                        continue;
                    }
                    let size = crate::apply::row_column_size(values.as_ref(), upsert)?;
                    let extra = size.saturating_mul(work - 1);
                    bytes = bytes.saturating_add(extra);
                    column = column.saturating_add(extra);
                }
            }
            upsert += 1;
        }
        rows = rows.saturating_add(work);
        bytes = bytes.saturating_add(estimate);
        column = column.saturating_add(widest);
    }
    if rows > max_rows
        || bytes > config.writer.commit.group_max_bytes.as_u64()
        || column > crate::apply::COLUMN_BYTES
    {
        return Err(WriterError::EnvelopeBoundsInvalid);
    }
    Ok(())
}

/// Split provider batches by actual inserted-record/delete-intent work, without
/// advancing the opaque provider cursor until the final durable sub-envelope.
/// `changes` in pages that each fit the bounds of a commit group, a change
/// that alone exceeds them in a page of its own.
pub(super) fn pages(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: Vec<ContentChange>,
) -> Result<Vec<Vec<ContentChange>>> {
    let mut pages = Vec::new();
    let mut page = Vec::new();
    let mut rows = 0u64;
    let mut bytes = BASE_BYTES;
    let mut column = 0u64;
    for change in changes {
        let (work, estimate, widest) = weigh(config, source, &change)?;
        if !page.is_empty()
            && (rows.saturating_add(work) > fyrr_storage::group_max_rows()
                || column.saturating_add(widest) > crate::apply::COLUMN_BYTES
                || bytes.saturating_add(estimate) > config.writer.commit.group_max_bytes.as_u64())
        {
            pages.push(std::mem::take(&mut page));
            rows = 0;
            bytes = BASE_BYTES;
            column = 0;
        }
        rows = rows.saturating_add(work);
        bytes = bytes.saturating_add(estimate);
        column = column.saturating_add(widest);
        page.push(change);
    }
    if !page.is_empty() || pages.is_empty() {
        pages.push(page);
    }
    Ok(pages)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quarantine_reason_deduplicates_locations_separately_from_root_id() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='bounds'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='s'\ntype='local_files'\npermissions='fixed'\nreaders=['grp:a']\n",
        )
        .unwrap()
        .config;
        let source = &config.sources[0];
        let location = serde_json::json!({"kind": "heading"});
        // `root_id` equals the JSON serialization of `sections[1].location`, while
        // `sections[0].location` is `None`: they must not falsely collide.
        let distinct: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert",
            "root_id": location.to_string(),
            "source_revision": "r1",
            "metadata": {"source_uri": "u", "source_type": "t"},
            "sections": [
                {"text": "a"},
                {"text": "b", "location": location}
            ]
        }))
        .unwrap();
        assert_eq!(quarantine_reason(&config, source, &distinct), None);
        // Two sections without a location still collide and are quarantined.
        let dup_none: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert",
            "root_id": "doc-1",
            "source_revision": "r1",
            "metadata": {"source_uri": "u", "source_type": "t"},
            "sections": [{"text": "a"}, {"text": "b"}]
        }))
        .unwrap();
        assert_eq!(
            quarantine_reason(&config, source, &dup_none),
            Some(WriterError::DocumentInvalid.as_str())
        );
    }

    #[test]
    fn check_atomic_enforces_group_max_rows() {
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='bounds-rows'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='s'\ntype='local_files'\npermissions='fixed'\nreaders=['grp:a']\n",
        )
        .unwrap()
        .config;
        // Raise byte limit well above the batch size so only `max_rows` binds.
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(u64::MAX);
        let source = &config.sources[0];
        let upsert = |id: &str, sections: usize| -> ContentChange {
            let secs: Vec<_> = (0..sections)
                .map(|i| {
                    serde_json::json!({
                        "text": format!("section {i}"),
                        "location": {"kind": "section", "index": i}
                    })
                })
                .collect();
            let change: DocumentChange = serde_json::from_value(serde_json::json!({
                "op": "upsert",
                "root_id": id,
                "source_revision": "r1",
                "metadata": {"source_uri": "u", "source_type": "t"},
                "sections": secs
            }))
            .unwrap();
            ContentChange::Write(Judged::new(&config, source, change), None)
        };
        // Two documents with 2 chunks each = 4 rows: fits `max_rows = 4` exactly.
        let at_limit = vec![upsert("d1", 2), upsert("d2", 2)];
        assert!(check_atomic_with_max_rows(&config, source, &at_limit, &[], 4).is_ok());
        // Still two documents, now 2 + 3 = 5 chunks: exceeds `max_rows = 4` by 1 row.
        let over_by_one_chunk = vec![upsert("d1", 2), upsert("d2", 3)];
        assert_eq!(
            check_atomic_with_max_rows(&config, source, &over_by_one_chunk, &[], 4).err(),
            Some(WriterError::EnvelopeBoundsInvalid)
        );
        // Patches whose `patch_bound` exceeds `group_max_bytes` still pass when
        // the envelope itself fits, and fail once actual bytes exceed the bound.
        let patch = ContentChange::Present(EnvelopeDocument {
            pre_index: None,
            root_id: "p1".into(),
            intent: DocumentIntent::Patch,
            source_revision: Some("r1".into()),
            revision_order: Some(1),
            expected_prior_revision: None,
            permission_revision: None,
            records: 0,
            patch: None,
            condition: None,
        });
        let patch_size = json_bytes(&match &patch {
            ContentChange::Present(doc) => doc,
            _ => unreachable!(),
        })
        .unwrap();
        let exact = BASE_BYTES + patch_size;
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(exact);
        assert!(
            check_atomic_with_max_rows(&config, source, std::slice::from_ref(&patch), &[], 4)
                .is_ok()
        );
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(exact - 1);
        assert_eq!(
            check_atomic_with_max_rows(&config, source, &[patch], &[], 4).err(),
            Some(WriterError::EnvelopeBoundsInvalid)
        );
    }

    /// Checking `s.text.len() > MAX_BYTES` for a vector section matches
    /// `chunks(&s.text).len() != 1` across empty, whitespace, ASCII and
    /// multi-byte UTF-8 boundary inputs, and `weigh_change` counts the same
    /// chunks.
    #[test]
    fn vector_section_length_bound_matches_chunk_count_on_utf8_boundaries() {
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='bounds-utf8'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=4\n\
             [[sources]]\nid='s'\ntype='local_files'\npermissions='fixed'\nreaders=['grp:a']\n",
        )
        .unwrap()
        .config;
        config.writer.document_max_bytes = fyrr_core::units::ByteSize::bytes(u64::MAX);
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(u64::MAX);
        let source = &config.sources[0];
        let max = crate::chunk::MAX_BYTES;
        let cases = [
            String::new(),
            " ".into(),
            "a".into(),
            "ž".into(),
            "a".repeat(max - 1),
            "a".repeat(max),
            "a".repeat(max + 1),
            // 2-byte UTF-8 ("ž") at and past MAX_BYTES.
            "ž".repeat(max / 2),
            format!("{}a", "ž".repeat(max / 2)),
            "ž".repeat(max / 2 + 1),
            // 3-byte UTF-8 ("中") straddling MAX_BYTES (16384 = 5461*3 + 1).
            "中".repeat(max / 3),
            format!("{}a", "中".repeat(max / 3)),
            format!("{}ž", "中".repeat(max / 3)),
            "中".repeat(max / 3 + 1),
            // 4-byte UTF-8 ("😀") at and past MAX_BYTES, plus structural breaks.
            "😀".repeat(max / 4),
            format!("{}a", "😀".repeat(max / 4)),
            format!("{}\n\n{}", "a".repeat(max - 4), "bc"),
            format!("{}\n\n{}", "a".repeat(max - 4), "bcd"),
        ];
        for text in cases {
            let change: DocumentChange = serde_json::from_value(serde_json::json!({
                "op": "upsert",
                "root_id": "doc",
                "source_revision": "r1",
                "metadata": {"source_uri": "u", "source_type": "t"},
                "sections": [{"text": text, "vector": [1.0, 0.0, 0.0, 0.0]}]
            }))
            .unwrap();
            let chunks = crate::chunk::chunks(&text).len();
            let expected = if chunks != 1 {
                Some(WriterError::DocumentInvalid.as_str())
            } else {
                None
            };
            assert_eq!(
                quarantine_reason(&config, source, &change),
                expected,
                "len={} chunks={chunks}",
                text.len()
            );
            let (work, _, _) = weigh_change(&config, source, &change).unwrap();
            assert_eq!(work, chunks as u64, "weigh_change len={}", text.len());
        }
    }
}

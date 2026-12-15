use super::*;

/// A cursor of `selector` at the position `after`, `offset`.
fn cursor(selector: FetchSelector, after: (String, String, String), offset: usize) -> FetchCursor {
    FetchCursor {
        namespace: "n".into(),
        subject: "s".into(),
        content_version: 7,
        expires: 9,
        selector,
        position: CursorPosition { after, offset },
    }
}

#[test]
fn list_cursor_maximum_identifiers_and_windows_fit_and_roundtrip() {
    let documents: Vec<_> = (0..5)
        .map(|index| FetchDocument {
            source_id: format!("{}{}", "\u{1}".repeat(511), index),
            root_id: "\\".repeat(512),
            window: Some(FetchWindow {
                record_id: "\"".repeat(512),
                revision: "\u{1}".repeat(256),
                start: u32::MAX,
                end: Some(u32::MAX),
                context: None,
            }),
        })
        .collect();
    let after = ("s".repeat(63), "\"".repeat(512), "\\".repeat(512));
    let widest = FetchCursor {
        namespace: "n".repeat(63),
        subject: "s".repeat(71),
        content_version: u64::MAX,
        expires: i64::MAX,
        ..cursor(
            FetchSelector::Documents {
                documents: documents.clone(),
                index: 4,
            },
            after.clone(),
            usize::MAX,
        )
    };
    let bytes = serde_json::to_vec(&widest).unwrap();
    assert!(
        bytes.len() + 65 <= fyrr_core::limits::mcp::MAX_CURSOR_BYTES,
        "{}",
        bytes.len() + 65
    );
    let decoded: FetchCursor = serde_json::from_slice(&bytes).unwrap();
    let FetchSelector::Documents {
        documents: read,
        index: 4,
    } = decoded.selector
    else {
        panic!("document cursor")
    };
    assert_eq!(read, documents);
    assert_eq!(decoded.position.after, after);
    assert_eq!(decoded.position.offset, usize::MAX);
}

/// Each selector reads back as written; a cursor of the form before one
/// struct held them is refused, so it answers `stale_cursor`.
#[test]
fn every_selector_round_trips_and_the_earlier_form_is_refused() {
    const EARLIER_DOCUMENT: &str = concat!(
        "{\"namespace\":\"n\",\"subject\":\"s\",\"content_version\":7,\"expires\"",
        ":9,\"uri\":null,\"source\":null,\"root\":null,\"after\":[\"a\",\"b\",\"c\"",
        "],\"offset\":2,\"documents\":\"AQMAc3JjBAByb290AQMAcmVjRwBzaGEyNT",
        "Y6MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMD",
        "AwMDAwMDAwMDAwMDAwMDAwMDAwMAUAAAAAAwAAAA\"}",
    );
    const EARLIER_ROOT: &str = concat!(
        "{\"namespace\":\"n\",\"subject\":\"s\",\"content_version\":7,\"expires\"",
        ":9,\"uri\":null,\"source\":\"src\",\"root\":\"root\",\"after\":",
        "[\"a\",\"b\",\"c\"],\"offset\":2}",
    );
    for earlier in [EARLIER_DOCUMENT, EARLIER_ROOT] {
        assert!(
            serde_json::from_str::<FetchCursor>(earlier).is_err(),
            "{earlier}"
        );
    }

    let document = FetchDocument {
        source_id: "src".into(),
        root_id: "root".into(),
        window: Some(FetchWindow {
            record_id: "rec".into(),
            revision: format!("sha256:{}", "0".repeat(64)),
            start: 5,
            end: None,
            context: Some(3),
        }),
    };
    let other = FetchDocument {
        source_id: "other".into(),
        root_id: "other".into(),
        window: None,
    };
    let at = || ("a".to_owned(), "b".to_owned(), "c".to_owned());
    for written in [
        cursor(
            FetchSelector::Documents {
                documents: vec![document.clone()],
                index: 0,
            },
            at(),
            2,
        ),
        cursor(
            FetchSelector::Documents {
                documents: vec![document, other],
                index: 1,
            },
            Default::default(),
            0,
        ),
        cursor(
            FetchSelector::Uri("https://example.test/\"x".into()),
            at(),
            2,
        ),
        cursor(
            FetchSelector::SourceRoot {
                source: "src".into(),
                root: "root".into(),
            },
            at(),
            0,
        ),
    ] {
        let bytes = serde_json::to_vec(&written).unwrap();
        let read: FetchCursor = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(serde_json::to_vec(&read).unwrap(), bytes);
    }
}

/// Generated text of 1 to `max` bytes, of any characters.
fn bounded_text(rng: &mut fyrr_test_support::testgen::Rng, max: usize) -> String {
    let mut text = rng.text(max);
    text.truncate(text.floor_char_boundary(max));
    if text.is_empty() {
        text.push('a');
    }
    text
}

/// 1 to 5 documents with identifiers at and below their bounds, each with or
/// without a window, which has an end or a context.
fn generated_documents(rng: &mut fyrr_test_support::testgen::Rng) -> Vec<FetchDocument> {
    (0..rng.between(1, 5))
        .map(|_| FetchDocument {
            source_id: bounded_text(rng, 512),
            root_id: bounded_text(rng, 512),
            window: rng.chance(0.6).then(|| {
                let bound = u32::try_from(rng.below(u64::from(u32::MAX) + 1)).unwrap();
                let end = rng.chance(0.5);
                FetchWindow {
                    record_id: bounded_text(rng, 512),
                    revision: bounded_text(rng, 256),
                    start: *rng.pick(&[0, 1, u32::MAX, bound]),
                    end: end.then_some(bound),
                    context: (!end).then_some(bound),
                }
            }),
        })
        .collect()
}

/// The cursor of `documents`, as written.
fn documents_cursor(documents: Vec<FetchDocument>) -> String {
    let selector = FetchSelector::Documents {
        documents,
        index: 0,
    };
    let after = ("a".into(), "b".into(), "c".into());
    serde_json::to_string(&cursor(selector, after, 2)).unwrap()
}

/// Generated document lists read back from their cursor unchanged; and a
/// cursor whose documents are generated or mutated bytes is refused or read,
/// never panics, and when read is written back byte for byte: one state has
/// one cursor.
#[test]
fn cursor_documents_round_trip_and_read_only_their_one_encoding() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let mut rng = fyrr_test_support::testgen::Rng::new(91);
    for case in 0..4_000 {
        let documents = generated_documents(&mut rng);
        let written = documents_cursor(documents.clone());
        let read: FetchCursor = serde_json::from_str(&written).unwrap();
        let FetchSelector::Documents {
            documents: read, ..
        } = read.selector
        else {
            panic!("case {case}: a document cursor")
        };
        assert_eq!(read, documents, "case {case}");

        // The encoded documents of the cursor, as bytes.
        let (head, rest) = written.split_once("\"documents\":\"").unwrap();
        let (encoded, tail) = rest.split_once('"').unwrap();
        let mut bytes = URL_SAFE_NO_PAD.decode(encoded).unwrap();
        let replaced = match rng.below(4) {
            0 => {
                for _ in 0..rng.between(1, 3) {
                    let at = rng.index(bytes.len());
                    match rng.below(4) {
                        0 => drop(bytes.remove(at)),
                        1 => bytes[at] = rng.next_u64().to_le_bytes()[0],
                        2 => bytes.insert(at, *rng.pick(&[0, 1, 2, 5, 6, 0xff])),
                        _ => bytes.truncate(at),
                    }
                }
                URL_SAFE_NO_PAD.encode(&bytes)
            }
            1 => URL_SAFE_NO_PAD.encode(rng.bytes(64)),
            // Another last character: base64 whose unused bits are set.
            2 => {
                let mut text = encoded.to_owned();
                let last = text.pop().unwrap();
                let other = *rng.pick(&['A', 'B', 'Q', 'g', 'w', '_', '-', '=']);
                format!("{text}{}", if other == last { 'z' } else { other })
            }
            _ => rng.text(32),
        };
        let cursor = format!(
            "{head}\"documents\":{}{tail}",
            serde_json::to_string(&replaced).unwrap()
        );
        if let Ok(read) = serde_json::from_str::<FetchCursor>(&cursor) {
            assert_eq!(
                serde_json::to_string(&read).unwrap(),
                cursor,
                "case {case}: a second encoding of a cursor"
            );
        }
    }
}

/// A continuation selects the rows after its record in the order of
/// `locator_scan`, which orders records of one `record_order` by their ID; a
/// record cut short is read again.
#[tokio::test]
async fn a_cursor_boundary_selects_the_rows_after_it_in_locator_order() {
    use arrow_array::{RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    type Row = (&'static str, &'static str, &'static str, u64);
    let rows: [Row; 8] = [
        // Another source sharing `(root_id, record_id)` with `("s", "r", "b")`
        // precedes it in the batch so `cursor_order` must match `source_id`
        // across all rows rather than stopping at a `limit(1)` hit.
        ("a", "r", "b", 99),
        ("s", "q", "w", 0),
        ("s", "r", "a", 1),
        ("s", "r", "b", 1),
        ("s", "r", "c", 1),
        ("s", "r", "d", 0x1_0000_0000),
        ("s", "t", "y", 0),
        ("t", "a", "z", 0),
    ];
    let text = |field: fn(&Row) -> &'static str| {
        Arc::new(StringArray::from_iter_values(rows.iter().map(field))) as arrow_array::ArrayRef
    };
    let batch = RecordBatch::try_from_iter([
        ("source_id", text(|row| row.0)),
        ("root_id", text(|row| row.1)),
        ("record_id", text(|row| row.2)),
        (
            "record_order",
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.3))),
        ),
    ])
    .unwrap();
    let schema = Arc::new(Schema::new(
        ["source_id", "root_id", "record_id"]
            .map(|name| Field::new(name, DataType::Utf8, false))
            .into_iter()
            .chain([Field::new("record_order", DataType::UInt64, false)])
            .collect::<Vec<_>>(),
    ));
    let dataset = lance::Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        "memory://cursor-boundary",
        None,
    )
    .await
    .unwrap();
    let after = async |record: &str, offset| {
        let position = CursorPosition {
            after: ("s".into(), "r".into(), record.into()),
            offset,
        };
        let order = super::page::cursor_order(&dataset, &position)
            .await
            .unwrap();
        let mut scan = dataset.scan();
        scan.project(&["record_id"]).unwrap();
        scan.filter(&format!(
            "true{}",
            super::page::cursor_boundary(&position, order)
        ))
        .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        // The rows are listed in locator order.
        let mut ids: Vec<_> = strings(&batch, "record_id")
            .unwrap()
            .iter()
            .flatten()
            .collect();
        ids.sort_by_key(|id| rows.iter().rposition(|row| row.2 == *id));
        ids.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };
    assert_eq!(after("b", 0).await, ["c", "d", "y", "z"]);
    assert_eq!(after("b", 3).await, ["b", "c", "d", "y", "z"]);
    // Colliding `(root_id, record_id)` on another source resolves its own order;
    // an unknown source is rejected as `StaleCursor`.
    let other_source = CursorPosition {
        after: ("a".into(), "r".into(), "b".into()),
        offset: 0,
    };
    assert_eq!(
        super::page::cursor_order(&dataset, &other_source)
            .await
            .unwrap(),
        99
    );
    let missing_source = CursorPosition {
        after: ("missing".into(), "r".into(), "b".into()),
        offset: 0,
    };
    assert_eq!(
        super::page::cursor_order(&dataset, &missing_source)
            .await
            .unwrap_err(),
        StaleCursor
    );
    // `char_bounds` handles empty strings, combining marks, multi-byte UTF-8,
    // 4-byte emoji, and window offsets at and past the end in one pass.
    let sample = "αe\u{0301}🦀z";
    let (len, b, e) = super::page::char_bounds(sample, 1, 4);
    assert_eq!((len, &sample[b..e]), (5, "e\u{0301}🦀"));
    let (len, b, e) = super::page::char_bounds(sample, 3, 99);
    assert_eq!((len, &sample[b..e]), (5, "🦀z"));
    let (len, b, e) = super::page::char_bounds(sample, 2, 2);
    assert_eq!((len, &sample[b..e]), (5, ""));
    assert_eq!(super::page::char_bounds("", 0, 5), (0, 0, 0));
}

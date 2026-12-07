use super::*;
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
    let legacy = CursorWire {
        namespace: "n".repeat(63).into(),
        subject: "s".repeat(71).into(),
        content_version: u64::MAX,
        expires: i64::MAX,
        uri: None,
        source: None,
        root: None,
        after: Cow::Owned(("s".repeat(63), "\"".repeat(512), "\\".repeat(512))),
        offset: usize::MAX,
        documents: Some(Cow::Owned(documents.clone())),
        document_index: 4,
    };
    let cursor = FetchCursor::try_from(legacy.clone()).unwrap();
    let bytes = serde_json::to_vec(&cursor).unwrap();
    assert_eq!(bytes, serde_json::to_vec(&legacy).unwrap());
    assert!(
        bytes.len() + 65 <= fyrr_core::limits::mcp::MAX_CURSOR_BYTES,
        "{}",
        bytes.len() + 65
    );
    let decoded: FetchCursor = serde_json::from_slice(&bytes).unwrap();
    let FetchCursor::Documents(decoded) = decoded else {
        panic!("document cursor")
    };
    assert_eq!(decoded.documents, documents);
    assert_eq!(decoded.position.after, *legacy.after);
}

#[test]
fn cursor_wire_bytes_preserve_lookup_and_document_envelopes() {
    const LEGACY_DOCUMENT: &str = concat!(
        "{\"namespace\":\"n\",\"subject\":\"s\",\"content_version\":7,\"expires\"",
        ":9,\"uri\":null,\"source\":null,\"root\":null,\"after\":[\"a\",\"b\",\"c\"",
        "],\"offset\":2,\"documents\":\"AQMAc3JjBAByb290AQMAcmVjRwBzaGEyNT",
        "Y6MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMD",
        "AwMDAwMDAwMDAwMDAwMDAwMDAwMAUAAAAAAwAAAA\"}",
    );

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
    let base = CursorWire {
        namespace: "n".into(),
        subject: "s".into(),
        content_version: 7,
        expires: 9,
        uri: None,
        source: None,
        root: None,
        after: Cow::Owned(("a".into(), "b".into(), "c".into())),
        offset: 2,
        documents: Some(Cow::Owned(vec![document])),
        document_index: 0,
    };

    assert_eq!(serde_json::to_string(&base).unwrap(), LEGACY_DOCUMENT);
    let mut uri = base.clone();
    uri.documents = None;
    uri.uri = Some("https://example.test/\"x".into());
    let mut root = base.clone();
    root.documents = None;
    root.source = Some("src".into());
    root.root = Some("root".into());
    let mut continuation = base.clone();
    continuation
        .documents
        .as_mut()
        .unwrap()
        .to_mut()
        .push(FetchDocument {
            source_id: "other".into(),
            root_id: "other".into(),
            window: None,
        });
    continuation.document_index = 1;
    for wire in [base, uri, root, continuation] {
        let before = serde_json::to_vec(&wire).unwrap();
        let cursor = FetchCursor::try_from(wire).unwrap();
        assert_eq!(serde_json::to_vec(&cursor).unwrap(), before);
        let decoded: FetchCursor = serde_json::from_slice(&before).unwrap();
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), before);
    }
}

/// Generated text of 1 to `max` bytes, of any characters.
fn bounded_text(rng: &mut fyrr_core::testgen::Rng, max: usize) -> String {
    let mut text = rng.text(max);
    text.truncate(text.floor_char_boundary(max));
    if text.is_empty() {
        text.push('a');
    }
    text
}

/// 1 to 5 documents with identifiers at and below their bounds, each with or
/// without a window, which has an end or a context.
fn generated_documents(rng: &mut fyrr_core::testgen::Rng) -> Vec<FetchDocument> {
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
    let wire = CursorWire {
        namespace: "n".into(),
        subject: "s".into(),
        content_version: 7,
        expires: 9,
        uri: None,
        source: None,
        root: None,
        after: Cow::Owned(("a".into(), "b".into(), "c".into())),
        offset: 2,
        documents: Some(Cow::Owned(documents)),
        document_index: 0,
    };
    serde_json::to_string(&FetchCursor::try_from(wire).unwrap()).unwrap()
}

/// Generated document lists read back from their cursor unchanged; and a
/// cursor whose documents are generated or mutated bytes is refused or read,
/// never panics, and when read is written back byte for byte: one state has
/// one cursor.
#[test]
fn cursor_documents_round_trip_and_read_only_their_one_encoding() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let mut rng = fyrr_core::testgen::Rng::new(91);
    for case in 0..4_000 {
        let documents = generated_documents(&mut rng);
        let written = documents_cursor(documents.clone());
        let FetchCursor::Documents(read) = serde_json::from_str(&written).unwrap() else {
            panic!("case {case}: a document cursor")
        };
        assert_eq!(read.documents, documents, "case {case}");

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

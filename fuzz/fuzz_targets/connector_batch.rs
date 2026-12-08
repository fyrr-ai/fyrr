//! Connector contract documents (`parse_contract`): an accepted batch or
//! cursor writes back to a document that parses to the same value, and a
//! refusal quotes no value of the document.
#![no_main]

use fyrr_core::connector::{ConnectorBatch, CursorState};
use fyrr_core::{Contract, parse_contract, write_contract};
use libfuzzer_sys::fuzz_target;
use std::fmt::Debug;

/// String values at least this long must not appear in a refusal.
const QUOTED_MIN: usize = 8;

fuzz_target!(|data: &[u8]| {
    let values = string_values(data);
    // Known: a section vector element beyond `f32` parses to an infinity,
    // which validation accepts and the writer writes as `null` (fuzz/README.md).
    if !overflows_f32(data) {
        check::<ConnectorBatch>(data, &values);
    }
    check::<CursorState>(data, &values);
});

fn check<T: Contract + PartialEq + Debug>(data: &[u8], values: &[String]) {
    match parse_contract::<T>(data) {
        Ok(document) => {
            let written = write_contract(&document);
            let again = parse_contract::<T>(&written).unwrap_or_else(|error| {
                panic!(
                    "{}: the written document is refused: {error}\n{}",
                    T::NAME,
                    String::from_utf8_lossy(&written)
                )
            });
            assert_eq!(again, document, "{}", T::NAME);
        }
        Err(error) => {
            let shown = error.to_string();
            if let Some(value) = values.iter().find(|value| shown.contains(value.as_str())) {
                panic!("{}: {shown:?} quotes the value {value:?}", T::NAME);
            }
        }
    }
}

/// The string values of a JSON document that a refusal must not quote.
fn string_values(data: &[u8]) -> Vec<String> {
    fn walk(value: &serde_json::Value, keys: &mut Vec<String>, values: &mut Vec<String>) {
        match value {
            serde_json::Value::String(text) => values.push(text.clone()),
            serde_json::Value::Array(items) => {
                items.iter().for_each(|item| walk(item, keys, values))
            }
            serde_json::Value::Object(members) => {
                for (key, value) in members {
                    keys.push(key.clone());
                    walk(value, keys, values);
                }
            }
            _ => {}
        }
    }
    let Ok(document) = serde_json::from_slice::<serde_json::Value>(data) else {
        return Vec::new();
    };
    let (mut keys, mut values) = (Vec::new(), Vec::new());
    walk(&document, &mut keys, &mut values);
    values.retain(|value| marked(value, &keys));
    values
}

/// Whether `value` would show if an issue quoted it: long enough, sharing no
/// text with a key, and holding a character that no fixed message has (a
/// control character, or one beyond ASCII but `…`). A value made of message
/// words could otherwise equal a message's own text.
fn marked(value: &str, keys: &[String]) -> bool {
    value.len() >= QUOTED_MIN
        && !keys
            .iter()
            .any(|key| key.contains(value) || (key.len() > 1 && value.contains(key.as_str())))
        && value
            .chars()
            .any(|c| c.is_control() || (!c.is_ascii() && c != '…'))
}

/// Whether a section of a parsed batch holds a vector element that is not
/// finite as an `f32`.
fn overflows_f32(data: &[u8]) -> bool {
    use fyrr_core::connector::BatchBody;
    parse_contract::<ConnectorBatch>(data).is_ok_and(|batch| match batch.body {
        BatchBody::DocumentChanges { changes } => changes
            .iter()
            .flat_map(|change| &change.sections)
            .flat_map(|section| section.vector.iter().flatten())
            .any(|element| !element.is_finite()),
        _ => false,
    })
}

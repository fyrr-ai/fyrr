//! `fyrr_core::config::parse` and the checks `fyrr config check` runs on the
//! file: a parsed configuration writes back to text that parses to the same
//! configuration, and no refusal quotes a value of the file.
#![no_main]

use fyrr_core::config::{Issue, parse};
use libfuzzer_sys::fuzz_target;

/// String values of the file at least this long must not appear in an issue;
/// shorter ones could be words of a message by chance.
const QUOTED_MIN: usize = 8;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let values = string_values(text);
    let quoted = |issue: &Issue| {
        let shown = issue.to_string();
        // What follows `, expected ` comes from the types: it lists the
        // allowed values, which a file value may equal.
        let found = shown
            .rsplit_once(", expected ")
            .map_or(shown.as_str(), |(found, _)| found);
        if let Some(value) = values.iter().find(|value| found.contains(value.as_str())) {
            panic!("issue {shown:?} quotes the file value {value:?}");
        }
    };
    let loaded = match parse(text) {
        Ok(loaded) => loaded,
        Err(issue) => return quoted(&issue),
    };
    loaded.validate().iter().for_each(quoted);
    let env = |_: &str| None;
    loaded.missing_secrets(&env).iter().for_each(quoted);
    let _ = loaded.effective_values(&env);

    let written = toml::to_string(&loaded.config).expect("a parsed configuration serializes");
    let again = parse(&written)
        .unwrap_or_else(|issue| panic!("the written configuration is refused: {issue}\n{written}"));
    assert_eq!(
        toml::to_string(&again.config).expect("serializes"),
        written,
        "the configuration changed in a write and a parse"
    );
});

/// The string values of the file, where it is a TOML table, that an issue must
/// not quote; a secret's variable is named in issues about it.
fn string_values(text: &str) -> Vec<String> {
    fn walk(value: &toml::Value, keys: &mut Vec<String>, values: &mut Vec<String>) {
        match value {
            toml::Value::String(text) => values.push(text.clone()),
            toml::Value::Array(items) => items.iter().for_each(|item| walk(item, keys, values)),
            // `{ env = "NAME" }` names a secret's variable, which an issue
            // about the secret names.
            toml::Value::Table(table) if table.len() == 1 && table.contains_key("env") => {}
            toml::Value::Table(table) => {
                for (key, value) in table {
                    keys.push(key.clone());
                    walk(value, keys, values);
                }
            }
            _ => {}
        }
    }
    let Ok(table) = toml::from_str::<toml::Table>(text) else {
        return Vec::new();
    };
    let (mut keys, mut values) = (Vec::new(), Vec::new());
    walk(&toml::Value::Table(table), &mut keys, &mut values);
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

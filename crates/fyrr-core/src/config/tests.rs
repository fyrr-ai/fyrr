//! Properties of [`super::parse`] on generated files, each against an oracle
//! written apart from the code.
use super::{
    CommitConfig, DirectoryConfig, IdentityConfig, MaintenanceConfig, ReaderConfig, Severity,
    SourceIntervals, WriterConfig, WriterServeConfig, is_namespace_name, parse,
};
use fyrr_test_support::testgen::Rng;
use serde_json::Value as Json;

const EXAMPLE: &str = include_str!("../../../../config/fyrr.example.toml");
const SCHEMA: &str = include_str!("../../../../schemas/config.schema.json");

/// What a file leaves out of a table is what `Default` gives for the table.
#[test]
fn default_is_what_an_empty_table_reads_as() {
    fn same<T: Default + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>() {
        assert_eq!(T::default(), toml::from_str::<T>("").unwrap());
    }
    same::<IdentityConfig>();
    same::<DirectoryConfig>();
    same::<ReaderConfig>();
    same::<WriterConfig>();
    same::<CommitConfig>();
    same::<MaintenanceConfig>();
    same::<WriterServeConfig>();
    same::<SourceIntervals>();
}

/// The example file with one table of it changed by `change`, as TOML text.
fn example_with(change: impl FnOnce(&mut toml::Table)) -> String {
    let mut table: toml::Table = toml::from_str(EXAMPLE).unwrap();
    change(&mut table);
    toml::to_string(&table).unwrap()
}

/// The table at `path` (keys, `sources` by index 0) of `table`.
fn table_at<'a>(table: &'a mut toml::Table, path: &[&str]) -> &'a mut toml::Table {
    path.iter()
        .fold(table, |table, key| match &mut table[*key] {
            toml::Value::Table(inner) => inner,
            toml::Value::Array(items) => items[0].as_table_mut().unwrap(),
            other => panic!("{key} is {other}"),
        })
}

/// Whether `text` is refused, by the parser or by validation at `path`.
fn refused_at(text: &str, path: &str) -> bool {
    parse(text).map_or(true, |loaded| {
        loaded
            .validate()
            .iter()
            .any(|issue| issue.severity == Severity::Error && issue.path == path)
    })
}

/// Mutations of the example file: generated characters of every class
/// inserted, bytes cut out and lines repeated (a repeated key or table), at
/// any character boundary. The parser never panics, a refusal points at a
/// line and column inside the text, and a file it accepts is read the same,
/// with the same issues, from the table it was read into.
#[test]
fn any_text_is_parsed_or_refused_at_a_position_in_it() {
    let mut rng = Rng::new(4242);
    let breakers = ['=', '[', ']', '"', '\'', '\n', '{', '}', ',', '.', '#', 'é'];
    let mut accepted = 0;
    for case in 0..2_000 {
        let mut text = EXAMPLE.to_owned();
        let mut changes = Vec::new();
        if rng.chance(0.1) {
            text = rng.text(64);
            changes.push(format!("replace all with {text:?}"));
        }
        for _ in 0..rng.between(1, 3) {
            let at = text.floor_char_boundary(rng.index(text.len() + 1));
            match rng.below(3) {
                0 => {
                    let chars = rng.size(4);
                    let inserted = rng.text_from(&breakers, chars);
                    text.insert_str(at, &inserted);
                    changes.push(format!("insert {inserted:?} at {at}"));
                }
                1 => {
                    let end = text.floor_char_boundary(at + rng.index(12));
                    changes.push(format!("cut {:?} at {at}", &text[at..end]));
                    text.replace_range(at..end, "");
                }
                _ => {
                    let start = text[..at].rfind('\n').map_or(0, |at| at + 1);
                    let end = text[at..].find('\n').map_or(text.len(), |end| at + end);
                    let line = text[start..end].to_owned();
                    changes.push(format!("repeat line {line:?}"));
                    text.insert_str(end, &format!("\n{line}"));
                }
            }
        }
        let context = format!("case {case}: {changes:?}");
        let parsed = std::panic::catch_unwind(|| parse(&text))
            .unwrap_or_else(|_| panic!("{context}: the parser panicked"));
        match parsed {
            Err(issue) => {
                let (line, column) = issue
                    .path
                    .split_once(':')
                    .and_then(|(l, c)| Some((l.parse::<usize>().ok()?, c.parse::<usize>().ok()?)))
                    .unwrap_or_else(|| panic!("{context}: no position in {issue}"));
                let lines: Vec<&str> = text.split('\n').collect();
                assert!(
                    (1..=lines.len()).contains(&line)
                        && (1..=lines[line - 1].len() + 1).contains(&column),
                    "{context}: {issue} is outside the text"
                );
            }
            Ok(loaded) => {
                accepted += 1;
                let issues = loaded.validate();
                let again = parse(&toml::to_string(&loaded.raw).unwrap())
                    .unwrap_or_else(|issue| panic!("{context}: read back: {issue}"));
                assert_eq!(again.config, loaded.config, "{context}");
                assert_eq!(again.validate(), issues, "{context}");
            }
        }
    }
    assert!((200..1_800).contains(&accepted), "{accepted} accepted");
}

/// The schema node `node` stands for: its `$ref` followed, and the object
/// branch of an optional value.
fn resolved<'a>(schema: &'a Json, node: &'a Json) -> &'a Json {
    if let Some(reference) = node.get("$ref").and_then(Json::as_str) {
        return resolved(schema, schema.pointer(&reference[1..]).unwrap());
    }
    let branches = node.get("anyOf").and_then(Json::as_array);
    match branches.and_then(|b| b.iter().find(|b| b.get("type") != Some(&"null".into()))) {
        Some(branch) => resolved(schema, branch),
        None => node,
    }
}

/// A key a table of the file does not declare is refused, whatever it holds:
/// a known key in another case, with a character more or less, surrounded by
/// whitespace, with a control character, or any text. The oracle is the
/// published schema: every key it does not list for a closed table.
#[test]
fn a_key_the_schema_does_not_list_is_refused() {
    let schema: Json = serde_json::from_str(SCHEMA).unwrap();
    let tables: [&[&str]; 12] = [
        &[],
        &["namespace"],
        &["storage"],
        &["storage", "access_key_id"],
        &["embedding"],
        &["identity"],
        &["identity", "directory"],
        &["reader"],
        &["writer"],
        &["sources"],
        &["sources", "intervals"],
        &["identity", "hashing_key"],
    ];
    let mut rng = Rng::new(77);
    for case in 0..3_000 {
        let path = *rng.pick(&tables);
        let mut node = resolved(&schema, &schema);
        for key in path {
            node = resolved(&schema, &node["properties"][key]);
            if let Some(items) = node.get("items") {
                node = resolved(&schema, items);
            }
        }
        let known: Vec<&String> = node["properties"]
            .as_object()
            .map(|properties| properties.keys().collect())
            .unwrap_or_default();
        assert_eq!(
            node.get("additionalProperties"),
            Some(&Json::Bool(false)),
            "{path:?} is a closed table"
        );
        let near = known
            .get(rng.index(known.len()))
            .map_or("env", |k| k.as_str());
        let key = match rng.below(5) {
            0 => near.to_uppercase(),
            1 => format!("{near}{}", rng.char_from(&['s', '_', '-'])),
            2 => near[..near.len() - 1].to_owned(),
            3 => {
                let (before, after) = (rng.index(2), rng.index(2) + 1);
                format!(
                    "{}{near}{}",
                    rng.text_from(&[' ', '\t'], before),
                    rng.text_from(&[' ', '\u{1}'], after)
                )
            }
            _ => rng.text(8),
        };
        if known.iter().any(|known| **known == key) {
            continue;
        }
        let text = example_with(|table| {
            table_at(table, path).insert(key.clone(), toml::Value::Integer(1));
        });
        let context = format!("case {case}: {key:?} in {path:?}");
        let Err(issue) = parse(&text) else {
            panic!("{context}: accepted");
        };
        // A secret reference names its one key in its own message.
        let named = if path.last() == Some(&"hashing_key") || path.last() == Some(&"access_key_id")
        {
            "a secret reference has exactly one key"
        } else {
            "unknown field"
        };
        assert!(issue.message.starts_with(named), "{context}: {issue}");
    }
}

/// The documented rule of a name: a first character of `first`, then
/// characters of `rest`, at most `most` bytes in all.
fn documented(value: &str, (first, rest, most): Rule) -> bool {
    let mut chars = value.chars();
    chars.next().is_some_and(first) && value.len() <= most && chars.all(rest)
}

/// The first character, the others and the most bytes of a name.
type Rule = (fn(char) -> bool, fn(char) -> bool, usize);

/// Generated names, with every kind of whitespace and control character
/// around and inside them and lengths about the bound, are accepted exactly
/// when the documented rule accepts them: the namespace name, a source's id
/// and type (by validation), and the variable a secret names (by the parser).
/// `is_namespace_name`, which the reader and writer ask about a name outside a
/// file, answers by the same rule.
#[test]
fn names_are_accepted_exactly_by_the_documented_rule() {
    let rules: [(&[&str], &str, &str, Rule); 4] = [
        (
            &["namespace"],
            "name",
            "namespace.name",
            (lower, dashed, 63),
        ),
        (
            &["sources"],
            "id",
            "sources[0].id",
            (lower, |c| dashed(c) || c == '_', 63),
        ),
        (&["sources"], "type", "sources[0].type", (lower, dashed, 63)),
        (
            &["identity", "hashing_key"],
            "env",
            "",
            (
                |c| c.is_ascii_uppercase() || c == '_',
                |c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_',
                usize::MAX,
            ),
        ),
    ];
    let mut rng = Rng::new(63);
    let mut accepted = 0;
    for case in 0..1_000 {
        let (path, key, at, rule) = *rng.pick(&rules);
        let alphabet = if at.is_empty() {
            ['A', 'Z', '0', '9', '_', 'a']
        } else {
            ['a', 'z', '0', '9', '-', '_']
        };
        let chars = rng.size(63);
        let value = match rng.below(3) {
            // Of the alphabet alone: valid but for its first character or length.
            0 => (0..chars).map(|_| *rng.pick(&alphabet)).collect(),
            // A valid name but for one character at an edge.
            1 => {
                let edge = rng.char_from(&[' ', '\t', '\n']);
                let name = alphabet[0].to_string().repeat(chars.min(62));
                if rng.chance(0.5) {
                    format!("{edge}{name}")
                } else {
                    format!("{name}{edge}")
                }
            }
            _ => rng.text_from(&alphabet, chars),
        };
        let text = example_with(|table| {
            table_at(table, path).insert(key.into(), toml::Value::String(value.clone()));
        });
        let refused = if at.is_empty() {
            parse(&text).is_err()
        } else {
            refused_at(&text, at)
        };
        assert_eq!(
            !refused,
            documented(&value, rule),
            "case {case}: {path:?}.{key} = {value:?}"
        );
        if at == "namespace.name" {
            assert_eq!(
                is_namespace_name(&value),
                !refused,
                "case {case}: {value:?}"
            );
        }
        accepted += usize::from(!refused);
    }
    assert!((100..900).contains(&accepted), "{accepted} accepted");

    // Even an invalid namespace keeps the diagnostic's exact byte bound.
    let mut loaded = parse(EXAMPLE).unwrap();
    loaded.config.writer.commit.group_max_bytes = crate::units::ByteSize::bytes(1);
    for namespace in ["", "acme-12", "café😀", "a\"b\\c\n\t\r\u{1}"] {
        loaded.config.namespace.name = namespace.into();
        let size = crate::write_contract(&crate::envelope::largest_permission_end(namespace)).len();
        let issues = loaded.validate();
        let bound = issues
            .iter()
            .find(|issue| issue.path == "writer.commit.group_max_bytes")
            .unwrap();
        assert!(
            bound.message.ends_with(&format!(": {size}B")),
            "{namespace:?}: {bound}"
        );
    }
}

fn lower(c: char) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit()
}

fn dashed(c: char) -> bool {
    lower(c) || c == '-'
}

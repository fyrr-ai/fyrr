//! Generated bodies of `POST /v1/namespaces/{namespace}/documents`, read and
//! checked as the route reads and checks them, against an oracle written from
//! the documentation: `docs/http-write.md` (rows, patches, request limits,
//! errors) and `docs/tuning.md` (attributes, vector attributes, `dense_element`,
//! `write_api`). The namespace is one the request creates, so no attribute is
//! inferred, and the request carries no settings, conditions or filter writes.

use super::*;
use fyrr_test_support::testgen::Rng;
use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};

const SEED: u64 = 0x0057_2026_1208;
const CASES: u64 = 5_000;

// The documented bounds, written out rather than taken from the code.
/// "A row is one record: its text is at most 16 KiB."
const TEXT_MAX: usize = 16 * 1024;
/// "`row_too_large` (1 MiB)".
const ROW_MAX: usize = 1 << 20;
/// "at most 50,000 rows: upserts, patches and deletes together".
const ROWS_MAX: usize = 50_000;
/// "`attribute_value_too_large` (a `string` over 4096 bytes)".
const VALUE_MAX: usize = 4096;
/// An `id` and a reader token: 1 to this many bytes, no surrounding
/// whitespace, no control character.
const ID_MAX: usize = 512;
const READER_MAX: usize = 600;
/// "No number may exceed 1e6 in magnitude".
const MAGNITUDE_MAX: f32 = 1e6;
const DIMENSIONS: usize = 8;

/// A JSON value as the body spells it. Numbers keep their literal, so that one
/// beyond a 64-bit float can be sent; an object keeps its members in order.
#[derive(Clone)]
enum J {
    Lit(String),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

fn lit(text: &str) -> J {
    J::Lit(text.to_owned())
}

impl J {
    fn write(&self, out: &mut String) {
        match self {
            J::Lit(text) => out.push_str(text),
            J::Str(text) => out.push_str(&serde_json::to_string(text).expect("string")),
            J::Arr(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write(out);
                }
                out.push(']');
            }
            J::Obj(members) => {
                out.push('{');
                for (i, (key, value)) in members.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(key).expect("key"));
                    out.push(':');
                    value.write(out);
                }
                out.push('}');
            }
        }
    }
    fn text(&self) -> String {
        let mut out = String::new();
        self.write(&mut out);
        out
    }
    fn get(&self, key: &str) -> Option<&J> {
        match self {
            J::Obj(members) => members.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
    fn str(&self) -> Option<&str> {
        match self {
            J::Str(text) => Some(text),
            _ => None,
        }
    }
    fn is_null(&self) -> bool {
        matches!(self, J::Lit(text) if text == "null")
    }
    /// A number literal, as a 64-bit float reads it.
    fn number(&self) -> Option<f64> {
        match self {
            J::Lit(text) if !matches!(text.as_str(), "null" | "true" | "false" | "NaN") => {
                text.parse().ok()
            }
            _ => None,
        }
    }
    /// A literal that is no JSON value a parser takes: `NaN`, or a number
    /// beyond a 64-bit float.
    fn unreadable(&self) -> bool {
        match self {
            J::Lit(text) => text == "NaN" || self.number().is_some_and(f64::is_infinite),
            J::Str(_) => false,
            J::Arr(items) => items.iter().any(J::unreadable),
            J::Obj(members) => members.iter().any(|(_, v)| v.unreadable()),
        }
    }
}

/// What the namespace was created with, and the process beside it.
#[derive(Debug, Clone, Copy)]
struct Shape {
    open: bool,
    /// Whether the process has an `[embedding]` provider.
    embedding: bool,
    text_key: &'static str,
    f16: bool,
}

struct Env {
    shape: Shape,
    config: Config,
    settings: NamespaceSettings,
    order: Vec<String>,
}

/// The declared attributes and their types, as the oracle knows them.
#[derive(Clone, Copy, PartialEq)]
enum Type {
    String,
    Int,
    Float,
    Bool,
    Datetime,
    Strings,
}
const ATTRIBUTES: [(&str, Type); 6] = [
    ("title", Type::String),
    ("n", Type::Int),
    ("price", Type::Float),
    ("flag", Type::Bool),
    ("at", Type::Datetime),
    ("tags", Type::Strings),
];
/// `img` is a vector attribute; `cap` one embedded `from` the attribute `title`.
const VECTORS: [&str; 2] = ["img", "cap"];
const UNDECLARED: [&str; 4] = ["colour", "Bad", "_x", "readers_"];

/// Every shape of namespace, and the storage root of the process.
async fn envs() -> (Vec<Env>, fyrr_test_support::temp::TempDir) {
    let (mut process, root) = crate::lease::tests::local_config("rows");
    process.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
    let mut envs = Vec::new();
    for open in [false, true] {
        for embedding in [false, true] {
            for text_key in ["text", "body"] {
                for f16 in [false, true] {
                    let mut process = process.clone();
                    if !embedding {
                        process.embedding.endpoint = String::new();
                    }
                    let request = json!({
                        "embedding": {"dimensions": DIMENSIONS},
                        "dense_element": if f16 { "f16" } else { "f32" },
                        "write_api": {"open": open, "text_attribute": text_key},
                        "attributes": {
                            "title": "string", "n": "int", "price": "float",
                            "flag": "bool", "at": "datetime", "tags": {"array": "string"},
                        },
                        "vectors": {
                            "img": {"dimensions": DIMENSIONS},
                            "cap": {"dimensions": DIMENSIONS, "from": "title"},
                        },
                    });
                    let settings = super::super::schema::laid_over(
                        &process.namespace_settings(),
                        Some(&request),
                    )
                    .expect("settings");
                    settings.validate().expect("valid settings");
                    let config = process.with_settings(&settings).expect("config");
                    let order = attribute_order(&config, None).await.expect("order");
                    envs.push(Env {
                        shape: Shape {
                            open,
                            embedding,
                            text_key,
                            f16,
                        },
                        config,
                        settings,
                        order,
                    });
                }
            }
        }
    }
    (envs, root)
}

// The generator: mostly valid values, and at each place the values that the
// documentation names a refusal for.

fn id(rng: &mut Rng) -> J {
    match rng.below(40) {
        0 => lit(rng.pick(&["1", "null", "true"])),
        1 => J::Arr(vec![J::Str("a".into())]),
        2 => J::Str(rng.text(ID_MAX)),
        3 => J::Str("i".repeat(ID_MAX - 1 + rng.index(3))),
        4 => J::Str(format!("{}r1{}", rng.char_from(&[]), rng.char_from(&[]))),
        _ => J::Str(format!("r{}", rng.below(48))),
    }
}

fn reader(rng: &mut Rng) -> J {
    match rng.below(12) {
        0 => J::Str(
            rng.pick(&["ann", "usr:", "grp:", "USR:a", " usr:a", "usr:a\u{1}"])
                .to_string(),
        ),
        1 => J::Str(format!("usr:{}", rng.text(16))),
        2 => J::Str(format!("grp:{}", "g".repeat(READER_MAX - 5 + rng.index(3)))),
        3 => lit(rng.pick(&["1", "null"])),
        _ => J::Str(format!(
            "{}:{}",
            rng.pick(&["usr", "grp"]),
            rng.pick(&["ann", "ops", "ž"])
        )),
    }
}

fn readers(rng: &mut Rng) -> J {
    match rng.below(10) {
        0 => lit(rng.pick(&["null", "1", "true"])),
        1 => J::Str("grp:a".into()),
        2 => J::Obj(vec![]),
        _ => J::Arr((0..rng.below(4)).map(|_| reader(rng)).collect()),
    }
}

fn text(rng: &mut Rng) -> J {
    match rng.below(30) {
        0 => lit(rng.pick(&["1", "null", "true"])),
        1 => J::Str(String::new()),
        2 => J::Str(rng.text(8)),
        3 => J::Str(format!("red\0{}", rng.pick(&["hat", ""]))),
        4 => {
            let unit = rng.pick(&["x", "ž", "中"]);
            let count = (TEXT_MAX - 2 + rng.index(5)) / unit.len();
            J::Str(unit.repeat(count))
        }
        5 => J::Arr(vec![J::Str("t".into())]),
        _ => J::Str(
            rng.pick(&["Blue shirt", "red hat", " ", "ž", "a\tb"])
                .to_string(),
        ),
    }
}

/// A number of a vector: an ordinary one, or one at an edge of what is taken.
fn element(rng: &mut Rng) -> J {
    const EDGES: &[&str] = &[
        "0",
        "-0",
        "1",
        "-1",
        "0.5",
        "1e6",
        "1000000",
        "1000000.0625",
        "1000001",
        "-1e6",
        "65504",
        "65519",
        "65520",
        "70000",
        "1e-19",
        "1e-20",
        "3e-8",
        "2.9e-8",
        "6e-8",
        "1e-46",
        "3.4e38",
        "3.5e38",
        "1e39",
        "18446744073709551615",
        "-9223372036854775808",
        "1.5e300",
        "1e400",
        "-1e400",
    ];
    match rng.below(24) {
        0 => lit(rng.pick(EDGES)),
        1 => match rng.below(5) {
            0 => J::Str("1".into()),
            1 => lit("null"),
            2 => lit("true"),
            3 => J::Arr(vec![lit("1")]),
            _ => J::Obj(vec![]),
        },
        _ => {
            let n = i64::try_from(rng.below(2001)).expect("small") - 1000;
            lit(&format!("{}.{:02}", n / 100, (n % 100).abs()))
        }
    }
}

fn vector(rng: &mut Rng) -> J {
    match rng.below(20) {
        0 => J::Arr(
            (0..*rng.pick(&[0usize, 1, 7, 9, 16]))
                .map(|_| element(rng))
                .collect(),
        ),
        1 => match rng.below(5) {
            0 => J::Str("NaN".into()),
            1 => lit("7"),
            2 => lit("true"),
            3 => J::Obj(vec![]),
            _ => J::Obj(vec![("a".into(), lit("1"))]),
        },
        2 => lit("null"),
        // Every element an edge, so that a whole vector can be zero or tiny.
        3 => J::Arr(
            (0..DIMENSIONS)
                .map(|_| lit(rng.pick(&["0", "-0", "1e-20", "1e-19", "2.9e-8", "6e-8"])))
                .collect(),
        ),
        _ => J::Arr((0..DIMENSIONS).map(|_| element(rng)).collect()),
    }
}

fn datetime(rng: &mut Rng) -> J {
    J::Str(
        rng.pick(&[
            "2026-01-02T03:04:05Z",
            "1970-01-01T00:00:00+00:00",
            "2026-12-08T23:59:59.999999-05:30",
            "2026-01-02",
            "yesterday",
            "",
            "2026-02-30T00:00:00Z",
            "2026-01-02T03:04:05",
        ])
        .to_string(),
    )
}

fn long_string(rng: &mut Rng) -> String {
    let unit = rng.pick(&["s", "ř"]);
    unit.repeat((VALUE_MAX - 2 + rng.index(5)) / unit.len())
}

fn value(rng: &mut Rng, kind: Type) -> J {
    if rng.chance(0.1) {
        return lit("null");
    }
    if rng.chance(0.1) {
        // A value of some other type.
        return match rng.below(6) {
            0 => J::Str("x".into()),
            1 => lit("7"),
            2 => lit("2.5"),
            3 => lit("false"),
            4 => J::Arr(vec![lit("1")]),
            _ => J::Obj(vec![]),
        };
    }
    match kind {
        Type::String if rng.chance(0.1) => J::Str(long_string(rng)),
        Type::String => J::Str(rng.text(12)),
        Type::Int => lit(rng.pick(&[
            "0",
            "-7",
            "9223372036854775807",
            "-9223372036854775808",
            "9223372036854775808",
            "18446744073709551615",
            "99999999999999999999",
            "1.0",
            "1e2",
            "12",
        ])),
        Type::Float => lit(rng.pick(&["1.5", "-0", "7", "1e300", "18446744073709551615"])),
        Type::Bool => lit(rng.pick(&["true", "false"])),
        Type::Datetime if rng.chance(0.05) => J::Str(long_string(rng)),
        Type::Datetime => datetime(rng),
        Type::Strings => J::Arr(
            (0..rng.below(4))
                .map(|_| match rng.below(12) {
                    0 => lit("null"),
                    1 => lit("3"),
                    2 => J::Str(long_string(rng)),
                    _ => J::Str(rng.text(6)),
                })
                .collect(),
        ),
    }
}

/// An upsert or, with `patch`, a patch.
fn row(rng: &mut Rng, shape: Shape, patch: bool) -> J {
    if rng.chance(0.02) {
        return lit(rng.pick(&["null", "[1]", "\"row\"", "1"]));
    }
    let mut members = Vec::new();
    if !rng.chance(0.03) {
        members.push(("id".to_owned(), id(rng)));
    }
    if rng.chance(if patch { 0.4 } else { 0.97 }) {
        members.push((shape.text_key.to_owned(), text(rng)));
    }
    if rng.chance(0.25) {
        members.push(("readers".to_owned(), readers(rng)));
    }
    if rng.chance(if patch { 0.4 } else { 0.7 }) {
        members.push(("vector".to_owned(), vector(rng)));
    }
    for (name, kind) in ATTRIBUTES {
        if rng.chance(if patch { 0.15 } else { 0.3 }) {
            members.push((name.to_owned(), value(rng, kind)));
        }
    }
    for name in VECTORS {
        if rng.chance(if patch { 0.03 } else { 0.25 }) {
            members.push((name.to_owned(), vector(rng)));
        }
    }
    if rng.chance(0.03) {
        let other = if shape.text_key == "text" {
            "body"
        } else {
            "text"
        };
        let name = if rng.chance(0.5) {
            other
        } else {
            *rng.pick(&UNDECLARED)
        };
        members.push((name.to_owned(), J::Str("v".into())));
    }
    rng.shuffle(&mut members);
    if rng.chance(0.01) {
        // A row of about the largest size: its `title` fills it.
        members.retain(|(name, _)| name != "title");
        let length = J::Obj(members.clone()).text().len() + r#","title":"""#.len();
        let pad = (ROW_MAX - 2 + rng.index(5)).saturating_sub(length);
        members.push(("title".to_owned(), J::Str("p".repeat(pad))));
    }
    J::Obj(members)
}

/// The body of case `case`. The first three hold one row fewer than the most a
/// request may, that many and one more: such a body is costly, and the edge is
/// all of it that is worth sending.
fn body(rng: &mut Rng, shape: Shape, case: u64) -> J {
    if let Some(over) = [0, 1, 2].into_iter().find(|i| *i == case) {
        let count = ROWS_MAX - 1 + usize::try_from(over).expect("small");
        let deletes = (0..count).map(|i| J::Str(format!("z{i}"))).collect();
        return J::Obj(vec![("deletes".into(), J::Arr(deletes))]);
    }
    if rng.chance(0.005) {
        return lit(rng.pick(&["[]", "null", "\"x\""]));
    }
    let mut members = Vec::new();
    for (key, patch) in [
        ("upserts", Some(false)),
        ("patches", Some(true)),
        ("deletes", None),
    ] {
        if !rng.chance(0.75) {
            continue;
        }
        let rows = (0..rng.below(4))
            .map(|_| match patch {
                Some(patch) => row(rng, shape, patch),
                None if rng.chance(0.03) => lit("1"),
                None => id(rng),
            })
            .map(|row| match row {
                // A delete is an id: a string, or what the body refuses.
                J::Arr(_) if patch.is_none() => lit("1"),
                row => row,
            })
            .collect::<Vec<_>>();
        members.push((key.to_owned(), J::Arr(rows)));
    }
    // A row again, in the same list or as a delete: its id twice, and else
    // nothing that the first one is not refused for.
    let again = members
        .iter()
        .filter(|(key, _)| key != "deletes")
        .flat_map(|(key, rows)| match rows {
            J::Arr(rows) => rows.iter().map(|row| (key.clone(), row.clone())).collect(),
            _ => Vec::new(),
        })
        .collect::<Vec<_>>();
    if !again.is_empty() && rng.chance(0.1) {
        let (key, row) = again[rng.index(again.len())].clone();
        let (key, row) = match row.get("id") {
            Some(id) if rng.chance(0.3) => ("deletes".to_owned(), id.clone()),
            _ => (key, row),
        };
        match members.iter_mut().find(|(k, _)| *k == key) {
            Some((_, J::Arr(rows))) => rows.push(row),
            _ => members.push((key, J::Arr(vec![row]))),
        }
    }
    if rng.chance(0.02) {
        members.push((rng.pick(&["upsert", "extra"]).to_string(), J::Arr(vec![])));
    }
    rng.shuffle(&mut members);
    J::Obj(members)
}

// The oracle: each rule as the documentation states it.

/// "an `id` (string, its key in the namespace)", and the bounds of an id.
fn id_valid(id: &str) -> bool {
    !id.is_empty() && id.len() <= ID_MAX && id.trim() == id && !id.chars().any(char::is_control)
}

/// "`usr:<id>` or `grp:<id>`", a bounded single-line text.
fn reader_valid(token: &str) -> bool {
    let rest = token
        .strip_prefix("usr:")
        .or_else(|| token.strip_prefix("grp:"));
    rest.is_some_and(|rest| !rest.is_empty())
        && token.len() <= READER_MAX
        && token.trim() == token
        && !token.chars().any(char::is_control)
}

/// "The vector has the dimension of the namespace, finite float32 elements and
/// a length above zero"; "No number may exceed 1e6 in magnitude, ... the
/// squares of a vector must sum to a normal 32-bit number"; with `f16`, "a
/// 16-bit one must also stay so after rounding".
// A vector is stored as float32: the numbers of a JSON body narrow to it.
#[allow(clippy::cast_possible_truncation)]
fn vector_valid(vector: &J, f16: bool) -> bool {
    let J::Arr(items) = vector else {
        return false;
    };
    let Some(numbers) = items
        .iter()
        .map(|item| item.number().map(|n| n as f32))
        .collect::<Option<Vec<f32>>>()
    else {
        return false;
    };
    let mut squares = 0f32;
    for n in &numbers {
        squares += n * n;
    }
    numbers.len() == DIMENSIONS
        && numbers
            .iter()
            .all(|n| n.is_finite() && n.abs() <= MAGNITUDE_MAX)
        && squares.is_normal()
        && (!f16 || {
            let halves: Vec<_> = numbers.iter().map(|n| half::f16::from_f32(*n)).collect();
            halves.iter().all(|h| h.is_finite()) && halves.iter().any(|h| *h != half::f16::ZERO)
        })
}

/// The refusals of a value of a declared attribute (`docs/tuning.md`): a value
/// of another JSON type is `attribute_type_mismatch`, one of its type that
/// does not fit `attribute_value_invalid`, a string over 4096 bytes
/// `attribute_value_too_large`; `null` is valid for every attribute.
fn value_faults(kind: Type, value: &J) -> BTreeSet<&'static str> {
    const MISMATCH: &str = "attribute_type_mismatch";
    const INVALID: &str = "attribute_value_invalid";
    const LARGE: &str = "attribute_value_too_large";
    let mut faults = BTreeSet::new();
    if value.is_null() {
        return faults;
    }
    let scalar = |kind: Type, value: &J, faults: &mut BTreeSet<&'static str>| match (kind, value) {
        (Type::String, J::Str(text)) if text.len() > VALUE_MAX => {
            faults.insert(LARGE);
        }
        (Type::String, J::Str(_)) => {}
        (Type::Int, J::Lit(text)) if value.number().is_some() => {
            if text.contains(['.', 'e', 'E']) {
                faults.insert(MISMATCH);
            } else if text.parse::<i64>().is_err() {
                // An integer that a signed 64-bit one does not hold. Beyond
                // an unsigned 64-bit one the body has no integer left: the
                // documentation does not say which of the two it is.
                faults.insert(INVALID);
                if text.parse::<u64>().is_err() {
                    faults.insert(MISMATCH);
                }
            }
        }
        (Type::Float, J::Lit(_)) if value.number().is_some() => {}
        (Type::Bool, J::Lit(text)) if text == "true" || text == "false" => {}
        (Type::Datetime, J::Str(text)) if text.len() > VALUE_MAX => {
            faults.insert(LARGE);
        }
        (Type::Datetime, J::Str(text)) => {
            // RFC 3339: the generator's valid ones are the first three.
            if !matches!(
                text.as_str(),
                "2026-01-02T03:04:05Z"
                    | "1970-01-01T00:00:00+00:00"
                    | "2026-12-08T23:59:59.999999-05:30"
            ) {
                faults.insert(INVALID);
            }
        }
        _ => {
            faults.insert(MISMATCH);
        }
    };
    match (kind, value) {
        (Type::Strings, J::Arr(items)) => {
            for item in items {
                // "a JSON array of values of that type, none of them `null`".
                if item.is_null() {
                    faults.insert(MISMATCH);
                } else {
                    scalar(Type::String, item, &mut faults);
                }
            }
        }
        (Type::Strings, _) => {
            faults.insert(MISMATCH);
        }
        _ => scalar(kind, value, &mut faults),
    }
    faults
}

/// The refusals of one upsert or patch, and its id when it has one.
fn row_faults(row: &J, shape: Shape, patch: bool) -> (Option<String>, BTreeSet<&'static str>) {
    let mut faults = BTreeSet::new();
    let J::Obj(members) = row else {
        faults.insert("body_invalid");
        return (None, faults);
    };
    if row.text().len() > ROW_MAX {
        faults.insert("row_too_large");
    }
    if row.unreadable() {
        faults.insert("body_invalid");
    }
    let id = row.get("id").and_then(J::str).map(str::to_owned);
    match &id {
        None => {
            faults.insert("id_missing");
        }
        Some(id) if !id_valid(id) => {
            faults.insert("document_invalid");
        }
        Some(_) => {}
    }
    // `readers`: a list of strings; refused in an open namespace; each token a
    // valid `usr:<id>` or `grp:<id>`.
    if let Some(readers) = row.get("readers") {
        match readers {
            J::Arr(tokens) if tokens.iter().all(|t| t.str().is_some()) => {
                if shape.open {
                    faults.insert("readers_not_enforced");
                } else if !tokens.iter().filter_map(J::str).all(reader_valid) {
                    faults.insert("document_invalid");
                }
            }
            _ => {
                faults.insert("readers_invalid");
            }
        }
    }
    // An upsert has a text, a non-empty string; a patch may leave it out.
    let text = row.get(shape.text_key);
    match text.map(J::str) {
        None if patch => {}
        Some(Some(text)) if !text.is_empty() => {
            // A NUL is no text; a row is one record of at most 16 KiB.
            if text.contains('\0') {
                faults.insert("document_invalid");
            }
            if text.len() > TEXT_MAX {
                faults.insert("text_too_large");
            }
        }
        _ => {
            faults.insert("text_missing");
        }
    }
    // `vector`: `null` is as if it was not given.
    let vector = row.get("vector").filter(|v| !v.is_null());
    if vector.is_some_and(|v| !vector_valid(v, shape.f16)) {
        faults.insert("vector_invalid");
    }
    let mut embeds = vector.is_none() && !patch;
    if patch {
        match (text.is_some(), vector.is_some()) {
            (false, true) => {
                faults.insert("vector_not_patchable");
            }
            (true, false) if shape.embedding => {
                faults.insert("text_not_patchable");
            }
            (true, false) => embeds = true,
            _ => {}
        }
    }
    for name in VECTORS {
        let Some(value) = row.get(name) else {
            continue;
        };
        if patch {
            // "a vector attribute in a patch is `400 vector_not_patchable`".
            faults.insert("vector_not_patchable");
        } else if !value.is_null() && !vector_valid(value, shape.f16) {
            faults.insert("vector_invalid");
        }
    }
    // `cap` is embedded from a `title` when the row brings no vector for it.
    let cap = row.get("cap").filter(|v| !v.is_null());
    if !patch
        && cap.is_none()
        && row
            .get("title")
            .and_then(J::str)
            .is_some_and(|t| !t.is_empty())
    {
        embeds = true;
    }
    if embeds && !shape.embedding {
        faults.insert("embedding_not_configured");
    }
    for (name, value) in members {
        if matches!(name.as_str(), "id" | "readers" | "vector")
            || name == shape.text_key
            || VECTORS.contains(&name.as_str())
        {
            continue;
        }
        let Some((_, kind)) = ATTRIBUTES.iter().find(|(n, _)| *n == name.as_str()) else {
            faults.insert("attribute_undeclared");
            continue;
        };
        if patch && name == "title" {
            // "the `string` attribute a vector attribute is embedded from is
            // `400 text_not_patchable`".
            faults.insert("text_not_patchable");
        }
        faults.extend(value_faults(*kind, value));
    }
    (id, faults)
}

/// Every refusal the body is due, empty when it is to be taken.
fn oracle(body: &J, shape: Shape) -> BTreeSet<&'static str> {
    let mut faults = BTreeSet::new();
    let J::Obj(members) = body else {
        faults.insert("body_invalid");
        return faults;
    };
    let list = |key: &str| match body.get(key) {
        Some(J::Arr(rows)) => rows.as_slice(),
        _ => &[],
    };
    if members
        .iter()
        .any(|(key, _)| !matches!(key.as_str(), "upserts" | "patches" | "deletes"))
    {
        faults.insert("body_invalid");
    }
    let (upserts, patches, deletes) = (list("upserts"), list("patches"), list("deletes"));
    let rows = upserts.len() + patches.len() + deletes.len();
    if rows > ROWS_MAX {
        faults.insert("too_many_rows");
    }
    let mut ids = Vec::new();
    for (rows, patch) in [(upserts, false), (patches, true)] {
        for row in rows {
            let (id, row) = row_faults(row, shape, patch);
            ids.extend(id);
            faults.extend(row);
        }
    }
    for delete in deletes {
        match delete.str() {
            Some(id) => {
                if !id_valid(id) {
                    faults.insert("document_invalid");
                }
                ids.push(id.to_owned());
            }
            None => {
                faults.insert("body_invalid");
            }
        }
    }
    // "The same `id` twice in one request is `400 duplicate_id`, across
    // `upserts`, `patches` and `deletes`."
    if ids.len() != ids.iter().collect::<BTreeSet<_>>().len() {
        faults.insert("duplicate_id");
    }
    if rows == 0 && faults.is_empty() {
        faults.insert("empty_request");
    }
    faults
}

/// The route's reading and checking of `body`: what it would write, as counts.
fn answer(body: &[u8], env: &Env) -> Result<(u64, u64, u64), ApiError> {
    let payload = crate::write_api::parsed(body, true)?;
    let request = checked_request(
        env.config.clone(),
        env.settings.clone(),
        AttributeSchema::new(),
        payload,
        env.order.clone(),
        "rev-0123456789abcdef",
    )?;
    Ok((request.upserted, request.deleted, request.patches))
}

/// Whether the errors table of the write API names `code` with `status`.
fn documented(status: u16, code: &str) -> bool {
    let doc = include_str!("../../../../docs/http-write.md");
    let section = doc
        .split("## Writer errors")
        .nth(1)
        .expect("the writer errors section");
    section.lines().any(|line| {
        line.starts_with("| ")
            && line.contains(&format!("`{code}`"))
            && line.contains(&format!("| `{status}` |"))
    })
}

fn shown(body: &str) -> String {
    if body.len() <= 3000 {
        return body.to_owned();
    }
    let mut end = 3000;
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... ({} bytes)", &body[..end], body.len())
}

/// Generated bodies, each refused exactly when the documentation refuses it,
/// with one of the codes it names for it (the one, when it names one), each a
/// code of the errors table with its status, and never a panic. A body taken is
/// written whole: every upsert, patch and delete it holds. Reading and checking
/// a body touches no storage, so a refused one leaves nothing behind there; the
/// tests of the route on storage hold that for the whole request
/// (`identity_write_api_upserts_searches_fetches_deletes_and_refuses_on_storage`).
#[tokio::test]
async fn generated_rows_are_refused_as_the_documentation_says() {
    let (envs, root) = envs().await;
    let mut answered = std::collections::BTreeMap::<&str, u64>::new();
    for case in 0..CASES {
        let mut rng = Rng::new(SEED.wrapping_add(case));
        let env = &envs[rng.index(envs.len())];
        let body = body(&mut rng, env.shape, case);
        let text = body.text();
        let due = oracle(&body, env.shape);
        let context = || {
            format!(
                "seed {SEED} case {case} {:?}\n{}\ndue: {due:?}",
                env.shape,
                shown(&text)
            )
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| answer(text.as_bytes(), env)))
            .unwrap_or_else(|_| panic!("the check panicked: {}", context()));
        match outcome {
            Ok(counts) => {
                assert!(due.is_empty(), "taken: {}", context());
                let length = |key| match body.get(key) {
                    Some(J::Arr(rows)) => rows.len() as u64,
                    _ => 0,
                };
                assert_eq!(
                    counts,
                    (length("upserts"), length("deletes"), length("patches")),
                    "{}",
                    context()
                );
                *answered.entry("ok").or_default() += 1;
            }
            Err(ApiError(status, code)) => {
                assert!(due.contains(code), "refused {status} {code}: {}", context());
                assert!(
                    documented(status, code),
                    "{status} {code} is no code of the write API's table: {}",
                    context()
                );
                *answered.entry(code).or_default() += 1;
            }
        }
    }
    // The generator reaches every refusal of a row the oracle knows.
    let reached: BTreeSet<_> = answered.keys().copied().collect();
    let expected: BTreeSet<_> = [
        "ok",
        "body_invalid",
        "too_many_rows",
        "row_too_large",
        "id_missing",
        "duplicate_id",
        "text_missing",
        "text_too_large",
        "readers_invalid",
        "readers_not_enforced",
        "vector_invalid",
        "vector_not_patchable",
        "text_not_patchable",
        "embedding_not_configured",
        "document_invalid",
        "attribute_undeclared",
        "attribute_type_mismatch",
        "attribute_value_invalid",
        "attribute_value_too_large",
        "empty_request",
    ]
    .into_iter()
    .collect();
    assert_eq!(reached, expected, "answers: {answered:?}");
    assert!(
        answered["ok"] * 10 >= CASES,
        "too few bodies are taken: {answered:?}"
    );
    assert!(!root.exists(), "the check wrote to storage");
}

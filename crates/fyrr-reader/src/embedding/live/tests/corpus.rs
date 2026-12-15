//! Provider bodies in every shape the client reads and each kind it refuses.
use std::fmt::Write;

const MODEL: &str = "test/model";

struct Case {
    name: String,
    body: Vec<u8>,
    items: usize,
    dims: usize,
}

fn case(cases: &mut Vec<Case>, name: impl Into<String>, body: impl Into<Vec<u8>>) {
    cases.push(Case {
        name: name.into(),
        body: body.into(),
        items: 2,
        dims: 2,
    });
}

/// A response to two queries of two dimensions with `items` as its `data`.
fn with_data(items: &str) -> String {
    format!(r#"{{"model":"test/model","data":{items}}}"#)
}

/// A response whose one item is `item`.
fn with_item(item: &str) -> String {
    with_data(&format!(r#"[{item},{{"index":1,"embedding":[1.0,0.5]}}]"#))
}

/// A response whose first embedding is `embedding`.
fn with_embedding(embedding: &str) -> String {
    with_item(&format!(r#"{{"index":0,"embedding":{embedding}}}"#))
}

/// A response whose first index is `index`.
fn with_index(index: &str) -> String {
    with_item(&format!(r#"{{"index":{index},"embedding":[0.25,1.0]}}"#))
}

/// The largest body `bounded_body` accepts for `items` queries of `dims`
/// dimensions, as `post_embeddings` sizes it.
fn body_limit(items: usize, dims: usize) -> usize {
    items * dims * 32 + 65536
}

/// `body` padded with spaces up to `size` bytes.
fn padded(mut body: Vec<u8>, size: usize) -> Vec<u8> {
    assert!(body.len() <= size, "{} > {size}", body.len());
    body.resize(size, b' ');
    body
}

/// A JSON string of `size` bytes in total, of `unit` repeated.
fn long_string(unit: &str, size: usize) -> String {
    let mut text = String::with_capacity(size);
    text.push('"');
    while text.len() + unit.len() < size {
        text.push_str(unit);
    }
    text.push('"');
    text
}

fn valid_body(items: usize, dims: usize) -> String {
    let data: Vec<String> = (0..items)
        .map(|index| {
            let numbers: Vec<String> = (0..dims)
                .map(|dim| format!("{}", ((index * dims + dim) % 97) as f32 / 7.0 - 3.0))
                .collect();
            format!(
                r#"{{"object":"embedding","index":{index},"embedding":[{}]}}"#,
                numbers.join(",")
            )
        })
        .collect();
    format!(
        r#"{{"object":"list","model":"test/model","data":[{}],"usage":{{"prompt_tokens":4,"total_tokens":4}}}}"#,
        data.join(",")
    )
}

/// Bodies of the largest size the client accepts for a batch shape, each with
/// a different slot holding a value that fills the body.
fn bodies_at_the_limit(items: usize, dims: usize) -> Vec<(String, Vec<u8>)> {
    let limit = body_limit(items, dims);
    let valid = valid_body(items, dims);
    let room = limit - 200;
    let mut bodies = vec![("valid".to_owned(), padded(valid.clone().into(), limit))];
    for (unit, kind) in [
        ("a", "plain"),
        ("\\n", "escaped"),
        ("é", "non-ascii"),
        ("a", "late-escaped"),
    ] {
        let mut text = long_string(unit, room);
        if kind == "late-escaped" {
            text.replace_range(text.len() - 3.., r#"\/""#);
        }
        for (slot, body) in [
            ("top", text.clone()),
            ("model", format!(r#"{{"model":{text},"data":[]}}"#)),
            ("data", format!(r#"{{"data":{text}}}"#)),
            ("item", format!(r#"{{"data":[{text}]}}"#)),
            (
                "index",
                format!(r#"{{"data":[{{"embedding":[1],"index":{text}}}]}}"#),
            ),
            (
                "embedding",
                format!(r#"{{"data":[{{"index":0,"embedding":{text}}}]}}"#),
            ),
            (
                "number",
                format!(r#"{{"data":[{{"index":0,"embedding":[{text}]}}]}}"#),
            ),
            ("ignored", format!(r#"{{"usage":{text},"data":[]}}"#)),
            ("key", format!(r#"{{{text}:1,"data":[]}}"#)),
        ] {
            bodies.push((
                format!("{kind} string in {slot}"),
                padded(body.into(), limit),
            ));
        }
    }
    let numbers = (room / 2).max(1);
    bodies.push((
        "one embedding filling the body".to_owned(),
        padded(
            with_embedding(&format!("[{}1]", "1,".repeat(numbers - 1))).into(),
            limit,
        ),
    ));
    bodies.push((
        "items filling the body".to_owned(),
        padded(
            with_data(&format!(
                "[{}{{}}]",
                r#"{"index":0,"embedding":[1]},"#.repeat(room / 30)
            ))
            .into(),
            limit,
        ),
    ));
    bodies.push((
        "an ignored array filling the body".to_owned(),
        padded(
            format!(r#"{{"usage":[{}0],"data":[]}}"#, "0,".repeat(room / 2)).into(),
            limit,
        ),
    ));
    bodies
}

fn responses() -> Vec<Case> {
    let mut cases = Vec::new();
    let c = &mut cases;
    // Shapes providers answer in.
    case(c, "openai", valid_body(2, 2));
    case(
        c,
        "openai with extra fields and nested usage",
        r#"{"id":"e-1","object":"list","created":1,"model":"test/model","data":[{"object":"embedding","embedding":[0.5,-0.5],"index":0},{"object":"embedding","embedding":[1,2],"index":1}],"usage":{"prompt_tokens":3,"total_tokens":3,"details":{"cached":[1,{"a":null}]}}}"#,
    );
    case(
        c,
        "no model",
        r#"{"data":[{"index":0,"embedding":[1.0,0.0]},{"index":1,"embedding":[0.0,1.0]}]}"#,
    );
    case(
        c,
        "null model",
        r#"{"model":null,"data":[{"index":0,"embedding":[1.0,0.0]}]}"#,
    );
    case(
        c,
        "other model",
        r#"{"model":"other/model","data":[{"index":0,"embedding":[1.0,0.0]}]}"#,
    );
    case(
        c,
        "model with escapes",
        r#"{"model":"test\/\u006dodel","data":[{"index":0,"embedding":[1.0,0.0]}]}"#,
    );
    case(
        c,
        "non-ascii model",
        r#"{"model":"modèle/模型/😀","data":[{"index":0,"embedding":[1.0,0.0]}]}"#,
    );
    case(
        c,
        "data before model",
        r#"{"data":[{"embedding":[1.0,0.0],"index":0}],"model":"test/model"}"#,
    );
    case(
        c,
        "reverse order",
        r#"{"data":[{"index":1,"embedding":[1.0,0.0]},{"index":0,"embedding":[0.0,1.0]}]}"#,
    );
    case(c, "empty data", r#"{"data":[]}"#);
    case(c, "empty embedding", with_embedding("[]"));
    case(c, "short embedding", with_embedding("[1.5]"));
    case(c, "same index twice", with_index("1"));
    case(c, "index past the batch", with_index("7"));
    case(c, "largest index", with_index("18446744073709551615"));
    case(
        c,
        "pretty",
        valid_body(2, 2)
            .replace(',', " ,\n\t ")
            .replace(':', "\r: "),
    );
    case(
        c,
        "escaped keys",
        r#"{"\u0064ata":[{"in\u0064ex":0,"embeddin\u0067":[1,1]}]}"#,
    );
    case(c, "non-ascii unknown key", r#"{"données":"x","data":[]}"#);
    // Numbers.
    for (name, number) in [
        ("integer", "3"),
        ("negative", "-2.5"),
        ("exponent", "1e-3"),
        ("capital exponent", "2.5E+2"),
        ("negative zero", "-0.0"),
        ("integer negative zero", "-0"),
        ("largest f32", "3.4028235e38"),
        ("past f32", "1e39"),
        ("past f64", "1e400"),
        ("negative past f64", "-1e400"),
        ("underflow", "1e-50"),
        ("long integer", "123456789012345678901234567890"),
        ("rounding", "1.0000000596046448"),
        (
            "many digits",
            "0.1000000000000000055511151231257827021181583404541015625",
        ),
        ("leading zero", "01"),
        ("leading plus", "+1"),
        ("bare point", ".5"),
        ("trailing point", "1."),
        ("NaN", "NaN"),
        ("Infinity", "Infinity"),
        ("negative Infinity", "-Infinity"),
        ("string", r#""1.0""#),
        ("bool", "true"),
        ("null", "null"),
        ("array", "[1]"),
        ("object", "{}"),
    ] {
        case(
            c,
            format!("{name} as a number"),
            with_embedding(&format!("[{number},1]")),
        );
        case(c, format!("{name} as an index"), with_index(number));
    }
    case(c, "index past u64", with_index("18446744073709551616"));
    case(c, "negative index", with_index("-1"));
    // Count and dimension.
    case(
        c,
        "one item too many",
        with_data(
            r#"[{"index":0,"embedding":[1,0]},{"index":1,"embedding":[1,0]},{"index":2,"embedding":[1,0]}]"#,
        ),
    );
    case(
        c,
        "one item too many with a long embedding",
        with_data(
            r#"[{"index":0,"embedding":[1,0]},{"index":1,"embedding":[1,0]},{"index":2,"embedding":[1,0,0]}]"#,
        ),
    );
    case(
        c,
        "one item too many that is not an item",
        with_data(r#"[{"index":0,"embedding":[1,0]},{"index":1,"embedding":[1,0]},"x"]"#),
    );
    case(c, "one number too many", with_embedding("[1,0,0]"));
    case(
        c,
        "a string past the dimension",
        with_embedding(r#"[1,0,"x"]"#),
    );
    case(
        c,
        "a number then a string past the dimension",
        with_embedding(r#"[1,0,0,"x"]"#),
    );
    case(
        c,
        "a long embedding then a duplicate model",
        r#"{"data":[{"index":0,"embedding":[1,0,0]}],"model":"a","model":"b"}"#,
    );
    case(
        c,
        "a long embedding then a syntax error",
        r#"{"data":[{"index":0,"embedding":[1,0,0]}],"model":}"#,
    );
    case(
        c,
        "a long embedding after a syntax error",
        r#"{"model":,"data":[{"index":0,"embedding":[1,0,0]}]}"#,
    );
    case(
        c,
        "a long embedding after a missing index",
        r#"{"data":[{"embedding":[1,0]},{"index":0,"embedding":[1,0,0]}]}"#,
    );
    case(
        c,
        "a long embedding before a missing index",
        r#"{"data":[{"embedding":[1,0,0]}]}"#,
    );
    case(
        c,
        "a long embedding before trailing content",
        r#"{"data":[{"index":0,"embedding":[1,0,0]}]} x"#,
    );
    // Duplicate, unknown and missing members.
    for (name, body) in [
        (
            "model twice",
            r#"{"model":"test/model","model":"test/model","data":[]}"#,
        ),
        (
            "null model twice",
            r#"{"model":null,"model":null,"data":[]}"#,
        ),
        ("data twice", r#"{"data":[],"data":[]}"#),
        (
            "index twice",
            r#"{"data":[{"index":0,"index":0,"embedding":[1,0]}]}"#,
        ),
        (
            "embedding twice",
            r#"{"data":[{"index":0,"embedding":[1,0],"embedding":[1,0]}]}"#,
        ),
        (
            "embedding twice, the second too long",
            r#"{"data":[{"index":0,"embedding":[1,0],"embedding":[1,0,0]}]}"#,
        ),
        (
            "embedding twice, the first too long",
            r#"{"data":[{"index":0,"embedding":[1,0,0],"embedding":[1,0]}]}"#,
        ),
        ("unknown member twice", r#"{"x":1,"x":2,"data":[]}"#),
        ("no data", r#"{"model":"test/model"}"#),
        ("no index", r#"{"data":[{"embedding":[1,0]}]}"#),
        ("no embedding", r#"{"data":[{"index":0}]}"#),
        ("empty object", "{}"),
        ("empty item", r#"{"data":[{}]}"#),
        ("data null", r#"{"data":null}"#),
        (
            "embedding null",
            r#"{"data":[{"index":0,"embedding":null}]}"#,
        ),
        ("data object", r#"{"data":{"index":0}}"#),
        ("data string", r#"{"data":"[]"}"#),
        (
            "embedding string",
            r#"{"data":[{"index":0,"embedding":"[1,0]"}]}"#,
        ),
        (
            "embedding object",
            r#"{"data":[{"index":0,"embedding":{}}]}"#,
        ),
        (
            "embedding nested",
            r#"{"data":[{"index":0,"embedding":[[1],[0]]}]}"#,
        ),
        ("item string", r#"{"data":["x"]}"#),
        ("item number", r#"{"data":[1]}"#),
        ("item null", r#"{"data":[null]}"#),
        ("item array", r#"{"data":[[0,[1,0]]]}"#),
        ("model number", r#"{"model":1,"data":[]}"#),
        ("model bool", r#"{"model":true,"data":[]}"#),
        ("model array", r#"{"model":["test/model"],"data":[]}"#),
        ("model object", r#"{"model":{},"data":[]}"#),
        ("top array", r#"["test/model",[]]"#),
        ("top array of one", r#"[[]]"#),
        ("top string", r#""sentinel_never_echoed""#),
        ("top number", "1"),
        ("top null", "null"),
        ("top bool", "false"),
        ("empty body", ""),
        ("whitespace body", " \n\t "),
        ("byte order mark", "\u{feff}{\"data\":[]}"),
        ("trailing content", r#"{"data":[]} x"#),
        ("two documents", r#"{"data":[]}{"data":[]}"#),
        ("trailing whitespace", "{\"data\":[]} \n"),
        ("trailing comma in object", r#"{"data":[],}"#),
        (
            "trailing comma in data",
            r#"{"data":[{"index":0,"embedding":[1,0]},]}"#,
        ),
        (
            "trailing comma in embedding",
            r#"{"data":[{"index":0,"embedding":[1,0,]}]}"#,
        ),
        (
            "trailing comma at the dimension",
            r#"{"data":[{"index":0,"embedding":[1,]}]}"#,
        ),
        (
            "missing comma",
            r#"{"data":[{"index":0 "embedding":[1,0]}]}"#,
        ),
        ("single quotes", "{'data':[]}"),
        ("unquoted key", "{data:[]}"),
        ("comment", "{\"data\":[]/* x */}"),
        ("lone surrogate in model", r#"{"model":"\ud800","data":[]}"#),
        (
            "lone surrogate in an ignored member",
            r#"{"x":"\ud800","data":[]}"#,
        ),
        ("lone surrogate in a key", r#"{"\ud800":1,"data":[]}"#),
        ("bad escape", r#"{"model":"\q","data":[]}"#),
        (
            "control character in a string",
            "{\"model\":\"a\u{1}b\",\"data\":[]}",
        ),
    ] {
        case(c, name, body);
    }
    for (slot, prefix, suffix) in [
        (
            "model",
            br#"{"model":""#.as_slice(),
            br#"","data":[]}"#.as_slice(),
        ),
        ("an ignored member", br#"{"x":""#, br#"","data":[]}"#),
        ("a key", br#"{""#, br#"":1,"data":[]}"#),
        (
            "an index",
            br#"{"data":[{"embedding":[1,0],"index":""#,
            br#""}]}"#,
        ),
    ] {
        for (name, bytes) in [
            ("invalid utf-8", b"\xff".as_slice()),
            ("overlong utf-8", b"\xc0\xaf"),
            ("encoded surrogate", b"\xed\xa0\x80"),
            ("truncated utf-8", b"\xe6\xa8"),
        ] {
            case(
                c,
                format!("{name} in {slot}"),
                [prefix, bytes, suffix].concat(),
            );
        }
    }
    // Nesting.
    for depth in [10, 126, 127, 128, 129, 1000] {
        let nested = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        case(
            c,
            format!("{depth} arrays deep in an ignored member"),
            format!(r#"{{"x":{nested},"data":[]}}"#),
        );
        case(c, format!("{depth} arrays deep at the top"), nested.clone());
        case(
            c,
            format!("{depth} arrays deep as an embedding"),
            with_embedding(&nested),
        );
        let objects = format!("{}1{}", r#"{"a":"#.repeat(depth), "}".repeat(depth));
        case(
            c,
            format!("{depth} objects deep in an ignored member"),
            format!(r#"{{"x":{objects},"data":[]}}"#),
        );
        case(
            c,
            format!("{depth} objects deep in an item"),
            with_item(&format!(r#"{{"index":0,"embedding":[1,0],"x":{objects}}}"#)),
        );
    }
    case(c, "unclosed nesting", "[".repeat(5000));
    // Every truncation of a valid body.
    let valid = valid_body(2, 2);
    for end in 0..valid.len() {
        case(c, format!("truncated at {end}"), &valid.as_bytes()[..end]);
    }
    // A late-escaped model filling the body, then a number halfway between
    // two `f32`s, which `float_roundtrip` parses on its slow path.
    let late = format!(
        r#"{{"model":"{}\/","data":[{{"embedding":[1.000000059604644775390625],"index":0}}]}}"#,
        "a".repeat(81_332)
    );
    assert_eq!(late.len(), body_limit(1, 496));
    cases.push(Case {
        name: "late-escaped model then a halfway number at the limit for 1 by 496".to_owned(),
        body: late.into(),
        items: 1,
        dims: 496,
    });
    // A valid JSON variant of the tightest body the fuzzer found: a
    // late-escaped string as the first item, after `data` has reserved its
    // items.
    let late = format!(r#"{{"data":["{}\n"]}}"#, "a".repeat(66_033));
    assert_eq!(late.len(), body_limit(2, 8));
    cases.push(Case {
        name: "late-escaped item at the limit for 2 by 8".to_owned(),
        body: late.into(),
        items: 2,
        dims: 8,
    });
    // Batch shapes other than two by two.
    for (items, dims) in [(1, 1), (16, 8), (3, 1024)] {
        cases.push(Case {
            name: format!("valid {items} by {dims}"),
            body: valid_body(items, dims).into(),
            items,
            dims,
        });
        for (name, body) in bodies_at_the_limit(items, dims) {
            cases.push(Case {
                name: format!("{name} at the limit for {items} by {dims}"),
                body,
                items,
                dims,
            });
        }
    }
    cases
}

/// Catalog bodies, each searched for [`MODEL`].
#[cfg(feature = "writer-support")]
fn catalogs() -> Vec<(String, Vec<u8>)> {
    let mut cases: Vec<(String, Vec<u8>)> = [
        ("openai", r#"{"object":"list","data":[{"id":"other","object":"model","created":1,"owned_by":"x"},{"id":"test/model","object":"model"}]}"#),
        ("absent", r#"{"data":[{"id":"other"},{"id":"test/model2"}]}"#),
        ("empty", r#"{"data":[]}"#),
        ("escaped id", r#"{"data":[{"id":"test\/\u006dodel"}]}"#),
        ("escaped key", r#"{"\u0078":"ignored","data":[{"extra":1,"id":"other"},{"id":"test/model"}]}"#),
        ("non-ascii ids", r#"{"data":[{"id":"modèle"},{"id":"模型"},{"id":"test/model"}]}"#),
        ("array model", r#"{"data":[["test/model"]]}"#),
        ("array model of two", r#"{"data":[["test/model","x"]]}"#),
        ("array model with a trailing comma", r#"{"data":[["test/model",]]}"#),
        ("empty array model", r#"{"data":[[]]}"#),
        ("array model of a number", r#"{"data":[[1]]}"#),
        ("string model", r#"{"data":["test/model"]}"#),
        ("number model", r#"{"data":[1]}"#),
        ("null model", r#"{"data":[null]}"#),
        ("id twice", r#"{"data":[{"id":"test/model","id":"x"}]}"#),
        ("no id", r#"{"data":[{"name":"test/model"}]}"#),
        ("null id", r#"{"data":[{"id":null}]}"#),
        ("number id", r#"{"data":[{"id":1}]}"#),
        ("array id", r#"{"data":[{"id":["test/model"]}]}"#),
        ("data twice", r#"{"data":[],"data":[]}"#),
        ("no data", r#"{"object":"list"}"#),
        ("data null", r#"{"data":null}"#),
        ("data object", r#"{"data":{"id":"test/model"}}"#),
        ("data string", r#"{"data":"test/model"}"#),
        ("top array", r#"[[{"id":"test/model"}]]"#),
        ("top string", r#""sentinel_never_echoed""#),
        ("top null", "null"),
        ("trailing content", r#"{"data":[]} x"#),
        ("lone surrogate in an id", r#"{"data":[{"id":"\ud800"}]}"#),
        ("found, then invalid", r#"{"data":[{"id":"test/model"},{"id":1}]}"#),
    ]
    .into_iter()
    .map(|(name, body)| (name.to_owned(), body.as_bytes().to_vec()))
    .collect();
    cases.push((
        "invalid utf-8 in an id".to_owned(),
        b"{\"data\":[{\"id\":\"\xff\"}]}".to_vec(),
    ));
    for depth in [127, 128, 129] {
        cases.push((
            format!("{depth} arrays deep in a model"),
            format!(
                r#"{{"data":[{{"x":{}{},"id":"test/model"}}]}}"#,
                "[".repeat(depth),
                "]".repeat(depth)
            )
            .into(),
        ));
    }
    // An id whose only escape is its last character, filling the largest
    // catalog body: the unescaped copy of the id grows only at the escape.
    let size = 4 * 1024 * 1024;
    let late = format!(r#"{{"data":[{{"id":"{}\/"}}]}}"#, "a".repeat(size - 22));
    assert_eq!(late.len(), size);
    cases.push((
        "late escape in an id filling the body".to_owned(),
        late.into(),
    ));
    let valid = br#"{"data":[{"id":"a"},{"id":"test/model"}]}"#;
    for end in 0..valid.len() {
        cases.push((format!("truncated at {end}"), valid[..end].to_vec()));
    }
    cases
}

/// What the decoder makes of `case`: its code, or `ok`, whether the model
/// differs, and each item's index, length and an FNV-1a hash of the bytes
/// of its numbers' bits.
fn verdict(case: &Case) -> String {
    let response = match super::deserialize_response(&case.body, MODEL, case.items, case.dims) {
        Ok(response) => response,
        Err(error) => return error.as_str().into(),
    };
    let mut verdict = String::from("ok");
    if response.model_mismatch {
        verdict.push_str(" model_mismatch");
    }
    for item in response.data {
        let hash = item
            .embedding
            .iter()
            .flat_map(|number| number.to_bits().to_le_bytes())
            .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            });
        write!(
            verdict,
            " {}:{}:{hash:016x}",
            item.index,
            item.embedding.len()
        )
        .expect("a String takes any text");
    }
    verdict
}

/// Each line of `table`: a name, its verdict, and its verdict where
/// `serde_json` has `float_roundtrip` (enabled by another crate of the
/// workspace) if that differs.
fn recorded(table: &str) -> Vec<(&str, &str)> {
    // That feature refuses an `f32` past its range instead of making it infinite.
    let roundtrip = serde_json::from_str::<f32>("1e39").is_err();
    table
        .lines()
        .map(|line| {
            let mut fields = line.split('\t');
            let name = fields.next().expect("a name");
            let verdict = fields.next().expect("a verdict");
            (name, fields.next().filter(|_| roundtrip).unwrap_or(verdict))
        })
        .collect()
}

/// Every corpus body keeps the verdict recorded for it in `responses.tsv`
/// and `catalogs.tsv`, so a change to a decoder shows each answer it changes.
#[test]
fn every_body_keeps_its_recorded_verdict() {
    let cases = responses();
    let verdicts = recorded(include_str!("responses.tsv"));
    assert_eq!(cases.len(), verdicts.len());
    let mut changed = Vec::new();
    for (case, (name, expected)) in cases.iter().zip(verdicts) {
        assert_eq!(case.name, name);
        let verdict = verdict(case);
        if verdict != expected {
            changed.push(format!("{name}: {expected} became {verdict}"));
        }
    }
    assert!(changed.is_empty(), "{changed:#?}");
    #[cfg(feature = "writer-support")]
    {
        let cases = catalogs();
        let verdicts = recorded(include_str!("catalogs.tsv"));
        assert_eq!(cases.len(), verdicts.len());
        for ((name, body), (recorded_name, expected)) in cases.iter().zip(verdicts) {
            assert_eq!(name, recorded_name);
            let verdict = match super::catalog_has_model(body, MODEL) {
                Ok(found) => found.to_string(),
                // A refusal never copies the body into its message.
                Err(error) => {
                    let message = error.to_string();
                    assert!(
                        message.len() < 100 && !message.contains("sentinel"),
                        "{message}"
                    );
                    "err".into()
                }
            };
            assert_eq!(verdict, expected, "{name}");
        }
    }
}

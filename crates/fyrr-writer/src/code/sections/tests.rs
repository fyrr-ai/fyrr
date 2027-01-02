use super::*;

const REVISION: &str = "0123456789abcdef0123456789abcdef01234567";

fn check(path: &str, source: &str, status: &str) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("ref".into(), "main".into());
    let (sections, _) = extract(path, REVISION, source.as_bytes(), &mut map, false);
    assert_eq!(map["path"], path);
    assert_eq!(map["ref"], "main");
    assert_eq!(map["revision"], REVISION);
    assert_eq!(map["commit_sha"], REVISION);
    assert_eq!(map["extraction_status"], status);
    assert!(json_len(&map, Json::Compact) <= 16 * 1024);
    let records = map["sections"].as_array().unwrap();
    if map.get("reason") == Some(&json!("metadata_limit")) {
        assert!(!records.is_empty() && records.len() < sections.len());
    } else {
        assert_eq!(records.len(), sections.len());
    }
    let mut start = 0;
    for (i, section) in sections.iter().enumerate() {
        let end = start + section.text.len();
        assert!(start < end && end - start <= 4096);
        assert_eq!(section.text, source[start..end]);
        let line = source[..start].matches('\n').count() + 1;
        let last = source.as_bytes()[..end - 1]
            .iter()
            .filter(|&&b| b == b'\n')
            .count()
            + 1;
        assert_eq!(
            serde_json::to_value(&section.location).unwrap(),
            json!({
                "kind": "code", "index": line, "label": format!("bytes {start}-{end}")
            })
        );
        if let Some(record) = records.get(i) {
            assert_eq!(
                record["source_span"],
                json!({
                    "start_byte": start, "end_byte": end, "start_line": line, "end_line": last
                })
            );
        }
        start = end;
    }
    assert_eq!(start, source.len());
    map
}

#[test]
fn rust_definitions_cover_original_blob_bytes() {
    // Hand-labelled nested.rs from the installed producer replay.
    let nested = format!(
        "// fn ghost() {{}}\r\nconst MSG: &str = \"fn ghost() {{}}\";\r\n\
         impl Žluť {{\r\n    fn rustprobe(&self) {{\r\n{}}}\r\n}}",
        "    // 🍵 čaj\r\n".repeat(600)
    );
    let map = check("nested.rs", &nested, "parsed");
    assert_eq!(map["language"], "rust");
    assert!(!map.contains_key("reason"));
    let records = map["sections"].as_array().unwrap();
    let starts: Vec<_> = records
        .iter()
        .map(|r| r["source_span"]["start_byte"].as_u64().unwrap())
        .collect();
    assert_eq!(starts, [0, 54, 73, 4164, 8250]);
    let facts: Vec<_> = records
        .iter()
        .filter_map(|r| r.get("code_symbol"))
        .collect();
    assert_eq!(
        json!(facts),
        json!([
            {"qualified_name":"Žluť", "kind":"impl", "signature":"impl Žluť",
             "enclosing_symbol":null,
             "source_span":{"start_byte":54, "end_byte":10900, "start_line":3, "end_line":606}},
            {"qualified_name":"Žluť.rustprobe", "kind":"method", "signature":"fn rustprobe(&self)",
             "enclosing_symbol":"Žluť",
             "source_span":{"start_byte":73, "end_byte":10897, "start_line":4, "end_line":605}}
        ])
    );
    let broken = check("broken.rs", &(nested + "\r\nfn unfinished("), "partial");
    assert_eq!(broken["reason"], "incomplete_parse");
    assert!(
        broken["sections"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r.get("code_symbol").is_none())
    );

    let long = format!("// {}\nfn brew() {{}}", "茶".repeat(2500));
    let map = check("src/long.rs", &long, "parsed");
    assert_eq!(map["sections"][0]["source_span"]["end_byte"], 4095);
    assert_eq!(map["sections"][2]["code_symbol"]["qualified_name"], "brew");

    // Without a newline near byte 4096, the cut keeps the name there whole.
    let line = "čaj ".repeat(818);
    for (name, end) in [
        ("orangenectarine", 4090),
        ("orange_nectarine", 4090),
        ("orang_nectarine", 4090),
        ("orange\u{301}nectarine", 4090),
        ("žluťoučký", 4090),
        ("orange nectarine", 4096),
        ("pe、nectarine", 4095),
    ] {
        let map = check(
            "line.txt",
            &format!("{line}{name} apple\n"),
            "text_fallback",
        );
        assert_eq!(map["sections"][0]["source_span"]["end_byte"], end, "{name}");
    }

    let sig = "fn brew(\r\n &self\r\n) -> u8;";
    let text = format!("trait Café {{ {sig} }}\r\nfn brew() {{}}");
    let map = check("čaj dir/api.RS", &text, "parsed");
    let records = &map["sections"];
    assert_eq!(records[1]["code_symbol"]["signature"], sig);
    assert_eq!(records[1]["code_symbol"]["qualified_name"], "Café.brew");
    assert_eq!(records[2]["code_symbol"]["qualified_name"], "brew");
}

#[test]
fn fallback_and_limits_do_not_publish_spurious_definitions() {
    let source = "// π fn ghost() void {}\r\nfn extra() void {}";
    for (path, language) in [
        ("extra.zig", "unknown"),
        ("no-extension", "unknown"),
        ("a.sh", "unknown"),
        ("a.css", "css"),
        ("a.JSON", "json"),
        ("a.toml", "toml"),
    ] {
        let map = check(path, source, "text_fallback");
        assert_eq!(map["language"], language);
        assert_eq!(map["reason"], "unsupported_grammar");
        assert!(map["sections"][0].get("code_symbol").is_none());
    }
    // Only an interpreter named python counts, and only without an extension.
    let python = "#!/usr/bin/env python3";
    for (path, line, language) in [
        ("sip", "#!/bin/sh\n# python3", "unknown"),
        ("sip", "#!/bin/sh # /usr/bin/python3", "unknown"),
        ("sip", "#!/usr/bin/env bash python3", "unknown"),
        ("sip", "#!/opt/python3/bin/bash", "unknown"),
        ("sip", "#!/usr/bin/python3-config", "unknown"),
        ("sip", "\n#!/usr/bin/python3", "unknown"),
        // `env` runs another program here, or nothing that is certain.
        (
            "sip",
            "#!/usr/bin/env -S --chdir=./python3 /bin/cat",
            "unknown",
        ),
        (
            "sip",
            "#!/usr/bin/env -S --chdir ./python3 /bin/cat",
            "unknown",
        ),
        ("sip", "#!/usr/bin/env -S -C ./python3 /bin/cat", "unknown"),
        ("sip", "#!/usr/bin/env -S -iC./python3 /bin/cat", "unknown"),
        ("sip", "#!/usr/bin/env -S -u python3 cat", "unknown"),
        ("sip", "#!/usr/bin/env -S --argv0 python3 cat", "unknown"),
        ("sip", "#!/usr/bin/env -S P=/bin/python3 cat", "unknown"),
        ("sip", "#!/usr/bin/env -S -- cat python3", "unknown"),
        ("sip", "#!/usr/bin/env -S -u FOO\\_cat python3", "unknown"),
        ("sip", "#!/usr/bin/env -S P='a python3' cat", "unknown"),
        ("sip", "#!/usr/bin/env -S -u ${X} python3 cat", "unknown"),
        ("sip", "#!/usr/bin/env -S -u # python3", "unknown"),
        ("sip", "#!/usr/bin/env -S -0 python3", "unknown"),
        ("sip", "#!/usr/bin/env -S --unknown python3", "unknown"),
        ("sip", "#!/usr/bin/env -S -u", "unknown"),
        ("sip", "#!/usr/bin/env -u python3", "unknown"),
        ("sip", "#!/usr/bin/env -iS python3", "unknown"),
        ("sip", "#!/usr/bin/env P=1 python3", "unknown"),
        ("sip", "#!/usr/bin/env", "unknown"),
        ("sip.in", python, "unknown"),
        ("sip.json", python, "json"),
        ("Makefile", python, "unknown"),
        ("a/Dockerfile", python, "unknown"),
        ("Gemfile", python, "unknown"),
        ("Rakefile", python, "unknown"),
        (".bashrc", python, "unknown"),
    ] {
        let map = check(
            path,
            &format!("{line}\ndef ghost(): pass\n"),
            "text_fallback",
        );
        assert_eq!(map["language"], language, "{path} {line}");
        assert_eq!(map["reason"], "unsupported_grammar");
    }
    let map = check("many.rs", &"fn f() {}\n".repeat(200), "partial");
    assert_eq!(map["reason"], "metadata_limit");
    let long = format!("fn {}() {{}}\n", "á".repeat(129));
    for (source, status, reason) in [
        ("fn f() {}\n".repeat(513), "text_fallback", "parse_limit"),
        (" ".repeat(256 * 1024 + 1), "text_fallback", "parse_limit"),
        (
            format!("{long}{}", "fn f() {}\n".repeat(511)),
            "partial",
            "symbol_limit",
        ),
        (
            format!("{long}{}", "fn f() {}\n".repeat(512)),
            "text_fallback",
            "parse_limit",
        ),
    ] {
        let map = check("limit.rs", &source, status);
        assert_eq!(map["reason"], reason);
        assert!(map["sections"][0].get("code_symbol").is_none());
    }
    check("empty.rs", "", "parsed");
    for (bytes, reason) in [(b"\x00", "binary"), (b"\xff", "invalid_utf8")] {
        let mut map = Map::new();
        let (sections, _) = extract("bad.rs", REVISION, bytes, &mut map, false);
        assert_eq!(map["reason"], reason);
        assert_eq!(map["extraction_status"], "text_fallback");
        assert!(!map.contains_key("sections"));
        assert_eq!(
            serde_json::to_value(sections).unwrap(),
            json!([
                {"text":reason, "location":{"kind":"code_status"}}
            ])
        );
    }
}

#[test]
fn python_methods_and_nested_functions_keep_original_offsets() {
    let source = "# 🍵\r\nclass Čaj:\r\n    @staticmethod\r\n    async def brew(x: int):\r\n        def π(): return x\r\n        return π()\r\n";
    let map = check("app.py", source, "parsed");
    assert_eq!(map["language"], "python");
    let records = map["sections"].as_array().unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(records[1]["code_symbol"]["signature"], "class Čaj:");
    assert_eq!(
        records[2]["code_symbol"],
        json!({
            "qualified_name":"Čaj.brew", "kind":"method", "enclosing_symbol":"Čaj",
            "signature":"async def brew(x: int):",
            "source_span":{"start_byte":44, "end_byte":116, "start_line":4, "end_line":6}
        })
    );
    let inner = &records[3]["code_symbol"];
    assert_eq!(inner["qualified_name"], "Čaj.brew.π");
    assert_eq!(inner["kind"], "function");
    assert_eq!(inner["source_span"]["end_byte"], 95);
    let stub = check("a.pyi", "def read() -> str: ...", "parsed");
    assert_eq!(
        stub["sections"][0]["code_symbol"]["signature"],
        "def read() -> str:"
    );
    for (path, line) in [
        ("bin/sip", "#!/usr/bin/env python3"),
        ("čaj.d/v1.2/sip", "#! /usr/bin/python3.12 -u"),
        (".sip", "#!/usr/bin/env -S LANG=C python -u"),
        ("sip", "#!/usr/bin/env python3 -u"),
        ("sip", "#!/usr/bin/env -S -u FOO python3"),
        (
            "sip",
            "#!/usr/bin/env -S -uFOO --unset BAR --unset=BAZ python3",
        ),
        ("sip", "#!/usr/bin/env -S -C /čaj --chdir=/bin/cat python3"),
        ("sip", "#!/usr/bin/env -S -- python3"),
        ("sip", "#!/usr/bin/env -S - P=${HOME}/čaj python3"),
        ("sip", "#!/usr/bin/env -S -i --default-signal=PIPE python3"),
        ("sip", "#!/usr/bin/env -vS python3"),
        ("sip", "#!/usr/bin/env -Spython3 -u"),
        ("sip", "#!/usr/bin/env --split-string=python3 -u"),
    ] {
        let map = check(path, &format!("{line}\r\n{source}"), "parsed");
        assert_eq!(map["language"], "python");
        assert_eq!(map["extractor_version"], "ts-python-1");
        let symbol = &map["sections"][2]["code_symbol"];
        assert_eq!(symbol["qualified_name"], "Čaj.brew");
        let span = &symbol["source_span"];
        assert_eq!(span["start_byte"], line.len() + 2 + 44);
        assert_eq!(span["start_line"], 5);
    }
    let broken = check(
        "broken.PYW",
        &(source.to_owned() + "def unfinished("),
        "partial",
    );
    assert_eq!(broken["reason"], "incomplete_parse");
    assert!(broken["sections"][0].get("code_symbol").is_none());
}

#[test]
fn typescript_javascript_and_go_use_distinct_grammars() {
    let source =
        "// 🍵\r\nexport namespace Čaj {\r\n  export interface Cup { pour(x: T): void; }\r\n}\r\n";
    let map = check("api.d.ts", source, "parsed");
    assert_eq!(map["language"], "typescript");
    assert_eq!(
        map["sections"][3]["code_symbol"],
        json!({
            "qualified_name":"Čaj.Cup.pour", "kind":"method", "enclosing_symbol":"Čaj.Cup",
            "signature":"pour(x: T): void",
            "source_span":{"start_byte":59, "end_byte":75, "start_line":3, "end_line":3}
        })
    );

    let view = "function View() { return <b>茶</b> }";
    let map = check("view.TSX", view, "parsed");
    assert_eq!(map["language"], "tsx");
    assert_eq!(
        map["sections"][0]["code_symbol"]["signature"],
        "function View()"
    );
    let broken = check("view.ts", view, "partial");
    assert_eq!(broken["reason"], "incomplete_parse");
    assert!(broken["sections"][0].get("code_symbol").is_none());
    // Only JavaScript records an assigned function, from its name onwards.
    let view = "const View = () => <b>茶</b>;";
    for (path, language) in [("view.JSX", "jsx"), ("view.cjs", "javascript")] {
        let map = check(path, view, "parsed");
        assert_eq!(map["language"], language);
        assert_eq!(map["extractor_version"], "ts-javascript-1");
        let symbol = &map["sections"][1]["code_symbol"];
        assert_eq!(symbol["qualified_name"], "View");
        assert_eq!(symbol["source_span"]["start_byte"], 6);
    }
    let map = check("view.tsx", view, "parsed");
    assert_eq!(map["extractor_version"], "ts-typescript-1");
    assert!(map["sections"][0].get("code_symbol").is_none());
    for path in ["a.mts", "a.cts"] {
        let map = check(path, view, "text_fallback");
        assert_eq!(map["language"], "unknown");
        assert_eq!(map["reason"], "unsupported_grammar");
    }

    // A type in a Go group starts at its name. A method belongs to its receiver.
    // The last type needs no newline, and its span ends with the file.
    let source = "// 🍵\r\npackage tea\r\ntype (\r\n\tČaj struct{}\r\n)\r\n\
                  func (c *Čaj) Brew() {}\r\ntype Pot int";
    let map = check("cup.GO", source, "parsed");
    assert_eq!(map["language"], "go");
    assert_eq!(map["extractor_version"], "ts-go-1");
    let symbol = |n: usize| &map["sections"][n]["code_symbol"];
    assert_eq!(symbol(1)["signature"], "Čaj struct");
    assert_eq!(
        *symbol(2),
        json!({
            "qualified_name":"Čaj.Brew", "kind":"method", "enclosing_symbol":"Čaj",
            "signature":"func (c *Čaj) Brew()",
            "source_span":{"start_byte":49, "end_byte":73, "start_line":6, "end_line":6}
        })
    );
    assert_eq!(symbol(3)["signature"], "type Pot int");
    assert_eq!(symbol(3)["source_span"]["end_byte"], source.len());

    // Only documentation directly above a declaration joins its section.
    let body = "\t// 🍵\r\n".repeat(600);
    let split = format!("// Brew.\r\nfunc Brew() {{\r\n{body}}}");
    let func = format!("func Brew() string {{return\"{}\" }}", "č".repeat(99));
    let [near, long] = [508, 510].map(|n| "// 🍵\n".repeat(n) + &func);
    for (source, expected) in [
        (
            "// A.\r\n\r\n// Brew vaří 🍵.\r\n//go:noinline\r\nfunc Brew() {} // B.\r\nfunc Pour() {}",
            vec![
                "// Brew vaří 🍵.\r\n//go:noinline\r\nfunc Brew() {} // B.\r\n",
                "func Pour() {}",
            ],
        ),
        (
            "var a = 1 // A.\n/* Brew. */ // B.\nfunc Brew() {}",
            vec!["/* Brew. */ // B.\nfunc Brew() {}"],
        ),
        ("var a = `\n// A.`\nfunc Brew() {}", vec!["func Brew() {}"]),
        (
            "// A.\ntype (\n\t// Cup.\n\tCup interface {\n\t\t// Pour.\n\t\tPour()\n\t}\n)\n\
             // Pot.\ntype /* B. */ Pot int",
            vec![
                "// Cup.\n\tCup interface {\n\t\t",
                "// Pour.\n\t\tPour()\n\t}\n)\n",
                "// Pot.\ntype /* B. */ Pot int",
            ],
        ),
        // A section ends at the last line break within 4 KiB, or before the name
        // that the limit cuts, but never before the end of the signature. A
        // comment that leaves no room for the signature stays out.
        (split.as_str(), vec![&split[..4095]]),
        (near.as_str(), vec![&near[..4091]]),
        (long.as_str(), vec![func.as_str()]),
    ] {
        let source = format!("package tea\n\n{source}");
        let map = check("doc.go", &source, "parsed");
        let text = |span: &Value| {
            let at = |key: &str| usize::try_from(span[key].as_u64().unwrap()).unwrap();
            &source[at("start_byte")..at("end_byte")]
        };
        let mut found = Vec::new();
        for record in map["sections"].as_array().unwrap() {
            if let Some(symbol) = record.get("code_symbol") {
                let signature = symbol["signature"].as_str().unwrap();
                assert!(text(&symbol["source_span"]).starts_with(signature));
                found.push(text(&record["source_span"]));
            }
        }
        assert_eq!(found, expected);
    }
}

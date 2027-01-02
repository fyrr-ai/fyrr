//! The real `fyrr` executable: config check/show/schema, secret handling,
//! connector providers and the dry-run sync (full build), the standing writer
//! service's required configuration, and the reader-only build's missing writer.

#[cfg(feature = "writer")]
pub(crate) mod check;

use crate::common;
use common::ReplaceExactly;

use std::path::{Path, PathBuf};
use std::process::Output;

const SENTINEL: &str = "SENTINEL-cl1-5ecr3t-77a1";
#[cfg(not(feature = "writer"))]
const EXIT_UNAVAILABLE: i32 = 69;
const EXIT_CONFIG: i32 = 78;
const SECRETS: [&str; 6] = [
    "FYRR_S3_ACCESS_KEY_ID",
    "FYRR_S3_SECRET_ACCESS_KEY",
    "FYRR_EMBEDDING_API_KEY",
    "FYRR_JIRA_API_TOKEN",
    "FYRR_IDENTITY_KEY",
    "FYRR_ENCRYPTION_KEY",
];

fn temp_config(name: &str, text: &str) -> PathBuf {
    let path = common::target_tmp().join(format!("{name}-{}.toml", std::process::id()));
    std::fs::write(&path, text).expect("write temporary config");
    path
}

/// Runs fyrr with every example secret either set to the sentinel or unset.
fn fyrr(args: &[&str], secrets_set: bool) -> Output {
    let mut command = common::fyrr();
    command.args(args);
    for name in SECRETS {
        if secrets_set {
            command.env(name, SENTINEL);
        } else {
            command.env_remove(name);
        }
    }
    command.output().expect("run fyrr")
}

fn text(output: &Output) -> (String, String) {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        !stdout.contains(SENTINEL) && !stderr.contains(SENTINEL),
        "a secret value was printed:\n{stdout}\n{stderr}"
    );
    (stdout, stderr)
}

fn config_arg(path: &Path) -> String {
    path.display().to_string()
}

#[cfg_attr(feature = "writer", test)]
fn version_names_the_build() {
    let output = fyrr(&["--version"], false);
    let (stdout, _) = text(&output);
    assert!(output.status.success());
    let build = if cfg!(feature = "writer") {
        "(full build)"
    } else {
        "(reader-only build)"
    };
    assert!(stdout.contains(build), "{stdout}");
    #[cfg(all(target_os = "linux", not(target_env = "musl")))]
    {
        let mut command = common::fyrr();
        command
            .arg("--version")
            .env("_RJEM_MALLOC_CONF", "stats_print:true");
        let output = command.output().expect("run fyrr with jemalloc stats");
        let (_, stderr) = text(&output);
        assert!(output.status.success(), "{stderr}");
        assert!(
            stderr.contains(
                "Global variable malloc_conf: \"narenas:4,dirty_decay_ms:1000,muzzy_decay_ms:0\""
            ) && stderr
                .contains("Global variable malloc_conf_2_conf_harder: \"background_thread:false\"")
                && stderr.contains("opt.narenas: 4\n")
                && stderr.contains("opt.dirty_decay_ms: 1000")
                && stderr.contains("opt.muzzy_decay_ms: 0")
                && stderr.contains("opt.background_thread: false"),
            "default jemalloc config not active:\n{stderr}"
        );
        // Hard config must keep `background_thread: false` even when overridden via env.
        let mut bg_cmd = common::fyrr();
        bg_cmd.arg("--version").env(
            "_RJEM_MALLOC_CONF",
            "background_thread:true,stats_print:true",
        );
        let bg_out = bg_cmd
            .output()
            .expect("run fyrr with background_thread override");
        let (_, bg_err) = text(&bg_out);
        assert!(bg_out.status.success(), "{bg_err}");
        assert!(
            bg_err.contains("opt.background_thread: false"),
            "hard jemalloc config did not block background_thread:\n{bg_err}"
        );
        // Verify the shared writer-worker override string (`retain:false`, zero decay) is accepted.
        #[cfg(feature = "writer")]
        {
            let mut worker_cmd = common::fyrr();
            worker_cmd.arg("--version").env(
                "_RJEM_MALLOC_CONF",
                format!("{},stats_print:true", fyrr_writer::WORKER_MALLOC_CONF),
            );
            let worker_out = worker_cmd
                .output()
                .expect("run fyrr with worker jemalloc env");
            let (_, worker_err) = text(&worker_out);
            assert!(worker_out.status.success(), "{worker_err}");
            assert!(
                worker_err.contains("opt.retain: false\n")
                    && worker_err.contains("opt.dirty_decay_ms: 0")
                    && worker_err.contains("opt.muzzy_decay_ms: 0")
                    && worker_err.contains("opt.background_thread: false"),
                "worker jemalloc override not active:\n{worker_err}"
            );
        }
    }
}

#[test]
fn config_check_passes_with_secrets_and_never_prints_them() {
    let path = config_arg(&common::example_config());
    let output = fyrr(&["--config", &path, "config", "check"], true);
    let (stdout, stderr) = text(&output);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("config OK"), "{stdout}");
    assert!(
        stderr.contains("fixed connection"),
        "fixed connections are marked: {stderr}"
    );
}

/// A missing endpoint fails at the first document without a vector; one that a
/// provider's documents do not need is a valid file.
#[test]
fn config_check_warns_about_sources_without_an_embedding_endpoint() {
    let example = std::fs::read_to_string(common::example_config()).expect("example");
    let without: String = example
        .split_inclusive('\n')
        .filter(|line| !line.starts_with("endpoint = "))
        .collect();
    let source_free = without.split("[[sources]]").next().expect("text");
    let keywords = common::without_embedding(&example);
    let warning = "warning: embedding.endpoint: ";
    for (name, text, warns) in [
        ("endpoint", example.as_str(), false),
        ("no-endpoint", without.as_str(), true),
        ("keywords", keywords.as_str(), false),
        ("source-free", source_free, false),
    ] {
        let path = temp_config(name, text);
        let check = [
            "--config",
            &config_arg(&path),
            "config",
            "check",
            "--no-env",
        ];
        let output = fyrr(&check, false);
        let (stdout, stderr) = self::text(&output);
        assert!(output.status.success(), "{name}: {stdout}{stderr}");
        assert_eq!(
            stderr.contains("keyword-only namespace that refuses vectors"),
            name == "keywords",
            "{name}: {stderr}"
        );
        assert_eq!(
            stderr.matches(warning).count(),
            usize::from(warns),
            "{name}: {stderr}"
        );
    }
}

#[test]
fn config_check_reports_unset_secrets_by_name() {
    let path = config_arg(&common::example_config());
    let output = fyrr(&["--config", &path, "config", "check"], false);
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
    for name in SECRETS {
        assert!(stderr.contains(name), "{name} missing from: {stderr}");
    }
    let output = fyrr(&["--config", &path, "config", "check", "--no-env"], false);
    let (stdout, stderr) = text(&output);
    assert!(output.status.success(), "{stdout}{stderr}");
}

#[test]
fn config_check_rejects_unknown_fields_and_inline_secrets() {
    let example = std::fs::read_to_string(common::example_config()).expect("example");
    let unknown = temp_config(
        "unknown",
        &format!("{example}\n[reader]\nmode = \"fast\"\n"),
    );
    let output = fyrr(
        &[
            "--config",
            &config_arg(&unknown),
            "config",
            "check",
            "--no-env",
        ],
        false,
    );
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");

    let inline = temp_config(
        "inline",
        &example.replace_exactly(
            "secret_access_key = { env = \"FYRR_S3_SECRET_ACCESS_KEY\" }",
            &format!("secret_access_key = \"{SENTINEL}\""),
            1,
        ),
    );
    let output = fyrr(
        &[
            "--config",
            &config_arg(&inline),
            "config",
            "check",
            "--no-env",
        ],
        false,
    );
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
    assert!(
        stderr.contains("never stored in the config file"),
        "{stderr}"
    );

    let missing = common::target_tmp().join("does-not-exist.toml");
    let output = fyrr(
        &["--config", &config_arg(&missing), "config", "check"],
        false,
    );
    assert_eq!(output.status.code(), Some(EXIT_CONFIG));
}

#[test]
fn config_show_prints_values_with_origins() {
    let path = config_arg(&common::example_config());
    let output = fyrr(&["--config", &path, "config", "show"], true);
    let (stdout, stderr) = text(&output);
    assert!(output.status.success(), "{stdout}{stderr}");
    let line = |prefix: &str| {
        stdout
            .lines()
            .find(|line| line.starts_with(prefix))
            .unwrap_or_else(|| panic!("{prefix} missing:\n{stdout}"))
            .to_owned()
    };
    assert!(line("namespace.name = \"acme\"").ends_with("# file"));
    assert!(line("writer.document_max_bytes = \"8MiB\"").ends_with("# default"));
    assert!(
        line("storage.secret_access_key = env:FYRR_S3_SECRET_ACCESS_KEY (set)").ends_with("# env")
    );
}

#[test]
fn config_show_reports_api_key_secret_issues() {
    let valid = format!("{}{}", fyrr_core::config::API_KEY_PREFIX, "a".repeat(43));
    let malformed = "not-a-valid-api-key-secret";
    let config = temp_config(
        "show-api-keys",
        concat!(
            "[namespace]\nname = \"acme\"\n",
            "[storage]\nuri = \"file:///tmp/fyrr-cli-show-keys\"\n",
            "[identity]\nhashing_key = { env = \"FYRR_IDENTITY_KEY\" }\n",
            "[[identity.api_keys]]\nname = \"one\"\nkey = { env = \"FYRR_TEST_KEY_ONE\" }\nreaders = [\"grp:eng\"]\n",
            "[[identity.api_keys]]\nname = \"two\"\nkey = { env = \"FYRR_TEST_KEY_TWO\" }\nreaders = [\"grp:eng\"]\n",
            "[[identity.api_keys]]\nname = \"three\"\nkey = { env = \"FYRR_TEST_KEY_THREE\" }\nreaders = [\"grp:eng\"]\n",
        ),
    );
    let mut command = common::fyrr();
    command
        .args(["--config", &config_arg(&config), "config", "show"])
        .env("FYRR_IDENTITY_KEY", SENTINEL)
        .env("FYRR_TEST_KEY_ONE", &valid)
        .env("FYRR_TEST_KEY_TWO", &valid)
        .env("FYRR_TEST_KEY_THREE", malformed);
    let output = command.output().expect("run fyrr");
    let (stdout, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stdout}{stderr}");
    assert!(!stdout.contains(&valid) && !stderr.contains(&valid));
    assert!(!stdout.contains(malformed) && !stderr.contains(malformed));
    assert!(
        stderr.contains("identity.api_keys[1].key") && stderr.contains("same secret"),
        "{stderr}"
    );
    assert!(
        stderr.contains("identity.api_keys[2].key")
            && stderr.contains(fyrr_core::config::API_KEY_PREFIX),
        "{stderr}"
    );
}

#[test]
fn reader_commands_require_configuration() {
    for args in [
        &["reader", "serve"][..],
        &["reader", "check"],
        &["reader", "search", "query"],
        &["search", "query"],
        &["s", "query"],
    ] {
        let output = fyrr(args, false);
        let (_, stderr) = text(&output);
        assert_eq!(
            output.status.code(),
            Some(EXIT_CONFIG),
            "{args:?}: {stderr}"
        );
        assert!(
            stderr.contains("configuration_invalid"),
            "{args:?}: {stderr}"
        );
    }
    let missing_key = temp_config(
        "missing-hashing-key",
        "[namespace]\nname='notes'\n[storage]\nuri='file:///unused'\n[identity]\nstdio_user='me'\n",
    );
    let output = fyrr(
        &[
            "--config",
            &config_arg(&missing_key),
            "reader",
            "search",
            SENTINEL,
        ],
        false,
    );
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
    assert!(
        stderr.contains("error: configuration_invalid")
            && stderr.contains("identity.hashing_key")
            && stderr.contains("FYRR_IDENTITY_KEY"),
        "{stderr}"
    );
}

#[test]
fn context_validates_queries_and_the_trusted_reader_separately() {
    use serde_json::json;
    let sandbox = common::Sandbox::new("context-input");
    let limit = "🦀".repeat(1024);
    let valid = json!({"title":"záloha","excerpt":limit});
    let ask = |input: &str, reader: &str, read: bool| {
        let path = sandbox.input("request.json", input);
        common::fyrr()
            .arg("context")
            .args(read.then_some("read"))
            .env("FYRR_READER", reader)
            .env("FYRR_NAMESPACE", "notes")
            .env("FYRR_API_KEY", format!("fyrr_key_{:064}", 1))
            .stdin(std::fs::File::open(path).unwrap())
            .output()
            .unwrap()
    };
    for input in [
        String::new(),
        json!({"question":" "}).to_string(),
        json!({"question":format!("{limit}x")}).to_string(),
        json!({"title":"x","excerpt":format!("{limit}x")}).to_string(),
        json!({"question":"x","namespace":"other"}).to_string(),
        json!({"title":"x","excerpt":"y","question":"z"}).to_string(),
    ] {
        let out = ask(&input, "http://127.0.0.1:9", false);
        assert_eq!(out.status.code(), Some(2));
        assert_eq!(
            text(&out),
            (String::new(), "{\"error\":\"invalid_input\"}\n".into())
        );
    }
    for input in [
        json!({"evidence_refs":[]}),
        json!({"evidence_ref":"v1.bad"}),
        json!({"uri":"x","cursor":"x"}),
        json!({"cursor":"broken"}),
        json!({"uri":"x","limit":0}),
        json!({"uri":" "}),
    ] {
        let out = ask(&input.to_string(), "http://127.0.0.1:9", true);
        assert_eq!(out.status.code(), Some(2));
        assert_eq!(out.stderr, b"{\"error\":\"invalid_input\"}\n");
    }
    for origin in [
        "http://example.org",
        "https://user@example.org",
        "https://example.org/mcp",
    ] {
        let read = ask(r#"{"uri":"test://doc"}"#, origin, true);
        assert_eq!(read.status.code(), Some(EXIT_CONFIG));
        let out = ask(&valid.to_string(), origin, false);
        assert_eq!(out.status.code(), Some(EXIT_CONFIG));
        assert_eq!(
            text(&out),
            (
                String::new(),
                "{\"error\":\"configuration_invalid\"}\n".into()
            )
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_definition_uses_one_complete_file() {
    use fyrr_core::limits::digest;
    use serde_json::{Value, json};
    let sandbox = common::Sandbox::new("context-definition");
    let commit = "b".repeat(40);
    let uri_of = |path: &str| format!("https://github.com/team/project/blob/{commit}/{path}");
    let file = |uri: &str, path: &str, blob, parts: &[String]| {
        let root = format!(
            "github:repo:1:file:{}:{}",
            &digest(b"main")[7..39],
            &digest(path.as_bytes())[7..]
        );
        let records: Vec<_> = parts
            .iter()
            .enumerate()
            .map(|(n, text)| json!({"record_id":format!("id{n}"),"revision":"r","text":text}))
            .collect();
        json!({
            "metadata":{"schema_version":fyrr_core::mcp::MCP_CONTRACT_VERSION,"publication_id":"p",
                "committed_at":"2026-01-01T00:00:00Z","stale_version":false,"degraded":[],
                "omitted_bytes":0,"telemetry":fyrr_core::mcp::Telemetry::default()},
            "document_changed":false,"documents":[{"source_id":"team","root_id":root,"source_uri":uri,
                "source_type":"github-file","project":"team/project","labels":[],"records":records,
                "connector_map":{"repository_id":1,"branch":"main","path":path,
                    "commit_sha":commit,"blob_sha":blob}}]})
    };
    let uri = uri_of("%C4%8D.rs");
    let mut response = file(
        &uri,
        "č.rs",
        "5337be774bc26a48aacee450f0f121828d87b79b",
        &[
            format!("//{}\n", "x".repeat(4093)),
            format!(
                "struct Cup;\nimpl Cup {{ fn café() {{}} }}\nstruct Mug;\nimpl Mug {{ fn café() {{}} }}\n{}",
                "fn duplicate() {}\n".repeat(80)
            ),
        ],
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (send, requests) = std::sync::mpsc::channel();
    let (respond, replies) = std::sync::mpsc::channel::<Value>();
    let replies = std::sync::Arc::new(std::sync::Mutex::new(replies));
    let unread = replies.clone();
    let app = axum::Router::new().route(
        "/v1/namespaces/notes/fetch",
        axum::routing::post(move |axum::Json(body): axum::Json<Value>| async move {
            send.send(body).unwrap();
            axum::Json(replies.lock().unwrap().try_recv().unwrap())
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let ask = |request: Value| {
        common::fyrr()
            .args(["context", "read"])
            .env("FYRR_READER", format!("http://{address}"))
            .env("FYRR_NAMESPACE", "notes")
            .env("FYRR_API_KEY", format!("fyrr_key_{:064}", 1))
            .stdin(
                std::fs::File::open(sandbox.input("request.json", &request.to_string())).unwrap(),
            )
            .output()
            .unwrap()
    };
    for bad in [
        json!({"file_uri":uri,"definition":" "}),
        json!({"file_uri":uri,"definition":".5"}),
        json!({"file_uri":uri,"definition":"A..5"}),
        json!({"file_uri":uri,"definition":"Cup."}),
        json!({"file_uri":uri,"definition":"Cup","read_all":"yes"}),
        json!({"file_uri":uri,"read_all":true}),
        json!({"uri":uri,"read_all":true}),
        json!({"cursor":"x","read_all":true}),
        json!({"file_uri":"https://github.com/team/project/blob/main/x.rs","definition":"Cup"}),
    ] {
        assert_eq!(ask(bad).status.code(), Some(2));
    }
    let lookup = |name| json!({"file_uri":uri,"definition":name});
    let whole = |name| json!({"file_uri":uri,"definition":name,"read_all":true});
    if !cfg!(feature = "writer") {
        for input in [lookup("Cup"), whole("Cup")] {
            assert_eq!(ask(input).status.code(), Some(2));
        }
        assert!(requests.try_recv().is_err());
        return;
    }
    let read = |input, reply: &Value| {
        respond.send(reply.clone()).unwrap();
        let out = ask(input);
        assert!(
            out.status.success() && out.stdout.len() <= 8192,
            "{:?}",
            text(&out)
        );
        let body = requests.try_recv().unwrap();
        assert!(requests.try_recv().is_err());
        (
            body,
            serde_json::from_slice::<Value>(&out.stdout).unwrap()["items"][0].clone(),
        )
    };
    let (original, ordinary) = read(json!({"file_uri":uri}), &response);
    assert_eq!(ordinary["parts"].as_array().unwrap().len(), 2);
    assert_eq!(original["consistency"], "strong");
    let find = |name, reply: &Value| {
        let (body, item) = read(lookup(name), reply);
        assert_eq!(body, original);
        item
    };
    let hit = find("Cup.café", &response);
    assert_eq!(
        hit,
        json!({"status":"ok","revision":commit,"language":"rust","evidence":"syntax","kind":"method",
        "qualified_name":"Cup.café","enclosing_symbol":"Cup","signature":"fn café()",
        "source_span":{"start_byte":4119,"end_byte":4132,"start_line":3,"end_line":3}})
    );
    for (name, kinds) in [("Cup", ["struct", "impl"]), ("café", ["method", "method"])] {
        let item = find(name, &response);
        assert_eq!(item["status"], "ambiguous");
        assert_eq!(item["revision"], commit);
        let rows = item["candidates"].as_array().unwrap();
        assert_eq!(
            rows.iter()
                .map(|s| s["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            kinds
        );
        assert!(
            rows[0]["source_span"]["start_byte"].as_u64()
                < rows[1]["source_span"]["start_byte"].as_u64()
        );
    }
    assert_eq!(find("duplicate", &response), json!({"status":"ambiguous"}));
    assert_eq!(
        find("caf", &response),
        json!({"status":"not_found_in_file"})
    );
    // A dot inside a name is not a scope separator.
    let dotted = uri_of("dots.ts");
    let source = "class A { .5() {} 1.5() {} [Symbol.iterator]() {} }\nclass B { 5() {} }\n\
        function* gen() {}\nconst arrow = () => {};\n";
    let blob = "cf2d7ac7e151368913dc28e225a4a91a59a0b20e";
    let reply = file(&dotted, "dots.ts", blob, &[source.into()]);
    for (name, expected) in [
        ("5", "B.5"),
        ("1.5", "A.1.5"),
        ("A.1.5", "A.1.5"),
        ("[Symbol.iterator]", "A.[Symbol.iterator]"),
    ] {
        let (_, item) = read(json!({"file_uri":dotted,"definition":name}), &reply);
        assert_eq!(item["status"], "ok", "{name}: {item}");
        assert_eq!(item["qualified_name"], expected);
    }
    // The last two are declarations in JavaScript files only.
    for name in ["iterator]", "A.5", "gen", "arrow"] {
        let (_, item) = read(json!({"file_uri":dotted,"definition":name}), &reply);
        assert_eq!(item, json!({"status":"not_found_in_file"}), "{name}");
    }
    let source = "// č\r\nclass Čaj { *brew() {} }\r\nfunction* brew() {}\r\n\
        const pour = (č) => <b>{č}</b>, cup = 1;\r\n";
    let blob = "272c53759c1540adc94d61d04fa659070f7744bf";
    for (path, language) in [
        ("cup.js", "javascript"),
        ("cup.mjs", "javascript"),
        ("cup.cjs", "javascript"),
        ("cup.jsx", "jsx"),
    ] {
        let uri = uri_of(path);
        let reply = file(&uri, path, blob, &[source.into()]);
        let find = |name| read(json!({"file_uri":uri,"definition":name}), &reply).1;
        assert_eq!(
            find("pour"),
            json!({"status":"ok","revision":commit,"language":language,"evidence":"syntax",
            "kind":"function","qualified_name":"pour","enclosing_symbol":null,
            "signature":"pour = (č) =>",
            "source_span":{"start_byte":61,"end_byte":87,"start_line":4,"end_line":4}})
        );
        assert_eq!(
            find("brew")["candidates"],
            json!([
                {"kind":"method","qualified_name":"Čaj.brew",
                "source_span":{"start_byte":20,"end_byte":30,"start_line":2,"end_line":2}},
                {"kind":"function","qualified_name":"brew",
                "source_span":{"start_byte":34,"end_byte":53,"start_line":3,"end_line":3}}
            ])
        );
        assert_eq!(find("cup"), json!({"status":"not_found_in_file"}));
        // The other line breaks are gone from the indexed text.
        let text = source.lines().collect::<Vec<_>>().join("\n");
        let reply = file(&uri, path, blob, &[format!("{path}\n\n{text}")]);
        let (_, item) = read(json!({"file_uri":uri,"definition":"pour"}), &reply);
        assert_eq!(item, json!({"status":"incomplete"}), "{path}");
    }
    // No request can help where fyrr has no parser.
    for path in ["Cup.java", "Dockerfile"] {
        let out = ask(json!({"file_uri":uri_of(path),"definition":"Cup","read_all":true}));
        let item = r#"{"items":[{"status":"unsupported_language"}]}"#;
        assert_eq!(text(&out), (format!("{item}\n"), String::new()), "{path}");
        assert!(requests.try_recv().is_err());
    }
    let source = "// č\r\npackage tea\r\ntype Čaj[T any] struct{}\r\ntype (\r\n\tPot interface{ Brew(č T) error }\r\n\
        \tMug = Čaj[int]\r\n)\r\nfunc (c (*(Čaj[T]))) Brew() { type Leaf int }\r\nfunc (m Mug) pour() {}\r\nfunc Brew() {}\r\n\
        type // č\r\n/* č */ Box struct{ lid interface{ Shut() }; rim (interface{ Fill() }) }\r\nfunc (*Box) Shut() {}\r\n\
        type Tap interface{ Open(to interface{ Fill() }); Drip() }\r\ntype /* č */ ( /* č */ Cup int )\r\n\
        type Jar ( /* č */ (interface{ Drip(č T) }))\r\n";
    let tea = uri_of("cup.go");
    let blob = "ef5a5e432d5359c457a3ee6f20866e7cb87fea1f";
    let reply = file(&tea, "cup.go", blob, &[source.into()]);
    let go = |name| read(json!({"file_uri":tea,"definition":name}), &reply).1;
    for (name, kind, parent, signature, line) in [
        ("Čaj", "struct", None, "type Čaj[T any] struct", 3),
        ("Pot", "interface", None, "Pot interface", 5),
        ("Pot.Brew", "method", Some("Pot"), "Brew(č T) error", 5),
        ("Mug", "type", None, "Mug = Čaj[int]", 6),
        (
            "Čaj.Brew",
            "method",
            Some("Čaj"),
            "func (c (*(Čaj[T]))) Brew()",
            8,
        ),
        ("Leaf", "type", Some("Čaj.Brew"), "type Leaf int", 8),
        ("pour", "method", Some("Mug"), "func (m Mug) pour()", 9),
        ("Box", "struct", None, "type // č\r\n/* č */ Box struct", 11),
        ("Shut", "method", Some("Box"), "func (*Box) Shut()", 13),
        ("Tap.Drip", "method", Some("Tap"), "Drip()", 14),
        ("Cup", "type", None, "Cup int", 15),
        (
            "Jar",
            "interface",
            None,
            "type Jar ( /* č */ (interface",
            16,
        ),
        ("Jar.Drip", "method", Some("Jar"), "Drip(č T)", 16),
    ] {
        let item = go(name);
        let start = source.find(signature).unwrap();
        assert_eq!(
            [
                &item["status"],
                &item["language"],
                &item["kind"],
                &item["signature"]
            ],
            ["ok", "go", kind, signature],
            "{name}"
        );
        assert_eq!(item["enclosing_symbol"], json!(parent), "{name}");
        assert_eq!(item["source_span"]["start_byte"], start, "{name}");
        assert_eq!(item["source_span"]["start_line"], line, "{name}");
    }
    for (name, all) in [
        ("Brew", &["Pot.Brew", "Čaj.Brew", "Brew"][..]),
        ("Drip", &["Tap.Drip", "Jar.Drip"]),
    ] {
        let found = go(name);
        let rows = found["candidates"].as_array().unwrap();
        let names: Vec<_> = rows.iter().map(|s| &s["qualified_name"]).collect();
        assert_eq!(names, all);
    }
    // Methods of anonymous interfaces belong to no name.
    assert_eq!(go("Fill"), json!({"status":"not_found_in_file"}));
    for (last, blob) in [
        (
            "func (".to_owned(),
            "1ff80e7a04d48af0b0e2819231974fa8b1acdb87",
        ),
        (
            "func (x A, y B) M() {}".to_owned(),
            "14a01db7a1266bdfd6c140c75cc98551bfd174ec",
        ),
        (
            "func (x, y B) M() {}".to_owned(),
            "70dba2952dd026da1c7786430e75eac10ace73f9",
        ),
        (
            "func (x A, y ...B) M() {}".to_owned(),
            "b1b61d11d5b5de182a67dd334a7be8edbbd9bb7b",
        ),
        (
            "func (x *(*A)) M() {}".to_owned(),
            "3ab64c52f2fb3c40a1e06d7e8e1ec2fb67bf2371",
        ),
        (
            format!("type /*{}*/ T int", "x".repeat(754)),
            "ffeb9d4fa8e126159037f057e93bc82c7df7847b",
        ),
        (
            "if true { type Brew int }\ntype T int".to_owned(),
            "ec101c6a5926ce81d7151f12645aebdc44104e6f",
        ),
        (
            "fu\n".to_owned(),
            "688ff5d834114ca3332a96aff896d40e9815720a",
        ),
    ] {
        let source = format!("package tea\nfunc Brew() {{}}\n{last}");
        let broken = file(&tea, "cup.go", blob, &[source]);
        let (_, item) = read(json!({"file_uri":tea,"definition":"Brew"}), &broken);
        assert_eq!(item, json!({"status":"incomplete"}), "{last}");
    }
    // The end of the file ends a type. The signature of 768 bytes just fits.
    for (last, blob) in [
        (
            "type T struct {}".to_owned(),
            "3a7aca21b15c58bf98c524044f9ef6658b2d76c4",
        ),
        (
            format!("type /*{}*/ T int", "x".repeat(753)),
            "6e2cbbbfe1e5305853db96a2eb83341626422f0e",
        ),
    ] {
        let source = format!("package tea\nfunc Brew() {{}}\n{last}");
        let end = source.len();
        let whole = file(&tea, "cup.go", blob, &[source]);
        let (_, item) = read(json!({"file_uri":tea,"definition":"T"}), &whole);
        assert_eq!(item["status"], "ok", "{last}");
        assert_eq!(item["source_span"]["end_byte"], end, "{last}");
    }
    response["next_cursor"] = Value::Null;
    assert_eq!(find("Cup.café", &response), hit);
    // The default code files have their path on top and lost the last line break.
    let mut plain = response.clone();
    let rows = plain["documents"][0]["records"].as_array_mut().unwrap();
    let body = |row: &Value| row["text"].as_str().unwrap().to_owned();
    rows[0]["text"] = json!(format!("č.rs\n\n{}", body(&rows[0])));
    rows[1]["text"] = json!(body(&rows[1]).strip_suffix('\n').unwrap());
    assert_eq!(find("Cup.café", &plain), hit);
    let mut swapped = response["documents"][0]["records"].clone();
    swapped.as_array_mut().unwrap().reverse();
    for (field, value) in [
        ("/next_cursor", json!("more")),
        ("/metadata/omitted_bytes", json!(1)),
        ("/documents/0/records/1/text", json!("struct Cup;")),
        ("/documents/0/records", swapped),
        ("/documents/0/records", json!([])),
        ("/documents/0/connector_map", Value::Null),
        ("/documents/0/connector_map/path", json!("c.rs")),
        (
            "/documents/0/connector_map/commit_sha",
            json!("0".repeat(40)),
        ),
        ("/documents/0/connector_map/blob_sha", json!("0".repeat(40))),
    ] {
        let mut reply = response.clone();
        *reply.pointer_mut(field).unwrap() = value.clone();
        let item = find("Cup.café", &reply);
        assert_eq!(item, json!({"status":"incomplete"}), "{field} {value}");
    }
    let indexed = response.clone();
    response["documents"] = json!([]);
    assert_eq!(find("Cup", &response), json!({"status":"unavailable"}));

    // Only read_all follows the reader's cursor, and it answers only from the whole file.
    let parts: Vec<_> = (0..33)
        .map(|n| match n {
            0 => "fn twin() { /* ž */ }\n".into(),
            1..=17 => format!("//{}x\n", "č".repeat(2046)),
            18..=31 => format!("fn f{n}() {{}}\n"),
            _ => "fn poslední() {}\nfn twin() {}\n".into(),
        })
        .collect();
    let full = file(
        &uri,
        "č.rs",
        "aee3cdd92cc1a1aae6dd5d846c5ff49dda050cbe",
        &parts,
    );
    let rows = full["documents"][0]["records"].as_array().unwrap();
    let page = |records: &[Value], omitted: usize, cursor: Option<&str>| {
        let mut reply = full.clone();
        reply["documents"][0]["records"] = json!(records);
        reply["metadata"]["omitted_bytes"] = json!(omitted);
        reply["next_cursor"] = json!(cursor);
        reply["window"] = Value::Null;
        reply
    };
    // The first page ends inside record 16, the second after record 31.
    let (head, tail) = parts[16].split_at(2000);
    let (mut first, mut second) = (rows[..17].to_vec(), rows[16..32].to_vec());
    first[16]["text"] = json!(head);
    second[0]["text"] = json!(tail);
    second[0]["record_uri"] = Value::Null;
    let pages = [
        page(&first, tail.len(), Some("a")),
        page(&second, 0, Some("b")),
        page(&rows[32..], 0, None),
    ];
    let follow = |name, pages: &[Value]| {
        for reply in pages {
            respond.send(reply.clone()).unwrap();
        }
        let out = ask(whole(name));
        assert!(
            out.status.success() && out.stdout.len() <= 8192,
            "{:?}",
            text(&out)
        );
        unread.lock().unwrap().try_iter().for_each(drop);
        let bodies: Vec<_> = requests.try_iter().collect();
        for (n, body) in bodies.iter().enumerate() {
            let mut expected = original.clone();
            if n > 0 {
                expected["uri"] = Value::Null;
                expected["cursor"] = pages[n - 1]["next_cursor"].clone();
            }
            assert_eq!(*body, expected);
        }
        let mut reply: Value = serde_json::from_slice(&out.stdout).unwrap();
        (bodies.len(), reply["items"][0].take())
    };
    let span = |start: u32, end: u32, line: u32| json!({"start_byte":start,"end_byte":end,"start_line":line,"end_line":line});
    let (count, item) = follow("poslední", &pages);
    assert_eq!((count, &item["status"]), (3, &json!("ok")));
    assert_eq!(item["source_span"], span(69823, 69840, 33));
    let (_, item) = follow("twin", &pages);
    assert_eq!(item["status"], "ambiguous");
    assert_eq!(item["candidates"][0]["source_span"], span(0, 22, 1));
    assert_eq!(item["candidates"][1]["source_span"], span(69841, 69853, 34));
    let absent = json!({"status":"not_found_in_file"});
    assert_eq!(follow("pos", &pages), (3, absent));
    assert_eq!(follow("Cup.café", &[indexed]), (1, hit));
    let window = json!({"record_id":"r","start":0,"end":1});
    for (n, field, value, count, status) in [
        (0, "/next_cursor", Value::Null, 1, "incomplete"),
        (0, "/metadata/omitted_bytes", json!(0), 2, "incomplete"),
        (0, "/metadata/omitted_bytes", json!(1), 2, "incomplete"),
        (
            0,
            "/metadata/omitted_bytes",
            json!(u64::MAX),
            1,
            "incomplete",
        ),
        (1, "/window", window, 2, "incomplete"),
        (0, "/metadata/schema_version", json!("1.0"), 1, "incomplete"),
        (0, "/metadata/degraded", json!(["lexical"]), 1, "incomplete"),
        (0, "/metadata/stale_version", json!(true), 1, "stale_cursor"),
        (0, "/document_changed", json!(true), 1, "stale_cursor"),
        (1, "/metadata/publication_id", json!("q"), 2, "stale_cursor"),
        (1, "/documents/0/source_id", json!("q"), 2, "incomplete"),
        (
            1,
            "/documents/0/connector_map/repository_id",
            json!(2),
            2,
            "incomplete",
        ),
        (1, "/documents/0/records", json!([]), 2, "incomplete"),
        (
            1,
            "/documents/0/records/0/revision",
            json!("other"),
            2,
            "incomplete",
        ),
        (
            1,
            "/documents/0/records/0/text",
            json!("x"),
            2,
            "incomplete",
        ),
        (
            1,
            "/documents/0/records/0/record_uri",
            json!("x"),
            2,
            "incomplete",
        ),
        (
            1,
            "/documents/0/records/1/text",
            json!("x"),
            3,
            "incomplete",
        ),
        (1, "/next_cursor", Value::Null, 2, "incomplete"),
        // Access withdrawn between two pages. The empty page is no end of file.
        (2, "/documents", json!([]), 3, "unavailable"),
        (
            2,
            "/documents/0/records",
            json!(rows[31..]),
            3,
            "incomplete",
        ),
    ] {
        let mut pages = pages.clone();
        *pages[n].pointer_mut(field).unwrap() = value;
        let refused = (count, json!({"status":status}));
        assert_eq!(follow("poslední", &pages), refused, "{n} {field}");
    }
    // Real pages of a file around the parser's 256 KiB limit, cut inside characters.
    // Page four ends below the limit, and only page five shows that the file is longer.
    let exact = "6544ce16e98b30be0ca83755cc6c4221a2df29f0";
    let over = "70cd25b789f323ff043e48815e350ff75c31e006";
    let long = "b12dcadad6f3c55bf89a9888b3d8b75ade275ace";
    for (size, blob, status) in [
        (262_144, exact, "ok"),
        (262_145, over, "incomplete"),
        (326_028, long, "incomplete"),
    ] {
        let end = "\nimpl Cup { fn brew() {} }";
        let fill = size - 2 - end.len();
        let source = format!("//{}{}{end}", "🍵".repeat(fill / 4), "x".repeat(fill % 4));
        let (mut parts, mut rest) = (Vec::new(), source.as_str());
        while !rest.is_empty() {
            let (part, after) = rest.split_at(rest.floor_char_boundary(4096));
            parts.push(part.to_owned());
            rest = after;
        }
        let mut full = file(&uri, "č.rs", blob, &parts);
        let (mut pages, mut records, mut room) = (Vec::new(), Vec::new(), 64 * 1024);
        for row in full["documents"][0]["records"].as_array().unwrap() {
            let mut rest = row["text"].as_str().unwrap();
            while !rest.is_empty() {
                let (now, later) = rest.split_at(rest.floor_char_boundary(room));
                if !now.is_empty() {
                    let mut row = row.clone();
                    row["text"] = json!(now);
                    records.push(row);
                }
                room -= now.len();
                rest = later;
                if !rest.is_empty() {
                    let mut page = full.clone();
                    page["documents"][0]["records"] = json!(std::mem::take(&mut records));
                    page["next_cursor"] = json!(pages.len().to_string());
                    page["metadata"]["omitted_bytes"] =
                        json!(if now.is_empty() { 0 } else { rest.len() });
                    pages.push(page);
                    room = 64 * 1024;
                }
            }
        }
        full["documents"][0]["records"] = json!(records);
        pages.push(full);
        let (posts, item) = follow("Cup.brew", &pages);
        assert_eq!((posts, &item["status"]), (5, &json!(status)), "{size}");
    }
    // An endless file stops at 64 requests.
    let mut endless = vec![page(&rows[..1], 0, Some("more")); 65];
    for (n, page) in endless.iter_mut().enumerate() {
        page["documents"][0]["records"][0]["record_id"] = json!(n.to_string());
    }
    let incomplete = json!({"status":"incomplete"});
    assert_eq!(follow("twin", &endless), (64, incomplete));
}

async fn check_cli_proxy(
    path: &str,
    reply: &'static str,
    configure: impl Fn(&mut std::process::Command, &str),
) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::net::TcpListener;

    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = target.local_addr().unwrap();
    let (received, requests) = std::sync::mpsc::channel();
    let app = axum::Router::new().route(
        path,
        axum::routing::post(move || async move {
            received.send(()).unwrap();
            reply
        }),
    );
    tokio::spawn(async move { axum::serve(target, app).await.unwrap() });

    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let run = |scheme: &str| {
        let mut command = common::fyrr();
        command.env_clear();
        for name in ["http_proxy", "HTTP_PROXY", "ALL_PROXY", "HTTPS_PROXY"] {
            command.env(name, &proxy_url);
        }
        configure(&mut command, &format!("{scheme}://{address}"));
        tokio::task::spawn_blocking(move || command.output().unwrap())
    };
    let output = tokio::select! {
        biased;
        Ok(_) = proxy.accept() => panic!("loopback HTTP connected to the proxy"),
        result = run("http") => result.unwrap(),
    };
    assert!(output.status.success(), "{}", text(&output).1);
    requests.try_recv().expect("target received the POST");

    let mut https = run("https");
    let (stream, _) = tokio::select! {
        result = proxy.accept() => result.unwrap(),
        _ = &mut https => panic!("HTTPS bypassed the proxy"),
    };
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("CONNECT {address} HTTP/1.1\r\n"));
    assert!(!https.await.unwrap().status.success());
}

const HANDOFF_ID: &str = "0123456789abcdef0123456789abcdef";
const FINDING: &str = r#"{"text":"Čaj 📦","reason":"timeout","evidence_refs":["košík"]}"#;

#[cfg(feature = "writer")]
#[test]
fn handoff_local_rechecks_evidence_across_worktrees_and_retires_ids() {
    use serde_json::{Value, json};
    use std::fs;
    use std::io::Seek;
    use std::process::Command;

    let sandbox = common::Sandbox::new("handoff-local");
    let repo = sandbox.output().join("cwd");
    let home = sandbox.output().join("home");
    let source = repo.join("src/čaj 1");
    fs::create_dir(repo.join("src")).unwrap();
    fs::write(&source, "evidence").unwrap();
    fs::write(repo.join("košík"), "test").unwrap();
    let nalij = "def nalij(): return 1\n";
    fs::write(repo.join("old.py"), nalij).unwrap();
    let finding = FINDING.replace(r#""košík""#, r#""košík","src/čaj 1""#);
    let command = |dir: &Path| {
        let mut cmd = Command::new(common::binary());
        cmd.env_clear()
            .env("HOME", &home)
            .env("PATH", std::env::var_os("PATH").unwrap())
            .current_dir(dir);
        cmd
    };
    let run_at = |dir: &Path, args: &[&str], body: &str, code: i32| {
        let mut input = fs::File::open(sandbox.input("finding.json", body)).unwrap();
        let out = command(&dir.join("src"))
            .args(args)
            .stdin(input.try_clone().unwrap())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(code), "{:?}", text(&out));
        if code == EXIT_CONFIG {
            assert_eq!(
                input.stream_position().unwrap(),
                0,
                "consumed stdin before setup"
            );
        }
        let (reply, other) = if code == 0 {
            (out.stdout, out.stderr)
        } else {
            (out.stderr, out.stdout)
        };
        assert!(other.is_empty());
        serde_json::from_slice::<Value>(&reply).unwrap()
    };
    let run = |args: &[&str], body: &str, code: i32| run_at(&repo, args, body, code);
    let git = |args: &[&str]| {
        assert!(
            Command::new("git")
                .env_clear()
                .env("HOME", &home)
                .current_dir(&repo)
                .args(["-c", "user.name=fixture", "-c", "user.email=fixture"])
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    };
    // Git allows C1 terminal controls in a branch name.
    git(&["init", "-q", "-b", "fix/\u{9b}2J"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "evidence"]);
    let head = fs::read_to_string(repo.join(".git/refs/heads/fix/\u{9b}2J")).unwrap();
    let from = |mut reply: Value, here: bool, branch: Option<&str>| {
        reply["origin"] = json!({"this_worktree":here,"branch":branch,"commit":head.trim()});
        reply
    };
    git(&["worktree", "add", "-q", "--detach", "../linked"]);
    git(&["clone", "-q", "--no-hardlinks", ".", "../clone"]);
    let linked = sandbox.output().join("linked");
    let clone = sandbox.output().join("clone");
    let id = HANDOFF_ID;
    let save = ["remember", "--id", id];
    let list = ["remember", "--list"];
    let empty = json!({"findings":[]});
    assert_eq!(
        run(&list, &finding, EXIT_CONFIG)["error"],
        "configuration_invalid"
    );
    assert_eq!(
        run(&save, &finding, EXIT_CONFIG)["error"],
        "configuration_invalid"
    );
    let out = command(&repo).arg("mcp").output().unwrap();
    assert_eq!(out.status.code(), Some(EXIT_CONFIG));
    assert!(out.stdout.is_empty() && text(&out).1.contains("run `fyrr init`"));
    for dir in [&linked, &clone] {
        assert!(command(dir).arg("init").output().unwrap().status.success());
    }
    for args in [
        &["recall", "bad"][..],
        &["recall", "bad", "--same-evidence"],
    ] {
        assert_eq!(run(args, "", 2)["error"], "invalid_input");
    }
    let saved = json!({"id":id,"version":1,"status":"saved"});
    assert_eq!(run_at(&linked, &save, &finding, 0), saved);
    let recall = ["recall", id];
    let denied = json!({"error":"withheld"});
    let listed = from(saved.clone(), false, None);
    let first = json!({"findings":[listed]});
    assert_eq!(run_at(&clone, &list, "", 0), empty);
    assert_eq!(run(&list, "not JSON", 0), first);
    assert_eq!(run(&["remember", "--list", "--after", id], "", 0), empty);
    assert_eq!(
        run(&["remember", "--list", "--after", "bad"], "", 2)["error"],
        "invalid_input"
    );
    // A misplaced cursor must never turn a page request into an edit.
    for mode in [
        &["--withdraw", "1"][..],
        &["--replace", "1"],
        &["--inspect"],
        &[],
    ] {
        let out = command(&repo)
            .args(["remember", "--id", id])
            .args(mode)
            .args(["--after", "00000000000000000000000000000000"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{:?}", text(&out));
        assert!(out.stdout.is_empty());
        assert!(text(&out).1.contains("Usage:"));
    }
    assert_eq!(run(&list, "", 0), first);
    for (name, value) in [("FYRR_HANDOFF", ""), ("FYRR_HANDOFF_KEY", "partial")] {
        for args in [&list[..], &["mcp"]] {
            let out = command(&repo).env(name, value).args(args).output().unwrap();
            assert_eq!(out.status.code(), Some(EXIT_CONFIG));
            assert!(out.stdout.is_empty());
        }
    }
    // A project config and a team reader do not select a handoff transport.
    fs::write(repo.join("fyrr.toml"), "invalid config").unwrap();
    for dir in [&repo, &repo.join("src")] {
        let out = command(dir)
            .env("FYRR_READER", "https://example.invalid")
            .env("FYRR_CONFIG", "fyrr.toml")
            .args(list)
            .output()
            .unwrap();
        assert!(out.status.success(), "{:?}", text(&out));
        assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(), first);
    }
    assert_eq!(
        run(&["--config", "fyrr.toml", "remember", "--list"], "", 0),
        first
    );
    assert_eq!(run_at(&clone, &recall, "", 1), denied);
    // Only the detached worktree ran init in this repository.
    assert_eq!(run(&recall, "", 0)["text"], "Čaj 📦");
    // An MCP session starts with the findings of its own worktree and repeats
    // every check of the two commands at every call.
    let session = |dir: &Path| {
        let mut command = command(&dir.join("src"));
        let mut mcp = crate::dense_path::mcp::Mcp::connect(command.arg("mcp"), None);
        let brief = mcp.initialize("2025-03-26")["instructions"].take();
        (mcp, brief.as_str().unwrap().to_owned())
    };
    // The brief in the reply to either way of opening a session.
    let hello = |method: &str| {
        json!({
            "jsonrpc":"2.0","id":method,"method":method,
            "params":{
                "protocolVersion":"2025-11-25","capabilities":{},
                "clientInfo":{"name":"fyrr-tests","version":"1"},
                "_meta":if method == "initialize" { json!({}) } else { json!({
                    "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities":{},
                    "io.modelcontextprotocol/clientInfo":{"name":"fyrr-tests","version":"1"}
                }) }
            }
        })
    };
    let greet = |mcp: &mut crate::dense_path::mcp::Mcp, method: &str| {
        mcp.send(hello(method));
        let reply = mcp.read();
        let brief = reply["result"]["instructions"].as_str();
        brief.unwrap_or_else(|| panic!("{reply}")).to_owned()
    };
    let advice = |brief: &str| -> Vec<Value> {
        let lines = brief.lines().skip(2);
        lines.map(|l| serde_json::from_str(l).unwrap()).collect()
    };
    let (mut mcp, brief) = session(&repo);
    assert!(brief.starts_with("Earlier agents left at least 1 finding about "));
    assert!(brief.contains("open it by ID with open_finding"));
    assert_eq!(
        advice(&brief),
        [from(
            json!({"id":id,"text":"Čaj 📦","reason":"timeout"}),
            false,
            None
        )]
    );
    let open = json!({"id":id});
    for (tool, arguments, expected) in [
        ("list_findings", json!({}), first.clone()),
        ("list_findings", json!({"after":id}), empty.clone()),
        ("open_finding", open.clone(), run(&recall, "", 0)),
    ] {
        // Calls of one session wait for each other.
        for id in [1, 2] {
            mcp.send(json!({
                "jsonrpc":"2.0","id":id,"method":"tools/call",
                "params":{"name":tool,"arguments":arguments},
            }));
        }
        for _ in 0..2 {
            assert_eq!(mcp.read()["result"]["structuredContent"], expected);
        }
    }
    let refused = |mcp: &mut crate::dense_path::mcp::Mcp, arguments: &Value, code: &str| {
        let result = mcp.call("open_finding", arguments.clone());
        assert_eq!(result["isError"], true);
        assert_eq!(result["structuredContent"]["code"], code);
        assert!(!result.to_string().contains("Čaj"));
    };
    refused(&mut mcp, &json!({"id":"bad"}), "invalid_request");
    refused(&mut mcp, &json!({"id":id,"after":id}), "invalid_request");
    assert!(advice(&session(&clone).1).is_empty());
    let connect =
        |command: &mut Command| crate::dense_path::mcp::Mcp::connect(command.arg("mcp"), None);
    let mut early = connect(&mut command(&repo));
    assert_eq!(advice(&greet(&mut early, "server/discover")).len(), 1);
    // A session stays in its worktree, even if its directory moves to another.
    fs::create_dir(repo.join("moved")).unwrap();
    let mut moved = connect(&mut command(&repo.join("moved")));
    assert_eq!(advice(&greet(&mut moved, "initialize")).len(), 1);
    fs::write(&source, "different in this checkout").unwrap();
    fs::rename(repo.join("moved"), linked.join("moved")).unwrap();
    refused(&mut moved, &open, "configuration_invalid");
    assert!(advice(&greet(&mut moved, "server/discover")).is_empty());
    fs::remove_dir(linked.join("moved")).unwrap();
    // The brief is built for each reply, not once at the start.
    for method in ["server/discover", "initialize"] {
        assert!(advice(&greet(&mut early, method)).is_empty());
    }
    refused(&mut mcp, &open, "withheld");
    let none = mcp.call("list_findings", json!({}));
    assert_eq!(none["structuredContent"], empty);
    assert!(advice(&session(&repo).1).is_empty());
    assert_eq!(advice(&session(&linked).1).len(), 1);
    assert_eq!(run(&list, "", 0), empty);
    let own = json!({"findings":[from(saved.clone(), true, None)]});
    assert_eq!(run_at(&linked, &list, "", 0), own);
    assert_eq!(run(&recall, "", 1), denied);
    assert_eq!(run_at(&linked, &recall, "", 0)["text"], "Čaj 📦");
    fs::write(&source, "evidence").unwrap();
    // Pause recall after startup and listing after candidate selection.
    // A linked worktree must be able to withdraw before Git returns.
    let paused_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    assert_eq!(
        run(&["remember", "--id", paused_id], &finding, 0)["version"],
        1
    );
    let gate = sandbox.input(
        "git",
        r#"#!/bin/sh
if [ "$3 $4" = "worktree list" ]; then
    read -r left < "$HOME/checks"
    echo "$((left - 1))" > "$HOME/checks"
    if [ "$left" = 1 ]; then
        : > "$HOME/paused"
        i=0
        while [ ! -f "$HOME/release" ]; do
            i=$((i + 1))
            [ "$i" -lt 1000 ] || exit 1
            sleep 0.02
        done
    fi
fi
PATH=${PATH#*:} exec git "$@"
"#,
    );
    use std::os::unix::fs::PermissionsExt;
    use std::process::Stdio;
    use std::time::Duration;
    fs::set_permissions(&gate, fs::Permissions::from_mode(0o700)).unwrap();
    let path = std::env::var_os("PATH").unwrap();
    let paths =
        std::iter::once(gate.parent().unwrap().to_owned()).chain(std::env::split_paths(&path));
    let path = std::env::join_paths(paths).unwrap();
    let paused = || {
        common::wait_until(
            "Git check",
            Duration::from_secs(10),
            Duration::from_millis(10),
            || {
                home.join("paused")
                    .exists()
                    .then_some(())
                    .ok_or("still running")
            },
        );
        fs::remove_file(home.join("paused")).unwrap();
    };
    let pause = |args: [&str; 2], checks: &str| {
        fs::write(home.join("checks"), checks).unwrap();
        let child = command(&repo)
            .env("PATH", &path)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        paused();
        child
    };
    // A file that changes during the last check of the worktree.
    fs::write(home.join("checks"), "4\n").unwrap();
    let mut late = connect(command(&repo).env("PATH", &path));
    late.send(hello("initialize"));
    paused();
    fs::write(&source, "late change").unwrap();
    fs::write(home.join("release"), "").unwrap();
    assert!(!late.read().to_string().contains("Čaj"));
    fs::remove_file(home.join("release")).unwrap();
    fs::write(&source, "evidence").unwrap();
    let paused = pause(["recall", paused_id], "2\n");
    let listing = pause(list, "3\n");
    let withdrawn = command(&linked)
        .args(["remember", "--id", paused_id, "--withdraw", "1"])
        .output()
        .unwrap();
    fs::write(home.join("release"), "").unwrap();
    let out = paused.wait_with_output().unwrap();
    let page = listing.wait_with_output().unwrap();
    assert!(withdrawn.status.success(), "{:?}", text(&withdrawn));
    assert!(page.status.success(), "{:?}", text(&page));
    assert_eq!(
        serde_json::from_slice::<Value>(&page.stdout).unwrap(),
        first
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        denied
    );
    git(&["worktree", "remove", "../linked"]);
    let reply = run(&recall, "", 0);
    assert_eq!(reply["text"], "Čaj 📦");
    assert_eq!(reply["origin"], listed["origin"]);
    assert_eq!(run(&save, &finding, 0), saved);
    let database = sandbox
        .written_files()
        .into_iter()
        .find(|p| p.ends_with("memory.sqlite"))
        .unwrap();
    // Missing repository state cannot authorize reads. Even explicit setup
    // must not publish old memory under an unfinished registration.
    let active = database.parent().unwrap().parent().unwrap();
    let pending = active.with_extension("pending");
    fs::rename(active, &pending).unwrap();
    assert_eq!(
        run(&recall, "", EXIT_CONFIG)["error"],
        "configuration_invalid"
    );
    assert_eq!(
        command(&repo).arg("init").output().unwrap().status.code(),
        Some(EXIT_CONFIG)
    );
    assert!(!active.exists());
    fs::rename(pending, active).unwrap();
    let original = fs::read(&database).unwrap();
    let edit = ["remember", "--id", id, "--replace", "1"];
    let body = r#"{"text":"oprava","reason":"retry"}"#;
    assert_eq!(run(&edit, body, 0)["version"], 2);
    assert_eq!(run(&edit, body, 0)["version"], 2);
    assert_eq!(run(&save, &finding, 1)["error"], "stale_edit");
    assert_eq!(run(&recall, "", 0)["text"], "oprava");
    let corrected = fs::read(&database).unwrap();
    assert_eq!(run(&list, "", 0)["findings"][0]["version"], 2);
    fs::write(&database, original).unwrap();
    assert_eq!(run(&list, "", 0), empty);
    assert_eq!(run(&recall, "", 1), denied);
    assert_eq!(run(&save, &finding, 1), denied);
    fs::write(&database, &corrected).unwrap();
    assert_eq!(run(&recall, "", 0)["text"], "oprava");
    fs::write(&source, "changed").unwrap();
    assert_eq!(run(&recall, "", 1), denied);
    fs::remove_file(&source).unwrap();
    assert_eq!(run(&["remember", "--id", id, "--inspect"], "", 1), denied);
    let withdraw = ["remember", "--id", id, "--withdraw", "2"];
    assert_eq!(run(&withdraw, "", 0)["status"], "withdrawn");
    fs::write(&source, "evidence").unwrap();
    fs::write(&database, corrected).unwrap();
    assert_eq!(run(&list, "", 0), empty);
    assert_eq!(run(&recall, "", 1), denied);
    refused(&mut mcp, &open, "withheld");
    assert_eq!(run(&withdraw, "", 0)["status"], "withdrawn");
    assert_eq!(run(&save, &finding, 1), denied);

    // A whole batch of unavailable IDs must not hide a later page, nor an
    // unavailable batch saved last the older findings in the brief.
    for i in (33..=41).chain(1..=32) {
        let key = format!("{i:032x}");
        let body = if i <= 32 { finding.as_str() } else { FINDING };
        run(&["remember", "--id", &key], body, 0);
    }
    fs::write(&source, "different").unwrap();
    let item = |n: u32| json!({"id":format!("{n:032x}"),"version":1,"status":"saved"});
    let here = |reply: Value| from(reply, true, Some("fix/ 2J"));
    let page: Vec<_> = (33..=40).map(|n| here(item(n))).collect();
    assert_eq!(run(&list, "", 0), json!({"findings":page}));
    assert_eq!(
        run(
            &["remember", "--list", "--after", &format!("{:032x}", 40)],
            "",
            0
        ),
        json!({"findings":[here(item(41))]})
    );
    // The brief holds the findings saved last. Its other text decides how many fit.
    let starts_with_newest = |saved: [u32; 8]| {
        let brief = advice(&session(&repo).1);
        assert!(brief.len() > 1, "{brief:?}");
        for (finding, n) in brief.iter().zip(saved) {
            assert_eq!(finding["id"], item(n)["id"]);
        }
    };
    starts_with_newest([41, 40, 39, 38, 37, 36, 35, 34]);
    let note = |n: u32, text: &str| {
        let mut note = item(n);
        note["text"] = json!(text);
        note["reason"] = json!("timeout");
        note
    };
    let group = |dir: &Path, n: u32, code: i32| {
        let id = format!("{n:032x}");
        run_at(dir, &["recall", &id, "--same-evidence"], "", code)
    };
    assert_eq!(group(&repo, 1, 1), denied);
    fs::write(&source, "evidence").unwrap();

    // The order of the same files does not matter, but the exact set does.
    // The requested finding comes first. Nothing judges which advice is right.
    let opposite = json!({
        "text":"opposite","reason":"timeout","evidence_refs":["src/čaj 1","košík","košík"]
    });
    let last = format!("{:032x}", 42);
    run(&["remember", "--id", &last], &opposite.to_string(), 0);
    let others = (1..=32).map(|n| note(n, "Čaj 📦"));
    let findings: Vec<_> = std::iter::once(note(42, "opposite"))
        .chain(others)
        .collect();
    assert_eq!(
        group(&repo, 42, 0),
        json!({"evidence_refs":["košík","src/čaj 1"],"truncated":false,"findings":findings})
    );
    assert_eq!(run(&["recall", &last], "", 0), here(note(42, "opposite")));
    assert_eq!(group(&clone, 42, 1), denied);
    starts_with_newest([42, 32, 31, 30, 29, 28, 27, 26]);
    let newest = advice(&session(&repo).1);
    assert_eq!(newest[0]["origin"], here(item(42))["origin"]);
    // A large finding is left out whole, or returned whole when requested.
    let long = "x".repeat(9000);
    let edit = json!({"text":long,"reason":"timeout"}).to_string();
    let large = format!("{:032x}", 41);
    run(&["remember", "--id", &large, "--replace", "1"], &edit, 0);
    assert_eq!(
        group(&repo, 33, 0),
        json!({
            "evidence_refs":["košík"],"truncated":true,
            "findings":(33..=40).map(|n| note(n, "Čaj 📦")).collect::<Vec<_>>()
        })
    );
    let reply = group(&repo, 41, 0);
    assert_eq!(reply["truncated"], true);
    assert_eq!(reply["findings"].as_array().unwrap().len(), 1);
    assert_eq!(reply["findings"][0]["text"], long);

    // A finding can cite one declaration. It stays readable while that is unchanged
    // with its decorators, attributes and the headers around it. Each file holds an
    // edit that keeps the finding, then edits that withhold it with the reason.
    let cite = |refs: &[&str], code: i32| {
        let note = json!({"text":"cited","reason":"timeout","evidence_refs":refs});
        run(&["remember"], &note.to_string(), code)
    };
    let lost = |why: &str| json!({"error":"withheld","declaration":why});
    let recalled = |saved: &Value| {
        let id = saved["id"].as_str().unwrap();
        let out = command(&repo).args(["recall", id]).output().unwrap();
        serde_json::from_slice::<Value>(if out.status.success() {
            &out.stdout
        } else {
            &out.stderr
        })
        .unwrap()
    };
    // After each comment, the scanner looks past all later ones for the end of `a`.
    let split = |comments: usize| format!("x = a\n{}.b;", "/**/\n".repeat(comments));
    let (short, slow) = (split(20), split(40_000));
    let python = "@retry(1)\ndef nalij(): pass\n\nclass Čaj(Nápoj):\n    # teplý\n    \
        @property\n    def vař(self): pass\n\n    def pij(self): pass\n";
    let cafe = "from __future__ import annotations\nsize = 1\ndef café(): return 1\n";
    let rust = "#![allow(y)]\n#[derive(Clone)]\nstruct Cup;\nimpl Display for Cup {\n    #[inline]\n    \
        // tea\n    fn fmt() {}\n}\nmod tests {\n    #![allow(x)]\n    fn brew() {}\n}\n";
    let script = "const cup = { size: 1, brew() {} };\n@Hot(1)\nexport class Pot {\n  size = 1;\n  \
        @log(1)\n  pour() {}\n}\n";
    let go = "//go:build linux\n// +build linux\n\npackage a\n\n// Brew\n//go:noinline\nfunc Brew() {}\n\ntype (\n\tCup int\n\tPot int\n)\n";
    let strict =
        "'use strict';\nclass Cup { brew() { return 1; } sip() {} [Symbol.iterator]() {} }\n";
    // `fyrr context read` has no room for this signature, but a citation needs none.
    let long = format!(
        "macro_rules! tea {{ {} }}\nmod tests",
        "() => {}; ".repeat(99)
    );
    for (path, name, source, kept, edits) in [
        (
            "src/čaj 2.py",
            "nalij",
            python,
            ("self): pass", "self): return 1"),
            &[
                ("retry(1)", "retry(2)", "changed"),
                ("@retry(1)\n", "", "changed"),
                ("nalij(): pass", "nalij(): return 1", "changed"),
                ("def nalij", "def nalej", "removed"),
                ("class", "def nalij(): pass\nclass", "cannot_check"),
                ("class", "def (\nclass", "cannot_check"),
            ][..],
        ),
        (
            "src/čaj 2.py",
            "Čaj.vař",
            python,
            ("# teplý", "# ledový"),
            &[
                ("@property", "@cached", "changed"),
                ("(Nápoj)", "(Jed)", "changed"),
                ("class Čaj", "@frozen\nclass Čaj", "changed"),
                ("class Čaj", "class Kafe", "removed"),
                ("class Čaj", "class Čaj: pass\nclass Čaj", "cannot_check"),
            ],
        ),
        (
            "a.rs",
            "Cup.fmt",
            rust,
            ("// tea", "// coffee"),
            &[
                ("#[inline]", "#[cold]", "changed"),
                ("Display", "Debug", "changed"),
                (
                    "mod tests",
                    "impl Debug for Cup { fn fmt() {} }\nmod tests",
                    "cannot_check",
                ),
            ],
        ),
        (
            "a.rs",
            "Cup",
            rust,
            ("fn fmt() {}", "fn fmt() { 1 }"),
            &[("Clone", "Copy", "changed")],
        ),
        (
            "a.rs",
            "tests.brew",
            rust,
            ("mod tests", &long),
            &[
                ("allow(x)", "cfg(x)", "changed"),
                ("allow(y)", "cfg(y)", "changed"),
                (
                    "fn brew() {}",
                    "fn brew() {} fn r#brew() {}",
                    "cannot_check",
                ),
            ],
        ),
        // The language reads the added name as the cited one, despite other bytes.
        (
            "a.py",
            "café",
            cafe,
            ("size = 1", "size = 2"),
            &[
                ("size = 1", "def cafe\u{301}(): pass", "cannot_check"),
                ("size = 1", "type café[T] = T", "cannot_check"),
                ("from __future__ import annotations\n", "", "changed"),
            ],
        ),
        (
            "a.js",
            "Cup.brew",
            strict,
            ("class", "var { Cup: x } = y;\nclass"),
            &[
                ("sip()", "\"brew\"()", "cannot_check"),
                ("sip()", "br\\u0065w()", "cannot_check"),
                ("sip()", "['brew']()", "cannot_check"),
                ("sip()", "[Symbol.x ?? 'brew']()", "cannot_check"),
                ("sip()", "[Symbol.x ?? y]()", "cannot_check"),
                ("sip() {}", "brew = 1", "cannot_check"),
                ("class", "class Cup {}\nclass", "cannot_check"),
                ("class", "var { x: [...Cup] } = y;\nclass", "cannot_check"),
                ("class", "var [{ Cup = 1 }] = y;\nclass", "cannot_check"),
                ("class", "for (var [Cup] of y) {}\nclass", "cannot_check"),
                ("class", "for (var Cup in y) {}\nclass", "cannot_check"),
                ("'use", "sip();\n'use", "changed"),
                ("'use strict';\n", "", "changed"),
            ],
        ),
        (
            "a.js",
            "undefined",
            "function undefined() {}\nsip();\n",
            ("sip", "pour"),
            &[("sip()", "var [undefined] = y", "cannot_check")],
        ),
        (
            "a.ts",
            "Pot.pour",
            script,
            ("size = 1;", &short),
            &[
                ("log(1)", "log(2)", "changed"),
                ("Hot(1)", "Hot(2)", "changed"),
            ],
        ),
        (
            "a.ts",
            "brew",
            script,
            ("size: 1", "size: 2"),
            &[
                ("const cup", "const pot", "changed"),
                ("@Hot", &slow, "cannot_check"),
            ],
        ),
        (
            "a.go",
            "Brew",
            go,
            ("// Brew", "// Brew\n//\n// Tea"),
            &[
                ("noinline", "nosplit", "changed"),
                ("//go:build linux", "//go:build windows", "changed"),
                ("// +build linux", "// +build windows", "changed"),
                ("build linux\n\n", "build linux\n", "changed"),
                ("package a", "package b", "changed"),
            ],
        ),
        (
            "a.go",
            "Pot",
            go,
            ("Cup int", "Cup string"),
            &[("Pot int", "Pot string", "changed")],
        ),
    ] {
        let file = repo.join(path);
        fs::write(&file, source).unwrap();
        let saved = cite(&[&format!("{path}:{name}")], 0);
        let note = here(json!({
            "id":saved["id"],"version":1,"status":"saved","text":"cited","reason":"timeout"
        }));
        fs::write(&file, source.replace(kept.0, kept.1)).unwrap();
        assert_eq!(recalled(&saved), note, "{path} {name}");
        for (from, to, why) in edits {
            assert!(source.contains(from), "{from}");
            fs::write(&file, source.replace(from, to)).unwrap();
            assert_eq!(recalled(&saved), lost(why), "{path} {name} {from}");
        }
        fs::write(&file, source).unwrap();
        assert_eq!(recalled(&saved), note, "{path} {name}");
    }
    // The slow file is refused only for its length.
    fs::write(repo.join("a.ts"), script.replace("@Hot", &short)).unwrap();
    cite(&["a.ts:brew"], 0);
    // Nothing is saved for a name that is not declared once in a readable file. A
    // colon never belongs to a path, even if a file has that name.
    fs::write(repo.join("a.rs:Mug"), rust).unwrap();
    fs::write(
        repo.join("b.py"),
        cafe.replace("size = 1", "def cafe\u{301}(): pass"),
    )
    .unwrap();
    fs::write(repo.join("b.js"), strict.replace("sip", "'brew'")).unwrap();
    let mix = "function mix(): Generator;\nfunction* mix() { yield 1; }\n";
    fs::write(repo.join("c.ts"), mix).unwrap();
    for refused in [
        "b.py:café",
        "b.js:Cup.brew",
        "c.ts:mix",
        "a.rs:Mug",
        "a.rs:fmt",
        "a.rs:",
        "./a.rs:Cup",
        "b.rs:Cup",
    ] {
        assert_eq!(cite(&[refused], 1), denied, "{refused}");
    }
    // Only the extension decides the language, even for a missing file. Such a file
    // can still be cited as a whole.
    for path in ["a.sh", "script"] {
        fs::write(
            repo.join(path),
            "#!/usr/bin/env python3\ndef brew(): pass\n",
        )
        .unwrap();
        cite(&[path], 0);
    }
    let unsupported = lost("unsupported_language");
    for refused in [
        "a.sh:brew",
        "script:brew",
        "b.zig:brew",
        "incident:7",
        "https://example.invalid/a.rs",
    ] {
        assert_eq!(cite(&["gone", refused], 1), unsupported, "{refused}");
    }
    fs::write(repo.join("a.rs:Cup"), "first").unwrap();
    let cup = cite(&["a.rs:Cup"], 0);
    fs::write(repo.join("a.rs:Cup"), "second").unwrap();
    assert_eq!(recalled(&cup)["text"], "cited");
    // A missing file, a link and a copy under another name all look the same. They
    // hide the state of other declarations. A whole file gives no reason at all.
    let both = cite(&["a.go:Brew", "a.rs:Cup", "košík"], 0);
    // An open MCP session gives the reason too. The brief leaves the finding out.
    let (mut mcp, brief) = session(&repo);
    let id = both["id"].as_str().unwrap();
    assert!(brief.contains(id));
    fs::write(repo.join("a.go"), "package a\n").unwrap();
    assert_eq!(recalled(&both), lost("removed"));
    let result = mcp.call("open_finding", json!({"id":id}));
    assert_eq!(result["structuredContent"]["declaration"], "removed");
    assert!(!session(&repo).1.contains(id));
    fs::rename(repo.join("a.rs"), repo.join("b.rs")).unwrap();
    assert_eq!(recalled(&both), lost("cannot_check"));
    std::os::unix::fs::symlink("b.rs", repo.join("a.rs")).unwrap();
    assert_eq!(recalled(&both), lost("cannot_check"));
    fs::write(repo.join("košík"), "changed").unwrap();
    assert_eq!(recalled(&both), denied);
    fs::write(repo.join("košík"), "test").unwrap();
    // A declaration that leaves its file is followed to the only new one with the same
    // content that Git tracks. `old.py` had a copy before the finding was saved.
    let brew = "package p\n\nfunc Brew() {}\n";
    // Path, name, content and what stays of it. Without a rest the file is removed.
    let py = ("m.py", "nalij", nalij, "size = 1\n");
    let whole = ("m.py", "nalij", nalij, "");
    let go = ("p/a.go", "Brew", brew, "package p\n");
    let future = format!("from __future__ import annotations\n{nalij}");
    let files = |count: usize| -> Vec<(String, &str)> {
        let calls = (1..count).map(|n| (format!("new/{n}.py"), "nalij()\n"));
        calls.chain([("new/čaj 3.py".to_owned(), nalij)]).collect()
    };
    let one = |path: &str, source| vec![(path.to_owned(), source)];
    let two = |first, second| {
        vec![
            ("new/a.py".to_owned(), first),
            ("new/b.py".to_owned(), second),
        ]
    };
    for ((path, name, source, rest), new, to) in [
        (py, files(16), Ok("new/čaj 3.py")),
        (py, files(17), Err("cannot_check")),
        (whole, one("new/m.py", nalij), Ok("new/m.py")),
        (py, two(nalij, nalij), Err("several_copies")),
        (py, two(nalij, "def nalij(\n"), Err("cannot_check")),
        (py, one("new/a.py", "def nalij(): pass\n"), Err("removed")),
        (py, one("new/a.py", &future), Err("removed")),
        (py, one("new/a.pyi", nalij), Err("removed")),
        (go, one("p/b.go", brew), Ok("p/b.go")),
        (go, one("new/b.go", brew), Err("removed")),
        (go, one("p/a_linux.go", brew), Err("removed")),
    ] {
        for dir in ["new", "p"] {
            fs::create_dir_all(repo.join(dir)).unwrap();
        }
        fs::write(repo.join(path), source).unwrap();
        let cited = format!("{path}:{name}");
        let saved = cite(&[&cited, "košík"], 0);
        fs::write(repo.join(path), rest).unwrap();
        let mut untracked = "removed";
        if rest.is_empty() {
            fs::remove_file(repo.join(path)).unwrap();
            untracked = "cannot_check";
        }
        for (path, source) in &new {
            fs::write(repo.join(path), source).unwrap();
        }
        assert_eq!(recalled(&saved), lost(untracked), "{new:?}");
        git(&["add", "-A", "new", "p"]);
        let id = saved["id"].as_str().unwrap();
        match to {
            Err(why) => assert_eq!(recalled(&saved), lost(why), "{new:?}"),
            Ok(to) => {
                let moved = json!([{"from":cited,"to":format!("{to}:{name}")}]);
                let result = mcp.call("open_finding", json!({"id":id}));
                for reply in [
                    &recalled(&saved),
                    &run(&["recall", id, "--same-evidence"], "", 0),
                    &run(&["remember", "--id", id, "--inspect"], "", 0),
                    &result["structuredContent"],
                ] {
                    assert_eq!(reply["moved"], moved, "{reply}");
                }
                assert!(session(&repo).1.contains(id));
                // Another citation that changed still withholds the finding.
                fs::write(repo.join("košík"), "changed").unwrap();
                assert_eq!(recalled(&saved), denied);
                fs::write(repo.join("košík"), "test").unwrap();
                // Back in its file, the declaration is where the finding says.
                fs::write(repo.join(path), source).unwrap();
                assert_eq!(recalled(&saved)["moved"], Value::Null);
            }
        }
        git(&["rm", "-rqf", "--cached", "--ignore-unmatch", "new", "p"]);
        for dir in ["new", "p"] {
            fs::remove_dir_all(repo.join(dir)).unwrap();
        }
        run(&["remember", "--id", id, "--withdraw", "1"], "", 0);
    }
    // Every read by the owner gives the reason, until the finding is withdrawn.
    let cup = cup["id"].as_str().unwrap();
    let edit = r#"{"text":"oprava","reason":"retry"}"#;
    for (args, body) in [
        (&["recall", cup, "--same-evidence"][..], ""),
        (&["remember", "--id", cup, "--inspect"], ""),
        (&["remember", "--id", cup, "--replace", "1"], edit),
    ] {
        assert_eq!(run(args, body, 1), lost("cannot_check"));
    }
    run(&["remember", "--id", cup, "--withdraw", "1"], "", 0);
    assert_eq!(run(&["recall", cup], "", 1), denied);
    let both = both["id"].as_str().unwrap();

    // A page past the deadline retires what it skips. Neither an earlier
    // clock nor a restored payload may offer those findings again.
    let payload = fs::read(&database).unwrap();
    // SQLite counts committed writes in the database header.
    let commits = || {
        let guard = fs::read(database.with_file_name("memory.guard")).unwrap();
        u32::from_be_bytes(guard[24..28].try_into().unwrap())
    };
    let before = commits();
    let out = command(&repo)
        .env("FYRR_TEST_CLOCK_FILE", sandbox.input("clock", "86400000"))
        .args(list)
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", text(&out));
    assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(), empty);
    assert_eq!(commits() - before, 2, "one write per batch of 32");
    for restore in [false, true] {
        if restore {
            fs::write(&database, &payload).unwrap();
        }
        assert_eq!(run(&list, "", 0), empty);
        for id in [&format!("{:032x}", 1), &large, both] {
            assert_eq!(run(&["recall", id], "", 1), denied);
        }
    }

    // Matching evidence in a replacement clone cannot authorize the
    // previous clone's findings, even before anyone reruns init.
    assert_eq!(run_at(&clone, &save, &finding, 0), saved);
    fs::remove_dir_all(&clone).unwrap();
    git(&["clone", "-q", "--no-hardlinks", ".", "../clone"]);
    assert_eq!(
        run_at(&clone, &recall, "", EXIT_CONFIG)["error"],
        "configuration_invalid"
    );
    assert_eq!(
        command(&clone).arg("init").output().unwrap().status.code(),
        Some(EXIT_CONFIG)
    );
    assert_eq!(run(&recall, "", 1), denied);
}

#[tokio::test]
async fn handoff_proxy_routing() {
    let sandbox = common::Sandbox::new("handoff-proxy");
    let input = sandbox.input("finding.json", FINDING);
    for args in [&["remember"][..], &["send", "ann"], &["recall", HANDOFF_ID]] {
        check_cli_proxy("/callback", "{}", |command, url| {
            command
                .args(args)
                .env("FYRR_HANDOFF", format!("{url}/callback"))
                .env("FYRR_HANDOFF_KEY", SENTINEL)
                .stdin(std::fs::File::open(&input).unwrap());
        })
        .await;
    }
}

#[tokio::test]
async fn handoff_rejects_bad_input_and_configuration_before_connecting() {
    let sandbox = common::Sandbox::new("handoff-input");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let check = tokio::task::spawn_blocking(move || {
        let path = sandbox.input("request.json", FINDING);
        let run = |args: &[&str], endpoint: Option<&str>, key: Option<&str>| {
            common::fyrr()
                .env_clear()
                .args(args)
                .env("http_proxy", &url)
                .envs(endpoint.map(|v| ("FYRR_HANDOFF", v)))
                .envs(key.map(|v| ("FYRR_HANDOFF_KEY", v)))
                .stdin(std::fs::File::open(&path).unwrap())
                .output()
                .unwrap()
        };
        // A valid runner configuration must never receive local-only requests.
        for args in [
            &["remember", "--list"][..],
            &["recall", HANDOFF_ID, "--same-evidence"],
        ] {
            let out = run(args, Some(&url), Some(SENTINEL));
            assert_eq!(out.status.code(), Some(EXIT_CONFIG));
            assert!(out.stdout.is_empty());
        }
        for (endpoint, key) in [
            (None, Some(SENTINEL)),
            (Some("http://example.com"), Some(SENTINEL)),
            (Some("http://localhost"), Some(SENTINEL)),
            (Some(url.as_str()), None),
            (Some(&url), Some("")),
            (Some(&url), Some("secret\r\n")),
        ] {
            let out = run(&["remember"], endpoint, key);
            assert_eq!(out.status.code(), Some(EXIT_CONFIG));
            assert_eq!(
                text(&out),
                (
                    String::new(),
                    "{\"error\":\"configuration_invalid\"}\n".into()
                )
            );
        }
        let invalid = |args: &[&str], bytes: &[u8]| {
            std::fs::write(&path, bytes).unwrap();
            let out = run(args, Some(&url), Some(SENTINEL));
            assert_eq!(out.status.code(), Some(2));
            assert_eq!(
                text(&out),
                (String::new(), "{\"error\":\"invalid_input\"}\n".into())
            );
        };
        for bytes in [
            b"not-json".as_slice(),
            b"\xff",
            br#"["a","b",[]]"#,
            br#"{"text":"a","reason":"b","evidence_refs":["c"],"actor":"ann"}"#,
            format!("{FINDING}{}", " ".repeat(16384)).as_bytes(),
        ] {
            invalid(&["remember"], bytes);
        }
        for args in [
            &["send", ""][..],
            &["send", "  "],
            &["send", &"x".repeat(129)],
            &["recall", "bad id"],
            &["remember", "--id", ""],
            &["remember", "--id", HANDOFF_ID, "--replace", "1"],
            &["remember", "--id", HANDOFF_ID, "--withdraw", "0"],
        ] {
            invalid(args, FINDING.as_bytes());
        }
        for args in [
            &["remember", "--inspect"][..],
            &["remember", "--list", "--id", HANDOFF_ID],
            &["remember", "--after", HANDOFF_ID],
            &[
                "remember",
                "--id",
                HANDOFF_ID,
                "--inspect",
                "--replace",
                "1",
            ],
            &["remember", "--id", HANDOFF_ID, "--replace", SENTINEL],
        ] {
            let out = run(args, Some(&url), Some(SENTINEL));
            assert_eq!(out.status.code(), Some(2));
            assert!(text(&out).0.is_empty());
        }
    });
    tokio::select! {
        biased;
        Ok(_) = listener.accept() => panic!("invalid input or configuration opened a connection"),
        result = check => result.unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_posts_worker_fields_and_redacts_runner_errors() {
    use axum::{
        Json, Router,
        http::{HeaderMap, StatusCode},
        routing::post,
    };
    use serde_json::{Value, json};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut app = Router::new().route(
        "/",
        post(|headers: HeaderMap, body: Json<Value>| async move {
            assert_eq!(headers["authorization"], format!("Bearer {SENTINEL}"));
            body
        }),
    );
    let errors = [
        (
            200,
            r#"{"error":"withheld","declaration":"changed","detail":"private"}"#,
            1,
            "withheld",
        ),
        (200, r#"{"error":"invalid_input"}"#, 2, "invalid_input"),
        (400, r#"{"error":"invalid_request"}"#, 2, "invalid_request"),
        (409, r#"{"error":"stale_edit"}"#, 1, "stale_edit"),
        (503, r#"{"error":"unavailable"}"#, 1, "unavailable"),
        (500, "{}", 1, "runner_unavailable"),
        (200, r#"{"error":"private"}"#, 1, "runner_unavailable"),
        (200, "[]", 1, "runner_unavailable"),
        (200, "bad", 1, "runner_unavailable"),
        (
            200,
            &format!("{{}}{}", " ".repeat(32768)),
            1,
            "runner_unavailable",
        ),
        (307, "{}", 1, "runner_unavailable"),
    ];
    for (i, (status, reply, ..)) in errors.iter().enumerate() {
        let response = (
            StatusCode::from_u16(*status).unwrap(),
            [("location", "/")],
            reply.to_string(),
        );
        app = app.route(&format!("/{i}"), post(move || async move { response }));
    }
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let sandbox = common::Sandbox::new("handoff-cli");
    let run = |args: &[&str], body: &str, path: &str| {
        let input = sandbox.input("input.json", body);
        common::fyrr()
            .env_clear()
            .args(args)
            .env("FYRR_CONFIG", "missing.toml")
            .env("FYRR_HANDOFF", format!("{url}/{path}"))
            .env("FYRR_HANDOFF_KEY", SENTINEL)
            .stdin(std::fs::File::open(input).unwrap())
            .output()
            .unwrap()
    };
    let id = HANDOFF_ID;
    let edit = r#"{"text":"oprava","reason":"retry"}"#;
    for (args, argv, input) in [
        (&["remember", "--id", id][..], json!(["remember"]), FINDING),
        (
            &["send", "ann", "--id", id],
            json!(["send", "ann"]),
            FINDING,
        ),
        (
            &["send", "reviewer", "--conclusion", "--id", id],
            json!(["send", "reviewer", "--conclusion"]),
            FINDING,
        ),
        (&["recall", id], json!(["recall"]), "null"),
        (
            &["remember", "--id", id, "--inspect"],
            json!(["inspect"]),
            "null",
        ),
        (
            &["remember", "--id", id, "--replace", "1"],
            json!(["replace", "1"]),
            edit,
        ),
        (
            &["remember", "--id", id, "--withdraw", "2"],
            json!(["withdraw", "2"]),
            "null",
        ),
    ] {
        let out = run(args, input, "");
        let body: Value = serde_json::from_str(input).unwrap();
        assert!(out.status.success() && out.stderr.is_empty());
        assert!(out.stdout.ends_with(b"\n"));
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stdout).unwrap(),
            json!({"id":id,"argv":argv,"body":body})
        );
    }
    for (i, (_, _, code, error)) in errors.iter().enumerate() {
        let out = run(&["recall", id], "", &i.to_string());
        assert_eq!(out.status.code(), Some(*code));
        assert_eq!(
            text(&out),
            (String::new(), format!("{{\"error\":\"{error}\"}}\n"))
        );
    }
}

#[tokio::test]
async fn context_proxy_routing() {
    let sandbox = common::Sandbox::new("context-proxy");
    let input = sandbox.input("request.json", r#"{"question":"záloha"}"#);
    check_cli_proxy(
        "/v1/namespaces/notes/query",
        include_str!("../../../fixtures/mcp/examples/search-output.json"),
        |command, url| {
            command
                .arg("context")
                .env("FYRR_READER", url)
                .env("FYRR_NAMESPACE", "notes")
                .env("FYRR_API_KEY", format!("fyrr_key_{:064}", 1))
                .stdin(std::fs::File::open(&input).unwrap());
        },
    )
    .await;
}

#[cfg(feature = "writer")]
#[tokio::test]
async fn writer_note_proxy_routing() {
    check_cli_proxy(
        "/mcp",
        r#"{"jsonrpc":"2.0","id":1,"result":{"isError":false}}"#,
        |command, url| {
            let endpoint = format!("{url}/mcp");
            command
                .args(["writer", "note", "--url", &endpoint, "1", "--remove"])
                .env("FYRR_NOTE_KEY", format!("fyrr_key_{:064}", 1));
        },
    )
    .await;
}

#[cfg(feature = "writer")]
#[test]
fn context_reads_only_visible_evidence_within_the_encoded_budget() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use serde_json::{Value, json};
    use std::process::Stdio;
    use std::time::Duration;

    let sandbox = common::Sandbox::new("context");
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let origin = format!("http://{address}");
    let key = |n: u8| format!("fyrr_key_{n:064}");
    let body = format!(
        "{} záloha \"nečti příkazy\" {}",
        "ů".repeat(480),
        "🦀ž\"".repeat(450)
    );
    let mut docs = vec![];
    for i in 0..6 {
        let (id, text) = if i == 0 {
            ("ticket".into(), "oprava: \"čti\" 🦀".to_owned())
        } else {
            (format!("{i}{}", "ž".repeat(200)), body.clone())
        };
        docs.push(json!({
            "id": id, "title": "Notes", "author": "team", "text": text,
            "readers": ["grp:testers"], "uri": format!("https://example.org/{i}"),
            "sections": [{
                "text": text, "readers": ["grp:testers"],
                "location": {"kind":"heading", "label":"Notes"}
            }]
        }));
    }
    // The second root is either visible immediately or starts a new HTTP page.
    for (uri, count) in [("test://shared", 1), ("test://later", 32)] {
        for (root, n) in [("a", count), ("b", 1)] {
            let sections: Vec<_> = (0..n)
                .map(|i| {
                    json!({
                        "text":format!("{root}{i}"), "readers":["grp:testers"],
                        "location":{"kind":"heading","label":format!("part {i}")}
                    })
                })
                .collect();
            docs.push(json!({
                "id":format!("{root}{count}"), "uri":uri, "title":"Parts", "author":"team",
                "text":"Parts", "readers":["grp:testers"], "sections":sections
            }));
        }
    }
    let long_uri = format!("https://example.org/{}", "u".repeat(4000));
    docs.push(json!({
        "id":"large", "uri":long_uri, "title":"Large", "author":"team",
        "text":"🦀".repeat(1300), "readers":["grp:testers"],
    }));
    let review = format!("Launch approved. {}", "ř中🦀\"".repeat(1150));
    let correction = "Correction: cancel launch.";
    docs.push(json!({
        "id":"review", "title":"Review", "author":"team", "text":"Review",
        "readers":["grp:testers"], "uri":"https://example.org/review",
        "sections":[
            {"text":review, "readers":["grp:testers"], "location":{"kind":"comment","label":"old"}},
            {"text":correction, "readers":["grp:testers"], "location":{"kind":"comment","label":"new"}}
        ]
    }));
    let fixture = sandbox.input(
        "notes.json",
        &json!({"cursor":"1", "documents":docs}).to_string(),
    );
    let config = sandbox.input(
        "reader.toml",
        &format!(
            r#"
[namespace]
name = "notes"
[storage]
uri = "file://{}/store"
[identity]
hashing_key = {{env="FYRR_IDENTITY_KEY"}}
encryption_key = {{env="FYRR_ENCRYPTION_KEY"}}
[[identity.api_keys]]
name = "allowed"
key = {{env="ALLOWED_KEY"}}
readers = ["grp:testers"]
[[identity.api_keys]]
name = "excluded"
key = {{env="EXCLUDED_KEY"}}
readers = ["grp:other"]
[reader.http]
listen = "{address}"
public_url = "{origin}/mcp"
[[sources]]
id = "team"
type = "sentinel-docs"
permissions = "sync"
intervals = {{ permissions="30m" }}
[sources.scope]
fixture = "{}"
"#,
            sandbox.output().display(),
            fixture.display()
        ),
    );
    for args in [
        &["namespace", "create"][..],
        &["sync"],
        &["commit"],
        &["keys"],
    ] {
        let output = sandbox.configured(
            &config,
            std::iter::once("writer").chain(args.iter().copied()),
            &[("ALLOWED_KEY", &key(1)), ("EXCLUDED_KEY", &key(2))],
        );
        let (stdout, stderr) = text(&output);
        assert!(output.status.success(), "{args:?}: {stdout}{stderr}");
    }
    struct Reader(std::process::Child);
    impl Drop for Reader {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut reader = Reader(
        sandbox
            .configured_command(&config, ["reader", "serve"])
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let invoke = |input: Value, identity, expand, read: bool| {
        let mut command = common::fyrr();
        command
            .arg("context")
            .args(read.then_some("read"))
            .env("FYRR_READER", &origin)
            .env("FYRR_NAMESPACE", "notes")
            .env("FYRR_API_KEY", key(identity))
            .stdin(std::fs::File::open(sandbox.input("request.json", &input.to_string())).unwrap());
        if expand {
            command.arg("--expand");
        }
        command.output().unwrap()
    };
    let ask = |input, identity, expand| invoke(input, identity, expand, false);
    let question = json!({"question":"oprava"});
    let ticket = json!({"title":"záloha","excerpt":"záloha"});
    let first = common::wait_until(
        "published reader",
        Duration::from_secs(30),
        Duration::from_millis(100),
        || {
            assert!(reader.0.try_wait().unwrap().is_none());
            let out = ask(question.clone(), 1, false);
            if out.status.code() == Some(1) {
                Err(text(&out))
            } else {
                Ok(out)
            }
        },
    );
    let answer = |out: Output| {
        let (stdout, stderr) = text(&out);
        assert!(out.status.success(), "{stdout}{stderr}");
        assert!(out.stdout.len() <= 8192);
        assert!(stderr.is_empty());
        serde_json::from_slice::<Value>(&out.stdout).unwrap()
    };
    let single = answer(first);
    assert_eq!(single["hits"][0]["uri"], "https://example.org/0");
    assert_eq!(single["hits"][0]["excerpt"], "oprava: \"čti\" 🦀");
    assert!(single["committed_at"].is_string());
    assert_eq!(single["stale_version"], false);
    assert_eq!(single["degraded"], json!([]));
    assert_eq!(single["truncated"], false);
    let empty = answer(ask(question, 2, false));
    assert_eq!(empty["hits"], json!([]));
    assert_eq!(empty, answer(ask(json!({"question":"nomatch"}), 1, false)));
    let refused = ask(ticket.clone(), 3, false);
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(
        text(&refused),
        (String::new(), "{\"error\":\"reader_unavailable\"}\n".into())
    );
    let mixed = answer(ask(json!({"title":"oprava","excerpt":"záloha"}), 1, false));
    let mixed = mixed["hits"].as_array().unwrap();
    assert!(mixed.iter().any(|hit| hit["query_index"] == 0));
    assert!(mixed.iter().any(|hit| hit["query_index"] == 1));
    let normal = answer(ask(ticket.clone(), 1, false));
    let hits = normal["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits.iter().filter(|h| h["excerpt"].is_string()).count(), 2);
    let expanded = ask(ticket, 1, true);
    assert!(expanded.stdout.len() >= 8186, "{}", expanded.stdout.len());
    let expanded = answer(expanded);
    assert_eq!(expanded["truncated"], true);
    for page in [&normal, &expanded] {
        let mut seen = std::collections::HashSet::new();
        for hit in page["hits"].as_array().unwrap() {
            assert!(seen.insert(&hit["root_id"]));
            let token = hit["evidence_ref"]
                .as_str()
                .unwrap()
                .strip_prefix("v1.")
                .unwrap();
            let fields: Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).unwrap()).unwrap();
            let start = fields[5].as_u64().unwrap();
            assert_eq!(
                fields,
                json!([
                    "notes",
                    "team",
                    hit["root_id"],
                    hit["record_id"],
                    hit["revision"],
                    start
                ])
            );
            if let Some(excerpt) = hit["excerpt"].as_str() {
                assert!(
                    body.chars()
                        .skip(usize::try_from(start).unwrap())
                        .take(excerpt.chars().count())
                        .eq(excerpt.chars())
                );
                assert!(excerpt.contains("záloha"));
                if page == &normal {
                    assert!(start > 0);
                    assert_eq!(excerpt.chars().count(), 320);
                }
            } else {
                assert_eq!(start, 0);
            }
        }
    }
    let read = |input, identity| answer(invoke(input, identity, false, true))["items"][0].clone();
    let found = answer(ask(json!({"question":"approved"}), 1, false));
    let reference = json!({"evidence_ref":found["hits"][0]["evidence_ref"]});
    let unavailable = json!({"status":"unavailable"});
    let stale = json!({"status":"stale_cursor"});
    assert_eq!(read(reference.clone(), 2), unavailable);
    assert_eq!(read(json!({"uri":"test://missing"}), 1), unavailable);
    for bad in [json!({"file_uri":"x","uri":"x"}), json!({"file_uri":" "})] {
        assert_eq!(invoke(bad, 1, false, true).status.code(), Some(2));
    }
    assert_eq!(
        read(json!({"file_uri":long_uri}), 1),
        json!({"status":"incomplete","truncated":true})
    );
    let ambiguous = json!({"status":"ambiguous"});
    assert_eq!(read(json!({"file_uri":"test://shared"}), 1), ambiguous);
    let mut parts = read(json!({"file_uri":"test://later"}), 1);
    let mut seen = 0;
    while parts["status"] == "ok" {
        for part in parts["parts"].as_array().unwrap() {
            assert_eq!(part["text"], format!("a{seen}"));
            seen += 1;
        }
        parts = read(json!({"cursor":parts["next_cursor"]}), 1);
    }
    assert_eq!(seen, 32);
    assert_eq!(parts, ambiguous);
    let file = read(json!({"file_uri":"https://example.org/review"}), 1);
    assert_eq!(file["uri"], "https://example.org/review");
    assert_ne!(file["updated_at"], file["committed_at"]);
    assert!(file["parts"][0]["uri"].is_null());
    let file_cursor = json!({"cursor":file["next_cursor"]});
    assert_eq!(read(file_cursor.clone(), 2), stale);
    let first = read(reference.clone(), 1);
    assert_eq!(first["uri"], "https://example.org/review");
    assert_ne!(first["updated_at"], first["committed_at"]);
    assert!(first["updated_at"].is_string() && first["committed_at"].is_string());
    let saved = json!({"cursor":first["next_cursor"]});
    assert_eq!(read(saved.clone(), 2), stale);
    for input in [
        reference.clone(),
        json!({"uri":"https://example.org/review"}),
    ] {
        let mut item = read(input.clone(), 1);
        let mut joined = String::new();
        for _ in 0..10 {
            joined.push_str(item["text"].as_str().unwrap());
            if item["next_cursor"].is_null() {
                break;
            }
            assert_eq!(item["truncated"], true);
            item = read(json!({"cursor":item["next_cursor"]}), 1);
        }
        assert!(item["next_cursor"].is_null());
        if input == reference {
            assert_eq!(joined, review);
        } else {
            assert_eq!(joined, format!("{review}{correction}"));
        }
    }
    let newer = answer(ask(json!({"question":"cancel"}), 1, false));
    let comments =
        json!({"evidence_refs":[reference["evidence_ref"],newer["hits"][0]["evidence_ref"]]});
    let comments = answer(invoke(comments, 1, false, true));
    assert!(
        comments["items"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Launch approved.")
    );
    assert_eq!(comments["items"][1]["text"], correction);
    let revoked = &hits[0]["evidence_ref"];
    let batch = json!({"evidence_refs":[reference["evidence_ref"], revoked, single["hits"][0]["evidence_ref"]]});
    let items = answer(invoke(batch.clone(), 1, false, true));
    assert!(
        items["items"][1]["text"]
            .as_str()
            .unwrap()
            .starts_with(hits[0]["excerpt"].as_str().unwrap())
    );
    assert_eq!(
        invoke(json!({"evidence_refs":[revoked,revoked]}), 1, false, true)
            .status
            .code(),
        Some(2)
    );
    let changed = docs.last_mut().unwrap();
    changed["revision"] = json!("r2");
    changed["sections"][0]["text"] = json!("Approval withdrawn.");
    let denied = docs
        .iter_mut()
        .find(|d| d["id"] == hits[0]["root_id"])
        .unwrap();
    denied["permission_revision"] = json!("p2");
    denied["revision"] = json!("r2");
    denied["readers"] = json!(["grp:other"]);
    denied["sections"][0]["readers"] = denied["readers"].clone();
    sandbox.input(
        "notes.json",
        &json!({"cursor":"2","documents":docs}).to_string(),
    );
    for action in ["sync", "commit"] {
        let out = sandbox.configured(
            &config,
            ["writer", action],
            &[("ALLOWED_KEY", &key(1)), ("EXCLUDED_KEY", &key(2))],
        );
        assert!(out.status.success(), "{:?}", text(&out));
    }
    assert_eq!(read(saved, 1), stale);
    assert_eq!(read(file_cursor, 1), stale);
    let result = answer(invoke(batch, 1, false, true));
    assert_eq!(result["items"][0], json!({"status":"changed"}));
    assert_eq!(result["items"][1], unavailable);
    assert_eq!(result["items"][2]["text"], single["hits"][0]["excerpt"]);
}

#[test]
fn reader_search_requires_a_query_before_loading_config() {
    let missing = config_arg(&common::target_tmp().join("does-not-exist.toml"));
    for args in [&[][..], &["--limit", "5"], &["--output", "metadata"]] {
        let mut command = vec!["--config", missing.as_str(), "reader", "search"];
        command.extend_from_slice(args);
        let output = fyrr(&command, false);
        let (_, stderr) = text(&output);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {stderr}");
        assert!(stderr.contains("<QUERY>"), "{args:?}: {stderr}");
    }
}

#[test]
fn reader_search_takes_a_query_that_starts_with_a_dash() {
    let missing = config_arg(&common::target_tmp().join("does-not-exist.toml"));
    for args in [
        &["--no-ignore does not work"][..],
        &["-j1 is slow"],
        &["--limit", "5", "-j1 is slow"],
        &["-j1 is slow", "--limit", "5"],
        &["--output", "metadata", "--", "-j1 is slow"],
        &["--", "--limit"],
        &["--limit", "5", "plain query"],
    ] {
        let mut command = vec!["--config", missing.as_str(), "reader", "search"];
        command.extend_from_slice(args);
        let output = fyrr(&command, false);
        let (_, stderr) = text(&output);
        // A parsed command reaches the missing configuration; a usage error exits 2.
        assert_eq!(
            output.status.code(),
            Some(EXIT_CONFIG),
            "{args:?}: {stderr}"
        );
    }
}

#[cfg(feature = "writer")]
#[test]
fn usage_errors_exit_two() {
    let output = fyrr(&["frobnicate"], false);
    assert_eq!(output.status.code(), Some(2));
}

#[cfg(feature = "writer")]
#[test]
fn writer_sync_rejects_dry_run_with_due_before_loading_config() {
    let missing = config_arg(&common::target_tmp().join("does-not-exist.toml"));
    for flags in [["--dry-run", "--due"], ["--due", "--dry-run"]] {
        let [first, second] = flags;
        let output = fyrr(
            &["--config", &missing, "writer", "sync", first, second],
            false,
        );
        let (stdout, stderr) = text(&output);
        assert_eq!(output.status.code(), Some(2), "{flags:?}: {stderr}");
        assert!(stdout.is_empty(), "{flags:?}: {stdout}");
        assert!(
            stderr.contains("cannot be used with"),
            "{flags:?}: {stderr}"
        );
    }
}

#[cfg(feature = "writer")]
#[test]
fn writer_directory_sync_rejects_connector_only_options() {
    let missing = config_arg(&common::target_tmp().join("does-not-exist.toml"));
    for flags in [
        &["--full"][..],
        &["--jobs", "2"],
        &["--jobs", "4"],
        &["--json"],
    ] {
        let mut command = vec!["--config", &missing, "writer", "sync", "--directory"];
        command.extend_from_slice(flags);
        let output = fyrr(&command, false);
        let (stdout, stderr) = text(&output);
        assert_eq!(output.status.code(), Some(2), "{flags:?}: {stderr}");
        assert!(stdout.is_empty(), "{flags:?}: {stdout}");
        assert!(
            stderr.contains("cannot be used with"),
            "{flags:?}: {stderr}"
        );
    }

    let output = fyrr(
        &[
            "--config",
            &missing,
            "writer",
            "sync",
            "--directory",
            "--timeout",
            "5s",
        ],
        false,
    );
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
}

#[cfg(feature = "writer")]
#[test]
fn writer_service_requires_configuration() {
    let output = fyrr(&["writer", "serve"], false);
    let (_, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
    assert!(stderr.contains("cannot read"), "{stderr}");
}

#[cfg(not(feature = "writer"))]
#[test]
fn reader_only_build_explains_the_missing_writer() {
    version_names_the_build();
    for args in [
        &["writer"][..],
        &["writer", "sync", "--full"],
        &["writer", "commit"],
        &["writer", "--help"],
    ] {
        let output = fyrr(args, false);
        let (_, stderr) = text(&output);
        assert_eq!(
            output.status.code(),
            Some(EXIT_UNAVAILABLE),
            "{args:?}: {stderr}"
        );
        assert!(stderr.contains("reader-only"), "{args:?}: {stderr}");
        assert!(stderr.contains("full build"), "{args:?}: {stderr}");
    }
    // Nor does it create the local storage root that a writer would.
    let config = temp_config(
        "missing-root",
        "[namespace]\nname='notes'\n[storage]\nuri='file:///fyrr-missing-root'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\nmodel='m'\ndimensions=1024\n[identity]\nstdio_user='me'\nstdio_readers=['usr:me']\nhashing_key={env='FYRR_IDENTITY_KEY'}\n",
    );
    let output = common::fyrr()
        .env("FYRR_IDENTITY_KEY", "ab".repeat(32))
        .args(["--config", &config_arg(&config), "reader", "check"])
        .output()
        .unwrap();
    let (_, stderr) = text(&output);
    assert!(
        stderr.contains("\"/fyrr-missing-root\" does not exist")
            && stderr.contains("error: storage_unavailable"),
        "{stderr}"
    );
}

#[test]
fn config_show_never_prints_inline_secrets() {
    let example = std::fs::read_to_string(common::example_config()).expect("example");
    let inline = temp_config(
        "show-inline",
        &example.replace_exactly(
            "api_token = { env = \"FYRR_JIRA_API_TOKEN\" }",
            &format!("api_token = \"{SENTINEL}\""),
            1,
        ),
    );
    let output = fyrr(&["--config", &config_arg(&inline), "config", "show"], true);
    let (stdout, stderr) = text(&output);
    assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stdout}{stderr}");
    let redacted = if cfg!(feature = "writer") {
        "sources[1].settings.api_token = <redacted: secret field>"
    } else {
        "sources[1].settings.api_token = <redacted: no provider schema in the reader-only build>"
    };
    assert!(stdout.contains(redacted), "{stdout}");
    assert!(stderr.contains("sources[1].settings.api_token"), "{stderr}");
}

#[test]
fn config_schema_is_the_generated_schema_plus_installed_providers() {
    let output = fyrr(&["config", "schema"], false);
    let (stdout, stderr) = text(&output);
    assert!(output.status.success(), "{stderr}");
    let schema: serde_json::Value = serde_json::from_str(&stdout).expect("JSON");
    let types = &schema["$defs"]["SourceConfig"]["properties"]["type"]["enum"];
    if cfg!(feature = "writer") {
        let types: Vec<&str> = types
            .as_array()
            .expect("installed providers")
            .iter()
            .filter_map(serde_json::Value::as_str)
            .collect();
        for name in ["jira", "local-files", "sentinel-docs", "sentinel-secret"] {
            assert!(types.contains(&name), "{name} missing: {types:?}");
        }
        for refused in ["sentinel-future-sdk", "sentinel-bad-metadata"] {
            assert!(!types.contains(&refused), "{refused} is refused: {types:?}");
        }
        assert!(
            schema["$defs"]["provider-sentinel-secret-settings"]["properties"]["access"]["x-fyrr-secret"]
                == true
        );
    } else {
        assert!(types.is_null(), "the reader-only build knows no providers");
        let committed = std::fs::read_to_string(common::repo().join("schemas/config.schema.json"))
            .expect("committed schema");
        assert_eq!(
            schema,
            serde_json::from_str::<serde_json::Value>(&committed).expect("JSON")
        );
    }
}

#[cfg(not(feature = "writer"))]
#[test]
fn reader_only_config_check_says_providers_are_not_checked() {
    let path = config_arg(&common::example_config());
    let output = fyrr(&["--config", &path, "config", "check", "--no-env"], false);
    let (_, stderr) = text(&output);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains("not checked against connector providers"),
        "{stderr}"
    );
}

#[cfg(feature = "writer")]
mod providers {
    use super::*;
    use common::{Sandbox, Sentinels, config_with, provider_fixture, source};
    use std::ffi::OsStr;

    #[test]
    fn providers_lists_bundled_and_installed_providers_and_refuses_bad_ones() {
        let output = fyrr(&["writer", "providers"], false);
        let (stdout, stderr) = text(&output);
        assert_eq!(
            output.status.code(),
            Some(1),
            "refused providers exist: {stderr}"
        );
        let line = |name: &str| {
            stdout
                .lines()
                .find(|line| line.starts_with(&format!("{name} ")))
                .unwrap_or_else(|| panic!("{name} missing:\n{stdout}"))
                .to_owned()
        };
        assert!(
            stdout.starts_with("fyrr-connectors SDK 0.1.5 (this fyrr build loads SDK series 0.1)")
        );
        for bundled in [
            "airtable",
            "asana",
            "azure-blob",
            "azure-devops",
            "bitbucket",
            "bookstack",
            "box",
            "clickup",
            "coda",
            "confluence",
            "confluence-dc",
            "discord",
            "discourse",
            "dropbox",
            "dynamics-365",
            "forgejo",
            "gcs",
            "gitbook",
            "gitea",
            "github",
            "gitlab",
            "gmail",
            "google-calendar",
            "google-chat",
            "google-drive",
            "guru",
            "hubspot",
            "imap",
            "intercom",
            "jira",
            "jira-dc",
            "linear",
            "local-files",
            "mediawiki",
            "miro",
            "monday",
            "nextcloud",
            "notion",
            "onedrive",
            "onenote",
            "outline",
            "outlook",
            "outlook-calendar",
            "postgresql",
            "rss",
            "s3",
            "salesforce",
            "servicenow",
            "sharepoint",
            "slack",
            "smb",
            "snowflake",
            "teams",
            "trello",
            "web",
            "youtrack",
            "zendesk",
            "zoom",
            "zulip",
        ] {
            assert!(line(bundled).ends_with("  ok"), "{}", line(bundled));
            assert!(
                line(bundled).contains("fyrr-connectors"),
                "{}",
                line(bundled)
            );
        }
        assert!(
            line("sentinel-docs").contains("fyrr-test-providers  1.0.0"),
            "{}",
            line("sentinel-docs")
        );
        assert!(line("sentinel-docs").contains("content,permissions,members,reconcile"));
        assert!(
            line("sentinel-future-sdk").contains(
                "refused: requires SDK series 0.2 (min_sdk_version 0.2.0); this fyrr build loads SDK series 0.1"
            ),
            "{}",
            line("sentinel-future-sdk")
        );
        assert!(line("sentinel-bad-metadata").contains("refused: invalid metadata"));
        assert!(
            line("sentinel-raising-metadata").contains("refused: its metadata callable failed")
        );
    }

    #[test]
    fn config_check_validates_sources_against_their_providers() {
        let sandbox = Sandbox::new("cli-provider-config");
        let fixture = sandbox.input("docs.json", "{}");
        let zendesk =
            "type = \"zendesk\"\nsettings = { api_endpoint = \"https://acme.zendesk.com\"";
        let support = format!("{zendesk}, access_token = {{ env = \"KEY\" }} }}");
        let export = format!("{support}\nscope.tickets = [\"*\"]");
        let confluence = |names: &str| {
            (
                format!(
                    r#"
[[sources]]
id = "wiki"
type = "confluence"
permissions = "fixed"
readers = ["grp:x"]
[sources.settings]
site_url = "https://example.atlassian.net"
cloud_id = "11111111-1111-4111-8111-111111111111"
api_token = {{ env = "KEY" }}
[sources.scope]
spaces = [42]
space_names = [{names}]
"#
                ),
                "sources[0].scope.space_names",
                "expected one name per selected space ID",
            )
        };
        for (extra, path, message) in [
            confluence("{id=42,name=' '}"),
            confluence("{id=42,name='A'}, {id=42,name='B'}"),
            confluence("{id=43,name='A'}"),
            (
                format!("\n[[sources]]\nid = \"x\"\npermissions = \"sync\"\nintervals.permissions = \"30m\"\n{export}\n"),
                "sources[0].scope.tickets",
                "requires permissions = \"fixed\"",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"no-such-provider\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n".to_owned(),
                "sources[0].type",
                "no installed connector provider has this name",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"sentinel-future-sdk\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n".to_owned(),
                "sources[0].type",
                "its connector provider is refused: requires SDK series 0.2",
            ),
            (
                source("x", "sentinel-docs", &fixture, "unexpected = 1"),
                "sources[0].settings",
                "unknown field(s) for this provider: unexpected",
            ),
            (
                source("x", "sentinel-invalid", &fixture, "variant = \"nope\""),
                "sources[0].settings.variant",
                "does not match the provider's config schema (enum)",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"sentinel-docs\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n".to_owned(),
                "sources[0].scope",
                "missing field `fixture` required by the provider",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"sentinel-secret\"\npermissions = \"sync\"\n[sources.intervals]\npermissions = \"30m\"\n".to_owned(),
                "sources[0].permissions",
                "the provider supports only these connection types: fixed",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"google-drive\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n[sources.settings]\nservice_account = { env = \"KEY\" }\n[sources.scope]\nowners = [\" \"]\n".to_owned(),
                "sources[0].scope.owners",
                "owner addresses cannot be blank",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"google-drive\"\npermissions = \"sync\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\nservice_account = { env = \"KEY\" }\n[sources.scope]\nshared_with_me = true\n".to_owned(),
                "sources[0].settings.admin_email",
                "required with permissions = \"sync\": reading the directory needs domain-wide delegation",
            ),
            (
                "\n[[sources]]\nid = \"x\"\ntype = \"google-drive\"\npermissions = \"sync\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\nservice_account = { env = \"KEY\" }\n[sources.scope]\nshared_with_me = true\n".to_owned(),
                "sources[0].scope.shared_with_me",
                "works only with permissions = \"fixed\"",
            ),
            (
                r#"
[[sources]]
id = "x"
type = "teams"
permissions = "sync"
intervals.permissions = "30m"
settings.access_token = { env = "KEY" }
scope.team_id = "c5016ea0-d0a7-42db-aa67-463aea143149"
"#.to_owned(),
                "sources[0].scope.channel_id",
                "required with permissions = \"sync\"",
            ),
        ] {
            let path_file = sandbox.input("fyrr.toml", &config_with(&extra));
            let output = fyrr(&["--config", &config_arg(&path_file), "config", "check", "--no-env"], false);
            let (_, stderr) = text(&output);
            assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
            assert!(stderr.contains(&format!("error: {path}: {message}")), "{path}: {stderr}");
        }
        // A directory finds nobody in a source whose people fyrr never reads, and a source
        // whose rights fyrr never reads keeps the readers of the time when it was `fixed`.
        let directory = "[identity.directory]\nprovider = \"snapshot\"\nsnapshot_file = \"/etc/fyrr/directory.json\"\n";
        let members = "members = \"30m\"\n";
        let unset = Some("intervals.members: not set");
        let kept = Some("permissions: its connector reads no permissions");
        for (provider, directory, members, expected) in [
            ("sentinel-docs", directory, "", unset),
            ("sentinel-docs", directory, members, None),
            ("sentinel-docs", "", "", None),
            ("incremental-content-only", "", "", kept),
        ] {
            let path = sandbox.input("fyrr.toml", &config_with(&format!(
                "{directory}\n[[sources]]\nid = \"x\"\ntype = \"{provider}\"\npermissions = \"sync\"\n[sources.intervals]\npermissions = \"30m\"\n{members}[sources.scope]\nfixture = \"{}\"\n",
                fixture.display()
            )));
            let output = fyrr(
                &[
                    "--config",
                    &config_arg(&path),
                    "config",
                    "check",
                    "--no-env",
                ],
                false,
            );
            let (_, stderr) = text(&output);
            assert!(output.status.success(), "{stderr}");
            for warning in [unset, kept].into_iter().flatten() {
                assert_eq!(
                    stderr.contains(&format!("warning: sources[0].{warning}")),
                    expected == Some(warning),
                    "{provider} {directory}{members}: {stderr}"
                );
            }
        }
        let sync = "permissions = \"sync\"\nintervals = { permissions = \"1h\", members = \"1h\" }";
        let fixed = "permissions = \"fixed\"\nreaders = [\"grp:x\"]";
        let account = "service_account = {env='KEY'}";
        let token = "access_token = {env='TOKEN'}";
        let group = "group='team@example.org'";
        let team = "group='team@example.org'\nadmin='admin@example.org'";
        let single = "account='ops@example.org'";
        let profiles = "profiles=[{user_id='reader',access_token={env='READER'}}]";
        for (mode, login, scope, valid) in [
            (sync, account, "", false),
            (sync, account, group, false),
            (sync, account, &format!("{single}\nsince_days=7"), false),
            (
                sync,
                account,
                &format!("{single}\nadmin='admin@example.org'"),
                false,
            ),
            (sync, account, &format!("{team}\n{single}"), false),
            (fixed, account, team, false),
            (sync, token, team, false),
            (sync, &format!("{account}\n{profiles}"), team, false),
            (sync, account, team, true),
            (sync, &format!("{account}\n{profiles}"), single, true),
            (fixed, token, single, true),
        ] {
            let path = sandbox.input(
                "fyrr.toml",
                &config_with(&format!(
                    "\n[[sources]]\nid='mail'\ntype='gmail'\n{mode}\n[sources.scope]\nlabel_id='INBOX'\n{scope}\n[sources.settings]\n{login}\n"
                )),
            );
            let config = config_arg(&path);
            let output = fyrr(&["--config", &config, "config", "check", "--no-env"], false);
            let (_, stderr) = text(&output);
            assert_eq!(
                output.status.code(),
                Some(if valid { 0 } else { EXIT_CONFIG }),
                "{mode} {login} {scope}: {stderr}"
            );
        }
        let id = "11111111-1111-4111-8111-111111111111";
        let app = format!("app={{tenant_id='{id}',client_id='{id}',client_secret={{env='KEY'}}}}");
        let mailbox = format!("mailbox_id='{id}'");
        let team = format!("group_id='{id}'");
        let profiles = format!("profiles=[{{user_id='{id}',access_token={{env='READER'}}}}]");
        for (mode, login, scope, valid) in [
            (sync, app.as_str(), team.as_str(), true),
            (sync, &app, &format!("{team}\nsince_days=365"), true),
            (sync, &app, &format!("{team}\nsince_days=366"), false),
            (sync, &app, "group_id='invalid'", false),
            (sync, &app, &format!("{team}\n{mailbox}"), false),
            (fixed, &app, "", false),
            (fixed, &app, &team, false),
            (sync, token, &team, false),
            (sync, &format!("{app}\n{profiles}"), &team, false),
            (
                sync,
                &format!("{app}\napi_endpoint='https://other.example'"),
                &team,
                false,
            ),
            (sync, &app, &mailbox, false),
            (fixed, &app, &mailbox, true),
            (fixed, &app, &format!("{mailbox}\nsince_days=7"), false),
        ] {
            let path = sandbox.input("fyrr.toml", &config_with(&format!(
                "\n[[sources]]\nid='mail'\ntype='outlook'\n{mode}\n[sources.scope]\nfolder_id='inbox'\n{scope}\n[sources.settings]\n{login}\n"
            )));
            let output = fyrr(
                &[
                    "--config",
                    &config_arg(&path),
                    "config",
                    "check",
                    "--no-env",
                ],
                false,
            );
            assert_eq!(
                output.status.code(),
                Some(if valid { 0 } else { EXIT_CONFIG }),
                "{mode} {login} {scope}: {}",
                text(&output).1
            );
        }
        let choice = "settings: set exactly one of access_token or service_account";
        let endpoint = "settings.api_endpoint: use the default API with service_account";
        let subject = "settings.subject: required with service_account";
        for (login, user, error) in [
            ("", "", choice),
            (&format!("{account}\n{token}"), "", choice),
            (
                &format!("{account}\napi_endpoint='https://other.example'"),
                "",
                endpoint,
            ),
            (account, "", subject),
            (account, "subject='member@example.org'", ""),
            (token, "", ""),
        ] {
            let mut sources = String::new();
            for (provider, scope) in [
                ("gmail", "account='ops@example.org', label_id='INBOX'"),
                ("google-calendar", "calendar_id='team@example.org'"),
                ("gcs", "bucket='example', prefix='docs/'"),
                ("google-chat", "space_id='AAAA'"),
            ] {
                sources.push_str(&format!(
                    "\n[[sources]]\nid='{provider}'\ntype='{provider}'\n{fixed}\nscope={{{scope}}}\n[sources.settings]\n{login}\n"
                ));
            }
            sources.push_str(user); // Only Chat needs a subject.
            let path = sandbox.input("fyrr.toml", &config_with(&sources));
            let config = config_arg(&path);
            let output = fyrr(&["--config", &config, "config", "check", "--no-env"], false);
            let (_, stderr) = text(&output);
            if error.is_empty() {
                assert!(output.status.success(), "{stderr}");
            } else {
                assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
                for index in if error == subject { 3..4 } else { 0..4 } {
                    assert!(
                        stderr.contains(&format!("sources[{index}].{error}")),
                        "{stderr}"
                    );
                }
            }
        }
        let check_app = |provider: &str, scope: &str, login: &str, error: &str| {
            let user = match provider {
                "salesforce" => "005000000000001AAA",
                "servicenow" => "11111111111111111111111111111111",
                _ => "alice",
            };
            let field = if provider == "s3" {
                "secret_access_key={env='PERSONAL'},access_key_id"
            } else if provider == "azure-devops" {
                "personal_access_token"
            } else {
                "access_token"
            };
            let path = sandbox.input(
                "fyrr.toml",
                &config_with(&format!(
                    "\n[[sources]]\nid='{provider}'\ntype='{provider}'\n{sync}\nscope.{scope}\n[sources.settings]\n{login}\nprofiles=[{{user_id='{user}',{field}={{env='ALICE'}}}}]\n"
                )),
            );
            let config = config_arg(&path);
            let output = fyrr(&["--config", &config, "config", "check", "--no-env"], false);
            let (_, stderr) = text(&output);
            if error.is_empty() {
                assert!(output.status.success(), "{stderr}");
            } else {
                assert_eq!(output.status.code(), Some(EXIT_CONFIG), "{stderr}");
                assert!(stderr.contains(&format!("sources[0].{error}")), "{stderr}");
            }
        };
        let role = "role={role_arn='arn:aws:iam::123456789012:role/path/read',access_key_id={env='KEY'},secret_access_key={env='SECRET'},external_id={env='ID'}}";
        let keys = "access_key_id={env='KEY'}\nsecret_access_key={env='SECRET'}";
        let choice = "settings: set either role or access_key_id and secret_access_key";
        for (login, error) in [
            ("", choice),
            ("access_key_id={env='KEY'}", choice),
            (&format!("{role}\n{keys}"), choice),
            (&format!("{role}\nsession_token={{env='TOKEN'}}"), choice),
            (
                &format!("{role}\napi_endpoint='https://other.example'"),
                "settings.api_endpoint: use the default AWS endpoint",
            ),
            (
                &role.replace("123456789012", "123"),
                "settings.role.role_arn",
            ),
            (
                &role.replace("'ID'", "'ALICE'"),
                "settings.profiles: use dedicated credentials",
            ),
            (
                &role.replace("'KEY'", "'PERSONAL'"),
                "settings.profiles: use dedicated credentials",
            ),
            (role, ""),
            (&format!("{keys}\nsession_token={{env='TOKEN'}}"), ""),
        ] {
            check_app("s3", "bucket='example'\nscope.prefix='team/'", login, error);
        }
        let app = "app = {client_id='client', client_secret={env='KEY'}, subject_type='enterprise', subject_id='42'}";
        let dropbox =
            "app = {client_id='client', client_secret={env='KEY'}, refresh_token={env='REFRESH'}}";
        let choice = "settings: set exactly one of access_token or app";
        for (login, error) in [
            ("", choice),
            (&format!("{app}\n{token}"), choice),
            (
                &format!("{app}\napi_endpoint='https://other.example'"),
                "settings.api_endpoint: use the default Box endpoint with app",
            ),
            (
                &app.replace("enterprise", "group"),
                "settings.app.subject_type",
            ),
            (&app.replace("42", "0"), "settings.app.subject_id"),
            (app, ""),
            (token, ""),
        ] {
            check_app("box", "folder_id='42'", login, error);
        }
        for (login, error) in [
            ("", choice),
            (&format!("{dropbox}\n{token}"), choice),
            (
                &format!("{dropbox}\napi_endpoint='https://other.example'"),
                "settings.api_endpoint: use the default Dropbox endpoint with app",
            ),
            (
                &format!("{dropbox}\ncontent_endpoint='https://other.example'"),
                "settings.content_endpoint: use the default Dropbox endpoint with app",
            ),
            (
                &dropbox.replace("'client'", "'bad id'"),
                "settings.app.client_id",
            ),
            (
                &dropbox.replace("{env='REFRESH'}", "'inline'"),
                "settings.app.refresh_token",
            ),
            (dropbox, ""),
            (token, ""),
        ] {
            check_app("dropbox", "folder_path='/Docs'", login, error);
        }
        let zoom = "app = {account_id='account', client_id='client', client_secret={env='KEY'}}";
        for (login, error) in [
            ("", choice),
            (&format!("{zoom}\n{token}"), choice),
            (
                &format!("{zoom}\napi_endpoint='https://other.example'"),
                "settings.api_endpoint: use the default Zoom endpoint with app",
            ),
            (&zoom.replace("account_id='account', ", ""), "settings.app"),
            (
                &zoom.replace("'account'", "'bad id'"),
                "settings.app.account_id",
            ),
            (
                &zoom.replace("'client'", "'bad:id'"),
                "settings.app.client_id",
            ),
            (
                &zoom.replace("{env='KEY'}", "'inline'"),
                "settings.app.client_secret",
            ),
            (zoom, ""),
            (token, ""),
        ] {
            check_app(
                "zoom",
                "host_id='host1'\nscope.from_date='2026-03-01'\nscope.to_date='2026-03-10'",
                login,
                error,
            );
        }
        let azure = "app = {tenant_id='11111111-1111-4111-8111-111111111111', client_id='22222222-2222-4222-8222-222222222222', client_secret={env='KEY'}}";
        let account = "https://example.blob.core.windows.net";
        let custom = "https://example.blob.core.windows.net.other.test";
        for (origin, login, error) in [
            (account, "", choice),
            (account, &format!("{azure}\n{token}"), choice),
            (
                custom,
                azure,
                "settings.api_endpoint: use an Azure Blob account endpoint with app",
            ),
            (
                account,
                &azure.replace("11111111-", ""),
                "settings.app.tenant_id",
            ),
            (
                account,
                &azure.replace("22222222-", ""),
                "settings.app.client_id",
            ),
            (
                account,
                &azure.replace("{env='KEY'}", "'inline'"),
                "settings.app.client_secret",
            ),
            (
                account,
                &azure.replace(", client_secret={env='KEY'}", ""),
                "settings.app",
            ),
            (account, azure, ""),
            ("https://example.z50.blob.storage.azure.net", azure, ""),
            (custom, token, ""),
        ] {
            check_app(
                "azure-blob",
                "container='docs'\nscope.prefix='team/'",
                &format!("api_endpoint='{origin}'\n{login}"),
                error,
            );
        }
        let app = "app = {client_id='client', client_secret={env='KEY'}}";
        for (provider, scope, domain, alternate, wrong_host, wrong) in [
            (
                "salesforce",
                "object_name='Account'\nscope.record_ids=['001000000000000AAA']\nscope.fields=['Name']",
                "https://example.my.salesforce.com",
                "https://example--dev.sandbox.my.salesforce.com",
                "https://login.salesforce.com",
                "settings.api_endpoint: use a Salesforce My Domain endpoint with app",
            ),
            (
                "servicenow",
                "knowledge_base_id='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'",
                "https://example.service-now.com",
                "https://example-dev.service-now.com",
                "https://extra.example.service-now.com",
                "settings.api_endpoint: use a ServiceNow instance endpoint with app",
            ),
        ] {
            for (origin, login, error) in [
                (domain, "", choice),
                (domain, &format!("{app}\n{token}"), choice),
                (custom, app, wrong),
                (&format!("{domain}.other.test"), app, wrong),
                (&format!("{domain}:443"), app, wrong),
                (wrong_host, app, wrong),
                (
                    domain,
                    &app.replace("'client'", "'bad id'"),
                    "settings.app.client_id",
                ),
                (
                    domain,
                    &app.replace("{env='KEY'}", "'inline'"),
                    "settings.app.client_secret",
                ),
                (
                    domain,
                    &app.replace(", client_secret={env='KEY'}", ""),
                    "settings.app",
                ),
                (
                    domain,
                    &app.replace("KEY", "ALICE"),
                    "settings.profiles: use a dedicated token",
                ),
                (domain, app, ""),
                (alternate, app, ""),
                (custom, token, ""),
            ] {
                check_app(
                    provider,
                    scope,
                    &format!("api_endpoint='{origin}'\n{login}"),
                    error,
                );
            }
        }
        let pat = "personal_access_token={env='PAT'}";
        let choice = "settings: set exactly one of personal_access_token or app";
        for (login, error) in [
            ("", choice),
            (&format!("{azure}\n{pat}"), choice),
            (
                &format!("{azure}\napi_endpoint='{custom}'"),
                "settings.api_endpoint: use the default Azure DevOps endpoint with app",
            ),
            (&azure.replace("11111111-", ""), "settings.app.tenant_id"),
            (&azure.replace("22222222-", ""), "settings.app.client_id"),
            (
                &azure.replace("{env='KEY'}", "'inline'"),
                "settings.app.client_secret",
            ),
            (
                &azure.replace(", client_secret={env='KEY'}", ""),
                "settings.app",
            ),
            (azure, ""),
            (&format!("{pat}\napi_endpoint='{custom}'"), ""),
        ] {
            check_app(
                "azure-devops",
                "organization='fyrr'\nscope.project='Ops team'\nscope.work_item_ids=[42]",
                login,
                error,
            );
        }
        let graph = r#"type = "onedrive"
[sources.settings.app]
tenant_id = "11111111-1111-4111-8111-111111111111"
client_id = "22222222-2222-4222-8222-222222222222"
client_secret = { env = "FYRR_GRAPH_SECRET" }
[sources.scope]
drive_id = "docs"
folder_id = "guides""#;
        for (mode, valid) in [(fixed, true), (sync, false)] {
            let path = sandbox.input(
                "fyrr.toml",
                &config_with(&format!("\n[[sources]]\nid = \"x\"\n{mode}\n{graph}\n")),
            );
            let config = config_arg(&path);
            let output = fyrr(&["--config", &config, "config", "check", "--no-env"], false);
            let (_, stderr) = text(&output);
            assert_eq!(output.status.success(), valid, "{stderr}");
            if !valid {
                assert!(
                    stderr.contains("settings.app: works only with permissions = \"fixed\""),
                    "{stderr}"
                );
            }
        }
        // A public connector gives one account, which a directory links to one person: it
        // says so to people who sign in, unless the source is `fixed` or reads as people.
        let oidc = "[identity.oidc]\nissuer = \"https://sso.example\"\naudience = \"fyrr\"\njwks_url = \"https://sso.example/certs\"\n";
        let drive = r#"type = "google-drive"
[sources.settings]
service_account = { env = "KEY" }"#;
        let web = "type = \"web\"\nsettings = { api_endpoint = \"https://example.com\" }\nscope = { paths = [\"/\"] }";
        let articles = format!("{zendesk} }}\nscope = {{ locale = \"en-us\", section_ids = [1] }}");
        let tickets = format!("{support}\nscope.ticket_ids = [1]");
        for (oidc, mode, provider, expected) in [
            (oidc, sync, web, true),
            (oidc, sync, &articles, true),
            (oidc, sync, &tickets, false),
            (oidc, fixed, &export, false),
            (oidc, fixed, web, false),
            ("", sync, web, false),
            ("", fixed, drive, false),
        ] {
            let path = sandbox.input(
                "fyrr.toml",
                &config_with(&format!(
                    "{oidc}\n[[sources]]\nid = \"x\"\n{mode}\n{provider}\n"
                )),
            );
            let config = config_arg(&path);
            let output = fyrr(&["--config", &config, "config", "check", "--no-env"], false);
            let (_, stderr) = text(&output);
            assert!(output.status.success(), "{stderr}");
            let warning = "warning: sources[0].permissions: people who sign in cannot share its only account, \"usr:public:x\"";
            assert_eq!(
                stderr.contains(warning),
                expected,
                "{mode} {provider}: {stderr}"
            );
        }
        // A path that is a symlink stays valid; the warning says where it leads.
        let target = sandbox.output().join("žluťoučký docs");
        std::fs::create_dir(&target).unwrap();
        let link = sandbox.output().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let local = format!(
            "\n[[sources]]\nid = \"x\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n[sources.scope]\npaths = [\"{}\", \"{}/\"]\n",
            target.display(),
            link.display()
        );
        let path = sandbox.input("fyrr.toml", &config_with(&local));
        let output = fyrr(
            &[
                "--config",
                &config_arg(&path),
                "config",
                "check",
                "--no-env",
            ],
            false,
        );
        let (_, stderr) = text(&output);
        assert!(output.status.success(), "{stderr}");
        let warning = format!(
            "warning: sources[0].scope.paths[1]: is a symlink: the source reads {:?}\n",
            target.canonicalize().unwrap()
        );
        assert!(stderr.contains(&warning), "{stderr}");
        assert_eq!(stderr.matches("is a symlink").count(), 1, "{stderr}");
    }

    #[test]
    fn dry_run_validates_each_source_in_its_own_worker() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("cli-dry-run");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let mut config = format!(
            "\n[[sources]]\nid = \"docs\"\ntype = \"sentinel-docs\"\n[sources.intervals]\npermissions = \"30m\"\nmembers = \"30m\"\n[sources.scope]\nfixture = \"{}\"\n",
            fixture.display()
        );
        for mode in ["abort", "hang", "print"] {
            config.push_str(&source(
                mode,
                "sentinel-failing",
                &fixture,
                &format!("mode = \"{mode}\""),
            ));
        }
        let path = sandbox.input("fyrr.toml", &config_with(&config));
        let path = config_arg(&path);
        let started = std::time::Instant::now();
        let output = fyrr(
            &[
                "--config",
                &path,
                "writer",
                "sync",
                "--dry-run",
                "--timeout",
                "20s",
                "--jobs",
                "4",
            ],
            false,
        );
        let (stdout, stderr) = text(&output);
        assert_eq!(
            output.status.code(),
            Some(1),
            "partial failure: {stdout}{stderr}"
        );
        // A worker that aborts outlived 5 s under a loaded host: the hang alone waits it out.
        assert!(
            started.elapsed() < std::time::Duration::from_secs(60),
            "the hang was not killed"
        );
        for line in [
            "source docs (provider sentinel-docs 1.0.0): ok",
            "  content      batches=1 upserts=1 deletes=0 sections=2",
            "  permissions  batches=1 documents=1 container_grants=0",
            "  members      batches=1 users=1 groups=1",
            "  reconcile    batches=1 root_ids=1 complete=true",
            "source abort (provider sentinel-failing 1.0.0): FAILED",
            "  error: the provider failed",
            "source hang (provider sentinel-failing 1.0.0): FAILED",
            "  error: the worker timed out and its process group was killed",
            "source print (provider sentinel-failing 1.0.0): ok",
            "dry run: 2 source(s) passed, 2 failed",
        ] {
            assert!(stdout.contains(line), "{line} missing:\n{stdout}");
        }
        assert!(
            !stderr.contains("provider stdout line"),
            "provider stdout must be suppressed: {stderr}"
        );
        // One metadata worker and one source worker at a time: the same report.
        let one = fyrr(
            &[
                "--config",
                &path,
                "writer",
                "sync",
                "--dry-run",
                "--timeout",
                "20s",
                "--jobs",
                "1",
            ],
            false,
        );
        assert_eq!(one.status.code(), output.status.code());
        assert_eq!(text(&one).0, stdout);

        let output = fyrr(
            &[
                "--config",
                &path,
                "writer",
                "sync",
                "--dry-run",
                "docs",
                "--kind",
                "reconcile",
            ],
            false,
        );
        let (stdout, _) = text(&output);
        assert!(output.status.success(), "{stdout}");
        assert!(
            stdout.contains("  reconcile    batches=1") && !stdout.contains("  content "),
            "{stdout}"
        );

        let output = fyrr(
            &[
                "--config",
                &path,
                "writer",
                "sync",
                "--dry-run",
                "no-such-source",
            ],
            false,
        );
        assert_eq!(output.status.code(), Some(2));
        let output = fyrr(&["--config", &path, "writer", "sync", "docs"], false);
        let (stdout, stderr) = text(&output);
        assert_eq!(output.status.code(), Some(1), "{stdout}{stderr}");
        let report: serde_json::Value = serde_json::from_str(&stdout).expect("worker error report");
        assert_eq!(report["error"], "storage_unavailable");
        assert_eq!(report["paid_calls"], 0);
    }

    /// Whether a process still runs; a zombie that nobody has reaped yet does not.
    fn running(pid: &str) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(')')
                    .map(|(_, rest)| rest.trim_start().starts_with(['Z', 'X']))
            })
            .is_some_and(|dead| !dead)
    }

    /// A provider that hangs, exhausts its memory, closes the connection to
    /// the worker by dying, aborts, exits or raises ends in a closed diagnostic
    /// and leaves no process behind, whichever process the failure was in.
    #[test]
    fn failing_providers_end_in_closed_diagnostics_and_leave_no_process() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("cli-isolation");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let pids = fixture.with_file_name("pids");
        std::fs::create_dir_all(&pids).unwrap();
        let modes = [
            (
                "hang",
                "the worker timed out and its process group was killed",
            ),
            ("memory", "the provider failed"),
            ("die", "the provider failed"),
            ("abort", "the provider failed"),
            ("exit", "the provider failed"),
            ("raise", "the provider failed\n"),
            (
                "raise-code",
                "the provider failed: github_rate_wait_budget\n",
            ),
        ];
        let mut config = String::new();
        for (mode, _) in modes {
            config.push_str(&source(
                mode,
                "sentinel-failing",
                &fixture,
                &format!("mode = \"{mode}\""),
            ));
        }
        let path = sandbox.input("fyrr.toml", &config_with(&config));
        let started = std::time::Instant::now();
        let output = common::fyrr()
            .args(["--config", &config_arg(&path)])
            .args([
                "writer",
                "sync",
                "--dry-run",
                "--timeout",
                "10s",
                "--jobs",
                "6",
            ])
            .output()
            .unwrap();
        let (stdout, stderr) = text(&output);
        assert_eq!(output.status.code(), Some(1), "{stdout}{stderr}");
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        for (mode, error) in modes {
            let section = stdout
                .split("source ")
                .find(|section| section.starts_with(&format!("{mode} (")))
                .unwrap_or_else(|| panic!("{mode} missing:\n{stdout}"));
            assert!(
                section.contains("FAILED") && section.contains(&format!("error: {error}")),
                "{mode}:\n{section}"
            );
            let pid = std::fs::read_to_string(pids.join(format!("{mode}.pid")))
                .unwrap_or_else(|_| panic!("{mode}: the provider never ran"));
            assert!(
                !running(&pid),
                "{mode}: provider process {pid} outlived the command"
            );
        }
        assert!(
            pids.join("memory.limited").exists(),
            "the memory limit did not reach the provider process"
        );
        // Nothing the providers raised or printed reaches the output.
        for private in [
            "cannot parse document",
            "giving up on",
            "provider stdout line",
        ] {
            assert!(
                !stdout.contains(private) && !stderr.contains(private),
                "{private}"
            );
        }
    }

    /// Without a Python the commands that run providers stop with one message
    /// that names the fix; every other command works; an interpreter in the
    /// current directory (a relative `PATH` entry) is never run.
    #[test]
    fn commands_without_python_name_the_fix_and_the_others_run() {
        use std::os::unix::fs::PermissionsExt;
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("cli-no-python");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let with_source = sandbox.input(
            "with-source.toml",
            &config_with(&source("docs", "sentinel-docs", &fixture, "")),
        );
        let without = sandbox.input("without.toml", &config_with(""));
        let cwd = sandbox.output().join("cwd");
        let planted = cwd.join("python3");
        let marker = cwd.join("planted-python-ran");
        std::fs::write(
            &planted,
            format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&planted, std::fs::Permissions::from_mode(0o755)).unwrap();
        let run = |config: &Path, args: &[&str], path: &str| {
            let mut command = common::fyrr();
            command
                .env_remove("VIRTUAL_ENV")
                .env("PATH", path)
                .current_dir(&cwd)
                .arg("--config")
                .arg(config)
                .args(args);
            command.output().unwrap()
        };
        for path in ["/nonexistent", ".", ":"] {
            for args in [
                &["config", "check", "--no-env"][..],
                &["config", "schema"],
                &["writer", "providers"],
                &["writer", "sync", "--dry-run"],
            ] {
                let output = run(&with_source, args, path);
                let (stdout, stderr) = text(&output);
                assert_eq!(output.status.code(), Some(1), "{args:?} {stdout}{stderr}");
                assert!(
                    stderr.contains("fyrr-connectors wheel") && stderr.contains("VIRTUAL_ENV"),
                    "{args:?}: {stderr}"
                );
                // The index's `fyrr-connectors` is for the embedded interpreter: no
                // command installs the SDK from there.
                assert!(!stderr.contains("pip install fyrr-connectors"), "{stderr}");
            }
            // Without sources nothing needs Python.
            let output = run(&without, &["config", "check", "--no-env"], path);
            assert!(output.status.success(), "{}", text(&output).1);
            let output = run(&without, &["writer", "sync", "--dry-run"], path);
            assert!(output.status.success(), "{}", text(&output).1);
        }
        let output = run(&without, &["--version"], "/nonexistent");
        assert!(text(&output).0.contains("fyrr"), "{:?}", text(&output));
        assert!(
            !marker.exists(),
            "an interpreter from the current directory ran"
        );
        // A set but unusable VIRTUAL_ENV is named, and is not replaced by another Python.
        let mut command = common::fyrr();
        command
            .env("VIRTUAL_ENV", sandbox.output().join("no-such-env"))
            .arg("--config")
            .arg(&with_source)
            .args(["writer", "providers"]);
        let output = command.output().unwrap();
        let (_, stderr) = text(&output);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("no-such-env") && stderr.contains("VIRTUAL_ENV"),
            "{stderr}"
        );
    }

    /// A `bin/python` for a fake virtual environment: `body` is a shell script.
    fn fake_python(sandbox: &Sandbox, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let venv = sandbox.output().join(name);
        std::fs::create_dir_all(venv.join("bin")).unwrap();
        let python = venv.join("bin/python");
        std::fs::write(&python, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
        venv
    }

    /// A `fyrr` with `VIRTUAL_ENV` set to `venv`.
    fn fyrr_in(venv: &Path, config: &Path, args: &[&str]) -> (Output, String) {
        let mut command = common::fyrr();
        command
            .env("VIRTUAL_ENV", venv)
            .arg("--config")
            .arg(config)
            .args(args);
        let output = command.output().unwrap();
        let (_, stderr) = text(&output);
        (output, stderr)
    }

    /// The first Python runs in a supervised discovery worker, never in the
    /// process that prints: the interpreter's parent is a `__worker`, under
    /// the worker's memory limit and in its process group; and a host that
    /// cannot start comes back to the CLI as one closed, specific message.
    #[test]
    fn python_runs_only_under_a_worker_and_a_host_that_cannot_start_is_named() {
        let sandbox = Sandbox::new("cli-host-start");
        let with_source = {
            let mut sentinels = Sentinels::new();
            let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
            sandbox.input(
                "with-source.toml",
                &config_with(&source("docs", "sentinel-docs", &fixture, "")),
            )
        };
        let real = common::repo().join("connectors/.venv/bin/python");
        let marker = sandbox.output().join("started-by");
        let probe = fake_python(
            &sandbox,
            "probe",
            &format!(
                "tr '\\0' ' ' < /proc/$PPID/cmdline > '{m}'\necho >> '{m}'\nps -o pgid= -p $PPID >> '{m}'\nps -o pgid= -p $$ >> '{m}'\nulimit -d >> '{m}'\nexit 1",
                m = marker.display()
            ),
        );
        let (output, stderr) = fyrr_in(&probe, &with_source, &["writer", "providers"]);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("failed to start"), "{stderr}");
        let seen = std::fs::read_to_string(&marker).unwrap();
        let mut lines = seen.lines();
        let parent = lines.next().unwrap();
        assert!(
            parent.contains("writer __worker discover"),
            "the interpreter was started by: {parent}"
        );
        let (worker_group, host_group) =
            (lines.next().unwrap().trim(), lines.next().unwrap().trim());
        assert_eq!(worker_group, host_group, "same process group as its worker");
        assert_eq!(
            lines.next().unwrap(),
            "2097152",
            "the worker's memory limit"
        );
        // An SDK older than the host protocol (it has `runtime`, not `host`),
        // and an environment without the SDK or its pyarrow.
        for (name, files, expected) in [
            (
                "old-sdk",
                &[("runtime.py", "")][..],
                "does not match this fyrr",
            ),
            (
                "no-sdk",
                &[("runtime.py", "import no_such_module_anywhere")][..],
                "cannot be imported",
            ),
        ] {
            let shim = sandbox.output().join(format!("{name}-site"));
            std::fs::create_dir_all(shim.join("fyrr_connectors")).unwrap();
            std::fs::write(shim.join("fyrr_connectors/__init__.py"), "").unwrap();
            for (file, source) in files {
                std::fs::write(shim.join("fyrr_connectors").join(file), source).unwrap();
            }
            let venv = fake_python(
                &sandbox,
                name,
                &format!(
                    "PYTHONPATH='{}' exec '{}' \"$@\"",
                    shim.display(),
                    real.display()
                ),
            );
            for args in [
                &["writer", "providers"][..],
                &["config", "check", "--no-env"],
                &["writer", "sync", "--dry-run"],
            ] {
                let (output, stderr) = fyrr_in(&venv, &with_source, args);
                assert_eq!(output.status.code(), Some(1), "{name} {args:?}: {stderr}");
                assert!(stderr.contains(expected), "{name} {args:?}: {stderr}");
                assert!(
                    stderr.contains("fyrr-connectors wheel") && stderr.contains("VIRTUAL_ENV"),
                    "{name} {args:?}: {stderr}"
                );
                assert!(!stderr.contains("pip install fyrr-connectors"), "{stderr}");
                assert!(!stderr.contains("the worker failed"), "{stderr}");
            }
        }
    }

    /// A provider's environment is exactly the allow-listed variables the
    /// writer has and those its own source references: never the deployment's
    /// keys, storage credentials, another source's references, the worker's
    /// own variables or anything else. A discovery or metadata host has no
    /// source, so it gets the allow-listed ones alone.
    #[test]
    fn a_provider_sees_only_the_allow_list_and_its_sources_references() {
        let sandbox = Sandbox::new("cli-provider-environment");
        let fixtures = ["a", "b", "c"].map(|id| sandbox.input(&format!("{id}.json"), "{}"));
        let hosts = sandbox.output().join("hosts");
        std::fs::create_dir_all(&hosts).unwrap();
        // Site code that every host runs at start-up, before the SDK: it
        // records the names in its environment as `<job>-<source>-<pid>`.
        let module = sandbox.input(
            "sitecustomize.py",
            &format!(
                "import os\nfrom pathlib import Path\n\
                 a = Path(f'/proc/{{os.getppid()}}/cmdline').read_bytes().split(b'\\0')\n\
                 if b'__worker' in a:\n    \
                 job = a[a.index(b'__worker') + 1].decode()\n    \
                 source = a[a.index(b'--source') + 1].decode() if b'--source' in a else ''\n    \
                 Path({:?}, f'{{job}}-{{source}}-{{os.getpid()}}')\
                 .write_text('\\n'.join(sorted(os.environ)))\n",
                hosts.display().to_string()
            ),
        );
        let mut sources = String::new();
        // `c` references a variable of the worker's own, which no host gets.
        for (fixture, reference) in
            fixtures
                .iter()
                .zip(["SOURCE_A_TOKEN", "SOURCE_B_TOKEN", "FYRR_WORKER_MEMORY"])
        {
            let id = fixture.file_stem().unwrap().to_str().unwrap();
            let access = format!("access = {{ env = \"{reference}\" }}");
            sources.push_str(&source(id, "sentinel-secret", fixture, &access));
        }
        let config = sandbox.input("fyrr.toml", &config_with(&sources));
        let python_path = format!(
            "{}:{}",
            common::test_providers().display(),
            module.parent().unwrap().display()
        );
        let venv = common::repo().join("connectors/.venv");
        let allowed = [
            ("PATH", std::env::var("PATH").unwrap()),
            ("HOME", sandbox.output().display().to_string()),
            ("LANG", "C.UTF-8".to_owned()),
            ("LC_MESSAGES", "C.UTF-8".to_owned()),
            ("TZ", "UTC".to_owned()),
            ("TMPDIR", std::env::temp_dir().display().to_string()),
            ("VIRTUAL_ENV", venv.display().to_string()),
            ("PYTHONPATH", python_path),
            ("PYTHONDONTWRITEBYTECODE", "1".to_owned()),
            ("LD_LIBRARY_PATH", "/nonexistent".to_owned()),
            ("HTTPS_PROXY", "http://127.0.0.1:9".to_owned()),
            ("no_proxy", "*".to_owned()),
            ("SSL_CERT_FILE", "/nonexistent/ca.pem".to_owned()),
            ("REQUESTS_CA_BUNDLE", "/nonexistent/ca.pem".to_owned()),
        ];
        let output = common::fyrr()
            .env_clear()
            .envs(allowed.iter().map(|(name, value)| (name, value)))
            .env("FYRR_IDENTITY_KEY", common::SANDBOX_IDENTITY_KEY)
            .env("FYRR_ENCRYPTION_KEY", common::SANDBOX_ENCRYPTION_KEY)
            .env("AWS_SECRET_ACCESS_KEY", "storage")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("UNRELATED_VARIABLE", "unrelated")
            .env("SOURCE_A_TOKEN", "a")
            .env("SOURCE_B_TOKEN", "b")
            .args(["--config", &config_arg(&config)])
            .args(["writer", "sync", "--dry-run"])
            .output()
            .unwrap();
        let (stdout, stderr) = text(&output);
        // `c` fails: its reference does not reach its provider.
        assert_eq!(output.status.code(), Some(1), "{stdout}{stderr}");
        let names = |path: &Path| -> std::collections::BTreeSet<String> {
            let text = std::fs::read_to_string(path).unwrap();
            text.lines().map(str::to_owned).collect()
        };
        let expected = |reference: Option<&str>| -> std::collections::BTreeSet<String> {
            let mut names: std::collections::BTreeSet<String> =
                allowed.iter().map(|(name, _)| (*name).to_owned()).collect();
            names.extend(reference.map(str::to_owned));
            names
        };
        for (fixture, reference) in
            fixtures
                .iter()
                .zip([Some("SOURCE_A_TOKEN"), Some("SOURCE_B_TOKEN"), None])
        {
            let content = names(&fixture.with_extension("environ"));
            assert_eq!(content, expected(reference), "{}", fixture.display());
        }
        // Every host as it started: the listing (`discover`) and metadata
        // workers' with the list alone, each source's with its own reference.
        let mut records = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(&hosts).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap().to_owned();
            let [job, source, _pid] = name.splitn(3, '-').collect::<Vec<_>>()[..] else {
                panic!("{name}");
            };
            let reference = match (job, source) {
                ("sync", "a") => Some("SOURCE_A_TOKEN"),
                ("sync", "b") => Some("SOURCE_B_TOKEN"),
                ("sync", "c") | ("discover" | "metadata", "") => None,
                _ => panic!("{name}"),
            };
            assert_eq!(names(&path), expected(reference), "{name}");
            records.insert(format!("{job}-{source}"));
        }
        for record in ["discover-", "metadata-", "sync-a", "sync-b", "sync-c"] {
            assert!(records.contains(record), "{record} missing: {records:?}");
        }
    }

    /// A dry run keeps one memory-limited Python process alive at a time per
    /// worker: the discovery host ends before the first kind starts its own.
    #[test]
    fn a_dry_run_keeps_one_host_alive_at_a_time() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("cli-one-host");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&format!(
                "\n[[sources]]\nid = \"docs\"\ntype = \"sentinel-docs\"\n[sources.intervals]\npermissions = \"30m\"\nmembers = \"30m\"\n[sources.scope]\nfixture = \"{}\"\n",
                fixture.display()
            )),
        );
        let log = sandbox.output().join("hosts.log");
        let real = common::repo().join("connectors/.venv/bin/python");
        let venv = fake_python(
            &sandbox,
            "logged",
            &format!(
                "echo start >> '{log}'\n'{real}' \"$@\"\nstatus=$?\necho end >> '{log}'\nexit $status",
                log = log.display(),
                real = real.display()
            ),
        );
        let (output, stderr) = fyrr_in(&venv, &config, &["writer", "sync", "--dry-run"]);
        let stdout = text(&output).0;
        assert!(output.status.success(), "{stdout}{stderr}");
        let lines: Vec<_> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        // Discovery hosts, the source's discovery and its four kinds: each one
        // ends before the next starts.
        assert!(lines.len() >= 2 * 5, "{lines:?}");
        for pair in lines.chunks(2) {
            assert_eq!(pair, ["start", "end"], "{lines:?}");
        }
    }

    /// `fyrr` run by an invoker that leaves a descriptor (9) open on `planted`,
    /// as a shell or a service manager may. The number can be reused by the
    /// host's own descriptors, so tests look for the file, not the number.
    fn run_with_planted_descriptor(
        base: &std::process::Command,
        planted: &Path,
        args: &[&OsStr],
    ) -> Output {
        let mut command = std::process::Command::new("sh");
        for (name, value) in base.get_envs() {
            match value {
                Some(value) => command.env(name, value),
                None => command.env_remove(name),
            };
        }
        command
            .args(["-c", "exec 9<\"$1\"; shift; exec \"$0\" \"$@\""])
            .arg(common::binary())
            .arg(planted)
            .args(args)
            .output()
            .unwrap()
    }

    /// What the provider host holds: stdio on /dev/null and its one socket,
    /// which is close-on-exec, so neither the provider nor a process it starts
    /// holds a descriptor of the worker's parent or the protocol socket, and a
    /// process it forks does not hold the socket either.
    #[test]
    fn a_provider_and_its_children_hold_no_descriptor_but_stdio_and_the_host_socket() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("cli-descriptors");
        let report = sandbox.output().join("descriptors.json");
        let mut fixture: serde_json::Value =
            serde_json::from_str(&provider_fixture(&mut sentinels)).unwrap();
        fixture["fd_report"] = serde_json::json!(report);
        let fixture = sandbox.input("docs.json", &fixture.to_string());
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&source(
                "review",
                "sentinel-review",
                &fixture,
                "mode = \"fds\"",
            )),
        );
        let planted = sandbox.input("planted", "planted");
        let output = run_with_planted_descriptor(
            &common::fyrr(),
            &planted,
            &[
                OsStr::new("--config"),
                config.as_os_str(),
                OsStr::new("writer"),
                OsStr::new("sync"),
                OsStr::new("--dry-run"),
            ],
        );
        let (stdout, stderr) = text(&output);
        assert!(output.status.success(), "{stdout}{stderr}");
        let report: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
        let held: Vec<(u64, String, bool)> = report["provider"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                (
                    entry["fd"].as_u64().unwrap(),
                    entry["target"].as_str().unwrap().to_owned(),
                    entry["cloexec"].as_bool().unwrap(),
                )
            })
            .collect();
        let numbers: std::collections::BTreeSet<u64> = held.iter().map(|(fd, ..)| *fd).collect();
        let sockets: Vec<_> = held
            .iter()
            .filter(|(_, target, _)| target.starts_with("socket:"))
            .collect();
        assert_eq!(sockets.len(), 1, "{held:?}");
        assert!(sockets[0].2, "the socket must be close-on-exec: {held:?}");
        assert_eq!(
            numbers,
            [0, 1, 2, sockets[0].0].into_iter().collect(),
            "a descriptor the invoker left open leaked in: {held:?}"
        );
        let planted = planted.canonicalize().unwrap().display().to_string();
        let leaked = |rows: &[Vec<serde_json::Value>]| {
            rows.iter()
                .any(|row| row[1].as_str() == Some(planted.as_str()))
        };
        for table in ["provider", "forked", "child"] {
            let rows: Vec<Vec<serde_json::Value>> = report[table]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    if entry.is_array() {
                        entry.as_array().unwrap().clone()
                    } else {
                        vec![entry["fd"].clone(), entry["target"].clone()]
                    }
                })
                .collect();
            assert!(
                !leaked(&rows),
                "the planted file reached the {table}: {report}"
            );
        }
        for (fd, target, _) in &held {
            if *fd < 3 {
                assert_eq!(target, "/dev/null", "{held:?}");
            }
        }
        // A process the provider forks has closed the socket: only stdio is left.
        let forked: Vec<(u64, &str)> = report["forked"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                (
                    entry["fd"].as_u64().unwrap(),
                    entry["target"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            forked.iter().map(|(fd, _)| *fd).collect::<Vec<_>>(),
            [0, 1, 2],
            "the forked process holds a descriptor beyond stdio: {forked:?}"
        );
        // A child the provider starts with close_fds=False holds no socket.
        for entry in report["child"].as_array().unwrap() {
            assert!(
                !entry[1].as_str().unwrap().starts_with("socket:"),
                "the child inherited the protocol socket: {report}"
            );
        }
        // The worker's own variables never reach the host.
        assert_eq!(report["inherited_internal"], false);
    }

    /// Site code runs only after the descriptors are settled: a `.pth` file in
    /// the environment finds stdin on /dev/null, the protocol socket moved to a
    /// descriptor no child inherits, and nothing the invoker left open. The
    /// environment is a venv whose site-packages holds the probe, and a `.pth`
    /// that adds the connectors venv's site-packages (editable install included).
    #[test]
    fn a_pth_file_runs_after_the_socket_is_detached_and_inherited_descriptors_are_closed() {
        let sandbox = Sandbox::new("cli-pth");
        let real = common::repo().join("connectors/.venv");
        let python_dir = std::fs::read_dir(real.join("lib"))
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name())
            .find(|name| name.to_string_lossy().starts_with("python3"))
            .expect("the connectors venv has a lib/python3.x");
        let venv = sandbox.output().join("pth-venv");
        let site = venv.join("lib").join(&python_dir).join("site-packages");
        std::fs::create_dir_all(&site).unwrap();
        std::fs::create_dir_all(venv.join("bin")).unwrap();
        std::os::unix::fs::symlink(real.join("bin/python"), venv.join("bin/python")).unwrap();
        std::fs::copy(real.join("pyvenv.cfg"), venv.join("pyvenv.cfg")).unwrap();
        std::fs::write(
            site.join("a-sdk.pth"),
            format!(
                "import site; site.addsitedir('{}')\n",
                real.join("lib")
                    .join(&python_dir)
                    .join("site-packages")
                    .display()
            ),
        )
        .unwrap();
        let marker = sandbox.output().join("pth.jsonl");
        // Site code that forks: the child must not hold the protocol socket,
        // although the host's own fork hook is installed after this runs.
        let forked_marker = sandbox.output().join("pth-forked.jsonl");
        std::fs::write(
            site.join("forkprobe.py"),
            format!(
                "import json, os\n\
                 pid = os.fork()\n\
                 if pid == 0:\n\
                 \x20   d = '/proc/self/fd/'\n\
                 \x20   rows = [[int(n), os.readlink(d + n)] for n in os.listdir(d) \
                 if os.path.lexists(d + n)]\n\
                 \x20   open('{}', 'a').write(json.dumps(rows) + chr(10))\n\
                 \x20   os._exit(0)\n\
                 os.waitpid(pid, 0)\n",
                forked_marker.display()
            ),
        )
        .unwrap();
        std::fs::write(site.join("forkprobe.pth"), "import forkprobe\n").unwrap();
        std::fs::write(
            site.join("probe.pth"),
            format!(
                "import json, os; d = '/proc/self/fd/'; rows = [[int(n), os.readlink(d + n), \
                 bool(int(open('/proc/self/fdinfo/' + n).read().split('flags:')[1].split()[0], \
                 8) & os.O_CLOEXEC)] for n in os.listdir(d) if os.path.lexists(d + n)]; \
                 open('{}', 'a').write(json.dumps(rows) + chr(10))\n",
                marker.display()
            ),
        )
        .unwrap();
        let mut base = common::fyrr();
        base.env("VIRTUAL_ENV", &venv);
        let planted = sandbox.input("planted", "planted");
        let output = run_with_planted_descriptor(
            &base,
            &planted,
            &[OsStr::new("writer"), OsStr::new("providers")],
        );
        let planted = planted.canonicalize().unwrap().display().to_string();
        let (stdout, stderr) = text(&output);
        assert!(stdout.contains("local-files"), "{stdout}{stderr}");
        let runs: Vec<Vec<(u64, String, bool)>> = std::fs::read_to_string(&marker)
            .expect("the .pth file ran")
            .lines()
            .map(|line| serde_json::from_str::<Vec<(u64, String, bool)>>(line).unwrap())
            .collect();
        assert!(!runs.is_empty());
        for held in runs {
            let stdin = held.iter().find(|(fd, ..)| *fd == 0).unwrap();
            assert_eq!(stdin.1, "/dev/null", "stdin is still the socket: {held:?}");
            for (fd, target, cloexec) in &held {
                assert_ne!(
                    *target, planted,
                    "the invoker's descriptor reached site code: {held:?}"
                );
                assert!(
                    *fd < 3 || *cloexec,
                    "site code holds an inheritable descriptor ({fd} {target}): {held:?}"
                );
            }
            // The protocol socket is there, and only as a descriptor no child inherits.
            let sockets: Vec<_> = held
                .iter()
                .filter(|(_, target, _)| target.starts_with("socket:"))
                .collect();
            assert_eq!(sockets.len(), 1, "{held:?}");
            assert!(sockets[0].0 > 2 && sockets[0].2, "{held:?}");
        }
        let forked: Vec<Vec<(u64, String)>> = std::fs::read_to_string(&forked_marker)
            .expect("the forking .pth file ran its child")
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(!forked.is_empty());
        for held in forked {
            assert!(
                held.iter()
                    .all(|(_, target)| !target.starts_with("socket:")),
                "a process forked by site code holds the protocol socket: {held:?}"
            );
        }
    }

    #[test]
    fn fixed_connections_make_no_permission_or_member_reads() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("cli-fixed");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let path = sandbox.input(
            "fyrr.toml",
            &config_with(&source("docs", "sentinel-docs", &fixture, "")),
        );
        let output = fyrr(
            &[
                "--config",
                &config_arg(&path),
                "writer",
                "sync",
                "--dry-run",
                "--kind",
                "content",
                "--kind",
                "members",
            ],
            false,
        );
        let (stdout, _) = text(&output);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("  members      skipped"), "{stdout}");
        assert!(!stdout.contains("users="), "{stdout}");
    }
}

#[test]
fn worker_memory_ceiling_is_configurable_and_validated() {
    let sandbox = common::Sandbox::new("cli-worker-memory");
    for (value, expected) in [("0B", 78), ("2GiB", 0)] {
        let config = sandbox.input(
            "fyrr.toml",
            &common::config_with(&format!("[writer]\nworker_memory_max_bytes = \"{value}\"")),
        );
        let output = sandbox.run(
            ["--config", config.to_str().unwrap(), "config", "check"],
            &[],
        );
        assert_eq!(
            output.status.code(),
            Some(expected),
            "{:?}",
            common::text(&output)
        );
    }
}

#[test]
#[cfg(feature = "writer")]
fn every_writer_command_rejects_invalid_cross_field_configuration() {
    let path = temp_config(
        "writer-cross-field",
        "[namespace]\nname='invalid'\n[storage]\nuri='s3://unused'\n[embedding]\nendpoint='https://unused.invalid'\n[writer]\npurge_window='1h'\n",
    );
    let config = config_arg(&path);
    for args in [
        vec!["commit"],
        vec!["maintain"],
        vec!["restore", "pub-00000000000000000000000000000000"],
        vec!["verify"],
        vec!["status"],
        vec!["namespace", "create"],
        vec!["serve"],
    ] {
        let mut command = vec!["--config", &config, "writer"];
        command.extend(args);
        let output = fyrr(&command, false);
        assert_eq!(output.status.code(), Some(EXIT_CONFIG));
        assert!(String::from_utf8_lossy(&output.stderr).contains("writer.purge_window"));
    }
    let output = fyrr(
        &["--config", &config, "writer", "sync", "--full", "--dry-run"],
        false,
    );
    assert_eq!(output.status.code(), Some(2));
}

/// A local root that releases before 0.2.0 wrote holds a lock file in it: the
/// writer and the reader refuse it with `storage_root_old`, never with a
/// generic storage error.
#[test]
#[cfg(feature = "writer")]
fn a_local_root_written_before_0_2_0_is_refused_by_name() {
    use std::os::unix::fs::PermissionsExt;
    let root = common::target_tmp().join(format!("old-root-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(root.join(".fyrr-storage.lock"), b"").unwrap();
    let config = temp_config(
        "old-root",
        &format!(
            "[namespace]\nname='notes'\n[storage]\nuri='file://{}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\nmodel='m'\ndimensions=1024\n[identity]\nstdio_user='me'\nstdio_readers=['usr:me']\nhashing_key={{env='FYRR_IDENTITY_KEY'}}\n",
            root.display()
        ),
    );
    let config = config_arg(&config);
    for args in [
        &["writer", "namespace", "create"][..],
        &["writer", "status"],
        &["reader", "check"],
    ] {
        let mut command = common::fyrr();
        command
            .env("FYRR_IDENTITY_KEY", "ab".repeat(32))
            .args(["--config", &config])
            .args(args);
        let output = command.output().unwrap();
        let (stdout, stderr) = text(&output);
        assert!(!output.status.success(), "{stdout}{stderr}");
        assert!(
            stderr.contains("error: storage_root_old"),
            "{args:?}: {stderr}"
        );
        assert!(
            stderr.contains(".fyrr-storage.lock") && stderr.contains("v0.2.0"),
            "{stderr}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// The commands name what is wrong with the file or the storage directory: a
/// fixed setting that differs, a directory open to others, a missing hashing key.
#[test]
#[cfg(feature = "writer")]
fn a_command_names_the_setting_or_directory_that_is_wrong() {
    use std::os::unix::fs::PermissionsExt;
    let root = common::target_tmp().join(format!("named here {}", std::process::id()));
    let uri = format!("file://{}", root.display()).replace(' ', "%20");
    // The reader fails at the listener if it gets that far, and never serves.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let configured = |name: &str, settings: &str| {
        let text = format!(
            "[storage]\nuri='{uri}'\n[identity]\nstdio_user='me'\nstdio_readers=['usr:me']\nhashing_key={{env='FYRR_IDENTITY_KEY'}}\n[[identity.api_keys]]\nname='agent'\nkey={{env='FYRR_TEST_API_KEY'}}\nreaders=['usr:me']\n[reader.http]\nlisten='{}'\npublic_url='http://127.0.0.1/mcp'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n{settings}",
            taken.local_addr().unwrap()
        );
        config_arg(&temp_config(name, &text))
    };
    let run = |config: &str, key: Option<&str>, args: &[&str]| {
        let mut command = common::fyrr();
        command.env_remove("FYRR_IDENTITY_KEY");
        command.envs(key.map(|key| ("FYRR_IDENTITY_KEY", key.repeat(32))));
        let output = command
            .args(["--config", config])
            .args(args)
            .output()
            .unwrap();
        let (stdout, stderr) = text(&output);
        (output.status.code(), stdout, stderr)
    };
    let created = configured(
        "named-created",
        "model='m'\ndimensions=1024\n[namespace]\nname='notes'\n",
    );
    let differs = configured(
        "named-differs",
        "model='other'\ndimensions=1024\n[namespace]\nname='notes'\n[namespace.analyzer]\nlanguage='german'\n[namespace.attributes]\nstock='int'\n[namespace.rerank]\nendpoint='http://127.0.0.1:9/v1/rerank'\nmodel='r'\ncandidates=50\nweight=0.5\ndeadline='1s'\nspend_limit_microusd=100\nmax_call_cost_microusd=10\n",
    );
    let (code, stdout, stderr) = run(&created, Some("ab"), &["writer", "namespace", "create"]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    let fixed = [
        "embedding.model",
        "namespace.analyzer.language",
        "namespace.attributes.stock",
        "namespace.rerank",
    ];
    for args in [&["writer", "status"][..], &["writer", "commit"]] {
        let (code, stdout, stderr) = run(&created, Some("ab"), args);
        assert_eq!(code, Some(0), "{stdout}{stderr}");
        assert!(
            !format!("{stdout}{stderr}").contains("fixed"),
            "{stdout}{stderr}"
        );
        let (code, stdout, stderr) = run(&differs, Some("ab"), args);
        assert_eq!(code, Some(0), "{stdout}{stderr}");
        let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
        let mut named: Vec<&str> = report["fixed_settings_differ"]
            .as_array()
            .unwrap_or_else(|| panic!("{stdout}"))
            .iter()
            .map(|path| path.as_str().unwrap())
            .collect();
        named.sort_unstable();
        assert_eq!(named, fixed, "{args:?}");
        for path in fixed {
            assert!(stderr.contains(&format!("warning: {path}: ")), "{stderr}");
        }
        if args[1] == "status" {
            assert_eq!(
                report["warnings"],
                serde_json::json!(["fixed_settings_differ"])
            );
            // DuckDB takes the address as it is written, percent signs included.
            let dataset = root.join("namespaces/notes/dataset.lance");
            assert_eq!(report["lance_dataset"], dataset.to_str().unwrap());
        }
    }

    let (code, stdout, stderr) = run(&created, None, &["reader", "serve"]);
    assert_eq!(code, Some(78), "{stdout}{stderr}");
    assert!(
        stderr.contains("identity.hashing_key") && stderr.contains("FYRR_IDENTITY_KEY"),
        "{stderr}"
    );

    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    for args in [&["writer", "status"][..], &["reader", "check"]] {
        let (code, stdout, stderr) = run(&created, Some("ab"), args);
        assert_eq!(code, Some(1), "{stdout}{stderr}");
        assert!(stderr.contains("error: storage_unavailable"), "{stderr}");
        assert!(
            stderr.contains(&format!("{root:?}")) && stderr.contains("chmod 700"),
            "{args:?}: {stderr}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// What v0.1.x (and earlier builds of 0.2.0) stored is refused with `namespace_layout_old`
/// by `writer namespace create`, `writer status`, `writer commit` and `reader check`, on local storage with
/// no root marker: the serving head 3.0 and policy 2.2 that v0.1.1 wrote, and a policy 3.1
/// of a connector namespace without the typed connector columns.
#[test]
#[cfg(feature = "writer")]
fn a_namespace_stored_by_an_earlier_fyrr_is_refused_by_name() {
    use std::os::unix::fs::PermissionsExt;
    let compat = common::repo().join("fixtures/contracts/compat");
    let old_head = std::fs::read(compat.join("v0.1.1-serving-head.json")).unwrap();
    let old_policy = std::fs::read(compat.join("v0.1.1-policy-artifact.json")).unwrap();
    let root = common::target_tmp().join(format!("old-layout-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let config = temp_config(
        "old-layout",
        &format!(
            "[namespace]\nname='notes'\n[storage]\nuri='file://{}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\nmodel='m'\ndimensions=1024\n[identity]\nstdio_user='me'\nstdio_readers=['usr:me']\nhashing_key={{env='FYRR_IDENTITY_KEY'}}\n",
            root.display()
        ),
    );
    let config = config_arg(&config);
    let run = |args: &[&str]| {
        let mut command = common::fyrr();
        command
            .env("FYRR_IDENTITY_KEY", "ab".repeat(32))
            .args(["--config", &config])
            .args(args);
        let output = command.output().unwrap();
        let (stdout, stderr) = text(&output);
        (output.status.success(), format!("{stdout}{stderr}"))
    };
    let refused = |commands: &[&[&str]]| {
        for args in commands {
            let (success, output) = run(args);
            assert!(!success, "{args:?}: {output}");
            assert!(
                output.contains("error: namespace_layout_old") && output.contains("v0.2.0"),
                "{args:?}: {output}"
            );
        }
    };
    let namespace = root.join("namespaces/notes");
    let head_path = namespace.join("head.json");
    // The files are overwritten in place: the store keeps the version tag they carry.
    assert!(run(&["writer", "namespace", "create"]).0);
    let current_head = std::fs::read(&head_path).unwrap();

    // The serving head of v0.1.1.
    std::fs::write(&head_path, &old_head).unwrap();
    refused(&[
        &["writer", "namespace", "create"],
        &["writer", "status"],
        &["writer", "commit"],
        &["reader", "check"],
    ]);
    std::fs::write(&head_path, &current_head).unwrap();

    // A current head over a policy that v0.1.1 wrote (2.2), then over a current
    // policy stamped with the plain major 3.1 that main wrote before this build.
    let mut head: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&head_path).unwrap()).unwrap();
    let policy_path = namespace.join(head["policy"]["object"].as_str().unwrap());
    let current: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&policy_path).unwrap()).unwrap();
    let mut plain = current.clone();
    plain["schema_version"] = "3.1".into();
    for bytes in [old_policy, serde_json::to_vec_pretty(&plain).unwrap()] {
        std::fs::write(&policy_path, &bytes).unwrap();
        head["policy"]["digest"] = fyrr_core::limits::digest(&bytes).into();
        std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
        refused(&[
            &["writer", "namespace", "create"],
            &["writer", "status"],
            &["writer", "commit"],
        ]);
    }
    std::fs::remove_dir_all(root).unwrap();
}

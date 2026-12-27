//! API keys through the real writer and reader executables: the identity the
//! writer publishes, and what the HTTP reader admits with it, with and
//! without OIDC.
use super::api_key::{Key, identity, key_http, secret, writer};
use super::hosts::{host_command, worker_command};
use super::http_reader::{Issuer, Reader, directory_snapshot, fixture};
use super::*;
use fyrr_core::config::ApiKeyRole;
use fyrr_storage::{api_key_principal, api_key_subject};
use std::time::Duration;

/// What a caller of `tools/list` is told with `token`: status, body, challenge.
async fn refusal(reader: &Reader, token: &str) -> (u16, String, Option<String>) {
    let response = reader.rpc(token, 1, "tools/list", json!({})).await;
    let status = response.status().as_u16();
    let challenge = response
        .headers()
        .get("www-authenticate")
        .map(|v| v.to_str().unwrap().to_owned());
    (status, response.text().await.unwrap(), challenge)
}

/// The answer, lowercased, to a request written on the socket with `body` and
/// a `Content-Length` of `length`, else one byte more than the body: the
/// reader cannot have parsed a body it has not received.
async fn raw(
    reader: &Reader,
    method: &str,
    path: &str,
    authorization: &str,
    body: &str,
    length: Option<String>,
) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let host = reader.base.strip_prefix("http://").unwrap();
    let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
    let length = length.unwrap_or_else(|| (body.len() + 1).to_string());
    stream.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\n{authorization}Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}").as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), stream.read_to_end(&mut answer))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&answer).to_lowercase()
}

/// The answers to a tool call to `/mcp` with each of `bearers` whose body is
/// one byte short, other than `401` before the body.
async fn unknown_credentials(reader: &Reader, bearers: &[String]) -> Vec<String> {
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"search","arguments":search()}})
    .to_string();
    let mut others = Vec::new();
    for bearer in bearers {
        let authorization = format!("Authorization: Bearer {bearer}\r\n");
        let answer = raw(reader, "POST", "/mcp", &authorization, &body, None).await;
        if !answer.starts_with("http/1.1 401 ") {
            others.push(format!("{bearer}: {}", answer.lines().next().unwrap_or("")));
        }
    }
    others
}

fn roots(result: &Value) -> Vec<String> {
    assert_eq!(result["isError"], false, "{result}");
    result["structuredContent"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
        .collect()
}

/// A published namespace whose documents `http-0`..`http-3` are readable by
/// `usr:u0`..`usr:u3`, and an OIDC issuer for the subjects of those users.
struct Deployment {
    issuer: Issuer,
    _issuer_root: FixtureRoot,
    worker: PathBuf,
    commit: PathBuf,
    root: FixtureRoot,
    namespace: String,
    base_worker: String,
    base_commit: String,
}
impl Deployment {
    async fn new() -> Self {
        let (_, issuer_root) = setup();
        let issuer = Issuer::new(&issuer_root).await;
        let (worker, commit, root, _) = fixture(&issuer).await;
        let namespace = fyrr_core::config::load(&worker)
            .unwrap()
            .config
            .namespace
            .name;
        Self {
            _issuer_root: issuer_root,
            base_worker: std::fs::read_to_string(&worker).unwrap(),
            base_commit: std::fs::read_to_string(&commit).unwrap(),
            issuer,
            worker,
            commit,
            root,
            namespace,
        }
    }

    /// Declares exactly `keys` in both configurations, plus `extra` in the
    /// writer's, and commits the identity with the secrets of `present`. When
    /// every key has a usable secret the deployment's keys are published too, as
    /// a reader that declares keys needs them.
    fn publish(&self, keys: &[&Key], present: &[&Key], extra: &str) -> Output {
        let tables: String = keys.iter().map(|key| key.table()).collect();
        std::fs::write(&self.worker, format!("{}{tables}", self.base_worker)).unwrap();
        std::fs::write(&self.commit, format!("{}{tables}{extra}", self.base_commit)).unwrap();
        let committed = writer(&self.commit, present)
            .args(["writer", "commit"])
            .output()
            .unwrap();
        let usable = keys.iter().all(|key| {
            present.iter().any(|set| set.variable == key.variable)
                && fyrr_core::config::is_api_key_secret(&key.secret)
        });
        if usable && committed.status.success() {
            let published = writer(&self.commit, present)
                .args(["writer", "keys"])
                .output()
                .unwrap();
            assert!(published.status.success(), "{}", report(&published));
        }
        committed
    }

    /// Publishes exactly `keys` as the deployment's keys.
    fn keys(&self, keys: &[&Key]) -> Output {
        let tables: String = keys.iter().map(|key| key.table()).collect();
        std::fs::write(&self.commit, format!("{}{tables}", self.base_commit)).unwrap();
        writer(&self.commit, keys)
            .args(["writer", "keys"])
            .output()
            .unwrap()
    }

    /// Removes the `[identity.directory]` the fixture adds, so that the
    /// configuration has no identity provider (`provider = "none"`).
    fn without_directory(&mut self) {
        for text in [&mut self.base_worker, &mut self.base_commit] {
            let start = text.find("\n[identity.directory]\n").unwrap();
            let end = start
                + text[start..].find("sync_interval='5m'\n").unwrap()
                + "sync_interval='5m'\n".len();
            text.replace_range(start..end, "");
            assert!(!text.contains("identity.directory"));
        }
    }

    /// Publishes the namespace `<namespace>-<suffix>` in the same storage: the
    /// documents of the fixture, readable by the same users, with exactly
    /// `keys` declared. Returns its name.
    fn sibling(&self, suffix: &str, keys: &[&Key]) -> String {
        let name = format!("{}-{suffix}", self.namespace);
        let tables: String = keys.iter().map(|key| key.table()).collect();
        let config = self.root.join(format!("{suffix}.toml"));
        let text = self.base_worker.replace_exactly(
            &format!("name = \"{}\"", self.namespace),
            &format!("name = \"{name}\""),
            1,
        );
        assert_ne!(text, self.base_worker);
        std::fs::write(&config, format!("{text}{tables}")).unwrap();
        for args in [
            &["writer", "namespace", "create"][..],
            &[
                "writer",
                "sync",
                "incremental",
                "--kind",
                "content",
                "--kind",
                "permissions",
            ],
            &["writer", "commit"],
        ] {
            let mut command = worker_command(&config);
            for key in keys {
                command.env(key.variable, &key.secret);
            }
            let output = command.args(args).output().unwrap();
            assert!(output.status.success(), "{args:?}: {}", report(&output));
        }
        name
    }

    fn doc(&self, i: usize) -> String {
        format!("{}-http-{i}", self.namespace)
    }

    /// The reader's file as a shipped reader reads it: the suites ask for a head
    /// read at every authorization check; a reader as it ships checks the head
    /// of its last version check.
    fn shipped(&self) -> PathBuf {
        let text = std::fs::read_to_string(&self.worker).unwrap();
        let path = self.root.join("shipped.toml");
        std::fs::write(
            &path,
            text.replace_exactly("# fyrr-test-head-check = every", "", 1),
        )
        .unwrap();
        path
    }
}

fn search() -> Value {
    json!({"query":"fixture query","sources":["incremental"],"limit":5})
}

#[tokio::test]
#[ignore = "real HTTP MCP executable and local storage; scripts/ci"]
async fn roles_are_isolated_without_oidc() {
    let mut deployment = Deployment::new().await;
    // Keys and no identity provider at all.
    deployment.without_directory();
    // A document larger than one fetch page (64 KiB), readable by usr:u1. The
    // fixture knows no vector for new text.
    std::fs::write(&deployment.worker, &deployment.base_worker).unwrap();
    std::fs::write(&deployment.commit, &deployment.base_commit).unwrap();
    let big = format!("{}-big", deployment.namespace);
    let texts: Vec<String> = (0..6)
        .map(|n| {
            let text = format!("{n} {}", "page ".repeat(2400));
            let vector: Vec<f32> = (0..1024)
                .map(|d| (((n + 900) * (d + 7)) as f32).sin())
                .collect();
            deployment.root.embedding.insert_both(&text, vector);
            text
        })
        .collect();
    super::incremental_source::input(
        &deployment.root,
        json!({"epoch":2,"content":[[{"id":big,"revision":"r1","texts":texts,"readers":["usr:u1"],"section_readers":vec![vec!["usr:u1"]; 6]}]],"permissions":[[{"id":big,"revision":"p1","readers":["usr:u1"]}]]}),
    );
    super::hosts::worker_sync(
        &deployment.worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    let one = Key::new("nm-one-q7x", "FYRR_TEST_API_KEY_ONE", 11, "usr:u1");
    let two = Key {
        extra: "readers=['usr:u2','grp:allow']".into(),
        ..Key::new("nm-two-q7x", "FYRR_TEST_API_KEY_TWO", 12, "")
    };
    let keys = [&one, &two];
    let published = deployment.publish(&keys, &keys, "");
    assert!(published.status.success(), "{}", report(&published));

    // A deployment with API keys and no OIDC starts and serves. The reader has
    // none of the secrets in its environment.
    let mut reader = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;
    let first = roots(&reader.call(&one.secret, 1, "search", search()).await);
    assert!(first.contains(&deployment.doc(1)) && !first.contains(&deployment.doc(2)));
    assert_eq!(
        roots(&reader.call(&two.secret, 2, "search", search()).await),
        [deployment.doc(2)]
    );

    // A document outside a key's grants answers like one that does not exist.
    let fetch = |id: String| json!({"source_id":"incremental","root_id":id});
    let outside = reader
        .call(&two.secret, 3, "fetch", fetch(deployment.doc(1)))
        .await;
    let missing = reader
        .call(&two.secret, 4, "fetch", fetch(deployment.doc(9)))
        .await;
    // Everything but the per-request telemetry.
    let normal = |value: &Value, id: &str| {
        let content = &value["structuredContent"];
        json!([
            value["isError"],
            content["documents"],
            content["next_cursor"],
            content["window"],
            content["document_changed"]
        ])
        .to_string()
        .replace(id, "ID")
    };
    assert_eq!(
        normal(&outside, &deployment.doc(1)),
        normal(&missing, &deployment.doc(9))
    );
    let own = reader
        .call(&one.secret, 5, "fetch", fetch(deployment.doc(1)))
        .await;
    assert_ne!(
        normal(&own, &deployment.doc(1)),
        normal(&missing, &deployment.doc(9))
    );

    // A fetch cursor is bound to the key it was issued to.
    let page = reader
        .call(&one.secret, 6, "fetch", fetch(big.clone()))
        .await;
    let cursor = page["structuredContent"]["next_cursor"]
        .as_str()
        .unwrap_or_else(|| panic!("a second page: {page}"))
        .to_owned();
    let next = reader
        .call(&one.secret, 7, "fetch", json!({"cursor":cursor}))
        .await;
    assert_eq!(next["isError"], false, "{next}");
    let stolen = reader
        .call(&two.secret, 8, "fetch", json!({"cursor":cursor}))
        .await;
    assert_eq!(stolen["isError"], true, "{stolen}");
    assert_eq!(stolen["structuredContent"]["code"], "stale_cursor");

    // Unknown and malformed keys are one and the same 401, with a challenge that
    // names no authorization server.
    let wrong = refusal(&reader, &secret(99)).await;
    assert_eq!(wrong.0, 401);
    assert_eq!(wrong.2.as_deref(), Some("Bearer"));
    for malformed in [
        "fyrr_key_short".to_owned(),
        format!("{}!", secret(11)),
        "fyrr_key_".to_owned(),
        "other-token".to_owned(),
    ] {
        assert_eq!(refusal(&reader, &malformed).await, wrong, "{malformed}");
    }
    let anonymous = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    assert_eq!(anonymous.headers()["www-authenticate"], "Bearer");
    // Every route that reads a body refuses a caller without a valid bearer
    // before the body has arrived, so it never parses one: the last byte of a
    // malformed and a valid body is withheld, and an over-limit body is only
    // announced.
    let ns = &deployment.namespace;
    let mcp = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"search","arguments":search()}})
    .to_string();
    let query = search().to_string();
    let over = format!("{}", 1024 * 1024 + 1);
    let routes = [
        ("POST", "/mcp".to_owned(), mcp),
        ("POST", format!("/v1/namespaces/{ns}/query"), query.clone()),
        ("POST", format!("/v1/namespaces/{ns}/fetch"), query.clone()),
        (
            "POST",
            format!("/v1/namespaces/{ns}/aggregate"),
            query.clone(),
        ),
        ("POST", format!("/v1/namespaces/{ns}/recall"), query.clone()),
        (
            "POST",
            format!("/v1/namespaces/{ns}/prewarm"),
            query.clone(),
        ),
        ("GET", format!("/v1/namespaces/{ns}"), query.clone()),
        ("GET", "/v1/namespaces".to_owned(), query),
    ];
    for (method, path, valid) in routes {
        for authorization in ["", "Authorization: Bearer fyrr_key_short\r\n"] {
            for (body, length) in [
                ("{\"query\":".to_owned(), None),
                (valid.clone(), None),
                (String::new(), Some(over.clone())),
            ] {
                let answer = raw(&reader, method, &path, authorization, &body, length).await;
                assert!(
                    answer.starts_with("http/1.1 401 ")
                        && answer.contains("\r\nwww-authenticate: bearer\r\n")
                        && answer.ends_with("{\"error\":\"unauthorized\"}"),
                    "{method} {path} {authorization:?} {body:?}: {answer}"
                );
            }
        }
    }
    // A cancellation with a key nobody bound is refused as well.
    let cancel = |token: String| {
        reader
            .client
            .post(format!("{}/mcp", reader.base))
            .bearer_auth(token)
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}))
            .send()
    };
    assert_eq!(cancel(secret(99)).await.unwrap().status(), 401);
    assert_eq!(cancel(one.secret.clone()).await.unwrap().status(), 202);
    // No authorization server exists, so none is advertised.
    for path in [
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource/mcp",
    ] {
        let response = reader
            .client
            .get(format!("{}{path}", reader.base))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404, "{path}");
    }

    // The published identity and the reader's log hold the keys' hashes, where
    // those are the contract, and nothing else of them.
    let (_, artifact) = identity(&deployment.commit).await;
    let cfg = fyrr_core::config::load(&deployment.worker).unwrap().config;
    let log = reader.stderr_text();
    let published = String::from_utf8(write_contract(&artifact)).unwrap();
    for key in keys {
        let subject = api_key_subject(&cfg, &key.secret).unwrap();
        let principal = api_key_principal(&cfg, key.name).unwrap();
        let binding = artifact.subjects.iter().find(|b| b.subject == subject);
        assert_eq!(binding.map(|b| &b.principal), Some(&principal));
        for text in [
            key.secret.as_str(),
            &key.secret["fyrr_key_".len()..],
            key.name,
            key.variable,
        ] {
            assert!(!published.contains(text), "the identity holds {text}");
            assert!(!log.contains(text), "the reader's log holds {text}");
        }
        for text in [&subject, &principal] {
            assert!(
                !log.contains(text.as_str()),
                "the reader's log holds {text}"
            );
            assert!(!log.contains(&text["key:".len()..]));
        }
    }

    // A new secret under the same name is another subject of the same
    // principal: it reads the same content, but not with the old cursor.
    let rotated = Key::new(one.name, one.variable, 13, "usr:u1");
    let keys = [&rotated, &two];
    let published = deployment.publish(&keys, &keys, "");
    assert!(published.status.success(), "{}", report(&published));
    reader.refresh().await;
    let replacement = reader.call(&rotated.secret, 9, "fetch", fetch(big)).await;
    assert_eq!(
        replacement["structuredContent"]["documents"],
        page["structuredContent"]["documents"]
    );
    let version = |cursor: &str| {
        let payload = cursor.rsplit_once('.').unwrap().0;
        serde_json::from_str::<Value>(payload).unwrap()["content_version"].clone()
    };
    let own = replacement["structuredContent"]["next_cursor"]
        .as_str()
        .unwrap();
    assert_eq!(version(own), version(&cursor));
    let old = reader
        .call(&rotated.secret, 10, "fetch", json!({"cursor":cursor}))
        .await;
    assert_eq!(old["structuredContent"]["code"], "stale_cursor", "{old}");

    // Change only the deployment grant. A warm mask and an old cursor
    // must not carry the previous access across a change of sources.
    let limited = Key {
        extra: "sources=['handbook','github']".into(),
        ..rotated
    };
    let fixed = json!({"source_id":"allowed", "root_id":"0.txt"});
    let visible = reader.call(&two.secret, 11, "fetch", fixed.clone()).await;
    assert_eq!(
        super::mcp::body(visible)["documents"][0]["root_id"],
        "0.txt"
    );
    let narrowed = Key {
        extra: format!("{}\nsources=['incremental']", two.extra),
        ..two
    };
    let output = deployment.keys(&[&limited, &narrowed]);
    assert!(output.status.success(), "{}", report(&output));
    reader.refresh().await;
    let token = &limited.secret;
    assert!(roots(&reader.call(token, 11, "search", search()).await).is_empty());
    let call = async |name, args| super::mcp::body(reader.call(token, 12, name, args).await);
    let document = &page["structuredContent"]["documents"][0];
    let record = &document["records"][0];
    let window = json!({"source_id":"incremental","root_id":document["root_id"],
        "window":{"record_id":record["record_id"],"revision":record["revision"],"start":0,"end":7}});
    for args in [
        fetch(deployment.doc(1)),
        json!({"cursor":own}),
        json!({"uri":document["source_uri"]}),
        window,
    ] {
        assert_eq!(call("fetch", args).await["documents"], json!([]));
    }
    assert_eq!(
        call("list_filters", json!({})).await["source_types"]["values"],
        json!([])
    );
    let count = json!({"aggregations":[{"op":"count"}]});
    assert_eq!(call("aggregate", count).await["groups"][0]["values"][0], 0);
    let token = &narrowed.secret;
    let hits = reader
        .call(
            token,
            13,
            "search",
            json!({"query":"fixture query","sources":["incremental","allowed"]}),
        )
        .await;
    assert_eq!(roots(&hits), [deployment.doc(2)]);
    let call = async |name, args| super::mcp::body(reader.call(token, 14, name, args).await);
    assert_eq!(call("fetch", fixed).await["documents"], json!([]));
    assert_eq!(
        call("list_filters", json!({})).await["source_types"]["values"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (status, total) = reader
        .post(
            token,
            &format!("{ns}/aggregate"),
            &json!({"aggregations":[{"op":"count"}]}),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(total["groups"][0]["values"][0], 1);
    reader.stop().await;
}

#[tokio::test]
#[ignore = "real writer, HTTP MCP executable and local storage; scripts/ci"]
async fn last_key_revocation_reaches_a_running_reader() {
    let key = Key::new("nm-last-q7x", "FYRR_TEST_API_KEY_LAST", 31, "usr:u1");
    let deployment = Deployment::new().await;
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    // A reader as it ships: it applies a publication at its next version
    // check, or when an operator refreshes it.
    let mut reader =
        Reader::start_appended(&deployment.shipped(), &deployment.root, key_http).await;
    assert_eq!(
        roots(&reader.call(&key.secret, 1, "search", search()).await),
        [deployment.doc(1)]
    );

    // The key is removed from the file the writer shares with an HTTP reader
    // that now has no way to authenticate callers. The writer does not need
    // one: it publishes.
    let stub = "\n[reader.http]\nlisten='127.0.0.1:1'\npublic_url='http://127.0.0.1:1/mcp'\n";
    let revoked = deployment.publish(&[], &[], stub);
    assert!(revoked.status.success(), "{}", report(&revoked));
    let cfg = fyrr_core::config::load(&deployment.commit).unwrap().config;
    let bound = api_key_subject(&cfg, &key.secret).unwrap();
    let (_, after) = identity(&deployment.commit).await;
    assert!(after.subjects.iter().all(|b| b.subject != bound));
    // The running reader refuses the key once an operator has refreshed it.
    reader.refresh().await;
    assert_eq!(refusal(&reader, &key.secret).await.0, 401);
    // `config check` warns, and a fresh reader does not start.
    let check = worker_command(&deployment.commit)
        .args(["config", "check", "--no-env"])
        .output()
        .unwrap();
    assert!(check.status.success(), "{}", report(&check));
    assert!(
        String::from_utf8_lossy(&check.stderr).contains("reader.http"),
        "{}",
        report(&check)
    );
    let start = host_command(&deployment.commit)
        .args(["reader", "serve"])
        .output()
        .unwrap();
    assert_eq!(start.status.code(), Some(78), "{}", report(&start));
    reader.stop().await;
}

/// The command warned of exactly the keys at these places of the file, by their
/// variable, never by secret or name.
fn keys_left_out(output: &Output, keys: &[(usize, &Key)]) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let warned = stderr.matches("warning: identity.api_keys[").count();
    assert_eq!(warned, keys.len(), "{stderr}");
    for (index, key) in keys {
        let path = format!("warning: identity.api_keys[{index}].key: ");
        assert!(
            stderr.contains(&path) && stderr.contains(key.variable),
            "{stderr}"
        );
        let output = report(output);
        assert!(!output.contains(&key.secret) && !output.contains(key.name));
    }
}

#[tokio::test]
#[ignore = "real writer, HTTP MCP executable and local storage; scripts/ci"]
async fn bad_secret_does_not_block_revocation() {
    let good = Key::new("nm-good-q7x", "FYRR_TEST_API_KEY_GOOD", 71, "usr:u1");
    let other = Key::new("nm-other-q7x", "FYRR_TEST_API_KEY_OTHER", 72, "usr:u2");
    let malformed = Key {
        secret: "fyrr_key_too-short".into(),
        ..Key::new("nm-bad-q7x", "FYRR_TEST_API_KEY_BAD", 0, "usr:u3")
    };
    let unset = Key::new("nm-unset-q7x", "FYRR_TEST_API_KEY_UNSET", 73, "usr:u3");
    let deployment = Deployment::new().await;
    let all = [&good, &other, &malformed, &unset];
    // The writer has every secret but the unset one's, and one is malformed.
    let present = [&good, &other, &malformed];
    let published = deployment.publish(&all, &present, "");
    assert!(published.status.success(), "{}", report(&published));
    let bad = [(2, &malformed), (3, &unset)];
    let left_out = json!(["identity.api_keys[2].key", "identity.api_keys[3].key"]);
    keys_left_out(&published, &bad);
    let receipt: Value = serde_json::from_slice(&published.stdout).unwrap();
    assert_eq!(receipt["api_keys_left_out"], left_out);
    let pulled = writer(&deployment.commit, &present)
        .args(["writer", "sync", "--directory"])
        .output()
        .unwrap();
    assert!(pulled.status.success(), "{}", report(&pulled));
    keys_left_out(&pulled, &bad);
    let pulled: Value = serde_json::from_slice(&pulled.stdout).unwrap();
    assert_eq!(pulled["api_keys_left_out"], left_out);
    let (_, before) = identity(&deployment.commit).await;
    let cfg = fyrr_core::config::load(&deployment.commit).unwrap().config;
    let bound = |key: &Key| {
        let subject = api_key_subject(&cfg, &key.secret).unwrap();
        before.subjects.iter().any(|b| b.subject == subject)
    };
    assert!(bound(&good) && bound(&other), "the usable keys are bound");
    assert!(!bound(&malformed) && !bound(&unset), "the others are not");
    // `config check` names the missing variable and the malformed secret by path.
    let mut check = worker_command(&deployment.commit);
    for key in present {
        check.env(key.variable, &key.secret);
    }
    let check = check.args(["config", "check"]).output().unwrap();
    assert_eq!(check.status.code(), Some(78), "{}", report(&check));
    let stderr = String::from_utf8_lossy(&check.stderr);
    assert!(
        stderr.contains("identity.api_keys[2].key") && stderr.contains("identity.api_keys[3].key")
    );
    assert!(!report(&check).contains("fyrr_key_too-short"));
    // The deployment's keys are all or nothing: an unset or malformed secret
    // would otherwise revoke its key everywhere without a word.
    let refused = writer(&deployment.commit, &present)
        .args(["writer", "keys"])
        .output()
        .unwrap();
    assert!(!refused.status.success(), "{}", report(&refused));
    keys_left_out(&refused, &bad);
    let keyed = deployment.keys(&[&good, &other]);
    assert!(keyed.status.success(), "{}", report(&keyed));
    keys_left_out(&keyed, &[]);

    let mut reader =
        Reader::start_appended(&deployment.shipped(), &deployment.root, key_http).await;
    assert_eq!(refusal(&reader, &good.secret).await.0, 200);
    assert_eq!(refusal(&reader, &other.secret).await.0, 200);
    let wrong = refusal(&reader, &secret(999)).await;
    for key in [&malformed, &unset] {
        assert_eq!(refusal(&reader, &key.secret).await, wrong, "{}", key.name);
    }

    // The bad variables do not stop the revocation of another key.
    let revoked = deployment.publish(&[&good, &malformed, &unset], &present, "");
    assert!(revoked.status.success(), "{}", report(&revoked));
    let keyed = deployment.keys(&[&good]);
    assert!(keyed.status.success(), "{}", report(&keyed));
    reader.refresh().await;
    assert_eq!(refusal(&reader, &other.secret).await, wrong, "revoked");
    assert_eq!(refusal(&reader, &good.secret).await.0, 200);
    reader.stop().await;

    // Two keys with one secret stop the commit; the identity stays as it was.
    let (generation, _) = identity(&deployment.commit).await;
    let twin = Key {
        secret: good.secret.clone(),
        ..Key::new("nm-twin-q7x", "FYRR_TEST_API_KEY_TWIN", 0, "usr:u2")
    };
    let refused = deployment.publish(&[&good, &twin], &[&good, &twin], "");
    assert!(!refused.status.success(), "{}", report(&refused));
    assert_eq!(identity(&deployment.commit).await.0, generation);
}

async fn audit(deployment: &Deployment, key: &Key, team: &fyrr_core::directory::DirectorySnapshot) {
    use std::os::unix::fs::PermissionsExt;
    let root = &deployment.root;
    let log = root.join("audit log.jsonl");
    let issuer = &deployment.issuer;
    let config = fyrr_core::config::load(&deployment.commit).unwrap().config;
    let hash = fyrr_storage::api_key_deployment_hash(&config, &key.secret).unwrap();
    let first = issuer.token("subject-1", json!({}), json!({}));
    let second = issuer.token("subject-2", json!({}), json!({}));
    let one = &team.users[1].subjects[0];
    let two = &team.users[2].subjects[0];
    let ns = &deployment.namespace;
    let doc = |i| json!({"source_id":"incremental","root_id":deployment.doc(i)});
    let timeout = Duration::from_secs(10);
    let poll = Duration::from_millis(20);
    for (destination, queries) in [
        (log.as_path(), ""),
        (&log, "audit_queries=true"),
        (root.as_ref(), ""),
    ] {
        let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let metrics = reserve.local_addr().unwrap();
        drop(reserve);
        let mut reader = Reader::start_appended(&deployment.worker, root, |address, base| {
            format!("\n[identity.oidc]\nissuer='{0}'\naudience='fyrr-http-test'\njwks_url='{0}/jwks'\n\
                [reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nmetrics_listen='{metrics}'\n\
                user_requests_per_minute=2\naudit_log='{1}'\n{queries}\n", issuer.url,destination.display())
        }).await;
        assert_eq!(path_query(&reader, &first, ns).await.0, 200);
        let scrape = async || {
            let url = format!("http://{metrics}/metrics");
            reader
                .client
                .get(url)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap()
        };
        if destination != log {
            wait_until_async("a dropped line", timeout, poll, async || {
                let lost = scrape()
                    .await
                    .contains("fyrr_reader_audit_dropped_total 1\n");
                lost.then_some(()).ok_or(())
            })
            .await;
            reader.stop().await;
            let warning = reader.stderr_text();
            assert_eq!(warning.matches("cannot open reader audit log").count(), 1);
            assert!(!warning.contains(destination.to_str().unwrap()));
            continue;
        }
        let expected = json!([
            ["json", "search", one, 200, [doc(1)]],
            ["mcp", "search", two, 200, [doc(2)]],
            ["json", "search", null, 401, []],
            ["mcp", "unknown", null, 401, []],
            ["json", "search", two, 403, []],
            ["mcp", "search", one, 200, []],
            ["json", "search", one, 429, []],
            ["json", "fetch", hash, 200, [doc(1)]],
            ["chatgpt", "search", hash, 200, [doc(1)]],
        ]);
        if queries.is_empty() {
            let hits = reader.call(&second, 1, "search", search()).await;
            assert_eq!(roots(&hits), [deployment.doc(2)]);
            assert_eq!(path_query(&reader, &secret(99), ns).await.0, 401);
            assert_eq!(refusal(&reader, &secret(99)).await.0, 401);
            let url = format!("{}/v1/namespaces/{ns}/query", reader.base);
            let admin = json!({"query":"fixture query","diagnostics":true});
            let response = reader
                .client
                .post(url)
                .bearer_auth(&second)
                .json(&admin)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 403);
            let empty = json!({"query":"fixture query","projects":["absent"]});
            assert!(roots(&reader.call(&first, 2, "search", empty).await).is_empty());
            assert_eq!(path_query(&reader, &first, ns).await.0, 429);
            let url = format!("{}/v1/namespaces/{ns}/fetch", reader.base);
            let response = reader
                .client
                .post(url)
                .bearer_auth(&key.secret)
                .json(&json!({"documents":[doc(1),doc(2)]}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let params = json!({"name":"search","arguments":{"query":"fixture query"}});
            let response = reader
                .rpc_at("/mcp/chatgpt", &key.secret, 3, "tools/call", params)
                .await;
            assert_eq!(response.status(), 200);
        }
        let expected = expected.as_array().unwrap();
        let count = expected.len() + usize::from(!queries.is_empty());
        let lines = wait_until("audit lines", timeout, poll, || {
            let text = std::fs::read_to_string(&log).unwrap_or_default();
            (text.matches('\n').count() >= count)
                .then_some(text)
                .ok_or(())
        });
        let mut diagnostics = scrape().await;
        reader.stop().await;
        diagnostics.push_str(&reader.stderr_text());
        let mode = std::fs::metadata(&log).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        for marker in [
            &first,
            &second,
            &key.secret,
            key.name,
            "fixture document",
            "http-1@example.test",
        ] {
            assert!(!lines.contains(marker) && !diagnostics.contains(marker));
        }
        for marker in ["fixture query", &hash, one, two, &deployment.doc(1)] {
            assert!(!diagnostics.contains(marker));
        }
        let rows: Vec<Value> = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), count);
        if !queries.is_empty() {
            assert_eq!(rows[expected.len()]["queries"], json!(["fixture query"]));
            continue;
        }
        assert!(!lines.contains("fixture query"));
        for (row, want) in rows.iter().zip(expected) {
            let time = row["time"].as_str().unwrap();
            assert!(time.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(time).is_ok());
            assert!(row["duration_ms"].is_u64());
            let actual = json!([
                row["client"],
                row["tool"],
                row["principal"],
                row["status"],
                row["documents"]
            ]);
            assert_eq!(&actual, want);
            let hits = want[4].as_array().unwrap().len();
            assert_eq!(row["hits"], hits);
            let sources = if hits == 0 {
                json!([])
            } else {
                json!(["incremental"])
            };
            assert_eq!(row["sources"], sources);
        }
    }
    let people = root.join("people");
    std::fs::write(&people, "http-1@example.test\nhttp-2@example.test\n").unwrap();
    let command = |args: &[&str]| {
        writer(&deployment.commit, &[key])
            .args(["writer", "audit"])
            .arg(&log)
            .args(args)
            .output()
            .unwrap()
    };
    let lookup = |args: &[&str]| {
        let out = command(args);
        assert!(out.status.success(), "{}", report(&out));
        String::from_utf8(out.stdout).unwrap()
    };
    let id = deployment.doc(1);
    let found = lookup(&["--document", &id, "--people", people.to_str().unwrap()]);
    assert!(
        found.contains(key.name)
            && found.contains("http-1@example.test")
            && !found.contains("http-2@example.test")
    );
    let then = "2000-01-01T00:00:00Z";
    let found = lookup(&["--person", "http-2@example.test", "--since", then]);
    assert!(found.contains(&deployment.doc(2)) && !found.contains(&id));
    assert!(lookup(&["--document", &id, "--until", then]).is_empty());
    assert!(lookup(&["--person", &key.name.to_uppercase()]).contains(&id));
    assert!(lookup(&["--person", "http-3@example.test"]).is_empty());
    for name in ["", "unknown@example.test"] {
        let out = command(&["--person", name]);
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("person or API key"));
    }
    for flag in ["--source", "--people"] {
        let out = command(&["--person", key.name, flag, people.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2));
    }
}

#[tokio::test]
#[ignore = "real HTTP MCP executable, pinned JWKS and local storage; scripts/ci"]
async fn oidc_and_keys_coexist() {
    let key = Key::new("nm-both-q7x", "FYRR_TEST_API_KEY_BOTH", 51, "usr:u1");
    let deployment = Deployment::new().await;
    let issuer = &deployment.issuer;
    let config = fyrr_core::config::load(&deployment.commit).unwrap().config;
    let mut team = directory_snapshot(&config, &issuer.url, 20);
    super::http_reader::publish_directory(&deployment.commit, &deployment.root, &mut team);
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    let mut reader = Reader::start(
        &deployment.worker,
        &deployment.root,
        &deployment.issuer,
        1000,
        1000,
    )
    .await;
    let token = deployment.issuer.token("subject-2", json!({}), json!({}));
    assert_eq!(
        roots(&reader.call(&token, 1, "search", search()).await),
        [deployment.doc(2)]
    );
    assert_eq!(
        roots(&reader.call(&key.secret, 2, "search", search()).await),
        [deployment.doc(1)]
    );
    // An unknown key and a garbage token are refused, and the challenge and the
    // OIDC metadata stay.
    for bearer in [secret(99), "not-a-token".to_owned()] {
        let refused = refusal(&reader, &bearer).await;
        assert_eq!(refused.0, 401);
        assert!(refused.2.unwrap().contains("resource_metadata"));
    }
    // Both refusals can be decided entirely from the keys already held.
    let mut forged = token.clone();
    let last = if token.ends_with('A') { 'B' } else { 'A' };
    forged.pop();
    forged.push(last);
    let bearers = [secret(99), forged];
    assert_eq!(
        unknown_credentials(&reader, &bearers).await,
        Vec::<String>::new()
    );
    let metadata = reader
        .client
        .get(format!(
            "{}/.well-known/oauth-protected-resource",
            reader.base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(metadata.status(), 200);
    reader.stop().await;

    audit(&deployment, &key, &team).await;

    // Twenty people share one published group. Use the shipped admission
    // cache and leave both request limits out of the reader configuration.
    let shipped = deployment.shipped();
    let mut defaults = Reader::start_appended(&shipped, &deployment.root, |address, base| {
        format!("\n[identity.oidc]\nissuer='{0}'\naudience='fyrr-http-test'\njwks_url='{0}/jwks'\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n", issuer.url)
    }).await;
    let tokens: Vec<_> = (0..20)
        .map(|i| issuer.token(&format!("subject-{i}"), json!({}), json!({})))
        .collect();
    let ping = async |token: &str, want: u16| {
        let response = defaults.rpc(token, 1, "ping", json!({})).await;
        assert_eq!(response.status(), want);
        response.bytes().await.unwrap();
    };
    let start = std::time::Instant::now();
    for token in &tokens {
        for _ in 0..30 {
            ping(token, 200).await;
        }
    }
    // A JSON query and MCP calls spend one allowance, once per request.
    for (token, used) in [(&tokens[0], 30), (&key.secret, 0)] {
        assert_eq!(
            path_query(&defaults, token, &deployment.namespace).await.0,
            200
        );
        for _ in used + 1..120 {
            ping(token, 200).await;
        }
        ping(token, 429).await;
    }
    // 600 + 90 + 120 + 390 = 1200. A different user still has quota.
    for token in &tokens[1..14] {
        for _ in 0..30 {
            ping(token, 200).await;
        }
    }
    ping(&tokens[19], 429).await;
    assert!(start.elapsed() < Duration::from_secs(60));
    defaults.stop().await;

    let mut limited = Reader::start(&shipped, &deployment.root, issuer, 120, 1).await;
    assert_eq!(
        limited.rpc(&tokens[0], 1, "ping", json!({})).await.status(),
        200
    );
    assert_eq!(
        limited.rpc(&tokens[1], 2, "ping", json!({})).await.status(),
        429
    );
    limited.stop().await;
    for (server, kinds) in [
        (&defaults, &["user", "key", "reader"][..]),
        (&limited, &["group"][..]),
    ] {
        let log = server.stderr_text();
        let limits: Vec<_> = log
            .lines()
            .filter_map(|line| line.strip_prefix("telemetry rate_limited limit="))
            .collect();
        assert_eq!(limits, kinds);
        for private in [
            key.name,
            &key.secret,
            "subject-",
            "http-0@example.test",
            "grp:team",
            &team.groups[0].token,
            &team.users[0].key,
        ] {
            assert!(!log.contains(private));
        }
    }

    // A reader whose own configuration declares no key takes a published key
    // for an OIDC token and refuses it with the OIDC challenge.
    std::fs::write(&deployment.worker, &deployment.base_worker).unwrap();
    let mut oidc_only = Reader::start(
        &deployment.worker,
        &deployment.root,
        &deployment.issuer,
        1000,
        1000,
    )
    .await;
    assert_eq!(
        roots(&oidc_only.call(&token, 3, "search", search()).await),
        [deployment.doc(2)]
    );
    let refused = refusal(&oidc_only, &key.secret).await;
    assert_eq!(refused.0, 401);
    assert!(refused.2.unwrap().contains("resource_metadata"));
    assert_eq!(
        unknown_credentials(&oidc_only, &bearers).await,
        Vec::<String>::new()
    );
    oidc_only.stop().await;
}

#[tokio::test]
#[ignore = "real writer, HTTP MCP executable and local storage; scripts/ci"]
async fn deployment_keys_carry_roles_and_a_namespace_prefix() {
    let deployment = Deployment::new().await;
    let (matching, other) = (
        deployment.namespace[..2].to_owned(),
        format!("{}-other", deployment.namespace),
    );
    let reads = Key::new("nm-reads-q7x", "FYRR_TEST_API_KEY_READS", 81, "usr:u1");
    let writes = Key {
        extra: "roles=['write']".into(),
        ..Key::new("nm-writes-q7x", "FYRR_TEST_API_KEY_WRITES", 82, "")
    };
    let both = Key {
        extra: format!("roles=['read','write']\nnamespace_prefix='{matching}'"),
        ..Key::new("nm-both-q7x", "FYRR_TEST_API_KEY_BOTH", 83, "usr:u2")
    };
    let elsewhere = Key {
        extra: format!("namespace_prefix='{other}'"),
        ..Key::new("nm-else-q7x", "FYRR_TEST_API_KEY_ELSE", 84, "usr:u3")
    };
    let all = [&reads, &writes, &both, &elsewhere];
    let published = deployment.publish(&all, &all, "");
    assert!(published.status.success(), "{}", report(&published));
    let keys = |present: &[&Key]| {
        writer(&deployment.commit, present)
            .args(["writer", "keys"])
            .output()
            .unwrap()
    };

    // A reader that checks its version once a second.
    let fast = deployment.root.join("fast.toml");
    std::fs::write(
        &fast,
        std::fs::read_to_string(deployment.shipped())
            .unwrap()
            .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let mut reader = Reader::start_appended(&fast, &deployment.root, key_http).await;
    let output = keys(&all);
    assert!(output.status.success(), "{}", report(&output));
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("\"changed\":false"),
        "a current artifact is not written again: {}",
        report(&output)
    );
    // A key that does not hold `read`, or acts in other namespaces only, is
    // refused with one code on every route; within two version checks.
    let forbidden = |status: u16, body: &str| {
        assert_eq!(status, 403);
        assert_eq!(body, "{\"error\":\"forbidden\"}");
    };
    for key in [&writes, &elsewhere] {
        let (status, body, _) = refusal(&reader, &key.secret).await;
        forbidden(status, &body);
        let response = reader
            .client
            .post(format!(
                "{}/v1/namespaces/{}/query",
                reader.base, deployment.namespace
            ))
            .bearer_auth(&key.secret)
            .json(&json!({"query":"fixture query"}))
            .send()
            .await
            .unwrap();
        forbidden(response.status().as_u16(), &response.text().await.unwrap());
    }
    // A published key is judged after its body: one short of a byte is waited
    // for, also for a key that acts in other namespaces only.
    let short = raw(
        &reader,
        "POST",
        &format!("/v1/namespaces/{}/query", deployment.namespace),
        &format!("Authorization: Bearer {}\r\n", elsewhere.secret),
        "{\"query\":\"fixture query\"}",
        None,
    )
    .await;
    assert!(short.starts_with("http/1.1 408 "), "{short}");
    assert_eq!(refusal(&reader, &reads.secret).await.0, 200);
    assert_eq!(refusal(&reader, &both.secret).await.0, 200);
    assert_eq!(refusal(&reader, &secret(99)).await.0, 401);

    // The artifact holds hashes with roles and prefixes, nothing else of a key.
    let cfg = fyrr_core::config::load(&deployment.worker).unwrap().config;
    let (store, root) = fyrr_storage::namespace_store(&cfg).unwrap();
    let artifact: fyrr_core::identity::ApiKeysArtifact = fyrr_storage::read_contract(
        store.as_ref(),
        &fyrr_storage::deployment_root(&root).join(fyrr_storage::API_KEYS_FILE),
    )
    .await
    .unwrap();
    let grant = artifact
        .grant(&fyrr_storage::api_key_deployment_hash(&cfg, &both.secret).unwrap())
        .expect("a grant per key");
    assert_eq!(grant.roles, [ApiKeyRole::Read, ApiKeyRole::Write]);
    assert_eq!(grant.namespace_prefix.as_deref(), Some(matching.as_str()));
    let text = String::from_utf8(write_contract(&artifact)).unwrap();
    let log = reader.stderr_text();
    for key in all {
        for secret in [
            key.secret.as_str(),
            &key.secret["fyrr_key_".len()..],
            key.name,
        ] {
            assert!(!text.contains(secret), "the artifact holds {secret}");
            assert!(!log.contains(secret), "the reader's log holds {secret}");
        }
    }

    // Dropping a key from the artifact alone refuses it at the readers within
    // two version checks; the identity of the namespace is not republished.
    let kept = [&writes, &both, &elsewhere];
    let tables: String = kept.iter().map(|key| key.table()).collect();
    std::fs::write(
        &deployment.commit,
        format!("{}{tables}", deployment.base_commit),
    )
    .unwrap();
    let output = keys(&kept);
    assert!(output.status.success(), "{}", report(&output));
    wait_until_async(
        "a removed key is refused",
        Duration::from_secs(6),
        Duration::from_millis(250),
        async || {
            let status = refusal(&reader, &reads.secret).await.0;
            (status == 401).then_some(()).ok_or(status)
        },
    )
    .await;
    assert_eq!(refusal(&reader, &both.secret).await.0, 200);
    reader.stop().await;
}

/// What a caller is told with `token` on the JSON route of `namespace`.
async fn path_query(reader: &Reader, token: &str, namespace: &str) -> (u16, Value) {
    let response = reader
        .client
        .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
        .bearer_auth(token)
        .json(&search())
        .send()
        .await
        .unwrap();
    (
        response.status().as_u16(),
        response.json().await.unwrap_or(Value::Null),
    )
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable, pinned JWKS and local storage; scripts/ci"]
async fn an_oidc_subject_reads_the_configured_namespace_only() {
    let deployment = Deployment::new().await;
    // Another namespace in the same storage, published with the same documents,
    // members and directory, which a reader can open.
    let second = deployment.sibling("oidc", &[]);
    let config = deployment.root.join("oidc.toml");
    let directory = deployment.root.join("oidc-directory.json");
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    std::fs::write(
        &directory,
        write_contract(&directory_snapshot(&loaded, &deployment.issuer.url, 4)),
    )
    .unwrap();
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        &format!(
            "snapshot_file='{}'",
            deployment.root.join("http-directory.json").display()
        ),
        &format!("snapshot_file='{}'", directory.display()),
        1,
    );
    std::fs::write(&config, text).unwrap();
    let members = worker_command(&config)
        .args(["writer", "sync", "incremental", "--kind", "members"])
        .output()
        .unwrap();
    assert!(members.status.success(), "{}", report(&members));
    for args in [
        &["writer", "sync", "--directory"][..],
        &["writer", "commit"],
    ] {
        let output = host_command(&config).args(args).output().unwrap();
        assert!(output.status.success(), "{args:?}: {}", report(&output));
    }
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let metrics = reserve.local_addr().unwrap();
    drop(reserve);
    let issuer = &deployment.issuer;
    let mut reader = Reader::start_appended(&deployment.worker, &deployment.root, |address, base| {
        format!("\n[identity.oidc]\nissuer='{0}'\naudience='fyrr-http-test'\njwks_url='{0}/jwks'\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nmetrics_listen='{metrics}'\n", issuer.url)
    })
    .await;
    let token = issuer.token("subject-2", json!({}), json!({}));
    let (status, body) = path_query(&reader, &token, &deployment.namespace).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["hits"][0]["root_id"], deployment.doc(2), "{body}");

    // Any other name, whether a namespace of that name exists or not, is
    // refused as one the subject is not bound in, and no namespace is opened
    // for it.
    let unbound = (503, json!({"error":"authorization_unavailable"}));
    let missing = format!("{}-missing", deployment.namespace);
    for name in [second.as_str(), missing.as_str()] {
        assert_eq!(path_query(&reader, &token, name).await, unbound, "{name}");
    }
    let scrape = reader
        .client
        .get(format!("http://{metrics}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        scrape.contains("\nfyrr_reader_open_namespaces 1\n"),
        "{scrape}"
    );
    reader.stop().await;
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_reader_serves_the_namespace_its_path_names() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let both = Key::new("nm-both-p4z", "FYRR_TEST_API_KEY_BOTH", 61, "usr:u1");
    let only = Key::new("nm-only-p4z", "FYRR_TEST_API_KEY_ONLY", 62, "usr:u2");
    let elsewhere = Key {
        extra: "namespace_prefix='zz'".into(),
        ..Key::new("nm-else-p4z", "FYRR_TEST_API_KEY_ELSE", 63, "usr:u1")
    };
    let all = [&both, &only, &elsewhere];
    let published = deployment.publish(&all, &all, "");
    assert!(published.status.success(), "{}", report(&published));
    // `only` is declared for the first namespace alone.
    let second = deployment.sibling("two", &[&both, &elsewhere]);
    let mut reader = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;
    let roots = |body: &Value| -> Vec<String> {
        body["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect()
    };

    // The namespace the path names is opened on its first request, and the
    // key reads there what its readers say; the configured one still serves.
    let (status, body) = path_query(&reader, &both.secret, &second).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(roots(&body), [deployment.doc(1)]);
    let (status, body) = path_query(&reader, &both.secret, &deployment.namespace).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(roots(&body), [deployment.doc(1)]);

    // A key declared for the first namespace alone does not read the other.
    let unbound = path_query(&reader, &only.secret, &second).await;
    assert_eq!(unbound, (401, json!({"error":"unauthorized"})));
    // A namespace that does not exist answers a caller that may read there as
    // one that is not bound, and a caller that may not read it as it does
    // for one that exists, whatever the name looks like.
    let missing = format!("{}-missing", deployment.namespace);
    assert_eq!(path_query(&reader, &only.secret, &missing).await, unbound);
    assert_eq!(path_query(&reader, &both.secret, &missing).await, unbound);
    let forbidden = (403, json!({"error":"forbidden"}));
    for name in [second.as_str(), missing.as_str(), "Bad_Name", "a%2Fb", ""] {
        assert_eq!(
            path_query(&reader, &elsewhere.secret, name).await,
            forbidden,
            "{name:?}"
        );
    }
    for name in ["Bad_Name", "a%2Fb", ""] {
        assert_eq!(
            path_query(&reader, &both.secret, name).await,
            (404, json!({"error":"invalid_argument"})),
            "{name:?}"
        );
    }

    // MCP keeps serving the configured namespace only.
    assert_eq!(
        roots(&reader.call(&both.secret, 1, "search", search()).await["structuredContent"]),
        [deployment.doc(1)]
    );
    reader.stop().await;
}

/// What a caller is told with `token` on the prewarm route of `namespace`: the
/// status and the body's text.
async fn prewarm(reader: &Reader, token: &str, namespace: &str, body: &str) -> (u16, String) {
    let response = reader
        .client
        .post(format!("{}/v1/namespaces/{namespace}/prewarm", reader.base))
        .bearer_auth(token)
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    if status == 503 {
        assert_eq!(response.headers()["retry-after"], "1");
    }
    (status, response.text().await.unwrap())
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_prewarm_is_refused_as_a_query_and_gets_a_namespace_ready() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let both = Key::new("nm-both-w4z", "FYRR_TEST_API_KEY_BOTH", 61, "usr:u1");
    let only = Key::new("nm-only-w4z", "FYRR_TEST_API_KEY_ONLY", 62, "usr:u2");
    let elsewhere = Key {
        extra: "namespace_prefix='zz'".into(),
        ..Key::new("nm-else-w4z", "FYRR_TEST_API_KEY_ELSE", 63, "usr:u1")
    };
    let writes = Key {
        extra: "roles=['write','admin','list']".into(),
        ..Key::new("nm-writes-w4z", "FYRR_TEST_API_KEY_WRITES", 64, "")
    };
    let all = [&both, &only, &elsewhere, &writes];
    let published = deployment.publish(&all, &all, "");
    assert!(published.status.success(), "{}", report(&published));
    // `only` is declared for the first namespace alone.
    let second = deployment.sibling("two", &[&both, &elsewhere, &writes]);
    let cold = deployment.sibling("cold", &[&both]);
    let shipped = deployment.shipped();
    let mut reader = Reader::start_appended(&shipped, &deployment.root, key_http).await;
    let missing = format!("{}-missing", deployment.namespace);

    // Every refusal is that of a query, for the same caller and name, whether
    // the namespace exists or not.
    for (key, names) in [
        (&only.secret, &[second.as_str(), missing.as_str()][..]),
        (&both.secret, &[missing.as_str(), "Bad_Name", "a%2Fb", ""]),
        (
            &elsewhere.secret,
            &[second.as_str(), missing.as_str(), "Bad_Name", ""],
        ),
        (&writes.secret, &[second.as_str(), missing.as_str()]),
        (&secret(99), &[second.as_str(), missing.as_str()]),
    ] {
        for name in names {
            let (status, body) = prewarm(&reader, key, name, "").await;
            assert_ne!(status, 202, "{name:?}");
            let refused = (status, serde_json::from_str(&body).unwrap());
            assert_eq!(path_query(&reader, key, name).await, refused, "{name:?}");
        }
    }
    for body in ["{\"x\":1}", "[]", "{"] {
        assert_eq!(
            prewarm(&reader, &both.secret, &cold, body).await,
            (400, "{\"error\":\"invalid_argument\"}".to_owned()),
            "{body}"
        );
    }
    let get = reader
        .client
        .get(format!("{}/v1/namespaces/{second}/prewarm", reader.base))
        .bearer_auth(&both.secret)
        .send();
    assert_eq!(get.await.unwrap().status(), 405);

    // Nothing above opened `cold`: its first query reads from storage, and one
    // that asks for nothing more does not.
    // It prepares the namespace: a loaded host gets the time to.
    let response = reader
        .client
        .post(format!("{}/v1/namespaces/{cold}/query", reader.base))
        .bearer_auth(&both.secret)
        .json(&json!({"query":"fixture query","sources":["incremental"],"limit":5,"deadline_ms":120_000}))
        .timeout(Duration::from_secs(120))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body: Value = response.json().await.unwrap_or(Value::Null);
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(1)]);
    let telemetry = &body["metadata"]["telemetry"];
    assert_eq!(telemetry["cache"], "cold", "{body}");
    let (_, body) = path_query(&reader, &both.secret, &cold).await;
    assert_eq!(hits_of(&body), [deployment.doc(1)]);
    assert_ne!(body["metadata"]["telemetry"]["cache"], "cold", "{body}");

    // One that was prewarmed reads nothing from storage in its first query.
    let name = deployment.sibling("warm", &[&both]);
    for body in ["", "{}"] {
        let started = (202, String::new());
        assert_eq!(prewarm(&reader, &both.secret, &name, body).await, started);
    }
    warmed(&reader, &name, 120).await;
    let (status, body) = path_query(&reader, &both.secret, &name).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(1)]);
    let telemetry = &body["metadata"]["telemetry"];
    assert_ne!(telemetry["cache"], "cold", "{body}");
    assert_eq!(telemetry["s3_requests"], 0, "{body}");
    // The configured namespace takes one, too.
    let configured = prewarm(&reader, &both.secret, &deployment.namespace, "").await;
    assert_eq!(configured.0, 202);
    reader.stop().await;
}

/// What a caller is told with `token` on the report route of `namespace`.
async fn report_of(reader: &Reader, token: &str, namespace: &str) -> (u16, Value) {
    let response = reader
        .client
        .get(format!("{}/v1/namespaces/{namespace}", reader.base))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    (
        response.status().as_u16(),
        response.json().await.unwrap_or(Value::Null),
    )
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_namespace_report_needs_the_admin_or_list_role() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let reads = Key::new("nm-reads-r5k", "FYRR_TEST_API_KEY_READS", 71, "usr:u1");
    let lists = Key {
        extra: "roles=['list']".into(),
        ..Key::new("nm-lists-r5k", "FYRR_TEST_API_KEY_LISTS", 72, "")
    };
    let admins = Key {
        extra: "roles=['admin']".into(),
        ..Key::new("nm-admin-r5k", "FYRR_TEST_API_KEY_ADMIN", 73, "")
    };
    let elsewhere = Key {
        extra: "roles=['admin']\nnamespace_prefix='zz'".into(),
        ..Key::new("nm-else-r5k", "FYRR_TEST_API_KEY_ELSE", 74, "")
    };
    let all = [&reads, &lists, &admins, &elsewhere];
    let published = deployment.publish(&all, &all, "");
    assert!(published.status.success(), "{}", report(&published));
    let second = deployment.sibling("report", &all);
    let mut reader = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;

    // A key with `list` or `admin` reads the report of a namespace it may act
    // in: the configured one and one its path names.
    for key in [&lists, &admins] {
        for namespace in [&deployment.namespace, &second] {
            let (status, body) = report_of(&reader, &key.secret, namespace).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["namespace"], *namespace);
            assert!(body["rows"].as_u64().unwrap() >= 4, "{body}");
            assert!(body["logical_bytes"].as_u64().unwrap() > 0, "{body}");
            assert!(body["first_published_at"].is_string(), "{body}");
            assert!(body["last_write_at"].is_string(), "{body}");
            // A connector namespace declares the columns of its metadata fields,
            // in the settings only.
            assert!(body.get("schema").is_none(), "{body}");
            assert_eq!(
                body["settings"]["attributes"],
                json!({"title":"string","team":"string","status":"string",
                    "labels":{"array":"string"},"created_at":"datetime"})
            );
            assert_eq!(body["read_only"], false);
            // The distance and the element type are reported, also the defaults,
            // in the settings only.
            for (key, value) in [("dense_metric", "cosine"), ("dense_element", "f16")] {
                assert_eq!(body["settings"][key], value);
                assert!(body.get(key).is_none(), "{body}");
            }
            assert!(body["settings"]["embedding"]["model"].is_string(), "{body}");
            assert_eq!(body["unindexed"], json!({"rows":0,"logical_bytes":0}));
        }
    }

    // A frozen namespace reports it once the reader's head is current.
    let mut freeze = worker_command(&deployment.root.join("report.toml"));
    for key in all {
        freeze.env(key.variable, &key.secret);
    }
    let frozen = freeze
        .args(["writer", "namespace", "read-only", "true"])
        .output()
        .unwrap();
    assert!(frozen.status.success(), "{}", report(&frozen));
    wait_until_async(
        "the report shows the namespace read-only",
        Duration::from_secs(60),
        Duration::from_millis(200),
        async || {
            let (status, body) = report_of(&reader, &admins.secret, &second).await;
            assert_eq!(status, 200, "{body}");
            (body["read_only"] == true).then_some(()).ok_or(body)
        },
    )
    .await;

    // A key that reads, or acts in other namespaces only, is refused; so is a
    // secret nobody published, a caller without one, and a write to the route.
    let forbidden = (403, json!({"error":"forbidden"}));
    assert_eq!(
        report_of(&reader, &reads.secret, &deployment.namespace).await,
        forbidden
    );
    assert_eq!(
        report_of(&reader, &elsewhere.secret, &deployment.namespace).await,
        forbidden
    );
    assert_eq!(
        report_of(&reader, &secret(99), &deployment.namespace).await,
        (401, json!({"error":"unauthorized"}))
    );
    let anonymous = reader
        .client
        .get(format!(
            "{}/v1/namespaces/{}",
            reader.base, deployment.namespace
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    // HEAD is answered from the GET route and needs the same key.
    let head = |token: Option<&str>| {
        let request = reader.client.head(format!(
            "{}/v1/namespaces/{}",
            reader.base, deployment.namespace
        ));
        match token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
        .send()
    };
    assert_eq!(head(None).await.unwrap().status(), 401);
    assert_eq!(head(Some(&reads.secret)).await.unwrap().status(), 403);
    assert_eq!(head(Some(&admins.secret)).await.unwrap().status(), 200);
    let post = reader
        .client
        .post(format!(
            "{}/v1/namespaces/{}",
            reader.base, deployment.namespace
        ))
        .bearer_auth(&admins.secret)
        .send()
        .await
        .unwrap();
    assert_eq!(post.status(), 405);
    // A namespace that does not exist is one the key is not bound in.
    let missing = format!("{}-missing", deployment.namespace);
    assert_eq!(
        report_of(&reader, &admins.secret, &missing).await,
        (401, json!({"error":"unauthorized"}))
    );
    // Created again and not yet published: the reader has no publication of the
    // new namespace, and never reports the one it replaced.
    let config = deployment.root.join("report.toml");
    for args in [
        &["writer", "namespace", "delete", "--delete-data", &second][..],
        &["writer", "namespace", "create"],
    ] {
        let output = writer(&super::namespaces::quick_lease(&config), &all)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {}", report(&output));
    }
    assert_eq!(
        report_of(&reader, &admins.secret, &second).await,
        (503, json!({"error":"authorization_unavailable"}))
    );
    reader.stop().await;
}

/// What a caller is told with `token` on the listing route, for `query`.
pub(super) async fn listed_by(reader: &Reader, token: &str, query: &str) -> (u16, Value) {
    let response = reader
        .client
        .get(format!("{}/v1/namespaces{query}", reader.base))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    (
        response.status().as_u16(),
        response.json().await.unwrap_or(Value::Null),
    )
}

pub(super) fn collect_page<'a>(
    page: &'a Value,
    names: &mut Vec<String>,
    size: usize,
) -> Option<&'a str> {
    let batch = page["namespaces"].as_array().unwrap();
    assert!(batch.len() <= size);
    names.extend(batch.iter().map(|name| name.as_str().unwrap().to_owned()));
    let cursor = page.get("next_cursor")?.as_str().unwrap();
    assert!(
        !cursor.is_empty()
            && cursor
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.~".contains(&b))
    );
    Some(cursor)
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn namespaces_are_listed_within_the_prefix_of_the_key() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let main = deployment.namespace.clone();
    let reads = Key::new("ls-reads-r5k", "FYRR_TEST_API_KEY_READS", 81, "usr:u1");
    let lists = Key {
        extra: "roles=['list']".into(),
        ..Key::new("ls-lists-r5k", "FYRR_TEST_API_KEY_LISTS", 82, "")
    };
    let scoped = Key {
        extra: format!("roles=['admin']\nnamespace_prefix='{main}-b'"),
        ..Key::new("ls-scope-r5k", "FYRR_TEST_API_KEY_SCOPE", 83, "")
    };
    let all = [&reads, &lists, &scoped];
    let published = deployment.publish(&all, &all, "");
    assert!(published.status.success(), "{}", report(&published));
    let alpha = deployment.sibling("alpha", &all);
    let beta = deployment.sibling("beta", &all);
    let mut reader = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;

    let names = |names: &[&str]| (200, json!({"namespaces":names}));
    // A key with `list` sees every namespace, in name order, and filters them.
    let every = [main.as_str(), alpha.as_str(), beta.as_str()];
    assert_eq!(listed_by(&reader, &lists.secret, "").await, names(&every));
    assert_eq!(
        listed_by(&reader, &lists.secret, &format!("?prefix={main}-")).await,
        names(&[&alpha, &beta])
    );
    assert_eq!(
        listed_by(&reader, &lists.secret, &format!("?prefix={main}-a")).await,
        names(&[&alpha])
    );
    assert_eq!(
        listed_by(&reader, &lists.secret, "?prefix=zz").await,
        names(&[])
    );
    // A key limited to a prefix sees the namespaces under it alone, whatever
    // the query asks: the configured namespace and the others are not listed.
    assert_eq!(
        listed_by(&reader, &scoped.secret, "").await,
        names(&[&beta])
    );
    assert_eq!(
        listed_by(&reader, &scoped.secret, &format!("?prefix={main}")).await,
        names(&[&beta])
    );
    assert_eq!(
        listed_by(&reader, &scoped.secret, &format!("?prefix={main}-a")).await,
        names(&[])
    );
    // A key that only reads, a secret nobody published and a caller without
    // one are refused, and so is a query the route does not take.
    assert_eq!(
        listed_by(&reader, &reads.secret, "").await,
        (403, json!({"error":"forbidden"}))
    );
    assert_eq!(
        listed_by(&reader, &secret(99), "").await,
        (401, json!({"error":"unauthorized"}))
    );
    let url = format!("{}/v1/namespaces", reader.base);
    assert_eq!(reader.client.get(&url).send().await.unwrap().status(), 401);
    let head = reader.client.head(&url).bearer_auth(&lists.secret);
    assert_eq!(head.send().await.unwrap().status(), 200);
    for query in [
        "?prefix=",
        "?prefix=A",
        "?other=1",
        "?prefix=a&prefix=b",
        "?page_size=0",
        "?page_size=1001",
        "?page_size=x",
        "?page_size=1&page_size=2",
        "?page_size=1&cursor=",
        "?page_size=1&cursor=%",
    ] {
        assert_eq!(
            listed_by(&reader, &lists.secret, query).await,
            (400, json!({"error":"invalid_argument"})),
            "{query}"
        );
    }
    let post = reader.client.post(&url).bearer_auth(&lists.secret);
    assert_eq!(post.send().await.unwrap().status(), 405);

    let first = format!("?prefix={main}&page_size=1");
    let (status, page) = listed_by(&reader, &lists.secret, &first).await;
    assert_eq!(status, 200, "{page}");
    let mut found = Vec::new();
    let cursor = collect_page(&page, &mut found, 1).unwrap();
    let next = format!("{first}&cursor={cursor}");
    let stale = (409, json!({"error":"stale_cursor"}));
    for (key, query) in [
        (&lists.secret, format!("{next}A")),
        (&scoped.secret, next.clone()),
        (
            &lists.secret,
            format!("?prefix={main}-&page_size=1&cursor={cursor}"),
        ),
        (
            &lists.secret,
            format!("?prefix={main}&page_size=2&cursor={cursor}"),
        ),
    ] {
        assert_eq!(listed_by(&reader, key, &query).await, stale);
    }
    assert_eq!(
        listed_by(&reader, &lists.secret, &format!("?cursor={cursor}")).await,
        (400, json!({"error":"invalid_argument"}))
    );
    assert_eq!(listed_by(&reader, &reads.secret, &next).await.0, 403);
    assert_eq!(listed_by(&reader, &secret(99), &next).await.0, 401);
    reader.stop().await;
    reader = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;
    let mut query = next.clone();
    for _ in 0..8 {
        let (status, page) = listed_by(&reader, &lists.secret, &query).await;
        assert_eq!(status, 200, "{page}");
        let Some(cursor) = collect_page(&page, &mut found, 1) else {
            break;
        };
        query = format!("{first}&cursor={cursor}");
    }
    found.sort_unstable();
    assert_eq!(found, every);

    let dir = super::namespaces::storage_of(&deployment.worker).join("namespaces");
    let mut expected = Vec::new();
    for count in [0, 10_000, 10_001] {
        for i in expected.len()..count {
            let name = if i % 100 == 0 {
                format!("export-{i}")
            } else {
                format!("export-hot-{i}")
            };
            std::fs::create_dir(dir.join(&name)).unwrap();
            expected.push(name);
        }
        expected.sort_unstable();
        let unpaged = listed_by(&reader, &lists.secret, "?prefix=export-").await;
        if count <= 10_000 {
            assert_eq!(unpaged, (200, json!({"namespaces":expected})));
        } else {
            assert_eq!(unpaged, (400, json!({"error":"too_many_namespaces"})));
        }
        let start = "?prefix=export-&page_size=1000";
        let mut query = start.to_owned();
        let mut found = Vec::new();
        for _ in 0..16 {
            let (status, page) = listed_by(&reader, &lists.secret, &query).await;
            assert_eq!(status, 200, "{page}");
            let Some(cursor) = collect_page(&page, &mut found, 1000) else {
                break;
            };
            query = format!("{start}&cursor={cursor}");
        }
        found.sort_unstable();
        assert_eq!(found, expected);
    }
    assert_eq!(listed_by(&reader, &lists.secret, &next).await, stale);
    let (_, page) = listed_by(&reader, &lists.secret, "?page_size=1").await;
    let cursor = page["next_cursor"].as_str().unwrap();
    let revoked = deployment.keys(&[&reads, &scoped]);
    assert!(revoked.status.success(), "{}", report(&revoked));
    let resume = format!("?page_size=1&cursor={cursor}");
    assert_eq!(listed_by(&reader, &lists.secret, &resume).await.0, 401);
    reader.stop().await;
}

/// The root IDs a JSON route answered with.
fn hits_of(body: &Value) -> Vec<String> {
    body["hits"]
        .as_array()
        .map(|hits| {
            hits.iter()
                .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn an_idle_namespace_answers_from_a_head_read_after_its_request() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = Key::new("nm-idle-p4z", "FYRR_TEST_API_KEY_IDLE", 65, "usr:u1");
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    let second = deployment.sibling("idle", &[&key]);
    // A reader as it ships, with checks every second.
    let config = deployment.root.join("idle-reader.toml");
    let text = std::fs::read_to_string(deployment.shipped()).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let mut reader = Reader::start_appended(&config, &deployment.root, key_http).await;
    let (status, body) = path_query(&reader, &key.secret, &second).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(1)]);

    // No request for several intervals, then its source is retired. The next
    // request must not be answered from the view the namespace held.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let sibling = deployment.root.join("idle.toml");
    for args in [
        &["writer", "source", "retire", "incremental"][..],
        &["writer", "commit"],
    ] {
        let output = worker_command(&sibling)
            .env(key.variable, &key.secret)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {}", report(&output));
    }
    let (status, body) = path_query(&reader, &key.secret, &second).await;
    assert!(
        status != 200 || hits_of(&body).is_empty(),
        "answered {status} {body} after the source was retired"
    );
    reader.stop().await;
}

/// A namespace replaced while its first request opens it is refused, and the
/// next request opens the one that replaced it: no row of it is served under
/// the policy of the first.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_namespace_replaced_during_its_first_open_is_not_served_under_the_old_policy() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = |readers| Key::new("nm-open-p4z", "FYRR_TEST_API_KEY_OPEN", 66, readers);
    let (old, new) = (key("usr:u1"), key("usr:u2"));
    let published = deployment.publish(&[&old], &[&old], "");
    assert!(published.status.success(), "{}", report(&published));
    let name = deployment.sibling("open", &[&old]);
    let sibling = deployment.root.join("open.toml");
    let first = super::hosts::publication(&sibling).await.1;

    let (gate, hook) = super::mirror::held_open(&name);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (endpoint, proxy) = super::boundary::proxy_at_boundary("local-storage".into(), stop, hook);
    let observed = deployment.root.join("observed.toml");
    std::fs::write(
        &observed,
        std::fs::read_to_string(deployment.shipped())
            .unwrap()
            .replace_exactly("local-storage", &endpoint, 1),
    )
    .unwrap();
    let mut reader = Reader::start_appended(&observed, &deployment.root, key_http).await;
    let opening = tokio::spawn(
        reader
            .client
            .post(format!("{}/v1/namespaces/{name}/query", reader.base))
            .bearer_auth(&old.secret)
            .json(&json!({"query":"fixture query","deadline_ms":120_000}))
            .timeout(Duration::from_secs(120))
            .send(),
    );
    gate.entered();
    let deleted = writer(&super::namespaces::quick_lease(&sibling), &[&old])
        .args(["writer", "namespace", "delete", "--delete-data", &name])
        .output()
        .unwrap();
    assert!(deleted.status.success(), "{}", report(&deleted));
    assert_eq!(deployment.sibling("open", &[&new]), name);
    let second = super::hosts::publication(&sibling).await.1;
    assert_eq!(second.lance_version, first.lance_version);
    assert_ne!(second.incarnation, first.incarnation);
    gate.release();

    let refused = opening.await.unwrap().unwrap();
    assert_eq!(refused.status().as_u16(), 503);
    assert_eq!(refused.headers()["retry-after"], "1");
    assert_eq!(
        refused.json::<Value>().await.unwrap(),
        json!({"error":"authorization_unavailable"})
    );
    let (status, body) = path_query(&reader, &new.secret, &name).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(2)]);
    assert_eq!(body["metadata"]["publication_id"], second.publication_id);
    reader.stop().await;
    drop(gate);
    drop(proxy);
}

/// A prewarm of a namespace that is deleted while its open runs is refused as a
/// query is, once the head it holds is too old; the one that takes its place is
/// opened under its own identity.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_namespace_replaced_during_a_prewarm_is_not_served_under_the_old_identity() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = |readers| Key::new("nm-swap-p4z", "FYRR_TEST_API_KEY_SWAP", 68, readers);
    let (old, new) = (key("usr:u1"), key("usr:u2"));
    let other = Key::new("nm-left-p4z", "FYRR_TEST_API_KEY_LEFT", 69, "usr:u1");
    let published = deployment.publish(&[&old, &other], &[&old, &other], "");
    assert!(published.status.success(), "{}", report(&published));
    let name = deployment.sibling("swap", &[&old, &other]);
    let sibling = deployment.root.join("swap.toml");
    let first = super::hosts::publication(&sibling).await.1;

    let (gate, hook) = super::mirror::held_open(&name);
    let mut reader = Observed::start(&deployment, "1s", hook).await;
    let started = (202, String::new());
    assert_eq!(prewarm(&reader, &old.secret, &name, "").await, started);
    gate.entered();
    let deleted = writer(&super::namespaces::quick_lease(&sibling), &[&old, &other])
        .args(["writer", "namespace", "delete", "--delete-data", &name])
        .output()
        .unwrap();
    assert!(deleted.status.success(), "{}", report(&deleted));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let unauthorized = (401, json!({"error":"unauthorized"}));
    let gone = prewarm(&reader, &old.secret, &name, "").await;
    assert_eq!(
        (gone.0, serde_json::from_str(&gone.1).unwrap()),
        unauthorized
    );
    assert_eq!(path_query(&reader, &old.secret, &name).await, unauthorized);

    // The namespace that takes its place binds `old`'s secret to other rows,
    // and `other` to none.
    assert_eq!(deployment.sibling("swap", &[&new]), name);
    let second = super::hosts::publication(&sibling).await.1;
    assert_eq!(second.lance_version, first.lance_version);
    assert_ne!(second.incarnation, first.incarnation);
    gate.release();
    let refused = prewarm(&reader, &other.secret, &name, "").await;
    assert_eq!(
        (refused.0, serde_json::from_str(&refused.1).unwrap()),
        unauthorized
    );
    // The open that ends joins the request that asks for it, as it does on a
    // query: it may be refused once.
    let body = wait_until_async(
        "the new key's query is answered",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || match path_query(&reader, &new.secret, &name).await {
            (200, body) => Ok(body),
            (status, body) => Err((status, body, reader.stderr_text())),
        },
    )
    .await;
    assert_eq!(hits_of(&body), [deployment.doc(2)]);
    assert_eq!(body["metadata"]["publication_id"], second.publication_id);
    assert_eq!(
        path_query(&reader, &other.secret, &name).await,
        unauthorized
    );
    reader.stop().await;
    drop(gate);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_query_is_answered_from_a_namespace_replaced_before_its_open() {
    replaced_before_its_open("query", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_prewarm_warms_a_namespace_replaced_before_its_open() {
    replaced_before_its_open("prewarm", 2).await;
}

/// A namespace replaced between the head read that admitted the first request
/// and that of its open, the one after `before`, is opened as the one that took
/// its place, under the identity of that one: a key that only the old one bound
/// is refused.
async fn replaced_before_its_open(route: &str, before: usize) {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = |readers| Key::new("nm-next-p4z", "FYRR_TEST_API_KEY_NEXT", 73, readers);
    let (old, new) = (key("usr:u1"), key("usr:u2"));
    let other = Key::new("nm-past-p4z", "FYRR_TEST_API_KEY_PAST", 74, "usr:u1");
    let published = deployment.publish(&[&old, &other], &[&old, &other], "");
    assert!(published.status.success(), "{}", report(&published));
    let suffix = "next";
    let name = deployment.sibling(suffix, &[&old, &other]);
    let sibling = deployment.root.join(format!("{suffix}.toml"));
    let heads = std::sync::atomic::AtomicUsize::new(0);
    let head = format!("/namespaces/{name}/head.json ");
    let (gate, hook) = super::boundary::RequestGate::new(move |request, _, after| {
        !after
            && request.contains(&head)
            && heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == before
    });
    let mut reader = Observed::start(&deployment, "30s", hook).await;
    let query = tokio::spawn(
        reader
            .client
            .post(format!("{}/v1/namespaces/{name}/{}", reader.base, route))
            .bearer_auth(&old.secret)
            .json(&if route == "query" {
                json!({"query":"fixture query","deadline_ms":120_000})
            } else {
                json!({})
            })
            .timeout(Duration::from_secs(120))
            .send(),
    );
    gate.entered();
    let deleted = writer(&super::namespaces::quick_lease(&sibling), &[&old, &other])
        .args(["writer", "namespace", "delete", "--delete-data", &name])
        .output()
        .unwrap();
    assert!(deleted.status.success(), "{}", report(&deleted));
    assert_eq!(deployment.sibling(suffix, &[&new]), name);
    gate.release();

    let answer = query.await.unwrap().unwrap();
    if route == "query" {
        assert_eq!(answer.status(), 200, "{suffix}");
        let body: Value = answer.json().await.unwrap();
        assert_eq!(hits_of(&body), [deployment.doc(2)]);
    } else {
        assert_eq!(answer.status(), 202);
        // No other request asks for it.
        warmed(&reader, &name, 60).await;
    }
    let unauthorized = (401, json!({"error":"unauthorized"}));
    assert_eq!(
        path_query(&reader, &other.secret, &name).await,
        unauthorized
    );
    assert_eq!(prewarm(&reader, &other.secret, &name, "").await.0, 401);
    let (status, body) = path_query(&reader, &new.secret, &name).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(2)]);
    reader.stop().await;
    drop(gate);
}

/// A shipped reader whose storage is behind a hook.
struct Observed {
    reader: Reader,
    _proxy: super::boundary::ProxyGuard,
}
impl Observed {
    async fn start(
        deployment: &Deployment,
        interval: &str,
        hook: super::boundary::BoundaryHook,
    ) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (endpoint, _proxy) =
            super::boundary::proxy_at_boundary("local-storage".into(), stop, hook);
        let observed = deployment.root.join("observed.toml");
        let text = std::fs::read_to_string(deployment.shipped())
            .unwrap()
            .replace_exactly("local-storage", &endpoint, 1)
            .replace_exactly(
                "[reader]",
                &format!("[reader]\nversion_check_interval = '{interval}'"),
                1,
            );
        std::fs::write(&observed, text).unwrap();
        Self {
            reader: Reader::start_appended(&observed, &deployment.root, key_http).await,
            _proxy,
        }
    }
}
impl std::ops::Deref for Observed {
    type Target = Reader;
    fn deref(&self) -> &Reader {
        &self.reader
    }
}
impl std::ops::DerefMut for Observed {
    fn deref_mut(&mut self) -> &mut Reader {
        &mut self.reader
    }
}

/// A query of a warm namespace whose held head is too old reads the head to
/// admit the caller, and nothing else: that is a read of object storage.
#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_query_that_read_only_the_head_is_cold() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = Key::new("nm-head-p4z", "FYRR_TEST_API_KEY_HEAD", 75, "usr:u1");
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    let name = deployment.sibling("head", &[&key]);
    let config = deployment.root.join("head-reader.toml");
    let text = std::fs::read_to_string(deployment.shipped()).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let mut reader = Reader::start_appended(&config, &deployment.root, key_http).await;
    assert_eq!(prewarm(&reader, &key.secret, &name, "").await.0, 202);
    warmed(&reader, &name, 120).await;
    // Asleep, and its head is older than two intervals.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (status, body) = path_query(&reader, &key.secret, &name).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(1)]);
    let telemetry = &body["metadata"]["telemetry"];
    assert_eq!(telemetry["cache"], "cold", "{body}");
    assert_eq!(telemetry["s3_requests"], 0, "{body}");
    reader.stop().await;
}

/// A namespace replaced while a prewarm copies it to the mirror: the rows of the
/// one that took its place are served under its own identity alone, and a key
/// that only the old one bound reads no version but the old one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_namespace_replaced_while_a_prewarm_copies_it_serves_no_row_under_the_old_identity() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = |readers| Key::new("nm-copy-p4z", "FYRR_TEST_API_KEY_COPY", 71, readers);
    let (old, new) = (key("usr:u1"), key("usr:u2"));
    let other = Key::new("nm-gone-p4z", "FYRR_TEST_API_KEY_GONE", 72, "usr:u2");
    let published = deployment.publish(&[&old, &other], &[&old, &other], "");
    assert!(published.status.success(), "{}", report(&published));
    let name = deployment.sibling("copy", &[&old, &other]);
    let sibling = deployment.root.join("copy.toml");
    let first = super::hosts::publication(&sibling).await.1;
    let vector = first
        .indexes
        .iter()
        .find(|index| index.name == "vector_idx")
        .unwrap();

    // The open does not read these files; warming reads them first.
    let hold = super::boundary::Hold::default();
    hold.set(&format!("/{name}/dataset.lance/_indices/{}/", vector.uuid));
    let hook = hold.hook(std::sync::Arc::new(|_, _, _| false));
    let mut reader = Observed::start(&deployment, "1s", hook).await;
    assert_eq!(prewarm(&reader, &old.secret, &name, "").await.0, 202);
    hold.entered().await;
    let deleted = writer(&super::namespaces::quick_lease(&sibling), &[&old, &other])
        .args(["writer", "namespace", "delete", "--delete-data", &name])
        .output()
        .unwrap();
    assert!(deleted.status.success(), "{}", report(&deleted));
    assert_eq!(deployment.sibling("copy", &[&new]), name);
    let second = super::hosts::publication(&sibling).await.1;
    assert_ne!(second.incarnation, first.incarnation);
    hold.release();

    let body = wait_until_async(
        "the new key is answered from the second publication",
        Duration::from_secs(120),
        Duration::from_millis(100),
        async || {
            let (status, body) = path_query(&reader, &other.secret, &name).await;
            assert!(
                status != 200 || body["metadata"]["publication_id"] == first.publication_id,
                "{body}"
            );
            let (status, body) = path_query(&reader, &new.secret, &name).await;
            if status == 200 && body["metadata"]["publication_id"] == second.publication_id {
                Ok(body)
            } else {
                Err((status, body, reader.stderr_text()))
            }
        },
    )
    .await;
    assert_eq!(hits_of(&body), [deployment.doc(2)]);
    let unauthorized = (401, json!({"error":"unauthorized"}));
    assert_eq!(
        path_query(&reader, &other.secret, &name).await,
        unauthorized
    );
    assert_eq!(prewarm(&reader, &other.secret, &name, "").await.0, 401);
    reader.stop().await;
}

/// Prewarms that open a namespace hold its place as a first query does: with
/// all eight held, one more of either is `busy`, and none is closed for it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_prewarm_without_a_place_is_busy() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = Key::new("nm-full-p4z", "FYRR_TEST_API_KEY_FULL", 70, "usr:u1");
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    let names: Vec<String> = (0..9)
        .map(|n| deployment.sibling(&format!("full{n}"), &[&key]))
        .collect();
    let hold = super::boundary::Hold::default();
    let hook = hold.hook(std::sync::Arc::new(|_, _, _| false));
    let mut reader = Observed::start(&deployment, "30s", hook).await;
    warmed(&reader, &deployment.namespace, 120).await;
    hold.set("/dataset.lance/");
    let started = (202, String::new());
    for name in names[..8].iter().chain(&names[..8]) {
        assert_eq!(
            prewarm(&reader, &key.secret, name, "").await,
            started,
            "{name}"
        );
    }
    let busy = json!({"error":"busy"});
    let (status, body) = prewarm(&reader, &key.secret, &names[8], "").await;
    assert_eq!(
        (status, serde_json::from_str(&body).unwrap()),
        (503, busy.clone())
    );
    assert_eq!(
        path_query(&reader, &key.secret, &names[8]).await,
        (503, busy)
    );
    assert_eq!(
        prewarm(&reader, &key.secret, &deployment.namespace, "").await,
        started
    );
    assert!(!reader.stderr_text().contains("telemetry namespace=closed"));
    hold.release();
    // An open one that serves nothing gives up its place.
    wait_until_async(
        "a prewarm of another namespace is started",
        Duration::from_secs(120),
        Duration::from_millis(100),
        async || {
            let answer = prewarm(&reader, &key.secret, &names[8], "").await;
            if answer == started {
                Ok(())
            } else {
                Err((answer, reader.stderr_text()))
            }
        },
    )
    .await;
    let (status, body) = path_query(&reader, &key.secret, &names[8]).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(1)]);
    reader.stop().await;

    // A prewarm stops waiting for an open that the mirror's lock holds up; the
    // open goes on, as that of a query does, and holds its place.
    let slow = deployment.root.join("slow-reader.toml");
    let text = std::fs::read_to_string(deployment.shipped()).unwrap();
    std::fs::write(&slow, format!("# fyrr-test-preparation-limit = 5s\n{text}")).unwrap();
    let mut reader = Reader::start_appended(&slow, &deployment.root, key_http).await;
    warmed(&reader, &deployment.namespace, 120).await;
    let configured = fyrr_core::config::load(&deployment.worker).unwrap().config;
    let locks = mirror_locks(Path::new(configured.reader.mirror_path.as_ref().unwrap()));
    for name in &names[..7] {
        assert_eq!(
            prewarm(&reader, &key.secret, name, "").await,
            started,
            "{name}"
        );
    }
    let query = tokio::spawn(
        reader
            .client
            .post(format!("{}/v1/namespaces/{}/query", reader.base, names[7]))
            .bearer_auth(&key.secret)
            .json(&json!({"query":"fixture query","deadline_ms":120_000}))
            .timeout(Duration::from_secs(120))
            .send(),
    );
    for name in &names[..7] {
        let waited =
            format!("telemetry namespace=prewarm_failed reason=preparation_deadline name={name}\n");
        wait_until_async(
            &format!("the reader logs {waited}"),
            Duration::from_secs(60),
            Duration::from_millis(100),
            async || {
                let log = reader.stderr_text();
                if log.contains(&waited) {
                    Ok(())
                } else {
                    Err(log)
                }
            },
        )
        .await;
    }
    // Longer than the limit for the open of the query, too.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(prewarm(&reader, &key.secret, &names[8], "").await.0, 503);
    drop(locks);
    let answer = query.await.unwrap().unwrap();
    assert_eq!(answer.status(), 200, "{}", answer.text().await.unwrap());
    let (status, body) = path_query(&reader, &key.secret, &names[0]).await;
    assert_eq!(status, 200, "{body}");
    reader.stop().await;
}

/// Holds the lock of every mirror under `directory`.
fn mirror_locks(directory: &Path) -> Vec<std::fs::File> {
    let locks: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path().join("mirror.lock"))
        .filter(|path| path.exists())
        .map(|path| std::fs::File::open(path).unwrap())
        .collect();
    assert!(!locks.is_empty());
    for lock in &locks {
        lock.lock().unwrap();
    }
    locks
}

/// A reload that a newer publication overtakes serves the one it prepared, and
/// the requests after it check their grants against the head the reload read
/// last: a row that the newer one revokes is not served until the next check.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn a_revocation_that_overtakes_a_reload_binds_the_request_after_it() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = Key::new("nm-over-p4z", "FYRR_TEST_API_KEY_OVER", 67, "usr:u1");
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    let first = super::hosts::publication(&deployment.worker).await.1;
    let deliver = |kind: &str, delivered: Value| {
        super::incremental_source::input(&deployment.root, delivered);
        super::hosts::worker_sync(&deployment.worker, &["incremental", "--kind", kind]);
        let committed = writer(&deployment.commit, &[&key])
            .args(["writer", "commit"])
            .output()
            .unwrap();
        assert!(committed.status.success(), "{}", report(&committed));
    };

    let (gate, hook) = super::mirror::held_head(first.sequence + 1);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (endpoint, proxy) = super::boundary::proxy_at_boundary("local-storage".into(), stop, hook);
    let observed = deployment.root.join("observed.toml");
    std::fs::write(
        &observed,
        std::fs::read_to_string(deployment.shipped())
            .unwrap()
            .replace_exactly("local-storage", &endpoint, 1),
    )
    .unwrap();
    let mut reader = Reader::start_appended(&observed, &deployment.root, key_http).await;
    let (status, body) = path_query(&reader, &key.secret, &deployment.namespace).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits_of(&body), [deployment.doc(1)]);

    let mut changed =
        super::incremental_source::doc(&deployment.doc(3), "r2", "fixture document 3");
    changed["readers"] = json!(["usr:u3"]);
    deliver("content", json!({"epoch":2,"content":[[changed]]}));
    let reload = tokio::spawn(
        reader
            .client
            .post(format!("{}/admin/refresh", reader.base))
            .bearer_auth("owned-http-operator-canary")
            .timeout(Duration::from_secs(120))
            .send(),
    );
    gate.entered();
    deliver(
        "permissions",
        json!({"epoch":3,"permissions":[[{"id":deployment.doc(1),"revision":"p2","readers":["usr:u3"]}]]}),
    );
    gate.release();
    let reloaded = reload.await.unwrap().unwrap();
    assert_eq!(reloaded.status().as_u16(), 200);
    let (status, body) = path_query(&reader, &key.secret, &deployment.namespace).await;
    // Refused, or answered from the newer publication once a check took it.
    assert!(
        matches!(status, 200 | 503) && hits_of(&body).is_empty(),
        "answered {status} {body}"
    );
    // That check does not wait for the periodic one, which is up to 30 s away.
    let newest = super::hosts::publication(&deployment.worker).await.1;
    let body = wait_until_async(
        "the query is answered",
        Duration::from_secs(12),
        Duration::from_millis(100),
        async || {
            let (status, body) = path_query(&reader, &key.secret, &deployment.namespace).await;
            assert!(hits_of(&body).is_empty(), "answered {status} {body}");
            if status == 200 {
                Ok(body)
            } else {
                Err((status, body))
            }
        },
    )
    .await;
    assert_eq!(body["metadata"]["publication_id"], newest.publication_id);
    reader.stop().await;
    drop(gate);
    drop(proxy);
}

/// A field of the last line the reader reported about its memory envelope.
fn accounting(log: &str, field: &str) -> u64 {
    log.lines()
        .rev()
        .find(|line| line.contains("generation_preparation=accounting"))
        .and_then(|line| {
            line.split_whitespace()
                .find_map(|word| word.strip_prefix(&format!("{field}=")))?
                .parse()
                .ok()
        })
        .unwrap_or_else(|| panic!("no accounting of {field} in the reader's log:\n{log}"))
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn namespaces_opened_by_path_stay_inside_the_memory_budget() {
    const MIB: u64 = 1024 * 1024;
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = Key::new("nm-mem-p4z", "FYRR_TEST_API_KEY_MEM", 66, "usr:u1");
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    // Two more than fit: the configured namespace and two others fill the
    // budget set below, and four are opened.
    let names: Vec<String> = (0..4)
        .map(|n| deployment.sibling(&format!("mem{n}"), &[&key]))
        .collect();

    // What the configured namespace holds, and what the process held before
    // the envelope was taken from the budget: both are read from a reader
    // with the default budget.
    let text = std::fs::read_to_string(&deployment.worker).unwrap();
    // The in-process reader can hold the remaining permits exactly, without
    // racing startup RSS or a request that frees its memory.
    let pressure = deployment.root.join("pressure-reader.toml");
    let http = key_http(&"127.0.0.1:0".parse().unwrap(), "http://127.0.0.1:1");
    std::fs::write(&pressure, format!("{text}{http}")).unwrap();
    let output = Command::new(std::env::var_os("FYRR_ROUTING_TEST_BINARY").unwrap())
        .args([
            "http::scheduler_tests::an_exhausted_open_only_evicts_an_idle_namespace_on_storage",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("FYRR_TEST_EMBED_CONFIG", &pressure)
        .env("FYRR_TEST_SIBLINGS", json!(&names[..3]).to_string())
        .env(key.variable, &key.secret)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
    let mut probe = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let log = probe.stderr_text();
    probe.stop().await;
    let held = accounting(&log, "reserved_bytes");
    // The pool is the budget less the headroom (128 MiB), the
    // subject cache (128 MiB), the caches of the namespaces opened by path
    // (128 MiB) and the resident memory at start.
    let resident =
        accounting(&log, "budget_bytes") - accounting(&log, "capacity_bytes") - 384 * MIB;
    let budget = (resident + 384 * MIB + held * 7 / 2).div_ceil(MIB);
    let tight = deployment.root.join("tight-reader.toml");
    std::fs::write(
        &tight,
        text.replace_exactly(
            "[reader]",
            &format!("[reader]\nmemory_max_bytes = '{budget}MiB'"),
            1,
        ),
    )
    .unwrap();

    let mut reader = Reader::start_appended(&tight, &deployment.root, key_http).await;
    for name in names.iter().chain(&names[..1]) {
        let (status, body) = path_query(&reader, &key.secret, name).await;
        assert_eq!(status, 200, "{name}: {body}");
        assert_eq!(hits_of(&body), [deployment.doc(1)], "{name}");
    }
    // A prewarm is opened inside the same envelope, as the first query of one
    // that was closed for another is.
    for name in &names[1..3] {
        assert_eq!(prewarm(&reader, &key.secret, name, "").await.0, 202);
        let (status, body) = path_query(&reader, &key.secret, name).await;
        assert_eq!(status, 200, "{name}: {body}");
        assert_eq!(hits_of(&body), [deployment.doc(1)], "{name}");
    }
    let log = reader.stderr_text();
    assert!(!log.contains("prewarm_failed"), "{log}");
    assert!(accounting(&log, "reserved_bytes") <= accounting(&log, "capacity_bytes"));
    assert!(
        log.contains("telemetry namespace=closed reason=memory_budget"),
        "no namespace was closed for memory:\n{log}"
    );
    reader.stop().await;
}

/// The bytes the mirror counts against its budget under `directory`: complete
/// files, pages and page maps, at their apparent length. A file that goes
/// while the walk runs counts for nothing.
fn mirror_bytes(directory: &Path) -> u64 {
    std::fs::read_dir(directory)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .map(|path| {
            if path.is_dir() {
                mirror_bytes(&path)
            } else if path
                .extension()
                .is_some_and(|e| ["blob", "sparse", "map", "partial"].iter().any(|k| e == *k))
            {
                path.metadata().map_or(0, |meta| meta.len())
            } else {
                0
            }
        })
        .sum()
}

/// Waits until the reader's log says that it warmed the namespace `name`.
async fn warmed(reader: &Reader, name: &str, seconds: u64) {
    let event = format!("telemetry namespace=warmed name={name}\n");
    wait_until_async(
        &format!("the reader warms {name}"),
        Duration::from_secs(seconds),
        Duration::from_millis(250),
        async || {
            let log = reader.stderr_text();
            if log.contains(&event) {
                Ok(())
            } else {
                Err(log)
            }
        },
    )
    .await
}

#[tokio::test]
#[ignore = "real writer, HTTP reader executable and local storage; scripts/ci"]
async fn namespaces_opened_by_path_stay_inside_the_mirror_budget() {
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let key = Key::new("nm-mir-p4z", "FYRR_TEST_API_KEY_MIR", 67, "usr:u1");
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    // Two more than fit: the configured namespace and two others fill the
    // budget set below, and four are opened.
    let names: Vec<String> = (0..4)
        .map(|n| deployment.sibling(&format!("mir{n}"), &[&key]))
        .collect();

    // What the configured namespace's mirror holds, and what one more
    // namespace adds, are read from a reader with the default budget.
    let text = std::fs::read_to_string(&deployment.worker).unwrap();
    let configured = fyrr_core::config::load(&deployment.worker).unwrap().config;
    let mirror = PathBuf::from(configured.reader.mirror_path.as_ref().unwrap());
    let mut probe = Reader::start_appended(&deployment.worker, &deployment.root, key_http).await;
    warmed(&probe, &deployment.namespace, 120).await;
    let own = mirror_bytes(&mirror);
    let (status, body) = path_query(&probe, &key.secret, &names[0]).await;
    assert_eq!(status, 200, "{body}");
    warmed(&probe, &names[0], 120).await;
    let each = mirror_bytes(&mirror) - own;
    probe.stop().await;
    assert!(own > 0 && each > 0, "the mirror holds {own} and {each}");

    // The mirror has a parent of its own, so that every directory a reader
    // makes for mirrors is counted, not only the configured one.
    let budget = own + each * 5 / 2;
    let tight = deployment.root.join("tight-mirror-reader.toml");
    let parent = deployment.root.join("tight");
    let kept = parent.join("mirror");
    std::fs::write(
        &tight,
        text.replace_exactly(
            &format!("mirror_path = \"{}\"", mirror.display()),
            &format!("mirror_path = \"{}\"", kept.display()),
            1,
        )
        .replace_exactly(
            "mirror_max_bytes = 16777216",
            &format!("mirror_max_bytes = {budget}"),
            1,
        ),
    )
    .unwrap();
    let mut reader = Reader::start_appended(&tight, &deployment.root, key_http).await;
    warmed(&reader, &deployment.namespace, 120).await;
    let ask = |name: String| {
        let (reader, key, deployment, parent) = (&reader, &key, &deployment, &parent);
        async move {
            let (status, body) = path_query(reader, &key.secret, &name).await;
            assert_eq!(status, 200, "{name}: {body}");
            assert_eq!(hits_of(&body), [deployment.doc(1)], "{name}");
            let held = mirror_bytes(parent);
            assert!(
                held <= budget,
                "{name}: the mirrors hold {held} of {budget}"
            );
        }
    };
    // The first two fill the room, idle.
    for name in &names[..2] {
        ask(name.clone()).await;
        warmed(&reader, name, 120).await;
    }
    // The third finds none: it closes the one used least recently, the first,
    // never itself and never the second, and warms in its place.
    ask(names[2].clone()).await;
    // Within the first retry delay of 30 s: only a warming at once passes.
    warmed(&reader, &names[2], 25).await;
    let log = reader.stderr_text();
    let closed =
        |name: &str| format!("telemetry namespace=closed reason=mirror_capacity name={name}\n");
    let victim = log
        .find(&closed(&names[0]))
        .unwrap_or_else(|| panic!("the least recently used namespace was not closed:\n{log}"));
    let warm = log
        .find(&format!("telemetry namespace=warmed name={}\n", names[2]))
        .unwrap();
    assert!(
        victim < warm,
        "the namespace warmed before the room was made:\n{log}"
    );
    for name in &names[1..3] {
        assert!(!log.contains(&closed(name)), "{name} was closed:\n{log}");
    }
    // More namespaces, and the closed one again, are answered inside the budget.
    ask(names[3].clone()).await;
    ask(names[0].clone()).await;
    // So is one that is prewarmed, which takes no more room than it did.
    assert_eq!(prewarm(&reader, &key.secret, &names[1], "").await.0, 202);
    for _ in 0..20 {
        let held = mirror_bytes(&parent);
        assert!(held <= budget, "the mirrors hold {held} of {budget}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    ask(names[1].clone()).await;
    // One budget for all of them: no directory of mirrors beside the configured one.
    assert!(!PathBuf::from(format!("{}.paths", kept.display())).exists());
    reader.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer, HTTP MCP executable and local storage; scripts/ci"]
async fn a_reader_is_ready_only_once_it_holds_the_published_keys() {
    let key = Key::new("nm-slow-q7x", "FYRR_TEST_API_KEY_SLOW", 41, "usr:u1");
    let mut deployment = Deployment::new().await;
    deployment.without_directory();
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    // A slow start: the reader's first read of the published keys is held
    // for one and a half version checks. A held copy is refused once it is
    // two checks older than the start of its read.
    let interval = Duration::from_secs(2);
    let (gate, hook) = super::boundary::RequestGate::new(|request, _, after| {
        !after && request.starts_with("GET ") && request.contains("/api-keys.json ")
    });
    let (endpoint, proxy) = super::boundary::proxy_at_boundary(
        "local-storage".into(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let config = super::boundary::proxied(&deployment.shipped(), &endpoint);
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly("[reader]", "[reader]\nversion_check_interval = '2s'", 1),
    )
    .unwrap();
    let root = deployment.root.to_path_buf();
    // The start awaits an async closure, which the compiler cannot prove `Send`:
    // it runs on a thread of its own.
    let runtime = tokio::runtime::Handle::current();
    let start = tokio::task::spawn_blocking(move || {
        runtime.block_on(Reader::start_appended(&config, &root, key_http))
    });
    let gate = tokio::task::spawn_blocking(move || {
        gate.entered();
        gate
    })
    .await
    .unwrap();
    let read = tokio::time::Instant::now();
    // A reader that answered `/readyz` now would refuse the key it cannot
    // yet look up, as `storage_unavailable`.
    tokio::time::sleep(interval).await;
    assert!(
        !start.is_finished(),
        "ready before the published keys were read"
    );
    tokio::time::sleep_until(read + interval * 3 / 2).await;
    gate.release();
    let mut reader = start.await.unwrap();
    // Past two checks from the start of the first read: the next read is
    // due by then, however long the first one took.
    tokio::time::sleep_until(read + interval * 23 / 10).await;
    assert_eq!(
        roots(&reader.call(&key.secret, 1, "search", search()).await),
        [deployment.doc(1)]
    );
    reader.stop().await;
    drop(gate);
    drop(proxy);

    // API-key-only readiness, SIGHUP, `consistency: "strong"`, and in-flight
    // API-key grant narrowing (0 extra `api-keys.json` reads on completion).
    let cfg = fyrr_core::config::load(&deployment.worker).unwrap().config;
    let storage_root = PathBuf::from(cfg.storage.uri.strip_prefix("file://").unwrap());
    let keys_file = storage_root.join("api-keys.json");
    let away_file = storage_root.join("api-keys.away.json");

    let api_keys_reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hold_data = super::boundary::Hold::default();
    let watching = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = |after| {
        let watching = watching.clone();
        super::boundary::RequestGate::new(move |_, _, done| {
            done == after && watching.load(std::sync::atomic::Ordering::SeqCst)
        })
    };
    let (refresh_gate, before) = gate(false);
    let (strong_gate, after) = gate(true);
    let count_hook: super::boundary::BoundaryHook = {
        let api_keys_reads = api_keys_reads.clone();
        std::sync::Arc::new(move |request, body, done| {
            if request.starts_with("GET ") && request.contains("/api-keys.json ") {
                if done {
                    return after(request, body, done);
                }
                api_keys_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return before(request, body, done);
            }
            false
        })
    };
    let stop_proxy = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (endpoint, proxy2) = super::boundary::proxy_at_boundary(
        "local-storage".into(),
        stop_proxy.clone(),
        hold_data.hook(count_hook),
    );
    // Release blocked proxy workers before joining them on an assertion failure.
    let (before_read, after_read) = (refresh_gate, strong_gate);
    let long_cfg = deployment.root.join("long-interval.toml");
    let shipped = std::fs::read_to_string(deployment.shipped()).unwrap();
    let mirror = PathBuf::from(cfg.reader.mirror_path.as_ref().unwrap());
    let cold_mirror = deployment.root.join("cold-mirror");
    std::fs::write(
        &long_cfg,
        shipped
            .replace_exactly("local-storage", &endpoint, 1)
            .replace_exactly(
                &format!("mirror_path = \"{}\"", mirror.display()),
                &format!("mirror_path = \"{}\"", cold_mirror.display()),
                1,
            )
            .replace_exactly("[reader]", "[reader]\nversion_check_interval = '30s'", 1),
    )
    .unwrap();

    // 1. In API-key-only mode, `/readyz` fails closed (503 authorization_unavailable)
    // while `api-keys.json` is absent, and becomes 200 on SIGHUP once restored.
    std::fs::rename(&keys_file, &away_file).unwrap();
    let mut reader = Reader::spawn_http(&long_cfg, &deployment.root);
    wait_until_async(
        "readyz answers 503 authorization_unavailable without api-keys.json",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || {
            assert!(reader.exited().is_none(), "{}", reader.stderr_text());
            let Ok(resp) = reader
                .client
                .get(format!("{}/readyz", reader.base))
                .send()
                .await
            else {
                return Err("not listening yet".to_owned());
            };
            let status = resp.status().as_u16();
            let body: Value = resp.json().await.unwrap_or(Value::Null);
            if status == 503 && body == json!({"error": "authorization_unavailable"}) {
                Ok(())
            } else {
                Err(format!("{status} {body}"))
            }
        },
    )
    .await;
    // Without a young copy of the published keys an unknown key is judged after
    // its body, as admission judges it: one short of a byte is waited for.
    let short = raw(
        &reader,
        "POST",
        "/mcp",
        &format!("Authorization: Bearer {}\r\n", secret(99)),
        "{}",
        None,
    )
    .await;
    assert!(short.starts_with("http/1.1 408 "), "{short}");
    // Restore `api-keys.json` and send SIGHUP: readiness must recover promptly
    // (well under the 30 s periodic tick, so it cannot pass via the tick).
    std::fs::rename(&away_file, &keys_file).unwrap();
    let reads_before_hup = api_keys_reads.load(std::sync::atomic::Ordering::SeqCst);
    let hup_sent = tokio::time::Instant::now();
    reader.signal("HUP");
    wait_until_async(
        "readyz becomes 200 promptly after SIGHUP reloads api-keys.json",
        Duration::from_secs(8),
        Duration::from_millis(50),
        async || {
            let resp = reader
                .client
                .get(format!("{}/readyz", reader.base))
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            (status == 200).then_some(()).ok_or(status)
        },
    )
    .await;
    assert!(
        hup_sent.elapsed() < Duration::from_secs(10),
        "SIGHUP must recover readiness well under the 30 s tick (took {:?})",
        hup_sent.elapsed()
    );
    assert!(
        api_keys_reads.load(std::sync::atomic::Ordering::SeqCst) > reads_before_hup,
        "SIGHUP must trigger an api-keys.json GET"
    );

    // 2. `consistency: "strong"`:
    //   (a) unknown `fyrr_...` key fails with 401 and performs 0 `GET api-keys.json`;
    //   (b) failed `strong` read returns 503 `storage_unavailable` to the strong
    //       request WITHOUT clearing the young held copy (so default requests
    //       and `/readyz` continue succeeding without SIGHUP);
    //   (c) narrowing an admitted key is observed immediately on `strong`.
    let strong_query = |token: String| {
        let client = reader.client.clone();
        let url = format!(
            "{}/v1/namespaces/{}/query",
            reader.base, deployment.namespace
        );
        async move {
            let resp = client
                .post(url)
                .bearer_auth(token)
                .json(&json!({"query":"fixture query","sources":["incremental"],"limit":5,"deadline_ms":60_000,"consistency":"strong"}))
                .send()
                .await
                .unwrap();
            (
                resp.status().as_u16(),
                resp.json::<Value>().await.unwrap_or(Value::Null),
            )
        }
    };
    let reads_before_unknown = api_keys_reads.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        strong_query(secret(99)).await,
        (401, json!({"error": "unauthorized"}))
    );
    assert_eq!(
        api_keys_reads.load(std::sync::atomic::Ordering::SeqCst),
        reads_before_unknown,
        "unknown API key with consistency=strong must perform 0 GET api-keys.json"
    );
    // Failed strong read: strong request gets 503, while default query and
    // `/readyz` keep succeeding from the young held copy without SIGHUP.
    std::fs::rename(&keys_file, &away_file).unwrap();
    assert_eq!(
        strong_query(key.secret.clone()).await,
        (503, json!({"error": "storage_unavailable"}))
    );
    let (default_status, default_body) =
        path_query(&reader, &key.secret, &deployment.namespace).await;
    assert_eq!(
        default_status, 200,
        "default query must still succeed after failed strong read: {default_body}"
    );
    let readyz_status = reader
        .client
        .get(format!("{}/readyz", reader.base))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16();
    assert_eq!(
        readyz_status, 200,
        "/readyz must stay 200 after a failed strong read preserves the young held copy"
    );
    std::fs::rename(&away_file, &keys_file).unwrap();

    // Narrow an admitted key and immediately send `strong`: rejected without waiting 30 s.
    let narrowed = Key {
        extra: "roles=['write']".into(),
        ..Key::new("nm-slow-q7x", "FYRR_TEST_API_KEY_SLOW", 41, "usr:u1")
    };
    assert!(deployment.keys(&[&narrowed]).status.success());
    assert_eq!(
        strong_query(key.secret.clone()).await,
        (403, json!({"error": "forbidden"}))
    );
    // Restore the key and reload via SIGHUP (since the narrowed grant is now
    // held and `strong` admits against the held copy first).
    assert!(deployment.keys(&[&key]).status.success());
    reader.signal("HUP");
    wait_until_async(
        "SIGHUP restores read grant for subsequent strong query",
        Duration::from_secs(8),
        Duration::from_millis(50),
        async || {
            let (status, body) = strong_query(key.secret.clone()).await;
            (status == 200).then_some(()).ok_or((status, body))
        },
    )
    .await;

    // 3. In-flight API-key narrowing: hold a fetch on a cold sibling namespace
    // mid-read, narrow the key in `api-keys.json` (without `writer commit`, so
    // `head.json`/`identity`/`policy` are unchanged), reload via SIGHUP, and
    // release -> request fails closed with 503 authorization_unavailable and 0
    // extra `api-keys.json` reads.
    let inflight_ns = deployment.sibling("inflight", &[&key]);
    hold_data.set(&format!("/{inflight_ns}/dataset.lance/data/"));
    let mut in_flight = tokio::spawn({
        let client = reader.client.clone();
        let url = format!("{}/v1/namespaces/{inflight_ns}/fetch", reader.base);
        let secret = key.secret.clone();
        let doc = deployment.doc(1);
        async move {
            let resp = client
                .post(url)
                .bearer_auth(secret)
                .json(&json!({"source_id":"incremental","root_id":doc,"deadline_ms":60_000}))
                .timeout(Duration::from_secs(60))
                .send()
                .await
                .unwrap();
            (
                resp.status().as_u16(),
                resp.json::<Value>().await.unwrap_or(Value::Null),
            )
        }
    });
    tokio::select! {
        () = hold_data.entered() => {},
        early = &mut in_flight => panic!("in-flight fetch ended before data read: {early:?}"),
    }
    // Delay the refresh before it reads, and the later strong GET after
    // it has read. The refresh will observe the revocation first.
    watching.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.signal("HUP");
    before_read.entered_async().await;
    let mut delayed = tokio::spawn(strong_query(key.secret.clone()));
    tokio::select! {
        _ = after_read.entered_async() => {},
        early = &mut delayed => panic!("strong read missed the gate: {early:?}"),
    }
    assert!(deployment.keys(&[&narrowed]).status.success());
    before_read.release();
    wait_until_async(
        "reader observes narrowed key",
        Duration::from_secs(5),
        Duration::from_millis(50),
        async || {
            let (status, _) = path_query(&reader, &key.secret, &deployment.namespace).await;
            (status == 403).then_some(()).ok_or(status)
        },
    )
    .await;
    let reads_before_release = api_keys_reads.load(std::sync::atomic::Ordering::SeqCst);
    hold_data.release();
    assert_eq!(
        in_flight.await.unwrap(),
        (503, json!({"error": "authorization_unavailable"}))
    );
    assert_eq!(
        api_keys_reads.load(std::sync::atomic::Ordering::SeqCst),
        reads_before_release,
        "completion re-check must not read api-keys.json from storage"
    );

    after_read.release();
    assert_eq!(
        delayed.await.unwrap(),
        (403, json!({"error": "forbidden"})),
        "a late snapshot must not restore a revoked read role"
    );
    assert_eq!(
        path_query(&reader, &key.secret, &deployment.namespace)
            .await
            .0,
        403
    );
    assert_eq!(
        api_keys_reads.load(std::sync::atomic::Ordering::SeqCst),
        reads_before_release + 1,
        "resolve the disagreement with a single read"
    );
    stop_proxy.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    drop(proxy2);
}

/// Storage that cannot be read is no statement about the caller: an API key is
/// told so, alike whatever it names. An OIDC user is refused alike for every
/// name, so one nobody bound cannot tell which namespace is served.
#[tokio::test]
#[ignore = "real HTTP MCP executable, pinned JWKS and local storage; scripts/ci"]
async fn unreadable_storage_is_told_to_api_keys_alone() {
    let key = Key::new("nm-store-w8k", "FYRR_TEST_API_KEY_STORE", 81, "usr:u1");
    let deployment = Deployment::new().await;
    let published = deployment.publish(&[&key], &[&key], "");
    assert!(published.status.success(), "{}", report(&published));
    let text = std::fs::read_to_string(&deployment.worker).unwrap();
    std::fs::write(
        &deployment.worker,
        text.replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let mut reader = Reader::start(
        &deployment.worker,
        &deployment.root,
        &deployment.issuer,
        1000,
        1000,
    )
    .await;
    let bound = deployment.issuer.token("subject-2", json!({}), json!({}));
    let stranger = deployment.issuer.token("stranger", json!({}), json!({}));
    let named = deployment.namespace.as_str();
    let missing = format!("{named}-missing");
    let authorization = (503, json!({"error":"authorization_unavailable"}));
    let storage = (503, json!({"error":"storage_unavailable"}));
    let unauthorized = (401, json!({"error":"unauthorized"}));
    assert_eq!(path_query(&reader, &key.secret, named).await.0, 200);
    assert_eq!(path_query(&reader, &bound, named).await.0, 200);
    for name in [named, &missing] {
        assert_eq!(
            path_query(&reader, &stranger, name).await,
            authorization,
            "{name}"
        );
        assert_eq!(
            path_query(&reader, &secret(99), name).await,
            unauthorized,
            "{name}"
        );
    }
    let config = fyrr_core::config::load(&deployment.worker).unwrap().config;
    let root = PathBuf::from(config.storage.uri.strip_prefix("file://").unwrap());
    let settled = async |expected: u16| {
        wait_until_async(
            &format!("the query is answered {expected}"),
            Duration::from_secs(60),
            Duration::from_millis(100),
            async || {
                let answer = path_query(&reader, &key.secret, named).await;
                if answer.0 == expected {
                    Ok(())
                } else {
                    Err(answer)
                }
            },
        )
        .await
    };

    // The published keys cannot be read: a key that holds a role and one
    // nobody published are told the same for every name.
    let (keys, away) = (root.join("api-keys.json"), root.join("away.json"));
    std::fs::rename(&keys, &away).unwrap();
    settled(503).await;
    for secret in [&key.secret, &secret(99)] {
        for name in [named, &missing, "Bad_Name"] {
            assert_eq!(path_query(&reader, secret, name).await, storage, "{name}");
        }
        let (status, body, _) = refusal(&reader, secret).await;
        assert_eq!(
            (status, body.as_str()),
            (503, "{\"error\":\"storage_unavailable\"}")
        );
    }
    assert_eq!(path_query(&reader, &bound, named).await.0, 200);
    // OIDC is configured alongside API keys: `/readyz` stays 200 while
    // `api-keys.json` is unreadable so OIDC availability is unaffected.
    let ready_status = reader
        .client
        .get(format!("{}/readyz", reader.base))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16();
    assert_eq!(ready_status, 200);
    std::fs::rename(&away, &keys).unwrap();
    settled(200).await;

    // The head of the namespace cannot be read.
    let head = root.join("namespaces").join(named).join("head.json");
    std::fs::rename(&head, &away).unwrap();
    assert_eq!(path_query(&reader, &key.secret, named).await, storage);
    for token in [&bound, &stranger] {
        for name in [named, &missing] {
            assert_eq!(
                path_query(&reader, token, name).await,
                authorization,
                "{name}"
            );
        }
    }
    reader.stop().await;
}

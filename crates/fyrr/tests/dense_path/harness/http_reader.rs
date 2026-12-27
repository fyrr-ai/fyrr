//! The HTTP reader of a fixture and the token issuer it trusts.
use super::hosts::{host_command, worker_sync};
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fyrr_core::directory::{DirectoryGroup, DirectorySnapshot, DirectoryUser};
use reqwest::Client;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

pub(super) struct Issuer {
    pub(super) url: String,
    key: PathBuf,
    pub(super) jwks: Value,
    pub(super) state: Arc<Mutex<(u16, Value)>>,
    pub(super) requests: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Issuer {
    pub(super) async fn new(root: &Path) -> Self {
        let key = root.join("jwt-key.pem");
        assert!(
            Command::new("openssl")
                .args([
                    "genpkey",
                    "-algorithm",
                    "RSA",
                    "-pkeyopt",
                    "rsa_keygen_bits:2048",
                    "-out"
                ])
                .arg(&key)
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
        let modulus = Command::new("openssl")
            .args(["rsa", "-noout", "-modulus", "-in"])
            .arg(&key)
            .output()
            .unwrap();
        let hex = String::from_utf8(modulus.stdout).unwrap();
        let hex = hex.trim().strip_prefix("Modulus=").unwrap();
        let n: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let jwks = json!({"keys":[{"kty":"RSA","kid":"good","use":"sig","key_ops":["verify"],"alg":"RS256","n":URL_SAFE_NO_PAD.encode(n),"e":"AQAB"}]});
        let state = Arc::new(Mutex::new((200, jwks.clone())));
        let requests = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let captured = state.clone();
        let counted = requests.clone();
        let router = axum::Router::new().route(
            "/jwks",
            axum::routing::get(move || {
                let captured = captured.clone();
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let (status, value) = captured.lock().unwrap().clone();
                    // Far past the reader's 3 s JWKS timeout: a bound on
                    // a refresh tells that timeout from a wait for this answer.
                    if status == 408 {
                        tokio::time::sleep(Duration::from_secs(20)).await;
                    }
                    (
                        axum::http::StatusCode::from_u16(status).unwrap(),
                        [(axum::http::header::LOCATION, "/jwks")],
                        axum::Json(value),
                    )
                }
            }),
        );
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            url,
            key,
            jwks,
            state,
            requests,
            task,
        }
    }
    pub(super) fn token(&self, subject: &str, patch: Value, header_patch: Value) -> String {
        let mut header = json!({"alg":"RS256","typ":"at+jwt","kid":"good"});
        let now = fyrr_core::clock::now().timestamp();
        let mut claims = json!({"iss":self.url,"aud":"fyrr-http-test","scope":"fyrr:read","sub":subject,"iat":now,"nbf":now-1,"exp":now+86400});
        for (object, changes) in [(&mut header, header_patch), (&mut claims, patch)] {
            for (k, v) in changes.as_object().unwrap() {
                if v.is_null() && matches!(k.as_str(), "scope" | "typ" | "scp" | "uid" | "oid") {
                    object.as_object_mut().unwrap().remove(k);
                } else {
                    object[k] = v.clone();
                }
            }
        }
        let payload = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let mut signer = Command::new("openssl")
            .args(["dgst", "-sha256", "-sign"])
            .arg(&self.key)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        signer
            .stdin
            .take()
            .unwrap()
            .write_all(payload.as_bytes())
            .unwrap();
        let signed = signer.wait_with_output().unwrap();
        assert!(signed.status.success(), "{}", report(&signed));
        format!("{payload}.{}", URL_SAFE_NO_PAD.encode(signed.stdout))
    }
}

impl Drop for Issuer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) struct Reader {
    pub(super) child: std::process::Child,
    pub(super) base: String,
    pub(super) client: Client,
    pub(super) stderr: PathBuf,
}

impl Reader {
    /// Everything the reader process has written to stderr so far.
    pub(super) fn stderr_text(&self) -> String {
        String::from_utf8_lossy(&std::fs::read(&self.stderr).unwrap_or_default()).into_owned()
    }
    pub(super) fn search_task(
        &self,
        token: &str,
        id: u64,
        deadline: u32,
    ) -> tokio::task::JoinHandle<Value> {
        let client = self.client.clone();
        let url = format!("{}/mcp", self.base);
        let token = token.to_owned();
        tokio::spawn(async move {
            let response = client.post(url).bearer_auth(token)
                // Transport must outlast the requested MCP deadline.
                .timeout(Duration::from_millis((u64::from(deadline) + 5000).max(15000)))
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .json(&json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":"search","arguments":{"query":"fixture query","sources":["incremental"],"deadline_ms":deadline}}}))
                .send().await.unwrap();
            assert_eq!(response.status(), 200);
            response.json::<Value>().await.unwrap()["result"].clone()
        })
    }
    pub(super) async fn start(
        config: &Path,
        root: &Path,
        issuer: &Issuer,
        user_limit: u32,
        group_limit: u32,
    ) -> Self {
        Self::start_configured(config, root, issuer, user_limit, group_limit, false, true).await
    }
    pub(super) async fn start_configured(
        config: &Path,
        root: &Path,
        issuer: &Issuer,
        user_limit: u32,
        group_limit: u32,
        keycloak: bool,
        operator: bool,
    ) -> Self {
        let operator = if operator {
            "operator_credential={env='FYRR_HTTP_OPERATOR'}\n"
        } else {
            ""
        };
        Self::start_appended(config, root, |address, base| {
            format!("\n[identity.oidc]\nissuer='{}'\naudience='fyrr-http-test'\njwks_url='{}/jwks'\nkeycloak={keycloak}\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n{operator}user_requests_per_minute={user_limit}\ngroup_requests_per_minute={group_limit}\n",issuer.url,issuer.url)
        })
        .await
    }
    /// Starts `reader serve` on `config` with HTTP and its defaults.
    pub(super) async fn start_http(config: &Path, root: &Path) -> Self {
        Self::start_appended(config, root, |address, base| {
            format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n")
        })
        .await
    }
    /// Starts `reader serve` on `config` with HTTP and its defaults, and
    /// returns at once, whether it answers or not.
    pub(super) fn spawn_http(config: &Path, root: &Path) -> Self {
        Self::spawn_appended(config, root, |address, base| {
            format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n")
        })
    }
    /// How the reader process ended, if it has.
    pub(super) fn exited(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().unwrap()
    }
    /// Sends the signal `name` (`HUP`, `TERM`) to the reader process.
    pub(super) fn signal(&self, name: &str) {
        assert!(
            Command::new("kill")
                .args([format!("-{name}"), self.child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }
    /// Starts `reader serve` on `config` with the text `appended` builds for
    /// the reserved listen address and public base URL.
    pub(super) async fn start_appended(
        config: &Path,
        root: &Path,
        appended: impl FnOnce(&std::net::SocketAddr, &str) -> String,
    ) -> Self {
        let mut reader = Self::spawn_appended(config, root, appended);
        wait_until_async(
            "the HTTP reader is ready",
            Duration::from_secs(300),
            Duration::from_millis(25),
            async || {
                let status = ready_request(
                    &mut reader.child,
                    &reader.stderr,
                    reader.client.get(format!("{}/readyz", reader.base)),
                )
                .await;
                status.filter(|status| *status == 200).ok_or(status)
            },
        )
        .await;
        let body: Value = reader
            .client
            .get(format!("{}/readyz", reader.base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let keys: std::collections::BTreeSet<_> = body
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["ready", "publication_id", "state", "warm_ready"]
                .into_iter()
                .collect(),
            "unauthenticated readiness excludes storage and memory counters"
        );
        reader
    }
    fn spawn_appended(
        config: &Path,
        root: &Path,
        appended: impl FnOnce(&std::net::SocketAddr, &str) -> String,
    ) -> Self {
        let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reserve.local_addr().unwrap();
        drop(reserve);
        let base = format!("http://{address}");
        let config_http = root.join(format!("http-{address}.toml"));
        let config_text = std::fs::read_to_string(config).unwrap();
        std::fs::write(
            &config_http,
            format!("{config_text}{}", appended(&address, &base)),
        )
        .unwrap();
        let stderr = root.join(format!("http-{address}.stderr"));
        let child = host_command(&config_http)
            .args(["reader", "serve"])
            .env("FYRR_HTTP_OPERATOR", "owned-http-operator-canary")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        Self {
            child,
            base,
            client: Client::builder()
                .timeout(Duration::from_secs(15))
                // An early 413 can close a socket still retained by the client pool.
                .pool_max_idle_per_host(0)
                .build()
                .unwrap(),
            stderr,
        }
    }
    /// Waits until the reader reports its generation warm: its background
    /// warming, which reads the head last, has ended.
    pub(super) async fn warm(&self) {
        wait_until_async(
            "the reader is warm",
            Duration::from_secs(120),
            Duration::from_millis(100),
            async || {
                let ready: Value = self
                    .client
                    .get(format!("{}/readyz", self.base))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                (ready["warm_ready"] == true)
                    .then_some(())
                    .ok_or_else(|| (ready, self.stderr_text()))
            },
        )
        .await;
    }
    /// What an operator does after publishing: `POST /admin/refresh` makes the
    /// reader read the serving head and apply the identity in it. The route allows
    /// one refresh every five seconds.
    pub(super) async fn refresh(&self) {
        wait_until_async(
            "a refresh is not rate limited",
            Duration::from_secs(30),
            Duration::from_secs(1),
            async || {
                let response = self
                    .client
                    .post(format!("{}/admin/refresh", self.base))
                    .bearer_auth("owned-http-operator-canary")
                    .send()
                    .await
                    .unwrap();
                match response.status().as_u16() {
                    200 => Ok(()),
                    429 => Err(429),
                    status => panic!("refresh answered {status}"),
                }
            },
        )
        .await
    }
    /// `POST /v1/namespaces/{path}` as `key`: the status and the body.
    pub(super) async fn post(
        &self,
        key: impl std::fmt::Display,
        path: &str,
        body: &Value,
    ) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}/v1/namespaces/{path}", self.base))
            .bearer_auth(key)
            .json(body)
            .send()
            .await
            .unwrap();
        (
            response.status().as_u16(),
            response.json::<Value>().await.unwrap(),
        )
    }
    pub(super) async fn rpc(
        &self,
        token: &str,
        id: u64,
        method: &str,
        params: Value,
    ) -> reqwest::Response {
        self.rpc_at("/mcp", token, id, method, params).await
    }
    pub(super) async fn rpc_at(
        &self,
        path: &str,
        token: &str,
        id: u64,
        method: &str,
        params: Value,
    ) -> reqwest::Response {
        // Transport must outlast the requested MCP deadline.
        let deadline = params["arguments"]["deadline_ms"].as_u64().unwrap_or(0);
        self.client
            .post(format!("{}{path}", self.base))
            .bearer_auth(token)
            .timeout(Duration::from_millis((deadline + 5000).max(15000)))
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2025-11-25")
            .json(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .send()
            .await
            .unwrap()
    }
    pub(super) async fn call(&self, token: &str, id: u64, name: &str, args: Value) -> Value {
        let r = self
            .rpc(
                token,
                id,
                "tools/call",
                json!({"name":name,"arguments":args}),
            )
            .await;
        assert_eq!(r.status(), 200);
        r.json::<Value>().await.unwrap()["result"].clone()
    }
    pub(super) async fn stop(&mut self) {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        // No connection is in flight, so it exits at once; the reader would
        // drain one for up to 302 s. The bound is a watchdog: 3 s ran out on
        // loaded and instrumented hosts.
        let exit = wait_until_async(
            "the reader drains and exits",
            Duration::from_secs(60),
            Duration::from_millis(10),
            async || self.child.try_wait().unwrap().ok_or("running"),
        )
        .await;
        assert!(exit.success(), "{exit}");
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub(super) async fn fixture(issuer: &Issuer) -> (PathBuf, PathBuf, FixtureRoot, DirectorySnapshot) {
    fixture_for_issuer(&issuer.url, Backend::selected()).await
}

pub(super) async fn fixture_for_issuer(
    issuer_url: &str,
    backend: Backend,
) -> (PathBuf, PathBuf, FixtureRoot, DirectorySnapshot) {
    fixture_with_documents(issuer_url, backend, Vec::new()).await
}

/// Publishes the directory `snapshot` as of now.
#[track_caller]
pub(super) fn publish_directory(commit: &Path, root: &Path, snapshot: &mut DirectorySnapshot) {
    snapshot.built_at = fyrr_core::clock::now();
    std::fs::write(root.join("http-directory.json"), write_contract(snapshot)).unwrap();
    let pull = host_command(commit)
        .args(["writer", "sync", "--directory"])
        .output()
        .unwrap();
    assert!(pull.status.success(), "{}", report(&pull));
}

/// The fixture's directory in the namespace of `config`: user `u{i}`, with the
/// email `http-{i}@example.test`, is the subject `subject-{i}` of `issuer_url`
/// for `i` in 0..count; `grp:team` holds them all and `grp:allow` holds `u2`.
pub(super) fn directory_snapshot(
    config: &fyrr_core::config::Config,
    issuer_url: &str,
    count: usize,
) -> DirectorySnapshot {
    let users = (0..count)
        .map(|i| {
            let email = format!("http-{i}@example.test");
            DirectoryUser {
                key: principal_hash(config, "key", &email),
                token: principal_hash(config, "tok", &format!("usr:{email}")),
                active: true,
                aliases: vec![],
                subjects: vec![
                    fyrr_writer::directory::subject_key(
                        config,
                        issuer_url,
                        &format!("subject-{i}"),
                    )
                    .unwrap(),
                ],
            }
        })
        .collect();
    let mut snapshot = DirectorySnapshot {
        users,
        ..super::directory::snapshot(config, "snapshot")
    };
    snapshot.groups.push(DirectoryGroup {
        token: principal_hash(config, "tok", "grp:team"),
        members: snapshot.users.iter().map(|u| u.key.clone()).collect(),
    });
    snapshot.groups.push(DirectoryGroup {
        token: principal_hash(config, "tok", "grp:allow"),
        members: vec![snapshot.users[2].key.clone()],
    });
    snapshot
}

/// `fixture_for_issuer` with documents of its own, each an incremental document
/// with `id`, `revision`, `texts` and `readers`; its sections must carry
/// `section_readers` to be told apart.
pub(super) async fn fixture_with_documents(
    issuer_url: &str,
    backend: Backend,
    extra: Vec<Value>,
) -> (PathBuf, PathBuf, FixtureRoot, DirectorySnapshot) {
    static NAMESPACE: AtomicUsize = AtomicUsize::new(0);
    let namespace = format!("http-fixture-{}", NAMESPACE.fetch_add(1, Ordering::SeqCst));
    let (worker, commit, root) =
        super::incremental_source::fixture_host_at(768, true, &namespace, setup_on(backend));
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut docs = Vec::new();
    let mut perms = Vec::new();
    let mut users = Vec::new();
    for i in 0..4 {
        let email = format!("http-{i}@example.test");
        let id = format!("u{i}");
        let doc = format!("{}-http-{i}", config.namespace.name);
        let mut document =
            super::incremental_source::doc(&doc, "r1", &format!("fixture document {i}"));
        document["readers"] = json!([format!("usr:{id}")]);
        docs.push(document);
        perms.push(json!({"id":doc,"revision":"p1","readers":[format!("usr:{id}")]}));
        users.push(
            json!({"id":id,"email":email,"email_verification":"verified_corporate","active":true}),
        );
    }
    for document in extra {
        // The fixture knows a vector only for the text it is given.
        for (n, text) in document["texts"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            let vector: Vec<f32> = (0..1024)
                .map(|d| (((n + 2000) * (d + 7)) as f32).sin())
                .collect();
            root.embedding.insert_both(text.as_str().unwrap(), vector);
        }
        perms.push(json!({"id":document["id"],"revision":"p1","readers":document["readers"]}));
        docs.push(document);
    }
    super::incremental_source::input(
        &root,
        json!({"epoch":1,"content":[docs],"permissions":[perms],"members":[{"users":users,"groups":[]}]}),
    );
    worker_sync(
        &worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    super::incremental_source::publish(&commit);
    let mut snapshot = directory_snapshot(config, issuer_url, 4);
    let path = root.join("http-directory.json");
    for file in [&worker, &commit] {
        std::fs::write(file,format!("{}\n[identity.directory]\nprovider='snapshot'\nsnapshot_file='{}'\nsync_interval='5m'\n",std::fs::read_to_string(file).unwrap(),path.display())).unwrap();
    }
    publish_directory(&commit, &root, &mut snapshot);
    (worker, commit, root, snapshot)
}

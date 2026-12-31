//! `writer serve` on a fixture: its process, its keys and its requests.
use super::hosts::{host_command, worker_command};
use super::*;
use reqwest::Client;
use std::time::{Duration, Instant};

const OPERATOR: &str = "owned-fixture-operator-token-only";

pub(super) fn secret(n: usize) -> String {
    format!("fyrr_key_{n:064}")
}

pub(super) const WRITE_KEY: usize = 41;

pub(super) const READ_KEY: usize = 42;

/// May write and, with `admin`, set conditions or write by filter.
pub(super) const ADMIN_KEY: usize = 44;

/// May write the namespaces whose names start with `shop-`.
pub(super) const SCOPED_KEY: usize = 43;

/// May read the rows of `usr:x` and, with `admin`, measure recall.
pub(super) const RECALL_KEY: usize = 45;

/// A configuration without sources that writes through the API, with a key
/// that may write and one that may only read.
pub(super) fn configure(config: &Path, address: &std::net::SocketAddr, extra: &str) {
    let text = std::fs::read_to_string(config).unwrap();
    let base = &text[..text.find("[[sources]]").unwrap()];
    std::fs::write(
        config,
        format!(
            "{base}\n[namespace.write_api]\n{extra}\n\
             [[identity.api_keys]]\nname='writer'\nkey={{env='FYRR_TEST_WRITE_KEY'}}\nroles=['write']\n\
             [[identity.api_keys]]\nname='reader'\nkey={{env='FYRR_TEST_READ_KEY'}}\nreaders=['usr:x']\n\
             [[identity.api_keys]]\nname='admin-writer'\nkey={{env='FYRR_TEST_ADMIN_KEY'}}\nroles=['write','admin']\n\
             [[identity.api_keys]]\nname='recall-admin'\nkey={{env='FYRR_TEST_RECALL_KEY'}}\nroles=['read','admin']\nreaders=['usr:x']\n\
             [[identity.api_keys]]\nname='scoped'\nkey={{env='FYRR_TEST_SCOPED_KEY'}}\nroles=['write']\nnamespace_prefix='shop-'\n\
             [writer]\nthreads=2\n[writer.commit]\ncoalescing_timer='10m'\n\
             [writer.serve.admin]\nlisten='{address}'\noperator_token={{env='FYRR_TEST_OPERATOR'}}\n"
        ),
    )
    .unwrap();
}

pub(super) struct Writer {
    pub(super) child: std::process::Child,
    pub(super) base: String,
    pub(super) client: Client,
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let until = Instant::now() + Duration::from_secs(15);
        while Instant::now() < until {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Publishes the keys of [`configure`].
pub(super) fn publish_keys(config: &Path) {
    let keys = host_command(config)
        .args(["writer", "keys"])
        .env("FYRR_TEST_WRITE_KEY", secret(WRITE_KEY))
        .env("FYRR_TEST_READ_KEY", secret(READ_KEY))
        .env("FYRR_TEST_SCOPED_KEY", secret(SCOPED_KEY))
        .env("FYRR_TEST_ADMIN_KEY", secret(ADMIN_KEY))
        .env("FYRR_TEST_RECALL_KEY", secret(RECALL_KEY))
        .output()
        .unwrap();
    assert!(keys.status.success(), "{}", report(&keys));
}

impl Writer {
    /// Publishes the keys, then serves.
    pub(super) async fn start(config: &Path, root: &Path, address: std::net::SocketAddr) -> Self {
        Self::start_with(config, root, address, &[]).await
    }

    pub(super) async fn start_with(
        config: &Path,
        root: &Path,
        address: std::net::SocketAddr,
        env: &[(&str, &str)],
    ) -> Self {
        publish_keys(config);
        let child = worker_command(config)
            .args(["writer", "serve", "--jobs", "1"])
            .env("FYRR_TEST_WRITE_KEY", secret(WRITE_KEY))
            .env("FYRR_TEST_READ_KEY", secret(READ_KEY))
            .env("FYRR_TEST_SCOPED_KEY", secret(SCOPED_KEY))
            .env("FYRR_TEST_ADMIN_KEY", secret(ADMIN_KEY))
            .env("FYRR_TEST_RECALL_KEY", secret(RECALL_KEY))
            .env("FYRR_TEST_OPERATOR", OPERATOR)
            .envs(env.iter().copied())
            .stdout(std::fs::File::create(root.join("service.stdout")).unwrap())
            .stderr(std::fs::File::create(root.join("service.stderr")).unwrap())
            .spawn()
            .unwrap();
        let mut writer = Self {
            child,
            base: format!("http://{address}"),
            client: Client::builder()
                .timeout(Duration::from_secs(1200))
                .build()
                .unwrap(),
        };
        wait_until_async(
            "the writer answers HTTP",
            Duration::from_secs(120),
            Duration::from_millis(50),
            async || {
                assert!(
                    writer.child.try_wait().unwrap().is_none(),
                    "the writer exited: {}",
                    std::fs::read_to_string(root.join("service.stderr")).unwrap()
                );
                // Up when it answers, even a refusal: the namespace may not exist yet.
                let status = writer
                    .documents("dense-fixture")
                    .send()
                    .await
                    .map(|response| response.status());
                status
                    .as_ref()
                    .is_ok_and(|status| *status == 401)
                    .then_some(())
                    .ok_or(status)
            },
        )
        .await;
        writer
    }

    /// `PATCH /v1/namespaces/{namespace}` with `read_only`, repeated while the
    /// committer holds the namespace lease.
    pub(super) async fn freeze(
        &self,
        key: usize,
        namespace: &str,
        read_only: bool,
    ) -> (u16, Value) {
        wait_until_async(
            "the namespace lease is free to freeze",
            Duration::from_secs(10),
            Duration::from_millis(100),
            async || {
                let answer = self.frozen(key, namespace, read_only).await;
                if answer.0 == 503 {
                    Err(answer)
                } else {
                    Ok(answer)
                }
            },
        )
        .await
    }

    pub(super) async fn frozen(
        &self,
        key: usize,
        namespace: &str,
        read_only: bool,
    ) -> (u16, Value) {
        let response = self
            .client
            .patch(format!("{}/v1/namespaces/{namespace}", self.base))
            .bearer_auth(secret(key))
            .json(&json!({ "read_only": read_only }))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    /// `DELETE /v1/namespaces/{namespace}` with the name repeated in the body,
    /// repeated while the committer holds the namespace lease.
    pub(super) async fn delete(&self, key: usize, namespace: &str) -> (u16, Value) {
        wait_until_async(
            "the namespace lease is free to delete",
            Duration::from_secs(10),
            Duration::from_millis(100),
            async || {
                let answer = self.deleted(key, namespace).await;
                if answer.0 == 503 {
                    Err(answer)
                } else {
                    Ok(answer)
                }
            },
        )
        .await
    }

    pub(super) async fn deleted(&self, key: usize, namespace: &str) -> (u16, Value) {
        let response = self
            .client
            .delete(format!("{}/v1/namespaces/{namespace}", self.base))
            .bearer_auth(secret(key))
            .json(&json!({ "namespace": namespace }))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    /// `POST /v1/namespaces/{namespace}/documents`, not sent yet.
    pub(super) fn documents(&self, namespace: &str) -> reqwest::RequestBuilder {
        self.client
            .post(format!("{}/v1/namespaces/{namespace}/documents", self.base))
    }

    pub(super) async fn post(&self, key: usize, namespace: &str, body: &Value) -> (u16, Value) {
        let response = self
            .documents(namespace)
            .bearer_auth(secret(key))
            .json(body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let retry_after = response.headers().contains_key("retry-after");
        let answer = response.json().await.unwrap_or(Value::Null);
        // Any other `503` may have applied the write.
        assert_eq!(retry_after, answer["error"] == "busy", "{status} {answer}");
        (status, answer)
    }

    pub(super) async fn upsert(&self, namespace: &str, body: &Value, upserted: u64) {
        assert_eq!(
            self.post(WRITE_KEY, namespace, body).await,
            (200, json!({"upserted": upserted, "deleted": 0}))
        );
    }
}

/// An empty namespace on local storage configured for the write API with `extra`.
pub(super) fn configured(extra: &str) -> (PathBuf, FixtureRoot, std::net::SocketAddr) {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, extra);
    (config, root, address)
}

/// The writer of an empty namespace on local storage, configured with `extra`.
pub(super) async fn started(extra: &str) -> (PathBuf, FixtureRoot, Writer) {
    let (config, root, address) = configured(extra);
    let writer = Writer::start(&config, &root, address).await;
    (config, root, writer)
}

/// The directory of the configured namespace, on local storage.
pub(super) fn storage(config: &Path) -> PathBuf {
    let loaded = fyrr_core::config::load(config).unwrap();
    let storage = PathBuf::from(loaded.config.storage.uri.strip_prefix("file://").unwrap());
    storage
        .join("namespaces")
        .join(&loaded.config.namespace.name)
}

/// A debug build's writer that refuses to read a file back to take its digest:
/// a publication that needs one fails, and its writes are not published. Each
/// try logs `event=commit_failed code=file_inventory_unavailable` on stderr.
pub(super) const NO_READ_BACK: (&str, &str) = (fyrr_core::knobs::Knob::NoReadBack.variable(), "1");

/// Every file the served publication lists has the size and digest of its bytes
/// in storage ([`fyrr_core::pages`]), on local storage, and each one above the
/// threshold a sidecar that holds, once the writers that published it ended.
/// Returns how many sidecars it checked.
pub(super) async fn digests_hold(config: &Path) -> usize {
    let (_, manifest) = super::hosts::publication(config).await;
    let dataset = storage(config).join("dataset.lance");
    assert!(!manifest.files.is_empty());
    let mut sidecars = 0;
    for file in &manifest.files {
        let bytes = std::fs::read(dataset.join(&file.path)).unwrap();
        assert_eq!(
            (bytes.len() as u64, fyrr_core::pages::digest(&bytes)),
            (file.size_bytes, file.digest.clone()),
            "{}",
            file.path
        );
        let Some(key) = fyrr_core::pages::sidecar_key(&file.path, &file.digest) else {
            continue;
        };
        if file.size_bytes > fyrr_core::pages::SIDECAR_MIN_BYTES {
            let sidecar = std::fs::read(storage(config).join(&key))
                .unwrap_or_else(|error| panic!("{key}: {error}"));
            assert!(
                fyrr_core::pages::sidecar_holds(&sidecar, file.size_bytes, &file.digest),
                "{key}"
            );
            sidecars += 1;
        }
    }
    sidecars
}

/// The objects of the configured namespace under `prefix`, on local storage.
pub(super) fn objects(config: &Path, prefix: &str) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(storage(config).join(prefix))
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        // A file that is being written has a temporary name.
        .filter(|name| !name.contains('#'))
        .collect()
}

/// Waits until `count` requests wrote the data files of their rows, which a
/// request does before it waits for its publication.
pub(super) async fn staged(config: &Path, before: usize, count: usize) {
    wait_until_async(
        &format!("{count} requests wrote their rows"),
        Duration::from_secs(60),
        Duration::from_millis(20),
        async || {
            let written = objects(config, "dataset.lance/data").len();
            (written >= before + count).then_some(()).ok_or(written)
        },
    )
    .await
}

/// Waits until `count` requests wait for their publication. A request is handed to
/// the committer before the next body is read, so the answer to an empty one comes
/// after that: their rows alone are in storage earlier, while they are still checked.
pub(super) async fn enqueued(writer: &Writer, config: &Path, before: usize, count: usize) {
    staged(config, before, count).await;
    let empty = writer.post(WRITE_KEY, "dense-fixture", &json!({})).await;
    assert_eq!(empty, (400, json!({"error": "empty_request"})));
}

/// The lease of the namespace, which keeps the committer from publishing.
pub(super) async fn held_lease(config: &Path) -> std::sync::Arc<fyrr_writer::lease::LeaseGuard> {
    let loaded = fyrr_core::config::load(config).unwrap();
    loop {
        match fyrr_writer::lease::LeaseGuard::acquire(&loaded.config).await {
            Ok(lease) => return lease,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// Embeddings of the texts the fixture will be asked for.
pub(super) fn embed(root: &FixtureRoot, texts: &[&str]) {
    for (n, text) in texts.iter().enumerate() {
        let vector: Vec<f32> = (0..1024)
            .map(|d| (((n + 2000) * (d + 7)) as f32).sin())
            .collect();
        root.embedding.insert_both(text, vector);
    }
}

pub(super) fn hits(config: &Path, query: &str) -> Vec<String> {
    hit_roots(&success(
        config,
        &["reader", "search", query, "--limit", "10"],
    ))
}

/// The stored rows of the documents that pass `filter`, from the dataset the
/// head serves.
pub(super) async fn stored(config: &Path, filter: &str) -> arrow_array::RecordBatch {
    let loaded = fyrr_core::config::load(config).unwrap();
    let head = fyrr_storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let dataset = fyrr_storage::pinned_with(&loaded.config, &head, None)
        .await
        .unwrap();
    dataset
        .scan()
        .filter(&format!("source_id = '_api' AND ({filter})"))
        .unwrap()
        .try_into_batch()
        .await
        .unwrap()
}

/// Runs a writer command that needs the namespace's lease, which the service
/// holds while it publishes: tries again until it is free.
pub(super) async fn run_when_free(config: &Path, args: &[&str]) -> Value {
    run_when_free_with(config, args, &[]).await
}

/// [`run_when_free`] with more environment.
pub(super) async fn run_when_free_with(
    config: &Path,
    args: &[&str],
    env: &[(&str, &str)],
) -> Value {
    let output = wait_until_async(
        "the namespace lease comes free",
        Duration::from_secs(40),
        Duration::from_millis(250),
        async || {
            let output = run_with(config, args, env);
            if output.status.success() {
                return Ok(output);
            }
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("committer_busy"),
                "{}",
                report(&output)
            );
            Err(report(&output))
        },
    )
    .await;
    serde_json::from_slice(&output.stdout).expect("JSON output")
}

/// A vector of `dimensions` numbers that no other `n` shares.
pub(super) fn vector(n: usize, dimensions: usize) -> Vec<f32> {
    (0..dimensions)
        .map(|d| (((n + 3000) * (d + 5)) as f32).sin())
        .collect()
}

/// The answer of a JSON route that refuses its body as `invalid_argument`,
/// naming `member` when the arguments name one; none when the namespace
/// refuses them.
pub(super) fn invalid(member: Option<&str>) -> Value {
    match member {
        Some(member) => json!({"error": "invalid_argument", "member": member}),
        None => json!({"error": "invalid_argument"}),
    }
}

/// Each of `items` with the member its refusal names, one for one.
pub(super) fn paired<T, const N: usize>(
    items: [T; N],
    members: [Option<&'static str>; N],
) -> impl Iterator<Item = (T, Option<&'static str>)> {
    items.into_iter().zip(members)
}

/// `POST /v1/namespaces/dense-fixture/query` as the read key.
pub(super) async fn ask(reader: &super::http_reader::Reader, body: Value) -> (u16, Value) {
    reader
        .post(secret(READ_KEY), "dense-fixture/query", &body)
        .await
}

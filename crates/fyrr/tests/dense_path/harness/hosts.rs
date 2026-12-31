//! The hosts of one fixture: the worker's and the committer's commands, the
//! configuration of further hosts, and the publication they wrote.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

// Test failures must not leave a stopped holder or a blocked proxy behind.
pub(super) struct CommitProcess {
    child: Option<std::process::Child>,
    resume: Arc<AtomicBool>,
}

impl CommitProcess {
    pub(super) fn spawn(config: &Path, resume: Arc<AtomicBool>) -> Self {
        Self::spawn_command(config, &["writer", "commit"], resume)
    }
    pub(super) fn spawn_command(config: &Path, args: &[&str], resume: Arc<AtomicBool>) -> Self {
        let mut command = host_command(config);
        command.args(args);
        Self::from_command(command, resume)
    }
    pub(super) fn from_command(mut command: Command, resume: Arc<AtomicBool>) -> Self {
        Self {
            child: Some(
                command
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap(),
            ),
            resume,
        }
    }
    pub(super) fn child(&mut self) -> &mut std::process::Child {
        self.child.as_mut().unwrap()
    }
    pub(super) fn finish(mut self) -> Output {
        self.child.take().unwrap().wait_with_output().unwrap()
    }
    pub(super) fn finish_bounded(mut self) -> Output {
        let child = self.child.take().unwrap();
        let pid = child.id().to_string();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let waiter = std::thread::spawn(move || {
            let _ = tx.send(child.wait_with_output());
        });
        let result = rx.recv_timeout(Duration::from_secs(60));
        if result.is_err() {
            let _ = Command::new("kill").args(["-KILL", &pid]).status();
        }
        waiter.join().unwrap();
        result.expect("command completion watchdog").unwrap()
    }
}

impl Drop for CommitProcess {
    fn drop(&mut self) {
        self.resume.store(true, Ordering::SeqCst);
        if let Some(child) = &mut self.child {
            let _ = Command::new("kill")
                .args(["-CONT", &child.id().to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub(super) async fn writer_metrics(
    metrics: std::net::SocketAddr,
    ready: impl Fn(&str) -> bool,
) -> String {
    let client = reqwest::Client::new();
    wait_until_async(
        "the writer metrics match",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || {
            let request = client
                .get(format!("http://{metrics}/metrics"))
                .timeout(Duration::from_secs(5));
            let body = match request.send().await {
                Ok(response) => response.text().await.unwrap_or_default(),
                Err(error) => return Err(error.to_string()),
            };
            if ready(&body) { Ok(body) } else { Err(body) }
        },
    )
    .await
}

pub(super) fn host_command(config: &Path) -> Command {
    let mut command = Command::new(crate::common::binary());
    command
        .arg("--config")
        .arg(config)
        .current_dir(config.parent().unwrap());
    super::sweep::position_clock(&mut command);
    command
}

pub(super) fn worker_command(config: &Path) -> Command {
    let checkout = crate::common::repo();
    let mut command = host_command(config);
    command
        .env("VIRTUAL_ENV", checkout.join("connectors/.venv"))
        .env("PYTHONPATH", checkout.join("crates/fyrr/tests/providers"));
    command
}

/// A `PYTHONPATH` for a worker that runs an earlier release of a connector:
/// `patch` is Python that undoes what changed, run against the installed
/// package. The embedded interpreter reads `sitecustomize` before it puts the
/// virtual environment on its path, so this does it first.
pub(super) fn earlier_release(config: &Path, patch: &str) -> String {
    let dir = config.parent().unwrap().join("earlier-release");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(
        dir.join("sitecustomize.py"),
        format!(
            "import os, site, sysconfig\n\
             venv = os.environ['VIRTUAL_ENV']\n\
             site.addsitedir(sysconfig.get_path('purelib', vars={{'base': venv, 'platbase': venv}}))\n\
             {patch}"
        ),
    )
    .unwrap();
    let providers = crate::common::test_providers();
    format!("{}:{}", dir.display(), providers.display())
}

pub(super) fn host_ok(config: &Path, args: &[&str]) -> Output {
    let output = host_command(config).args(args).output().unwrap();
    assert!(output.status.success(), "{args:?}: {}", report(&output));
    output
}

pub(super) fn command(config: &Path, args: &[&str]) -> Value {
    let output = host_ok(config, args);
    serde_json::from_slice(&output.stdout).expect("single JSON result")
}

pub(super) fn worker_ok(config: &Path, args: &[&str]) -> Output {
    let output = worker_command(config).args(args).output().unwrap();
    assert!(output.status.success(), "{args:?}: {}", report(&output));
    output
}

pub(super) fn worker_sync(config: &Path, args: &[&str]) {
    let mut full = Vec::with_capacity(args.len() + 2);
    full.extend(["writer", "sync"]);
    full.extend_from_slice(args);
    worker_ok(config, &full);
}

pub(super) fn committer_host(config: &Path, root: &Path) -> PathBuf {
    let host = root.join("committer-host");
    std::fs::create_dir(&host).unwrap();
    let separate = host.join("fyrr.toml");
    let text = std::fs::read_to_string(config)
        .unwrap()
        .replace_exactly(
            &root.join("sources").display().to_string(),
            &host.join("no-worker-files").display().to_string(),
            2,
        )
        .replace_exactly(
            &root.join("mirror").display().to_string(),
            &host.join("mirror").display().to_string(),
            1,
        );
    std::fs::write(&separate, text).unwrap();
    separate
}

pub(super) async fn publication(config: &Path) -> (ServingHead, ContentManifest) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let head: ServingHead =
        fyrr_storage::read_contract(store.as_ref(), &root.clone().join("head.json"))
            .await
            .unwrap();
    let manifest = fyrr_storage::read_contract(
        store.as_ref(),
        &fyrr_storage::object_path(&root, &head.content.as_ref().unwrap().manifest),
    )
    .await
    .unwrap();
    (head, manifest)
}

/// A withdrawal must follow the actual physical rows, including a version
/// that no longer has the document. Reading by key would hide a stale mask.
pub(super) async fn hidden_rows(config: &Path) -> Vec<u64> {
    let (head, manifest) = publication(config).await;
    let loaded = fyrr_core::config::load(config).unwrap().config;
    let (store, root) = fyrr_storage::namespace_store(&loaded).unwrap();
    let policy: fyrr_core::publication::PolicyArtifact = fyrr_storage::read_contract(
        store.as_ref(),
        &fyrr_storage::object_path(&root, &head.policy.object),
    )
    .await
    .unwrap();
    let ids = policy
        .hidden_at(manifest.lance_version)
        .expect("current withdrawal mask")
        .iter()
        .flat_map(|&[start, end]| start..end)
        .collect::<Vec<_>>();
    let dataset = fyrr_storage::pinned(&loaded, &head).await.unwrap();
    let batch = dataset
        .scan()
        .project(&["source_id", "root_id"])
        .unwrap()
        .with_row_id()
        .try_into_batch()
        .await
        .unwrap();
    let strings = |name| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
    };
    let (sources, roots) = (strings("source_id"), strings("root_id"));
    let rows = batch
        .column_by_name("_rowid")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::UInt64Array>()
        .unwrap();
    let mut expected = (0..batch.num_rows())
        .filter(|&i| {
            policy
                .hidden_documents
                .iter()
                .any(|key| key.source_id == sources.value(i) && key.root_id == roots.value(i))
        })
        .map(|i| rows.value(i))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(ids, expected);
    expected
}

/// The column and the type of each index of `dataset` by its name, as Lance
/// describes them.
pub(super) async fn described_indexes(
    dataset: &lance::Dataset,
) -> std::collections::BTreeMap<String, (String, String)> {
    use lance::index::DatasetIndexExt;
    let described = dataset.describe_indices(None).await.unwrap();
    described
        .iter()
        .map(|index| {
            let field = i32::try_from(index.field_ids()[0]).unwrap();
            let column = dataset.schema().field_by_id(field).unwrap().name.clone();
            let kind = index.index_type().to_owned();
            (index.name().to_owned(), (column, kind))
        })
        .collect()
}

pub(super) async fn pinned_count(config: &Path) -> usize {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (head, _) = publication(config).await;
    fyrr_storage::open_version(
        &fyrr_storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        head.content.unwrap().lance_version,
        None,
    )
    .await
    .unwrap()
    .count_rows(Some("source_id IN ('allowed', 'denied')".into()))
    .await
    .unwrap()
}

pub(super) fn reader_config(worker: &Path, root: &Path, mode: &str) -> PathBuf {
    let host = root.join(format!("reader-{mode}"));
    std::fs::create_dir(&host).unwrap();
    let config = host.join("fyrr.toml");
    // `interval` is the shipped behavior; the others are test-only switches.
    let hook = if mode == "interval" {
        String::new()
    } else {
        format!("# fyrr-test-version-check = {mode}\n")
    };
    let text = std::fs::read_to_string(worker)
        .unwrap()
        .replace_exactly(
            "[reader]",
            &format!("{hook}[reader]\nversion_check_interval='100ms'\n"),
            1,
        )
        .replace_exactly(
            &root.join("mirror").display().to_string(),
            &host.join("mirror").display().to_string(),
            1,
        )
        .replace_exactly(
            &root.join("sources").display().to_string(),
            &host.join("no-worker-files").display().to_string(),
            2,
        )
        .replace_exactly(
            &root.join("input.json").display().to_string(),
            &host.join("no-worker-input").display().to_string(),
            1,
        );
    std::fs::write(&config, text).unwrap();
    config
}

pub(super) fn declare(config: &Path, attributes: &[(&str, &str)]) -> String {
    let declared: String = attributes
        .iter()
        .map(|(name, kind)| format!("{name} = \"{kind}\"\n"))
        .collect();
    let text = std::fs::read_to_string(config).unwrap().replace_exactly(
        "[namespace]",
        &format!("[namespace.attributes]\n{declared}[namespace]"),
        1,
    );
    std::fs::write(config, &text).unwrap();
    text
}

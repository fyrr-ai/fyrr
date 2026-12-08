//! Copies, exports and deletions of a fixture's namespace.
use super::*;
use fyrr_core::config::StorageBackend;

pub(super) fn storage_of(config: &Path) -> PathBuf {
    let loaded = fyrr_core::config::load(config).unwrap();
    let Some(StorageBackend::Local { root }) = loaded.config.storage.backend() else {
        panic!("local fixture");
    };
    root
}

/// The configuration of the same namespace in another local storage, with the
/// key of `config` unless `key` names another variable.
pub(super) fn elsewhere(config: &Path, suffix: &str, key: Option<&str>) -> PathBuf {
    let storage = storage_of(config).display().to_string();
    let mut text = std::fs::read_to_string(config).unwrap().replace_exactly(
        &storage,
        &format!("{storage}-{suffix}"),
        1,
    );
    if let Some(key) = key {
        text = text.replace_exactly(
            "hashing_key = { env = \"FYRR_TEST_SECRET\" }",
            &format!("hashing_key = {{ env = \"{key}\" }}"),
            1,
        );
    }
    let path = config.with_file_name(format!("{suffix}.toml"));
    std::fs::write(&path, text).unwrap();
    path
}

/// `writer namespace copy`, which discovers the providers of the sources whose
/// permissions the destination synchronizes.
pub(super) fn copy(config: &Path, to: &Path) -> Output {
    let checkout = crate::common::repo();
    std::process::Command::new(crate::common::binary())
        .arg("--config")
        .arg(config)
        .args(["writer", "namespace", "copy", "--to-config"])
        .arg(to)
        .env("FYRR_TEST_OTHER_KEY", "another key")
        .env("VIRTUAL_ENV", checkout.join("connectors/.venv"))
        .env("PYTHONPATH", checkout.join("crates/fyrr/tests/providers"))
        // A copy takes its files' digests from the source's manifest, and those
        // of what it writes from the bytes: it reads nothing back.
        .env(
            super::write_service::NO_READ_BACK.0,
            super::write_service::NO_READ_BACK.1,
        )
        .output()
        .unwrap()
}

pub(super) fn copied(config: &Path, to: &Path) -> Value {
    let output = copy(config, to);
    assert!(
        output.status.success(),
        "copy to {}: {}",
        to.display(),
        report(&output)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(super) fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk(&path, out);
        } else {
            out.push(path);
        }
    }
}

pub(super) async fn export_namespace(
    store: &dyn object_store::ObjectStore,
    namespace: &object_store::path::Path,
    export: &Path,
) {
    use futures::TryStreamExt;
    let objects: Vec<_> = store.list(Some(namespace)).try_collect().await.unwrap();
    for object in objects {
        let relative = fyrr_reader::storage::relative_path(&object.location, namespace);
        let path = export.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            store
                .get(&object.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
    }
}

/// A copy of `config` whose leases expire after 3 s, not a minute: a deletion
/// waits for the leases that may still write.
pub(super) fn quick_lease(config: &Path) -> PathBuf {
    let text = std::fs::read_to_string(config).unwrap();
    let copy = config.with_file_name("quick-lease.toml");
    std::fs::write(&copy, text + "\n# fyrr-test-lease-ttl = 3s\n").unwrap();
    copy
}

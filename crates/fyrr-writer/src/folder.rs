//! One private keyword index per local folder, shared by its stdio sessions.
use fyrr_core::config::LoadedConfig;
use fyrr_core::exit;
use fyrr_core::limits::{Json, digest_json};
use fyrr_storage::{is_private_directory, private_directory};
use serde_json::json;
use std::fs::{self, File, TryLockError};
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub mod project;

pub(crate) const EXCLUDES: &str = ".git node_modules .venv target .env* *.env .ssh .gnupg \
    id_rsa* id_dsa* id_ecdsa* id_ed25519* *.pem *.key *.p12 *.pfx *.ppk *.p8 *.der *.asc";

/// Publish only a complete file. The directory lock serializes setup, not serving.
fn publish(path: &Path, contents: &str) -> io::Result<()> {
    let temp = path.with_added_extension("tmp");
    let mut file = File::options()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&temp)?;
    file.write_all(contents.as_bytes())?;
    file.sync_all()?;
    fs::rename(temp, path)
}

#[derive(Clone, Debug)]
pub(crate) struct Root {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Root {
    fn open(path: &Path) -> Option<Self> {
        let path = path.canonicalize().ok()?;
        let meta = path.symlink_metadata().ok()?;
        (meta.is_dir() && path.to_str().is_some()).then(|| Self {
            path,
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }

    pub(crate) fn readable(&self) -> bool {
        self.path
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && (m.dev(), m.ino()) == (self.dev, self.ino))
            && fs::read_dir(self.path.join(".")) // Also require search permission.
                .and_then(|mut entries| entries.next().transpose())
                .is_ok()
    }
}

// Gate cached publications before another client can finish setup. A new
// folder has no cached answer, so its first search can report indexing at once.
fn elect(lock: &File, path: &Path) -> io::Result<bool> {
    match lock.try_lock() {
        Ok(()) => {
            if fs::read_dir(path.with_file_name("index"))?.next().is_some() {
                publish(&path.with_extension("pending"), "")?;
            }
            Ok(true)
        }
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

fn state_base(home: &Path) -> PathBuf {
    std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| home.join(".local/state"))
        .join("fyrr/mcp")
}

/// Without `create`, a missing directory is an error.
fn directory(path: &Path, create: bool) -> io::Result<()> {
    if create {
        private_directory(path)
    } else if is_private_directory(&path.symlink_metadata()?) {
        Ok(())
    } else {
        Err(io::ErrorKind::InvalidInput.into())
    }
}

fn setup(root: &Root, home: &Path, include: bool) -> io::Result<(PathBuf, File, String, bool)> {
    let folder = &root.path;
    let base = state_base(home);
    private_directory(&base)?;
    let base = base.canonicalize()?;
    if folder.starts_with(&base) || base.to_str().is_none() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // Bind mounts of different folders can all be named /data. A session with
    // exclusions must never open a publication made with them switched off.
    let id = digest_json(&(folder, root.dev, root.ino, include), Json::Compact);
    let state = base.join(id.trim_start_matches("sha256:"));
    private_directory(&state)?;
    let directory = File::open(&state)?;
    directory.lock()?;
    let mut excludes = Vec::new();
    if !include {
        excludes.extend(EXCLUDES.split_ascii_whitespace());
    }
    // Never ingest our state, including the key, even with both overrides.
    if base.starts_with(folder) {
        excludes.push(if base.parent() == Some(folder) {
            "/mcp"
        } else {
            "**/fyrr/mcp"
        });
    }
    let (key_file, key, text) = prepare(root, &state, &excludes, true)?;
    let path = state.join("folder.toml");
    if fs::read_to_string(&path).ok().as_ref() != Some(&text) {
        publish(&path, &text)?;
    }
    // A previous publication can open before the first worker reports.
    if !root.readable() {
        publish(&path.with_extension("failed"), "")?;
    }
    let elected = elect(&key_file, &path)?;
    directory.sync_all()?;
    Ok((path, key_file, key, elected))
}

// The caller holds the state directory lock through publication and writer election.
// Without `create`, a missing key or index is an error and nothing is written.
fn prepare(
    root: &Root,
    state: &Path,
    excludes: &[&str],
    create: bool,
) -> io::Result<(File, String, String)> {
    let folder = &root.path;
    let index = state.join("index");
    let key_file = state.join("key");
    if create && !key_file.try_exists()? && !index.try_exists()? {
        let key = format!(
            "{:032x}{:032x}",
            fyrr_storage::random_tag()?,
            fyrr_storage::random_tag()?
        );
        publish(&key_file, &key)?;
    }
    let key_file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(key_file)?;
    let meta = key_file.metadata()?;
    if !meta.is_file() || meta.mode() & 0o077 != 0 || meta.len() != 64 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let key = io::read_to_string(&key_file)?;
    if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    directory(&index, create)?;
    let uri =
        reqwest::Url::from_directory_path(&index).map_err(|()| io::ErrorKind::InvalidInput)?;
    let text = format!(
        r#"
[namespace]
name = "folder"
[namespace.analyzer]
ascii_folding = true
max_token_length = 128  # Find commit hashes and other long identifiers.
[storage]
uri = "{uri}"
[identity]
stdio_user = "me"
stdio_readers = ["usr:me"]
hashing_key = {{ env = "FYRR_MCP_KEY" }}
[reader]
mirror_path = {}
version_check_interval = "500ms"
[writer.commit]
coalescing_timer = "1s"
[[sources]]
id = "folder"
type = "local-files"
permissions = "fixed"
readers = ["usr:me"]
intervals.content = "2s"
settings.metadata = true
settings.personal_folder = "{}:{}"
scope.paths = [{}]
scope.exclude = {}
"#,
        json!(state.join("mirror")),
        root.dev,
        root.ino,
        json!(folder),
        json!(excludes)
    );
    Ok((key_file, key, text))
}

#[allow(unsafe_code)]
fn install_key(key: String) -> bool {
    if !crate::threads::single_threaded() {
        return false;
    }
    // SAFETY: as for writer.threads, before the runtime and all workers.
    unsafe { std::env::set_var("FYRR_MCP_KEY", key) };
    true
}

#[allow(clippy::print_stderr)]
pub fn run(folder: &Path, allow_broad: bool, include: bool) -> ExitCode {
    let invalid = ExitCode::from(exit::CONFIG);
    let Some(home) = std::env::home_dir().and_then(|p| p.canonicalize().ok()) else {
        eprintln!("error: set HOME to your home directory");
        return invalid;
    };
    let Some(folder) = Root::open(folder) else {
        eprintln!("error: choose an existing, readable folder with a UTF-8 path");
        return invalid;
    };
    if !allow_broad && home.starts_with(&folder.path) {
        eprintln!(
            "error: choose a smaller folder or pass --allow-broad to index your home directory or its parents"
        );
        return invalid;
    }
    let Ok((path, key_file, key, elected)) = setup(&folder, &home, include) else {
        eprintln!(
            "error: check that your state directory is private and writable and its key is intact"
        );
        return invalid;
    };
    if !install_key(key) {
        return ExitCode::from(exit::FAILURE);
    }
    let Ok(loaded) = fyrr_reader::cli::load(&path) else {
        return invalid;
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return ExitCode::from(exit::FAILURE);
    };
    let result = runtime.block_on(session(&loaded, &path, key_file, &folder, elected));
    // Tokio stdin can still be waiting on a blocking read after a signal.
    runtime.shutdown_background();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(exit::FAILURE)
        }
    }
}

async fn session(
    loaded: &LoadedConfig,
    path: &Path,
    lock: File,
    folder: &Root,
    elected: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let stop = CancellationToken::new();
    let writer = async {
        // Only one session runs the connector. Another takes over on exit.
        while !elected && !elect(&lock, path)? {
            tokio::select! {
                () = stop.cancelled() => return Ok(()),
                () = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
        // The generated settings are defaults for new folders. Workers and
        // readers use the stored analyzer for existing indexes.
        match crate::commit::create(&loaded.config).await {
            Ok(()) | Err(crate::WriterError::NamespaceSettingsFixed) => {}
            Err(error) => return Err(error.into()),
        }
        if !stop.is_cancelled() {
            crate::serve::run(
                loaded,
                path,
                1,
                Duration::from_secs(600),
                Some((stop.clone(), folder)),
            )
            .await?;
        }
        Ok(())
    };
    tokio::pin!(writer);
    let result = tokio::select! {
        result = &mut writer => return result,
        result = fyrr_reader::serve_folder(&loaded.config, path.with_extension("failed")) => result,
        _ = term.recv() => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    stop.cancel();
    writer.await?;
    Ok(result?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_test_support::temp::TempDir;

    // Something may remove either one after the caller has checked it.
    #[test]
    fn prepare_creates_missing_state_only_when_asked() {
        let state = TempDir::create_in(&std::env::temp_dir(), "folder-prepare");
        let root = Root::open(state.path()).unwrap();
        let open = |create| prepare(&root, state.path(), &[], create).is_ok();
        let names = || {
            let entries = fs::read_dir(state.path()).unwrap();
            let mut names: Vec<_> = entries.map(|e| e.unwrap().file_name()).collect();
            names.sort();
            names
        };
        assert!(!open(false));
        assert!(names().is_empty());
        assert!(open(true) && open(false));
        assert_eq!(names(), ["index", "key"]);
        fs::remove_dir(state.path().join("index")).unwrap();
        assert!(!open(false));
        assert_eq!(names(), ["key"]);
        assert!(open(true));
        fs::remove_file(state.path().join("key")).unwrap();
        assert!(!open(false));
        assert_eq!(names(), ["index"]);
    }
}

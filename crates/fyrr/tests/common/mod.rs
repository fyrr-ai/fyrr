//! Helpers shared by the `fyrr` binary tests, including the reusable privacy
//! sentinel harness. Every privacy test guards logs, artifacts and error paths.
//!
//! The harness plants unique markers where private values enter fyrr
//! (secrets in the environment or misplaced in the config, document text,
//! titles, authors, reader tokens, query-like input) and asserts that no
//! marker leaves through stdout, stderr or any file a run writes. Each run
//! gets a fresh sandbox directory as its working directory, `HOME`, `TMPDIR`
//! and XDG directories, so logs, caches and artifacts land where the scan
//! looks. Later slices point their storage fixture, log files and outputs
//! into [`Sandbox::output`] and call [`assert_clean`] the same way.
#![allow(dead_code)]

#[cfg(feature = "writer")]
pub mod embedding;

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// The repository root, read at run time: a path compiled into the test
/// executable would tie it to one checkout.
pub fn repo() -> PathBuf {
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("CARGO_MANIFEST_DIR: set by Cargo and scripts/ci-cases");
    Path::new(&manifest)
        .join("../..")
        .canonicalize()
        .expect("repository root")
}

/// The example configuration.
pub fn example_config() -> PathBuf {
    repo().join("config/fyrr.example.toml")
}

/// Directory holding the test-only connector providers (static dist-info).
pub fn test_providers() -> PathBuf {
    repo().join("crates/fyrr/tests/providers")
}

/// The fixture directory `scripts/ci` sets (`FYRR_TEST_TMP`), else Cargo's
/// scratch directory `<target>/tmp` beside this executable's
/// `<target>/<profile>/deps`, by its real path. Local storage refuses a root
/// below a symlink, and `target/` may be a link to a build volume.
pub fn target_tmp() -> PathBuf {
    std::env::var_os("FYRR_TEST_TMP")
        .map_or_else(
            || {
                let executable = std::env::current_exe().unwrap();
                executable.parent().unwrap().join("../../tmp")
            },
            PathBuf::from,
        )
        .canonicalize()
        .unwrap()
}

/// An immutable variant selected by CI, or Cargo's binary for a direct test run.
pub fn binary() -> OsString {
    std::env::var_os("FYRR_GATE_BINARY")
        .or_else(|| std::env::var_os("CARGO_BIN_EXE_fyrr"))
        .expect("FYRR_GATE_BINARY: set by scripts/ci-cases; CARGO_BIN_EXE_fyrr: set by Cargo")
}

/// The `fyrr` binary under test with a controlled environment: no inherited
/// `FYRR_CONFIG`, and in the full build the connectors venv (`VIRTUAL_ENV`)
/// with the test providers on `PYTHONPATH`. `scripts/doctor` creates the venv.
pub fn fyrr() -> Command {
    let mut command = Command::new(binary());
    command
        .env_remove("FYRR_CONFIG")
        .env_remove("FYRR_OBJECT_STORE_DIAGNOSTICS")
        .env_remove("PYTHONHOME")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("PYTHONDONTWRITEBYTECODE", "1");
    if cfg!(feature = "writer") {
        let venv = repo().join("connectors/.venv");
        assert!(
            venv.join("pyvenv.cfg").exists(),
            "{} is missing; run scripts/doctor",
            venv.display()
        );
        command
            .env("VIRTUAL_ENV", venv)
            .env("PYTHONPATH", test_providers());
    }
    command
}

/// Unique markers for one test, by category (`secret`, `title`, …).
#[derive(Debug, Default)]
pub struct Sentinels {
    planted: BTreeMap<String, String>,
}

impl Sentinels {
    pub fn new() -> Self {
        Self::default()
    }

    /// A new marker: letters, digits and dashes only, so it fits TOML,
    /// JSON, URIs and reader tokens without escaping.
    pub fn mark(&mut self, category: &str) -> String {
        let marker = format!(
            "SNT{}x{}-{category}-q7",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        self.planted.insert(marker.clone(), category.to_owned());
        marker
    }

    /// Plants a value made elsewhere (a secret's tail, a hash computed from it)
    /// as a marker of `category`.
    pub fn plant(&mut self, value: &str, category: &str) {
        self.planted.insert(value.to_owned(), category.to_owned());
    }

    /// Every marker that appears in `text`, with its category.
    pub fn found_in(&self, text: &str) -> Vec<String> {
        self.planted
            .iter()
            .filter(|(marker, _)| text.contains(marker.as_str()))
            .map(|(marker, category)| format!("{category} ({marker})"))
            .collect()
    }
}

/// A per-test directory: `inputs/` for what the test plants (configs,
/// provider fixtures; never scanned) and `run/` for everything fyrr may
/// write (scanned).
#[derive(Debug)]
pub struct Sandbox {
    root: PathBuf,
}

impl Sandbox {
    pub fn new(name: &str) -> Self {
        Self::new_in(name, &target_tmp())
    }

    pub fn new_in(name: &str, directory: &Path) -> Self {
        let root = directory.join(format!(
            "{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        for dir in ["inputs", "run/home", "run/tmp", "run/cwd"] {
            std::fs::create_dir_all(root.join(dir)).expect("sandbox directory");
        }
        Self { root }
    }

    /// Writes an input file and returns its path.
    pub fn input(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.root.join("inputs").join(name);
        std::fs::write(&path, contents).expect("write input");
        path
    }

    /// Where runs write; later slices put storage and logs here.
    pub fn output(&self) -> PathBuf {
        self.root.join("run")
    }

    /// Runs fyrr inside the sandbox (cwd, HOME, TMPDIR, XDG dirs).
    pub fn configured<I, S>(&self, config: &Path, args: I, env: &[(&str, &str)]) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut all = vec![OsString::from("--config"), config.as_os_str().to_owned()];
        all.extend(args.into_iter().map(|arg| arg.as_ref().to_owned()));
        self.run(all, env)
    }
    pub fn run<I, S>(&self, args: I, env: &[(&str, &str)]) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.run_command(fyrr(), args, env)
    }

    /// Runs another binary of this package inside the sandbox.
    pub fn run_command<I, S>(&self, command: Command, args: I, env: &[(&str, &str)]) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.sandboxed(command, args, env)
            .output()
            .expect("run fyrr")
    }

    /// A long-running `fyrr` in the sandbox, as `configured` runs it; the
    /// caller starts it and owns its output.
    pub fn configured_command<I, S>(&self, config: &Path, args: I) -> Command
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut all = vec![OsString::from("--config"), config.as_os_str().to_owned()];
        all.extend(args.into_iter().map(|arg| arg.as_ref().to_owned()));
        self.sandboxed(fyrr(), all, &[])
    }

    fn sandboxed<I, S>(&self, mut command: Command, args: I, env: &[(&str, &str)]) -> Command
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let run = self.output();
        command
            .args(args)
            .current_dir(run.join("cwd"))
            .env("HOME", run.join("home"))
            .env("TMPDIR", run.join("tmp"))
            .env("XDG_CACHE_HOME", run.join("home/.cache"))
            .env("XDG_STATE_HOME", run.join("home/.local/state"))
            .env("XDG_DATA_HOME", run.join("home/.local/share"))
            // The identity keys `config_with` references; callers may override them.
            // CLI sandboxes never use the real host's EC2 instance profile.
            .env("FYRR_IDENTITY_KEY", SANDBOX_IDENTITY_KEY)
            .env("FYRR_ENCRYPTION_KEY", SANDBOX_ENCRYPTION_KEY);
        for (key, value) in env {
            command.env(key, value);
        }
        command
    }

    /// Every file under the run directory.
    pub fn written_files(&self) -> Vec<PathBuf> {
        let mut files = Vec::new();
        let mut stack = vec![self.output()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).expect("read sandbox").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    files.push(path);
                }
            }
        }
        files
    }
}

/// Asserts that no planted marker appears in the run's stdout, stderr or any
/// file written under the sandbox's run directory.
pub fn assert_clean(sentinels: &Sentinels, output: &Output, sandbox: &Sandbox, context: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut leaks = Vec::new();
    for (stream, text) in [("stdout", &stdout), ("stderr", &stderr)] {
        for found in sentinels.found_in(text) {
            leaks.push(format!("{stream}: {found}"));
        }
    }
    for file in sandbox.written_files() {
        let name = file.file_name().unwrap().to_string_lossy();
        assert!(
            !(name.starts_with("fyrr-writer-") && name.ends_with(".sqlite")),
            "{context}: a named writer scratch database survived: {}",
            file.display()
        );
        let bytes = std::fs::read(&file).unwrap_or_default();
        for found in sentinels.found_in(&String::from_utf8_lossy(&bytes)) {
            leaks.push(format!("{}: {found}", file.display()));
        }
    }
    assert!(
        leaks.is_empty(),
        "{context}: private values leaked: {leaks:#?}\n--- stdout\n{stdout}\n--- stderr\n{stderr}"
    );
}

/// stdout and stderr as text.
pub fn text(output: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// Fixed test values of the identity keys `config_with` references.
pub const SANDBOX_IDENTITY_KEY: &str = "sandbox-identity-key";
pub const SANDBOX_ENCRYPTION_KEY: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// A minimal valid configuration plus `extra` TOML.
pub fn config_with(extra: &str) -> String {
    format!(
        "[namespace]\nname = \"acme\"\n[storage]\nuri = \"s3://fyrr-data/acme\"\n[identity]\nhashing_key = {{ env = \"FYRR_IDENTITY_KEY\" }}\nencryption_key = {{ env = \"FYRR_ENCRYPTION_KEY\" }}\n[embedding]\nendpoint = \"https://embeddings.example/v1\"\n{extra}"
    )
}

/// A `[[sources]]` entry using a test provider with a fixture file.
pub fn source(id: &str, provider: &str, fixture: &Path, settings: &str) -> String {
    format!(
        "\n[[sources]]\nid = \"{id}\"\ntype = \"{provider}\"\npermissions = \"fixed\"\nreaders = [\"grp:testers\"]\n[sources.settings]\n{settings}\n[sources.scope]\nfixture = \"{}\"\n",
        fixture.display()
    )
}

/// The JSON fixture the `sentinel-*` providers read: one document whose
/// title, author, text and reader carry markers, and one user.
pub fn provider_fixture(sentinels: &mut Sentinels) -> String {
    serde_json::json!({
        "cursor": "cursor-1",
        "documents": [{
            "id": format!("doc-{}", sentinels.mark("root-id")),
            "title": sentinels.mark("title"),
            "author": sentinels.mark("author"),
            "text": format!("Body {} text", sentinels.mark("document-text")),
            "readers": [format!("usr:{}", sentinels.mark("reader-token"))],
        }],
        "users": [{ "id": sentinels.mark("user-id"), "email": format!("{}@example.com", sentinels.mark("email")), "email_verification": "verified_corporate" }],
    })
    .to_string()
}

/// Asks the background loop `name` of this fixture's processes to park at its
/// next turn boundary, where the test may move the clock with no turn under
/// way. Dropping the guard lets the loop go on, also when the test panics: the
/// cases of a batch share the clock's directory.
pub fn park(name: &str) -> Parked {
    fyrr_core::clock::park(name).unwrap();
    Parked(name.to_owned())
}

/// A park that [`park`] asked for; dropping it resumes the loop.
pub struct Parked(String);

impl Parked {
    /// Waits until the loop waits at its turn boundary.
    pub async fn reached(&self) {
        wait_until_async(
            &format!("the loop {} parks", self.0),
            Duration::from_secs(120),
            Duration::from_millis(10),
            async || {
                fyrr_core::clock::parked(&self.0)
                    .then_some(())
                    .ok_or("running")
            },
        )
        .await
    }
}

impl Drop for Parked {
    fn drop(&mut self) {
        let _ = fyrr_core::clock::resume(&self.0);
    }
}

/// Calls `probe` every `interval` until it returns `Ok`, and returns that value.
/// A probe that is not satisfied returns what it saw as its `Err`; once
/// `timeout` has passed, the panic names `what` and that last observation.
#[track_caller]
pub fn wait_until<T, E: std::fmt::Debug>(
    what: &str,
    timeout: Duration,
    interval: Duration,
    mut probe: impl FnMut() -> Result<T, E>,
) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        match probe() {
            Ok(value) => return value,
            Err(last) if Instant::now() >= deadline => timed_out(what, timeout, last),
            Err(_) => std::thread::sleep(interval),
        }
    }
}

/// [`wait_until`] for a probe that awaits.
pub async fn wait_until_async<T, E: std::fmt::Debug>(
    what: &str,
    timeout: Duration,
    interval: Duration,
    mut probe: impl AsyncFnMut() -> Result<T, E>,
) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        match probe().await {
            Ok(value) => return value,
            Err(last) if Instant::now() >= deadline => timed_out(what, timeout, last),
            Err(_) => tokio::time::sleep(interval).await,
        }
    }
}

#[track_caller]
fn timed_out(what: &str, timeout: Duration, last: impl std::fmt::Debug) -> ! {
    panic!("timed out after {timeout:?} waiting until {what}; last observed: {last:?}")
}

/// A test's edit of a configuration or other text: unlike `str::replace`, an
/// anchor that is missing, or found another number of times than `count`,
/// fails the test instead of leaving the text unchanged.
pub trait ReplaceExactly {
    /// The text with each of the `count` occurrences of `anchor` replaced by `to`.
    fn replace_exactly(&self, anchor: &str, to: &str, count: usize) -> String;
}

impl ReplaceExactly for str {
    #[track_caller]
    fn replace_exactly(&self, anchor: &str, to: &str, count: usize) -> String {
        let found = self.matches(anchor).count();
        assert_eq!(
            found, count,
            "the anchor {anchor:?} occurs {found} times, not {count}, in:\n{self}"
        );
        self.replace(anchor, to)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_millis(20);
    const POLL: Duration = Duration::from_millis(5);

    #[test]
    fn wait_until_returns_what_the_probe_found() {
        let mut polls = 0;
        let found = wait_until("the third poll", SHORT * 10, Duration::ZERO, || {
            polls += 1;
            if polls == 3 { Ok(polls) } else { Err(polls) }
        });
        assert_eq!(found, 3);
    }

    #[test]
    #[should_panic(
        expected = "timed out after 20ms waiting until the flag is set; last observed: \"unset\""
    )]
    fn wait_until_names_what_it_awaited_and_the_last_observation() {
        wait_until("the flag is set", SHORT, POLL, || Err::<(), _>("unset"));
    }

    #[tokio::test]
    #[should_panic(
        expected = "timed out after 20ms waiting until the service answers; last observed: 503"
    )]
    async fn wait_until_async_names_what_it_awaited_and_the_last_observation() {
        wait_until_async("the service answers", SHORT, POLL, async || {
            Err::<(), _>(503)
        })
        .await;
    }

    #[test]
    fn replace_exactly_replaces_every_counted_anchor() {
        let text = "[reader]\nname = 'a'\n[[sources]]\nname = 'a'\n";
        assert_eq!(
            text.replace_exactly("[reader]\n", "[reader]\nconcurrency = 1\n", 1),
            "[reader]\nconcurrency = 1\nname = 'a'\n[[sources]]\nname = 'a'\n"
        );
        assert_eq!(
            text.replace_exactly("'a'", "'b'", 2),
            "[reader]\nname = 'b'\n[[sources]]\nname = 'b'\n"
        );
    }

    #[test]
    #[should_panic(expected = "the anchor \"[writer]\" occurs 0 times, not 1")]
    fn replace_exactly_fails_on_a_missing_anchor() {
        "[reader]\n".replace_exactly("[writer]", "[writer]\nthreads = 2", 1);
    }

    #[test]
    #[should_panic(expected = "the anchor \"name = 'a'\" occurs 2 times, not 1")]
    fn replace_exactly_fails_on_a_repeated_anchor() {
        "name = 'a'\n[[sources]]\nname = 'a'\n".replace_exactly("name = 'a'", "name = 'b'", 1);
    }
}

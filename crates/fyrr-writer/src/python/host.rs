//! The client of the Python provider host: one child process per use, started
//! by a worker from the interpreter that [`super::interpreter`] finds, talking
//! over a socket (`fyrr_connectors.host`).
//!
//! The child stays in the worker's process group and keeps its resource
//! limits, so the supervisor's kill, timeout and orphan paths reach it. Its
//! stdout and stderr are `/dev/null`. Its stdin is its end of the socket,
//! which is the only descriptor it is handed. The interpreter starts without
//! site code (`-S`), and [`entry`] moves the socket to a descriptor that no
//! child of a provider inherits, points stdin at `/dev/null` and closes every
//! other inherited descriptor, all before `.pth` files, `sitecustomize` or any
//! provider import can run. Passing the socket as stdin keeps it close-on-exec
//! in every other process, so no concurrent spawn can leak it.
//!
//! Whatever the peer sends is untrusted: every frame is bounded before it is
//! allocated, Arrow streams are inspected before they are decoded
//! ([`super::ipc`]), every message belongs to a closed set, and a failure is
//! one of three closed outcomes ([`Failure`]) or, at start, one closed
//! [`StartError`]. Diagnostics keep only a well-formed version, a [`FailureCode`]
//! from fyrr's own list and a bounded JSON Lines line number.

use super::failure_code::FailureCode;
use super::interpreter;
use super::ipc;
use super::wire::{Kind, PROTOCOL_VERSION, WireError, read_frame, write_frame};
use crate::ProviderReason;
use crate::secrets::Credentials;
use crate::worker::RESULT_MAX_BYTES;
use arrow_array::RecordBatch;
use fyrr_core::connector::SyncKind;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tokio::net::UnixStream;

/// Exit codes of the bootstrap that tell the reasons for a failed start apart
/// before the protocol begins.
///
/// The interpreter cannot import the SDK's runtime (a missing SDK or pyarrow):
const EXIT_NO_SDK: i32 = 90;
/// The host module cannot be imported (an SDK older than the host protocol):
const EXIT_NO_HOST: i32 = 91;
/// The interpreter is older than [`MIN_PYTHON`]:
const EXIT_OLD_PYTHON: i32 = 92;
/// The descriptors could not be set up:
const EXIT_DETACH: i32 = 93;
/// The oldest interpreter that can run the SDK, as (major, minor).
pub(super) const MIN_PYTHON: (u32, u32) = (3, 11);

/// The arguments that start the host: no site code (`-S`), then a bootstrap
/// that runs in this order, using only built-in modules until the last step:
///
/// 1. keep the current directory (the empty `sys.path` entry, which `-c`
///    adds) off `sys.path`, as `-P` would, without needing a version that has
///    `-P`;
/// 2. exit with [`EXIT_OLD_PYTHON`] when the interpreter is older than
///    `minimum`, before any other import, so that an old interpreter says why
///    instead of failing on an option or a module it lacks. `posix`, the
///    module behind `os`, is built into the interpreter, so nothing
///    from the path or the environment is imported before the next step;
/// 3. move the socket (stdin) to a non-inheritable descriptor, point stdin at
///    `/dev/null` and close every other inheritable descriptor above stderr,
///    found in `/proc/self/fd` or `/dev/fd` on macOS. Descriptors the
///    interpreter opened itself are not inheritable and stay, so objects that
///    own them keep working. A hook closes the socket in every process forked
///    from here on, so a fork by site code has already let go of it; the
///    child then forgets the number, so its own forks never close whatever
///    reuses it;
/// 4. run what start-up would have run: `site.main()` (virtual environments,
///    the user site, `.pth` files, `sitecustomize`) and `PYTHONPATH` stay
///    as documented, but only now, with nothing inherited left to leak;
/// 5. find pyarrow, which the SDK imports only for content, without importing
///    it, then import the SDK and the host, with an exit code for each that
///    can fail, and serve.
pub(super) fn entry(minimum: (u32, u32)) -> [String; 3] {
    let (major, minor) = minimum;
    let source = format!(
        r#"import sys
sys.path[:] = [entry for entry in sys.path if entry != '']
if sys.version_info < ({major}, {minor}):
    sys.exit({EXIT_OLD_PYTHON})
import posix
try:
    fd = posix.dup(0)  # Non-inheritable, including on Darwin.
    null = posix.open('/dev/null', posix.O_RDWR)
    posix.dup2(null, 0)
    if null != 0:
        posix.close(null)
    names = posix.listdir('/dev/fd' if sys.platform == 'darwin' else '/proc/self/fd')
except OSError:
    sys.exit({EXIT_DETACH})
def leave():
    global fd
    if fd < 0:
        return
    try:
        posix.close(fd)
    except OSError:
        pass
    fd = -1
posix.register_at_fork(after_in_child=leave)
for name in names:
    number = int(name)
    if number > 2 and number != fd:
        try:
            if posix.get_inheritable(number):
                posix.close(number)
        except OSError as error:
            # listdir can include its own already closed directory fd.
            if sys.platform == 'darwin' and error.errno != {bad_fd}:
                sys.exit({EXIT_DETACH})
import site
site.main()
import importlib.util
if importlib.util.find_spec('pyarrow') is None:
    sys.exit({EXIT_NO_SDK})
try:
    import fyrr_connectors.runtime
except ImportError:
    sys.exit({EXIT_NO_SDK})
try:
    import fyrr_connectors.host as host
except ImportError:
    sys.exit({EXIT_NO_HOST})
sys.exit(host.main(fd))
"#,
        bad_fd = libc::EBADF,
    );
    ["-S".to_owned(), "-c".to_owned(), source]
}

/// Frames of a batch may exceed the configured envelope by their framing
/// (JSON syntax, Arrow schema, message metadata and padding); the exact limits
/// are checked on the declared and decoded batch and by the batch checker.
const FRAME_SLACK: u64 = 1 << 20;
/// A host that hears end-of-file closes the provider's generator, so its
/// cleanup runs, and exits; it gets this long, then it is killed.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded wait after `SIGKILL` so `Host::drop` never blocks indefinitely.
const KILL_WAIT: Duration = Duration::from_secs(2);
/// A host that fails to start is waited for this long, for its exit status.
const EXIT_GRACE: Duration = Duration::from_secs(2);
/// Control messages and documents travel on the worker's result channel size.
const CONTROL_MAX: u64 = RESULT_MAX_BYTES as u64;
/// What the host may set in the provider's environment: the host's own limits.
/// A name is what a configuration may reference (see
/// [`fyrr_core::config::valid_env_name`]) up to
/// [`fyrr_core::config::HOST_ENV_NAME_MAX`] bytes, and `config check` refuses
/// the names the host refuses ([`fyrr_core::config::host_env_refusal`]).
const ENV_MAX_VARIABLES: usize = 256;
const ENV_MAX_VALUE: usize = 1 << 20;
/// The worker's environment a host inherits whatever its source references:
/// what running Python and reaching the network need. A trailing `*` matches a
/// prefix by name alone. Every other variable of the worker (the deployment's
/// keys, storage credentials, another source's references) stays out of the
/// host unless its source references it.
const INHERITED_ENV: [&str; 21] = [
    "PATH",
    "HOME",
    "LANG",
    "LC_*",
    "TZ",
    "TMPDIR",
    "VIRTUAL_ENV",
    "PYTHON*",
    "LD_LIBRARY_PATH",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "all_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
];

/// The worker's own variables, which no host gets, whatever its source
/// references.
const WORKER_ONLY_ENV: [&str; 4] = [
    "FYRR_WORKER_RESULT",
    "FYRR_WORKER_TIMEOUT_MS",
    "FYRR_WORKER_MEMORY",
    "FYRR_WRITER_EMBEDDING_CAP",
];

/// Whether `name` is on [`INHERITED_ENV`].
fn inherited(name: &str) -> bool {
    INHERITED_ENV
        .iter()
        .any(|entry| match entry.strip_suffix('*') {
            Some(prefix) => name.starts_with(prefix),
            None => name == *entry,
        })
}

/// Whether the host would take these credentials: names within the rules of
/// `fyrr-core`, which `config check` applies to the references of a
/// configuration; values within [`ENV_MAX_VALUE`] without a NUL, which only
/// the worker can know once it has read the stored secret. The host checks
/// the message again before it applies any of it.
fn acceptable(credentials: &[(String, String)]) -> bool {
    credentials.len() <= ENV_MAX_VARIABLES
        && credentials.iter().all(|(name, value)| {
            fyrr_core::config::valid_env_name(name)
                && fyrr_core::config::host_env_refusal(name).is_none()
                && value.len() <= ENV_MAX_VALUE
                && !value.contains('\0')
        })
}

/// How a provider run failed, as the closed class the caller maps to its own
/// diagnostic: the provider (or its process) failed, with the listed code of
/// its error if it has one, a message was malformed or out of order, or a
/// batch was unacceptable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure {
    Provider(Option<FailureCode>, ProviderReason),
    Tuple,
    Batch,
}

impl From<WireError> for Failure {
    fn from(error: WireError) -> Self {
        match error {
            WireError::Closed => Self::Provider(None, ProviderReason::Other),
            WireError::Malformed => Self::Tuple,
            WireError::Oversize => Self::Batch,
        }
    }
}

/// Keep only a listed connector code and, for JSON Lines, a bounded line number.
pub(super) fn provider_failure(code: Option<String>, cause: ProviderReason) -> Failure {
    if let Some(line @ 1..=100_001) = code
        .as_deref()
        .and_then(|code| code.strip_prefix("jsonl_invalid_line_"))
        .and_then(|number| number.parse::<u32>().ok())
    {
        return Failure::Provider(
            FailureCode::parse("jsonl_invalid_line"),
            ProviderReason::JsonlLine(line),
        );
    }
    Failure::Provider(code.as_deref().and_then(FailureCode::parse), cause)
}

/// Why a host could not be started: a closed code that crosses from a worker
/// to the process that prints it. Each has one actionable message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartError {
    /// No interpreter was found, or it could not be run, or it is older than
    /// [`MIN_PYTHON`].
    PythonUnavailable,
    /// The interpreter cannot import the connector SDK (or its pyarrow).
    SdkUnavailable,
    /// The SDK and this fyrr do not speak the same host protocol: it has no
    /// host module (older) or another protocol version. Carries the SDK's
    /// version, in the shape of a version, when it said one.
    ProtocolMismatch { sdk_version: Option<String> },
    /// Anything else: nothing about the peer is reported.
    Failed,
}

impl StartError {
    /// The closed code that names this error.
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::PythonUnavailable => "python_unavailable",
            Self::SdkUnavailable => "sdk_unavailable",
            Self::ProtocolMismatch { .. } => "protocol_mismatch",
            Self::Failed => "python_failure",
        }
    }

    /// The error a code and an optional version name; unknown codes are
    /// [`StartError::Failed`], and a version is shown only if it looks like one.
    pub(crate) fn parse(code: &str, sdk_version: Option<&str>) -> Self {
        match code {
            "python_unavailable" => Self::PythonUnavailable,
            "sdk_unavailable" => Self::SdkUnavailable,
            "protocol_mismatch" => Self::ProtocolMismatch {
                sdk_version: sdk_version.map(crate::providers::version_text),
            },
            _ => Self::Failed,
        }
    }

    /// The version a mismatch names, for the code's wire form.
    pub(crate) fn sdk_version(&self) -> Option<&str> {
        match self {
            Self::ProtocolMismatch { sdk_version } => sdk_version.as_deref(),
            _ => None,
        }
    }
}

/// The message for an interpreter that could not be used: the lookup's own
/// reason when it found none, else that the one found cannot be run or is too old.
pub(super) fn unavailable(resolved: Result<std::path::PathBuf, String>) -> String {
    match resolved {
        Err(error) => error,
        Ok(python) => format!(
            "{} cannot be run, or is too old: the connector SDK needs Python {}.{} or newer; {}",
            python.display(),
            MIN_PYTHON.0,
            MIN_PYTHON.1,
            interpreter::FIX
        ),
    }
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let fix = interpreter::FIX;
        match self {
            // Paths only: the same lookup that found nothing, now with its reason.
            Self::PythonUnavailable => f.write_str(&unavailable(interpreter::resolve())),
            Self::SdkUnavailable => match interpreter::resolve() {
                Ok(python) => write!(
                    f,
                    "the connector SDK (fyrr_connectors, with pyarrow) cannot be imported by {}; {fix}",
                    python.display()
                ),
                Err(_) => write!(f, "the connector SDK cannot be imported; {fix}"),
            },
            Self::ProtocolMismatch { sdk_version } => write!(
                f,
                "the installed fyrr-connectors{} does not match this fyrr (provider-host \
                 protocol {PROTOCOL_VERSION}); {fix}",
                sdk_version
                    .as_ref()
                    .map_or_else(String::new, |version| format!(" {version}"))
            ),
            Self::Failed => {
                f.write_str("the Python provider host failed to start (Python failure)")
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case", deny_unknown_fields)]
enum Message {
    Ready {
        protocol: u64,
        sdk_version: String,
    },
    EnvironmentSet,
    Started,
    Done {
        without_text: Option<u64>,
        too_large: Option<u64>,
        unsupported_type: Option<u64>,
        #[serde(default)]
        unread_parts: fyrr_core::connector::UnreadParts,
    },
    Failed {
        /// [`provider_failure`] checks the code and any line number.
        #[serde(default)]
        code: Option<String>,
        #[serde(default)]
        cause: ProviderReason,
    },
    Oversize,
    LookupRevisions {
        roots: Vec<String>,
    },
    NextRevisions,
}

/// What a prepared run lets the provider ask the worker for.
#[async_trait::async_trait]
pub(super) trait Revisions: Send {
    /// The revisions of `roots`; `None` fails the provider's call.
    async fn lookup(&mut self, roots: &[String]) -> Option<BTreeMap<String, String>>;
    /// The next page of published revisions, empty at the end; `None` fails the call.
    async fn next(&mut self) -> Option<Vec<(String, String)>>;
}

/// What a run's batches may carry.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bounds {
    /// The bytes of a batch: its header, and its Arrow buffers.
    pub(super) max_bytes: u64,
    pub(super) rows: Rows,
}

/// Whether, and how many, Arrow rows a batch may carry.
#[derive(Debug, Clone, Copy)]
pub(super) enum Rows {
    /// None: a batch has only its header.
    Forbidden,
    /// At most this many rows.
    AtMost(u64),
}

/// One batch of a run: the contract header and, for content, its rows.
#[derive(Debug)]
pub(super) struct Item {
    pub(super) header: String,
    pub(super) rows: Option<RecordBatch>,
}

#[derive(Debug)]
pub(crate) struct Host {
    child: Child,
    child_start: Option<u64>,
    reaped: bool,
    descendants: BTreeMap<u32, u64>,
    stream: UnixStream,
    supports_check: bool,
    /// The conversation is out of step or the peer is gone: nothing more is
    /// sent, and the child is killed rather than waited for.
    broken: bool,
}

impl Host {
    /// Starts a host and waits for its handshake. It inherits the variables
    /// on [`INHERITED_ENV`] and those `credentials` names as inherited, and
    /// nothing else of this process's environment. The stored credentials
    /// reach the provider's environment only after the host is running, in a
    /// message that is bounded and never echoed: neither they nor a value this
    /// process exports under one of their names are in the host's initial
    /// environment (`/proc/<pid>/environ`).
    pub(super) async fn start(credentials: &Credentials) -> Result<Self, StartError> {
        let python = interpreter::resolve().map_err(|_| StartError::PythonUnavailable)?;
        Self::start_with(python, credentials).await
    }

    /// [`Host::start`] with the interpreter chosen by the caller, which tests use.
    pub(super) async fn start_with(
        python: std::path::PathBuf,
        credentials: &Credentials,
    ) -> Result<Self, StartError> {
        if !acceptable(&credentials.stored) {
            return Err(StartError::Failed);
        }
        let keep = |name: &str| {
            (inherited(name) || credentials.inherited.iter().any(|kept| kept == name))
                && !credentials.stored.iter().any(|(stored, _)| stored == name)
                && !WORKER_ONLY_ENV.contains(&name)
        };
        let mut host = Self::spawn(python, &entry(MIN_PYTHON), &[], keep).await?;
        host.set_environment(&credentials.stored).await?;
        Ok(host)
    }

    /// [`Host::spawn`] for tests, which script a peer and pass it
    /// `environment`; a production host gets none beyond its credentials.
    #[cfg(test)]
    pub(super) async fn launch<S: AsRef<std::ffi::OsStr>>(
        python: std::path::PathBuf,
        entry: &[S],
        environment: &[(String, String)],
    ) -> Result<Self, StartError> {
        Self::spawn(python, entry, environment, inherited).await
    }

    /// Starts `python` with the arguments `entry`, whose stdin is the socket
    /// and whose environment is the variables of this process's that `keep`
    /// names, plus `environment`.
    async fn spawn<S: AsRef<std::ffi::OsStr>>(
        python: std::path::PathBuf,
        entry: &[S],
        environment: &[(String, String)],
        keep: impl Fn(&str) -> bool,
    ) -> Result<Self, StartError> {
        // Only this end is non-blocking, for Tokio: the host's stays blocking.
        let (stream, theirs) = StdUnixStream::pair().map_err(|_| StartError::Failed)?;
        stream
            .set_nonblocking(true)
            .map_err(|_| StartError::Failed)?;
        let stream = UnixStream::from_std(stream).map_err(|_| StartError::Failed)?;
        let mut command = Command::new(python);
        command
            .args(entry)
            .stdin(Stdio::from(std::os::fd::OwnedFd::from(theirs)))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command.env_clear();
        for (name, value) in std::env::vars_os() {
            if name.to_str().is_some_and(&keep) {
                command.env(name, value);
            }
        }
        for (name, value) in environment {
            command.env(name, value);
        }
        let child = command.spawn().map_err(|_| StartError::PythonUnavailable)?;
        // `command` held the socket's other end; it is closed with it.
        drop(command);
        let child_start = crate::worker::proc_starttime(child.id());
        let mut host = Self {
            child,
            child_start,
            reaped: false,
            descendants: BTreeMap::new(),
            stream,
            broken: false,
            supports_check: false,
        };
        host.handshake().await?;
        Ok(host)
    }

    /// The process id of the host, for tests that look at it from outside.
    #[cfg(test)]
    pub(super) fn pid(&self) -> u32 {
        self.child.id()
    }

    async fn handshake(&mut self) -> Result<(), StartError> {
        match self.read_message().await {
            Ok(Message::Ready {
                // Protocols 4 through 6 add optional counts to the final message.
                protocol: 3 | 4 | 5 | PROTOCOL_VERSION,
                ..
            }) => {
                self.supports_check = true;
                Ok(())
            }
            // Protocol 3 only adds check. Existing syncs can still use a v2 host.
            Ok(Message::Ready { protocol: 2, .. }) => Ok(()),
            Ok(Message::Ready { sdk_version, .. }) => Err(StartError::ProtocolMismatch {
                sdk_version: Some(crate::providers::version_text(&sdk_version)),
            }),
            // The host is gone before it spoke: its exit status says why.
            Err(Failure::Provider(..)) => Err(self.exit_at_start()),
            Ok(_) | Err(_) => {
                self.broken = true;
                Err(StartError::Failed)
            }
        }
    }

    /// The reason a host exited before its handshake, from its exit status.
    fn exit_at_start(&mut self) -> StartError {
        let status = self.wait(EXIT_GRACE).and_then(|status| status.code());
        self.broken = true;
        match status {
            Some(EXIT_NO_SDK) => StartError::SdkUnavailable,
            Some(EXIT_NO_HOST) => StartError::ProtocolMismatch { sdk_version: None },
            Some(EXIT_OLD_PYTHON) => StartError::PythonUnavailable,
            _ => StartError::Failed,
        }
    }

    /// Sets the provider's credentials in the host's `os.environ`, before any
    /// provider code can run; [`acceptable`] has already checked them.
    async fn set_environment(
        &mut self,
        credentials: &[(String, String)],
    ) -> Result<(), StartError> {
        if credentials.is_empty() {
            return Ok(());
        }
        let variables: BTreeMap<_, _> = credentials.iter().cloned().collect();
        self.send(&serde_json::json!({"t": "environment", "variables": variables}))
            .await
            .map_err(|_| StartError::Failed)?;
        match self.read_message().await {
            Ok(Message::EnvironmentSet) => Ok(()),
            _ => {
                self.broken = true;
                Err(StartError::Failed)
            }
        }
    }

    /// The JSON document of an `inventory` or `discover` request.
    pub(crate) async fn document(
        &mut self,
        request: &serde_json::Value,
    ) -> Result<String, ProviderReason> {
        self.send(request)
            .await
            .map_err(|_| ProviderReason::Other)?;
        let (kind, payload) = self
            .read(|kind| match kind {
                Kind::Control | Kind::Document => CONTROL_MAX,
                _ => 0,
            })
            .await
            .map_err(|_| ProviderReason::Other)?;
        match kind {
            Kind::Document => String::from_utf8(payload).map_err(|_| ProviderReason::Other),
            Kind::Control => match serde_json::from_slice(&payload) {
                Ok(Message::Failed { cause, .. }) => Err(cause),
                _ => Err(ProviderReason::Other),
            },
            _ => Err(ProviderReason::Other),
        }
    }

    /// Keep the last confirmed count if the next metadata request stalls.
    pub(crate) async fn check(&mut self, source: &str) -> Option<crate::check::Report> {
        use crate::check::Report;
        if !self.supports_check {
            return Some(Report::Unsupported);
        }
        self.send(&serde_json::json!({"t": "check", "source": source}))
            .await
            .ok()?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut progress = None;
        loop {
            let frame = self.read(|kind| if kind == Kind::Control { 1024 } else { 0 });
            let Ok(reply) = tokio::time::timeout_at(deadline, frame).await else {
                self.broken = true;
                return Some(progress.unwrap_or_else(|| Report::Failed {
                    cause: ProviderReason::Other,
                    code: FailureCode::parse("source_check_timeout"),
                    permission: None,
                }));
            };
            let (Kind::Control, bytes) = reply.ok()? else {
                return None;
            };
            match serde_json::from_slice(&bytes).ok()? {
                Report::Progress { count } => progress = Some(Report::Limited { count }),
                report => return Some(report),
            }
        }
    }

    /// Opens a provider run of one source and kind; batches follow with
    /// [`Run::next`]. `revisions` makes the two revision callbacks available.
    pub(super) async fn run(
        &mut self,
        source_json: &str,
        kind: SyncKind,
        cursor: Option<&str>,
        revisions: bool,
    ) -> Result<Run<'_>, Failure> {
        self.send(&serde_json::json!({
            "t": "run",
            "source": source_json,
            "kind": kind.as_str(),
            "cursor": cursor,
            "revisions": revisions,
            "revision_proofs": true,
        }))
        .await?;
        match self.read_message().await? {
            Message::Started => Ok(Run {
                host: self,
                without_text: None,
                too_large: None,
                unsupported_type: None,
                unread_parts: Default::default(),
            }),
            Message::Failed { code, cause } => Err(provider_failure(code, cause)),
            _ => Err(self.out_of_step()),
        }
    }

    async fn send(&mut self, message: &serde_json::Value) -> Result<(), Failure> {
        let payload = serde_json::to_vec(message).map_err(|_| Failure::Tuple)?;
        write_frame(&mut self.stream, Kind::Control, &payload)
            .await
            .map_err(|_| {
                self.broken = true;
                Failure::Provider(None, ProviderReason::Other)
            })
    }

    async fn read(&mut self, bound: impl Fn(Kind) -> u64) -> Result<(Kind, Vec<u8>), Failure> {
        read_frame(&mut self.stream, bound).await.map_err(|error| {
            self.broken = true;
            error.into()
        })
    }

    /// The next frame, which must be a control message.
    async fn read_message(&mut self) -> Result<Message, Failure> {
        let (kind, payload) = self
            .read(|kind| match kind {
                Kind::Control => CONTROL_MAX,
                _ => 0,
            })
            .await?;
        match (kind, serde_json::from_slice(&payload)) {
            (Kind::Control, Ok(message)) => Ok(message),
            _ => Err(self.out_of_step()),
        }
    }

    fn out_of_step(&mut self) -> Failure {
        self.broken = true;
        Failure::Tuple
    }

    /// Waits until `grace` has passed for the host to exit: its status, or
    /// `None` when it is still running.
    fn wait(&mut self, grace: Duration) -> Option<std::process::ExitStatus> {
        if self.reaped {
            return None;
        }
        let deadline = Instant::now() + grace;
        loop {
            crate::worker::extend_descendants_verified(
                &mut self.descendants,
                self.child.id(),
                self.child_start,
                Some(deadline),
            );
            match self.child.try_wait() {
                Ok(Some(status)) => {
                    self.reaped = true;
                    return Some(status);
                }
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(2));
                }
                _ => return None,
            }
        }
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        // End-of-file ends a healthy host after it ran the provider's cleanup,
        // which gets one deadline; a broken conversation or a host still
        // running at the deadline is killed. Any descendants spawned by the
        // host (including during cleanup) are also terminated so they cannot
        // outlive a kind. The supervisor's process-group kill covers a worker
        // that dies first.
        if !self.reaped {
            let host_pid = self.child.id();
            let host_start = self.child_start;
            crate::worker::extend_descendants_verified(
                &mut self.descendants,
                host_pid,
                host_start,
                Some(Instant::now() + KILL_WAIT),
            );
            let _ = rustix::net::shutdown(&self.stream, rustix::net::Shutdown::Write);
            let grace = if self.broken {
                Duration::ZERO
            } else {
                CLEANUP_TIMEOUT
            };
            if self.wait(grace).is_none() {
                let kill_deadline = Instant::now() + KILL_WAIT;
                crate::worker::extend_descendants_verified(
                    &mut self.descendants,
                    host_pid,
                    host_start,
                    Some(kill_deadline),
                );
                let _ = self.child.kill();
                let _ = self.wait(KILL_WAIT);
            }
        }
        crate::worker::kill_verified_descendants(
            &mut self.descendants,
            Some(Instant::now() + KILL_WAIT),
        );
    }
}

/// An open provider run. The provider's generator is closed when the host
/// ends, so its cleanup always runs.
#[derive(Debug)]
pub(super) struct Run<'h> {
    host: &'h mut Host,
    pub(super) without_text: Option<u64>,
    pub(super) too_large: Option<u64>,
    pub(super) unsupported_type: Option<u64>,
    pub(super) unread_parts: fyrr_core::connector::UnreadParts,
}

impl Run<'_> {
    /// The next batch, `None` when the provider is done. While the provider
    /// runs it may call back; `revisions` answers it.
    pub(super) async fn next(
        &mut self,
        bounds: Bounds,
        mut revisions: Option<&mut dyn Revisions>,
    ) -> Result<Option<Item>, Failure> {
        let host = &mut *self.host;
        host.send(&serde_json::json!({"t": "next"})).await?;
        // The configured envelope bounds every batch frame, whether or not the
        // batch has rows: a members snapshot is as large as it may be.
        let frame_bound = bounds.max_bytes.saturating_add(FRAME_SLACK);
        loop {
            let (kind, payload) = host
                .read(|kind| match kind {
                    Kind::Control => CONTROL_MAX,
                    Kind::Header | Kind::Batch => frame_bound,
                    Kind::Document | Kind::Rows => 0,
                })
                .await?;
            match kind {
                Kind::Header => return Ok(Some(Item::new(payload, None, host)?)),
                Kind::Batch => {
                    let max_rows = match bounds.rows {
                        Rows::Forbidden => {
                            // Rows where none are allowed; their frame stays
                            // unread, so the conversation is out of step.
                            host.broken = true;
                            return Err(Failure::Batch);
                        }
                        Rows::AtMost(max) => max,
                    };
                    let (kind, rows) = host
                        .read(|kind| match kind {
                            Kind::Rows => frame_bound,
                            Kind::Control => CONTROL_MAX,
                            _ => 0,
                        })
                        .await?;
                    if kind != Kind::Rows {
                        return Err(host.out_of_step());
                    }
                    let rows = ipc::decode(
                        rows,
                        ipc::Bounds {
                            max_bytes: bounds.max_bytes,
                            max_rows,
                        },
                    )
                    .map_err(|_| Failure::Batch)?;
                    // The checker measures the decoded buffers against
                    // `max_bytes` (`batch.rs`); that is the one place that does.
                    return Ok(Some(Item::new(payload, Some(rows), host)?));
                }
                Kind::Control => {}
                Kind::Document | Kind::Rows => return Err(host.out_of_step()),
            }
            let Ok(message) = serde_json::from_slice(&payload) else {
                return Err(host.out_of_step());
            };
            match message {
                Message::Done {
                    without_text,
                    too_large,
                    unsupported_type,
                    unread_parts,
                } => {
                    self.unread_parts = unread_parts;
                    self.without_text = without_text.filter(|n| *n > 0);
                    self.too_large = too_large.filter(|n| *n > 0);
                    self.unsupported_type = unsupported_type.filter(|n| *n > 0);
                    return Ok(None);
                }
                Message::Failed { code, cause } => return Err(provider_failure(code, cause)),
                Message::Oversize => return Err(Failure::Batch),
                Message::LookupRevisions { roots } => {
                    let Some(revisions) = revisions.as_deref_mut() else {
                        return Err(host.out_of_step());
                    };
                    let reply = revisions.lookup(&roots).await.map_or_else(
                        || serde_json::json!({"t": "error"}),
                        |map| serde_json::json!({"t": "revisions", "map": map}),
                    );
                    host.send(&reply).await?;
                }
                Message::NextRevisions => {
                    let Some(revisions) = revisions.as_deref_mut() else {
                        return Err(host.out_of_step());
                    };
                    let reply = revisions.next().await.map_or_else(
                        || serde_json::json!({"t": "error"}),
                        |items| serde_json::json!({"t": "revisions", "items": items}),
                    );
                    host.send(&reply).await?;
                }
                Message::Ready { .. } | Message::EnvironmentSet | Message::Started => {
                    return Err(host.out_of_step());
                }
            }
        }
    }
}

impl Item {
    fn new(header: Vec<u8>, rows: Option<RecordBatch>, host: &mut Host) -> Result<Self, Failure> {
        match String::from_utf8(header) {
            Ok(header) => Ok(Self { header, rows }),
            Err(_) => Err(host.out_of_step()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_failure_parses_jsonl_invalid_line_bounds() {
        assert_eq!(
            provider_failure(Some("jsonl_invalid_line_2".into()), ProviderReason::Other),
            Failure::Provider(
                FailureCode::parse("jsonl_invalid_line"),
                ProviderReason::JsonlLine(2),
            )
        );
        for out_of_range in ["jsonl_invalid_line_0", "jsonl_invalid_line_100002"] {
            assert_eq!(
                provider_failure(Some(out_of_range.into()), ProviderReason::Other),
                Failure::Provider(None, ProviderReason::Other)
            );
        }
    }

    #[tokio::test]
    async fn host_drop_kills_descendants_left_behind_on_clean_and_broken_exit() {
        let python = crate::repo().join("connectors/.venv/bin/python");
        assert!(
            python.exists(),
            "{} is missing; run scripts/doctor",
            python.display()
        );
        let script = r#"
import json, os, socket, struct, subprocess
sock = socket.socket(fileno=os.dup(0))
child = subprocess.Popen(["/bin/sleep", "60"], start_new_session=True)
open(os.environ["PID_FILE"], "w").write(str(child.pid))
payload = json.dumps({"t": "ready", "protocol": 3, "sdk_version": "1.0.0"}).encode()
sock.sendall(struct.pack(">cI", b"J", len(payload)) + payload)
while sock.recv(1):
    pass
os._exit(0)
"#;
        let pid_file = std::env::temp_dir().join(format!(
            "fyrr-host-descendant-{}-{:?}.pid",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_file(&pid_file);
        let env = vec![("PID_FILE".to_owned(), pid_file.display().to_string())];
        let host = Host::launch(python, &["-P", "-c", script], &env)
            .await
            .unwrap();
        let desc_pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let _ = std::fs::remove_file(&pid_file);
        assert!(crate::worker::proc_starttime(desc_pid).is_some());
        drop(host);
        let deadline = Instant::now() + Duration::from_secs(2);
        #[cfg(target_os = "macos")]
        let alive = || crate::worker::proc_starttime(desc_pid).is_some();
        #[cfg(target_os = "linux")]
        let alive = || {
            std::fs::read_to_string(format!("/proc/{desc_pid}/stat"))
                .ok()
                .is_some_and(|stat| {
                    stat.rsplit_once(") ")
                        .is_some_and(|(_, tail)| !tail.starts_with(['Z', 'X']))
                })
        };
        while alive() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!alive(), "host descendant {desc_pid} survived Host::drop");
    }
}

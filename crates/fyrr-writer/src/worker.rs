//! Bounded worker result channel, process-group cleanup and memory limits.
//! Provider stdout and stderr are discarded at the OS descriptor boundary.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::OwnedFd;
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use fyrr_core::connector::SyncKind;
use rustix::process::{
    Pid, Resource, Rlimit, Signal, WaitOptions, getpgrp, getpid, getppid,
    kill_current_process_group, kill_process, kill_process_group, setrlimit, waitpid,
};
#[cfg(target_os = "linux")]
use rustix::process::{set_child_subreaper, set_parent_process_death_signal};
use serde::{Deserialize, Serialize};

#[cfg(target_os = "macos")]
pub(crate) mod macos;
#[cfg(target_os = "macos")]
pub(crate) use macos::follow_supervisor;
#[cfg(target_os = "macos")]
use macos::{direct_children_of, proc_stat, signal_verified};

pub(crate) const POLL: Duration = Duration::from_millis(20);
pub(crate) const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const DEFAULT_MEMORY: u64 = 2 << 30;
pub(crate) const RESULT_MAX_BYTES: usize = 1 << 20;
const WORKER_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

static RESULT_CHANNEL: Mutex<Option<UnixStream>> = Mutex::new(None);

/// Closed worker diagnostics: no provider-controlled free text crosses here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Diagnostic {
    ProviderFailure,
    /// Only a listed code and a closed category can reach the supervisor.
    ProviderDetail(Option<crate::python::FailureCode>, crate::ProviderReason),
    BatchRejected,
    InvalidSource,
    WorkerFailure,
    TimedOut,
    InvalidReport,
}

impl Diagnostic {
    /// The closed code, as the report spells it.
    pub(crate) const fn code(self) -> &'static str {
        match self {
            Self::ProviderFailure | Self::ProviderDetail(..) => "provider_failure",
            Self::BatchRejected => "batch_rejected",
            Self::InvalidSource => "invalid_source",
            Self::WorkerFailure => "worker_failure",
            Self::TimedOut => "timed_out",
            Self::InvalidReport => "invalid_report",
        }
    }
}

impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ProviderFailure | Self::ProviderDetail(None, _) => "the provider failed",
            Self::ProviderDetail(Some(code), _) => {
                return write!(f, "the provider failed: {}", code.as_str());
            }
            Self::BatchRejected => "the provider batch was rejected",
            Self::InvalidSource => {
                "the source does not match its provider; run `fyrr config check`"
            }
            Self::WorkerFailure => "the worker failed",
            Self::TimedOut => {
                "the worker timed out and its process group was killed; increase --timeout"
            }
            Self::InvalidReport => "the worker result was missing or invalid",
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) enum Job {
    Check {
        config: PathBuf,
        source: String,
    },
    Discover,
    Metadata {
        provider: String,
    },
    Sync {
        config: PathBuf,
        source: String,
        kinds: Vec<SyncKind>,
        prepare: bool,
        embedding_cap: Option<u64>,
        full: bool,
        due: bool,
    },
}

/// Jemalloc override passed to every spawned writer worker. Workers enforce
/// `RLIMIT_DATA`; disabling extent retention and decay unmaps freed pages
/// instead of keeping them counted in `VmData`.
pub const WORKER_MALLOC_CONF: &str = "narenas:4,dirty_decay_ms:0,muzzy_decay_ms:0,retain:false";

pub(crate) fn command(job: &Job) -> io::Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    match job {
        Job::Check { config, source } => {
            command
                .arg("--config")
                .arg(config)
                .args(["writer", "__worker", "check", source]);
        }
        Job::Discover => {
            command.args(["writer", "__worker", "discover"]);
        }
        Job::Metadata { provider } => {
            command.args(["writer", "__worker", "metadata", "--provider", provider]);
        }
        Job::Sync {
            config,
            source,
            kinds,
            prepare,
            embedding_cap,
            full,
            due,
        } => {
            command
                .arg("--config")
                .arg(config)
                .args(["writer", "__worker", "sync", "--source", source]);
            for kind in kinds {
                command.args(["--kind", kind.as_str()]);
            }
            command.env_remove("FYRR_WRITER_EMBEDDING_CAP");
            if let Some(cap) = embedding_cap {
                command.env("FYRR_WRITER_EMBEDDING_CAP", cap.to_string());
            }
            if *prepare {
                command.arg("--prepare");
            }
            if *due {
                command.arg("--due");
            }
            if *full {
                command.arg("--full");
            }
        }
    }
    command
        .env_remove("FYRR_CONFIG")
        .env("_RJEM_MALLOC_CONF", WORKER_MALLOC_CONF)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    Ok(command)
}

/// Kills and reaps any remaining children (including detached descendants
/// adopted via subreaper) when a worker process finishes.
pub(crate) struct WorkerCleanup;

impl Drop for WorkerCleanup {
    fn drop(&mut self) {
        let deadline = Instant::now() + WORKER_CLEANUP_TIMEOUT;
        loop {
            let children = direct_children_of(std::process::id(), Some(deadline));
            if children.is_empty() {
                break;
            }
            for child in &children {
                if let Some(pid) = Pid::from_raw(*child as i32) {
                    let _ = kill_process(pid, Signal::KILL);
                    let _ = waitpid(Some(pid), WaitOptions::NOHANG);
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(
                Duration::from_millis(1).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }
}

fn supervisor_pid() -> Option<Pid> {
    std::env::var("FYRR_WORKER_RESULT").ok().and_then(|name| {
        let (pid, _) = name.strip_prefix("fyrr-worker-")?.split_once('-')?;
        Pid::from_raw(pid.parse().ok()?)
    })
}

fn end_worker_group() -> ! {
    // Only a group this worker leads: the supervisor starts each in its own.
    if getpgrp() == getpid() {
        let _ = kill_current_process_group(Signal::KILL);
    }
    std::process::exit(1);
}

/// Moves an inherited result socket from stdin onto a close-on-exec descriptor
/// above stdio before stdin is redirected to `/dev/null`, so neither the
/// provider host nor any child it spawns can inherit or reach it.
fn detach_result_channel() -> io::Result<()> {
    let stdin = rustix::stdio::stdin();
    let stat = rustix::fs::fstat(stdin)?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) == rustix::fs::FileType::Socket {
        let fd = rustix::io::fcntl_dupfd_cloexec(stdin, 3)?;
        let stream = UnixStream::from(fd);
        #[cfg(target_os = "macos")]
        rustix::net::sockopt::set_socket_nosigpipe(&stream, true)?;
        *RESULT_CHANNEL
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(stream);
    }
    Ok(())
}

/// Single-threaded worker process setup: detaches the private result channel
/// onto a close-on-exec descriptor, redirects stdio to `/dev/null`, applies
/// the core limit and checks the parent. Linux also sets the data limit,
/// installs the subreaper and arms parent-death termination before reading
/// configuration. On Darwin the supervisor monitors resident memory.
///
/// Spawns no threads so the caller can apply `writer.threads` before calling
/// [`follow_supervisor`].
pub(crate) fn initialize_process() -> io::Result<WorkerCleanup> {
    detach_result_channel()?;
    let null = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    rustix::stdio::dup2_stdin(&null)?;
    rustix::stdio::dup2_stdout(&null)?;
    rustix::stdio::dup2_stderr(&null)?;
    #[cfg(target_os = "linux")]
    let memory = std::env::var("FYRR_WORKER_MEMORY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MEMORY);
    #[cfg(target_os = "linux")]
    setrlimit(
        Resource::Data,
        Rlimit {
            current: Some(memory),
            maximum: Some(memory),
        },
    )?;
    setrlimit(
        Resource::Core,
        Rlimit {
            current: Some(0),
            maximum: Some(0),
        },
    )?;
    #[cfg(target_os = "linux")]
    set_child_subreaper(Some(Pid::INIT))?;
    if let Some(supervisor) = supervisor_pid() {
        // Unblock SIGTERM before arming parent-death signal so a launcher that
        // started the supervisor with SIGTERM blocked cannot keep parent-death
        // pending while the worker loads configuration.
        #[cfg(target_os = "linux")]
        {
            unblock_terminate();
            set_parent_process_death_signal(Some(Signal::TERM))?;
        }
        if getppid() != Some(supervisor) {
            end_worker_group();
        }
    }
    Ok(WorkerCleanup)
}

/// Ends the worker's process group, the Python host and the provider's
/// children with it, when the supervisor dies without killing it: a
/// supervisor that ran no drop (`SIGKILL`, the OOM killer, `Ctrl-C` on
/// `writer sync`) would leave it holding the source's cursor lease. The
/// parent-death signal fires when the supervisor's spawning thread ends; each
/// supervisor spawns and reaps its workers on one thread. The supervisor's PID
/// is in `FYRR_WORKER_RESULT` (`fyrr-worker-<pid>-0`); a worker started
/// any other way is left alone.
#[cfg(target_os = "linux")]
pub(crate) fn follow_supervisor() -> io::Result<()> {
    let Some(supervisor) = supervisor_pid() else {
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;
    let mut ended = {
        let _context = runtime.enter();
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?
    };
    std::thread::spawn(move || {
        // A launcher that blocks `SIGTERM` passes its mask on to the worker:
        // this thread takes the signal, or it would stay pending.
        unblock_terminate();
        runtime.block_on(ended.recv());
        end_worker_group();
    });
    set_parent_process_death_signal(Some(Signal::TERM))?;
    // A supervisor that died before the signal was set is no longer the parent.
    if getppid() != Some(supervisor) {
        end_worker_group();
    }
    Ok(())
}

/// Lets the calling thread take `SIGTERM`; other threads keep their mask. A
/// signal that arrived while it was blocked is delivered now.
#[allow(unsafe_code)]
#[cfg(target_os = "linux")]
fn unblock_terminate() {
    // SAFETY: `set` is initialized by `sigemptyset` before `sigaddset` and
    // `pthread_sigmask` read it, and `pthread_sigmask` changes only this
    // thread's mask. Each call fails only for an invalid signal or `how`,
    // which these are not.
    unsafe {
        let mut set = std::mem::zeroed::<libc::sigset_t>();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
    }
}

/// `(ppid, pgrp, starttime)` from `/proc/<pid>/stat`, or `None` if gone.
#[cfg(target_os = "linux")]
fn proc_stat(pid: u32) -> Option<(u32, u32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(") ")?.1.split_whitespace();
    let ppid: u32 = fields.nth(1)?.parse().ok()?;
    let pgrp: u32 = fields.next()?.parse().ok()?;
    let starttime: u64 = fields.nth(16)?.parse().ok()?;
    Some((ppid, pgrp, starttime))
}

/// Start time of `pid`, or `None` if gone.
pub(crate) fn proc_starttime(pid: u32) -> Option<u64> {
    proc_stat(pid).map(|(_, _, start)| start)
}

/// Delivers `signal` to `pid` only if it still has `expected_start`, using a
/// Linux `pidfd` pinned *before* verifying `starttime` so PID reuse cannot
/// redirect the signal to an unrelated process.
#[allow(unsafe_code)]
#[cfg(target_os = "linux")]
fn signal_verified(pid: u32, expected_start: u64, signal: libc::c_int) {
    let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
        return;
    };
    if raw_pid <= 0 {
        return;
    }
    // SAFETY: `SYS_pidfd_open` takes `(pid_t, u32)` and returns an owned fd or -1.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, raw_pid, 0u32) };
    if fd >= 0
        && let Ok(raw_fd) = libc::c_int::try_from(fd)
    {
        // SAFETY: `raw_fd` was just returned by `SYS_pidfd_open`.
        let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        if proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start) {
            // SAFETY: `owned` is a valid pidfd, `signal` is a valid POSIX signal,
            // `info` is null and `flags` is 0.
            unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    owned.as_raw_fd(),
                    signal,
                    std::ptr::null::<libc::siginfo_t>(),
                    0u32,
                );
            }
        }
    }
}

/// Non-blocking peek of whether child `pid` has exited, leaving it unreaped
/// (`WNOWAIT`) so its PID cannot be recycled before final socket draining and
/// process-group cleanup finish.
#[allow(unsafe_code)]
fn child_exited_unreaped(pid: u32) -> io::Result<bool> {
    let id: libc::id_t = pid;
    // SAFETY: `siginfo_t` is POD; `waitid` writes it or leaves `si_pid == 0`
    // when `WNOHANG` sees no state change.
    unsafe {
        let mut info = std::mem::zeroed::<libc::siginfo_t>();
        let rc = libc::waitid(
            libc::P_PID,
            id,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        );
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ECHILD) {
                return Ok(true);
            }
            return Err(err);
        }
        Ok(info.si_pid() != 0)
    }
}

#[cfg(target_os = "linux")]
fn direct_children_of(pid: u32, deadline: Option<Instant>) -> Vec<u32> {
    if deadline.is_some_and(|d| Instant::now() >= d) {
        return Vec::new();
    }
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut pending = Vec::new();
    for task in tasks.flatten() {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        let Ok(mut file) = std::fs::File::open(task.path().join("children")) else {
            continue;
        };
        pending.clear();
        loop {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return found;
            }
            let Ok(read) = file.read(&mut chunk) else {
                break;
            };
            if read == 0 {
                break;
            }
            pending.extend_from_slice(&chunk[..read]);
            // Parse complete whitespace-delimited PIDs immediately so a huge
            // `/proc/<pid>/task/<tid>/children` file stops at `deadline`.
            let split = pending
                .iter()
                .rposition(u8::is_ascii_whitespace)
                .map_or(0, |idx| idx + 1);
            if split > 0 {
                if let Ok(text) = std::str::from_utf8(&pending[..split]) {
                    for child in text.split_whitespace() {
                        if deadline.is_some_and(|d| Instant::now() >= d) {
                            return found;
                        }
                        if let Ok(child_pid) = child.parse::<u32>() {
                            found.push(child_pid);
                        }
                    }
                }
                pending.drain(..split);
            }
        }
        if !pending.is_empty()
            && let Ok(text) = std::str::from_utf8(&pending)
        {
            for child in text.split_whitespace() {
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    return found;
                }
                if let Ok(child_pid) = child.parse::<u32>() {
                    found.push(child_pid);
                }
            }
        }
    }
    found
}

/// Adds newly discovered verified descendants of `(root_pid, root_start)` to
/// `collected`, stopping early if `deadline` expires.
pub(crate) fn extend_descendants_verified(
    collected: &mut BTreeMap<u32, u64>,
    root_pid: u32,
    root_start: Option<u64>,
    deadline: Option<Instant>,
) {
    let Some(expected_root) = root_start else {
        return;
    };
    if !proc_stat(root_pid).is_some_and(|(_, _, start)| start == expected_root) {
        return;
    }
    let mut stack = vec![(root_pid, expected_root)];
    let mut visited = BTreeSet::from([(root_pid, expected_root)]);
    while let Some((current, current_start)) = stack.pop() {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        if !proc_stat(current).is_some_and(|(_, _, start)| start == current_start) {
            continue;
        }
        for child in direct_children_of(current, deadline) {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return;
            }
            if let Some((ppid, _, child_start)) = proc_stat(child)
                && ppid == current
                && visited.insert((child, child_start))
            {
                // Always update with the verified live start time so a recycled
                // PID cannot retain a stale start time from an earlier child.
                collected.insert(child, child_start);
                stack.push((child, child_start));
            }
        }
    }
}

/// Collects direct children of `supervisor_pid` belonging to `worker_pid`'s
/// process group (for example a Python host reparented to this subreaper after
/// the worker crashed) and walks their verified subtrees (including any
/// `setsid`-detached grandchildren). Never matches unrelated children of the
/// supervisor regardless of their session; without per-worker cgroups or PID
/// namespaces, a direct `setsid` child spawned and orphaned via worker
/// `SIGKILL` before any `poll()` observes it is an inherent Linux trade-off
/// accepted so unrelated supervisor children are never killed.
#[cfg(target_os = "linux")]
fn extend_children_in_pgrp(
    collected: &mut BTreeMap<u32, u64>,
    supervisor_pid: u32,
    worker_pid: u32,
    deadline: Option<Instant>,
) {
    for child in direct_children_of(supervisor_pid, deadline) {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        // `self.child` owns and reaps `worker_pid` itself; never reap it as a
        // descendant or `self.child.try_wait()` will fail with `ECHILD`.
        if child == worker_pid {
            continue;
        }
        if let Some((ppid, pgrp, start)) = proc_stat(child)
            && ppid == supervisor_pid
            && pgrp == worker_pid
        {
            collected.insert(child, start);
            extend_descendants_verified(collected, child, Some(start), deadline);
        }
    }
}

/// Sends `SIGKILL` after verifying process identity to every recorded `(pid, starttime)`
/// descendant, collecting any newly spawned verified grandchildren first in a
/// single visited pass bounded by `deadline`.
pub(crate) fn kill_verified_descendants(
    descendants: &mut BTreeMap<u32, u64>,
    deadline: Option<Instant>,
) {
    let mut stack: Vec<(u32, u64)> = descendants.iter().map(|(&p, &s)| (p, s)).collect();
    // Key visited by `(pid, starttime)` so a live verified child reusing a
    // previously recorded PID still updates `descendants` with its new start time.
    let mut visited: BTreeSet<(u32, u64)> = descendants.iter().map(|(&p, &s)| (p, s)).collect();
    'walk: while let Some((current, current_start)) = stack.pop() {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        if !proc_stat(current).is_some_and(|(_, _, start)| start == current_start) {
            continue;
        }
        for child in direct_children_of(current, deadline) {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                break 'walk;
            }
            if let Some((ppid, _, child_start)) = proc_stat(child)
                && ppid == current
                && visited.insert((child, child_start))
            {
                descendants.insert(child, child_start);
                stack.push((child, child_start));
            }
        }
    }
    for (&pid, &expected_start) in descendants.iter() {
        signal_verified(pid, expected_start, libc::SIGKILL);
    }
}

/// A private anonymous socket pair handed across `exec` and detached onto a
/// close-on-exec descriptor before any provider runs: neither stdout/stderr nor
/// any other local process (including the provider host) can reach it.
pub(crate) fn send(bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > RESULT_MAX_BYTES {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut guard = RESULT_CHANNEL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(mut stream) = guard.take() else {
        return Err(io::ErrorKind::NotConnected.into());
    };
    stream.write_all(bytes)?;
    let _ = stream.shutdown(Shutdown::Write);
    Ok(())
}

/// Before the final JSON object, tags in 0x80..=0x93 identify the event
/// and kind. A completion carries its UTC milliseconds before the tag.
/// Each nibble travels as 0xf0..=0xff so even a short nonblocking write
/// cannot consume a byte of the final JSON or of the next notification.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Progress {
    Scheduled,
    Batch,
    Complete(i64),
    Failed,
    Saved,
}

impl Progress {
    pub(crate) fn send(self, kind: SyncKind) {
        use rustix::net::{SendFlags, send};
        let mut frame = [0; 17];
        let tag = match self {
            Self::Scheduled => 0x80,
            Self::Batch => 0x84,
            Self::Complete(at) => {
                for (pair, byte) in frame
                    .as_chunks_mut::<2>()
                    .0
                    .iter_mut()
                    .zip(at.to_be_bytes())
                {
                    *pair = [0xf0 | byte >> 4, 0xf0 | byte];
                }
                0x88
            }
            Self::Failed => 0x8c,
            Self::Saved => 0x90,
        };
        frame[16] = tag | kind as u8;
        let bytes = if matches!(self, Self::Complete(_)) {
            &frame[..]
        } else {
            &frame[16..]
        };
        let guard = RESULT_CHANNEL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(stream) = guard.as_ref() {
            let flags = SendFlags::DONTWAIT;
            #[cfg(target_os = "linux")]
            let flags = flags | SendFlags::NOSIGNAL;
            let _ = send(stream, bytes, flags);
        }
    }
}

/// A timestamp can span reads. Keep only the last 16 nibbles and one
/// event per kind, regardless of the number of batches.
#[derive(Debug, Default)]
pub(crate) struct ProgressBuffer {
    timestamp: i64,
    pub(crate) events: [Option<Progress>; 4],
}

impl ProgressBuffer {
    fn consume<'a>(&mut self, mut bytes: &'a [u8]) -> &'a [u8] {
        while let Some((&code, rest)) = bytes.split_first() {
            let event = match code & !3 {
                0x80 => Progress::Scheduled,
                0x84 => Progress::Batch,
                0x88 => Progress::Complete(self.timestamp),
                0x8c => Progress::Failed,
                0x90 => Progress::Saved,
                0xf0..=0xff => {
                    self.timestamp = (self.timestamp << 4) | i64::from(code & 15);
                    bytes = rest;
                    continue;
                }
                _ => break,
            };
            // One poll can see both a cursor write and a later batch or
            // failure. Only completion supersedes the saved position.
            let slot = &mut self.events[usize::from(code & 3)];
            if !matches!(slot, Some(Progress::Saved)) || matches!(event, Progress::Complete(_)) {
                *slot = Some(event);
            }
            bytes = rest;
        }
        bytes
    }
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Exited { status: ExitStatus, result: Vec<u8> },
    TimedOut(Duration),
}

impl Outcome {
    pub(crate) fn result_line(&self) -> Option<&[u8]> {
        match self {
            Self::Exited { result, .. } => Some(result),
            Self::TimedOut(_) => None,
        }
    }
    pub(crate) fn failure(&self) -> Option<Diagnostic> {
        match self {
            Self::Exited { status, .. } if status.success() => None,
            Self::Exited { .. } => Some(Diagnostic::WorkerFailure),
            Self::TimedOut(_) => Some(Diagnostic::TimedOut),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Running {
    child: Child,
    #[cfg(target_os = "macos")]
    memory: u64,
    child_start: Option<u64>,
    descendants: BTreeMap<u32, u64>,
    stream: UnixStream,
    result: Vec<u8>,
    pub(crate) progress: Option<ProgressBuffer>,
    invalid: bool,
    eof: bool,
    group_stopped: bool,
    group_killed: bool,
    reaped: bool,
    exit_status: Option<ExitStatus>,
    cleaned: bool,
    kill_at: Instant,
    deadline: Instant,
    timeout: Duration,
}

fn result_pair() -> io::Result<(UnixStream, UnixStream)> {
    let (stream, child_end) = UnixStream::pair()?;
    // Darwin's small local socket buffers can cost a full POLL interval
    // per fragment. Give a maximum report room to cross in 16 fills.
    #[cfg(target_os = "macos")]
    {
        use rustix::net::sockopt::{set_socket_recv_buffer_size, set_socket_send_buffer_size};
        set_socket_recv_buffer_size(&stream, 64 * 1024)?;
        set_socket_send_buffer_size(&child_end, 64 * 1024)?;
    }
    stream.set_nonblocking(true)?;
    Ok((stream, child_end))
}

impl Running {
    pub(crate) fn spawn_with_memory(job: &Job, timeout: Duration, memory: u64) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        set_child_subreaper(Some(Pid::INIT))?;
        let (stream, child_end) = result_pair()?;
        let mut cmd = command(job)?;
        let child = cmd
            .stdin(Stdio::from(OwnedFd::from(child_end)))
            .env(
                "FYRR_WORKER_RESULT",
                format!("fyrr-worker-{}-0", std::process::id()),
            )
            .env("FYRR_WORKER_MEMORY", memory.to_string())
            .env("FYRR_WORKER_TIMEOUT_MS", timeout.as_millis().to_string())
            .spawn()?;
        // Drop `cmd` immediately so only the worker holds the peer socket end.
        drop(cmd);
        let child_start = proc_starttime(child.id());
        let deadline = Instant::now() + timeout;
        // The timeout includes termination/reaping: reserve at most 100 ms
        // so cleanup uses the same absolute deadline as result draining.
        let kill_at = deadline - timeout.min(POLL * 5);
        Ok(Self {
            child,
            #[cfg(target_os = "macos")]
            memory,
            child_start,
            descendants: BTreeMap::new(),
            stream,
            result: Vec::new(),
            progress: matches!(job, Job::Sync { prepare: true, .. }).then(ProgressBuffer::default),
            invalid: false,
            eof: false,
            group_stopped: false,
            group_killed: false,
            reaped: false,
            exit_status: None,
            cleaned: false,
            kill_at,
            deadline,
            timeout,
        })
    }

    fn kill_group(&mut self) {
        if self.group_killed {
            return;
        }
        self.group_killed = true;
        if let Some(pid) = Pid::from_raw(self.child.id() as i32) {
            let _ = kill_process_group(pid, Signal::KILL);
        }
    }

    fn drain(&mut self) -> io::Result<()> {
        if self.eof || self.invalid {
            return Ok(());
        }
        let mut buffer = [0u8; 8192];
        while Instant::now() < self.deadline && !self.invalid {
            match self.stream.read(&mut buffer) {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(count) => {
                    let mut bytes = &buffer[..count];
                    if self.result.is_empty()
                        && let Some(events) = &mut self.progress
                    {
                        bytes = events.consume(bytes);
                    }
                    if self.result.len() + bytes.len() > RESULT_MAX_BYTES {
                        self.invalid = true;
                    } else {
                        self.result.extend_from_slice(bytes);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub(crate) fn poll(&mut self) -> io::Result<Option<Outcome>> {
        self.drain()?;
        if self.invalid {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if !self.reaped {
            // Prune already-exited descendants so long syncs do not accumulate
            // dead PIDs, breaking immediately if `self.deadline` expires.
            let mut dead = Vec::new();
            for (&pid, &expected_start) in &self.descendants {
                if Instant::now() >= self.deadline {
                    break;
                }
                if !proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start) {
                    dead.push(pid);
                }
            }
            for pid in dead {
                self.descendants.remove(&pid);
            }
            extend_descendants_verified(
                &mut self.descendants,
                self.child.id(),
                self.child_start,
                Some(self.deadline),
            );
        }
        // Peek exit with WNOWAIT before reaping so the worker PID stays
        // unrecyclable during final socket draining and process-group cleanup.
        if !self.reaped && child_exited_unreaped(self.child.id())? {
            return Ok(Some(self.finish_exited()?));
        }
        #[cfg(target_os = "macos")]
        if macos::over_limit(self.child.id(), &self.descendants, self.memory) {
            self.cleanup()?;
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        if Instant::now() >= self.kill_at {
            return Ok(Some(self.handle_deadline()?));
        }
        Ok(None)
    }

    fn exited_outcome(&mut self, status: ExitStatus) -> io::Result<Outcome> {
        if self.invalid {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let result = if !self.eof {
            Vec::new()
        } else {
            std::mem::take(&mut self.result)
        };
        Ok(Outcome::Exited { status, result })
    }

    fn finish_exited(&mut self) -> io::Result<Outcome> {
        self.drain()?;
        // Clean up any surviving process-group members or descendants even
        // after exit (e.g. worker died via SIGKILL/OOM before WorkerCleanup).
        let status = self.cleanup_and_reap()?;
        self.exited_outcome(status)
    }

    /// Stops the process group at `kill_at` and re-checks whether the worker
    /// had already exited naturally before we killed it: a process that finished
    /// between the first exit check and `SIGSTOP` keeps its exit status and
    /// result rather than being reported as `TimedOut`.
    fn handle_deadline(&mut self) -> io::Result<Outcome> {
        self.stop_and_freeze();
        if !self.reaped && child_exited_unreaped(self.child.id())? {
            return self.finish_exited();
        }
        self.cleanup()?;
        // If the worker finished naturally between `child_exited_unreaped` and
        // `SIGKILL`, the kernel keeps its exit code (`code().is_some()`),
        // whereas our `SIGKILL` leaves `code() == None`.
        if let Some(status) = self.exit_status
            && status.code().is_some()
        {
            self.drain()?;
            return self.exited_outcome(status);
        }
        Ok(Outcome::TimedOut(self.timeout))
    }

    fn stop_and_freeze(&mut self) {
        if !self.reaped && !self.group_killed && !self.group_stopped {
            self.group_stopped = true;
            if let Some(pid) = Pid::from_raw(self.child.id() as i32) {
                let _ = kill_process_group(pid, Signal::STOP);
            }
            self.freeze_descendants();
        }
    }

    /// Freezes newly discovered descendants (including `setsid`-detached ones
    /// and reparented group members) so they cannot fork grandchildren while we
    /// stop them, bounded by `self.deadline`.
    fn freeze_descendants(&mut self) {
        let worker_pid = self.child.id();
        let mut stopped = BTreeSet::new();
        while Instant::now() < self.deadline {
            let before = self.descendants.len();
            extend_descendants_verified(
                &mut self.descendants,
                worker_pid,
                self.child_start,
                Some(self.deadline),
            );
            #[cfg(target_os = "macos")]
            macos::extend_group(&mut self.descendants, worker_pid, self.deadline);
            #[cfg(target_os = "linux")]
            extend_children_in_pgrp(
                &mut self.descendants,
                std::process::id(),
                worker_pid,
                Some(self.deadline),
            );
            for (&pid, &expected_start) in &self.descendants {
                if Instant::now() >= self.deadline {
                    break;
                }
                if stopped.insert(pid) {
                    signal_verified(pid, expected_start, libc::SIGSTOP);
                }
            }
            if self.descendants.len() == before {
                break;
            }
        }
    }

    /// Kills any remaining process-group members / reparented descendants of an
    /// exited worker, reaps the worker itself to obtain its exit status, and
    /// reaps verified descendants within `self.deadline`.
    fn cleanup_and_reap(&mut self) -> io::Result<ExitStatus> {
        #[cfg(target_os = "linux")]
        let worker_pid = self.child.id();
        self.freeze_descendants();
        // Kill the process group while the leader PID is still unreaped so it
        // cannot have been recycled.
        self.kill_group();
        kill_verified_descendants(&mut self.descendants, Some(self.deadline));
        let status = match self.child.try_wait()? {
            Some(status) => {
                self.reaped = true;
                self.exit_status = Some(status);
                status
            }
            None => {
                // Rare race: fall back to blocking wait bounded by deadline.
                loop {
                    if let Some(status) = self.child.try_wait()? {
                        self.reaped = true;
                        self.exit_status = Some(status);
                        break status;
                    }
                    if Instant::now() >= self.deadline {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                    std::thread::sleep(
                        Duration::from_millis(1)
                            .min(self.deadline.saturating_duration_since(Instant::now())),
                    );
                }
            }
        };
        // Re-scan once for any group member reparented to this subreaper right
        // as the worker died.
        #[cfg(target_os = "linux")]
        extend_children_in_pgrp(
            &mut self.descendants,
            std::process::id(),
            worker_pid,
            Some(self.deadline),
        );
        kill_verified_descendants(&mut self.descendants, Some(self.deadline));
        self.reap_verified_descendants()?;
        self.cleaned = true;
        Ok(status)
    }

    fn reap_verified_descendants(&mut self) -> io::Result<()> {
        loop {
            if !self.reaped
                && let Some(status) = self.child.try_wait()?
            {
                self.reaped = true;
                self.exit_status = Some(status);
            }
            self.descendants.retain(|&pid, &mut expected_start| {
                if !proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start) {
                    return false;
                }
                signal_verified(pid, expected_start, libc::SIGKILL);
                if let Some(raw) = Pid::from_raw(pid as i32) {
                    let _ = waitpid(Some(raw), WaitOptions::NOHANG);
                }
                proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start)
            });
            if self.reaped && self.descendants.is_empty() {
                return Ok(());
            }
            if Instant::now() >= self.deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(
                Duration::from_millis(1)
                    .min(self.deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    /// Freezes and collects the worker's own descendant tree (including
    /// `setsid`-detached children and reparented group members), kills them and
    /// the worker's process group, and reaps only the
    /// worker and its own verified descendants — never unrelated children of
    /// this process.
    fn cleanup(&mut self) -> io::Result<()> {
        if self.cleaned {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        let worker_pid = self.child.id();
        self.stop_and_freeze();
        self.kill_group();
        #[cfg(target_os = "linux")]
        extend_children_in_pgrp(
            &mut self.descendants,
            std::process::id(),
            worker_pid,
            Some(self.deadline),
        );
        kill_verified_descendants(&mut self.descendants, Some(self.deadline));
        self.reap_verified_descendants()?;
        self.cleaned = true;
        Ok(())
    }

    pub(crate) fn wait(mut self) -> io::Result<Outcome> {
        loop {
            if let Some(outcome) = self.poll()? {
                return Ok(outcome);
            }
            std::thread::sleep(POLL.min(self.deadline.saturating_duration_since(Instant::now())));
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Also covers parent channel/read errors and early returns. No blocking wait.
        let _ = self.cleanup();
    }
}

#[cfg(test)]
pub(crate) fn codes() -> impl Iterator<Item = &'static str> {
    crate::WriterError::ALL
        .iter()
        .copied()
        .map(crate::WriterError::as_str)
}
#[cfg(test)]
#[path = "worker_codes_tests.rs"]
mod codes_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_stat_matches_current_process() {
        let (ppid, pgrp, start) = proc_stat(std::process::id()).unwrap();
        assert_eq!(ppid, getppid().unwrap().as_raw_nonzero().get() as u32);
        assert_eq!(pgrp, getpgrp().as_raw_nonzero().get() as u32);
        assert!(start > 0);
    }

    #[test]
    fn private_result_pair_delivers_report_and_drops_oversized_with_detached_cleanup() {
        #[cfg(target_os = "linux")]
        set_child_subreaper(Some(Pid::INIT)).unwrap();
        let python = crate::repo().join("connectors/.venv/bin/python");
        assert!(python.exists(), "run scripts/doctor");

        // 1. Valid report sent over the private anonymous pair (no abstract socket).
        let (stream, child_end) = result_pair().unwrap();
        let mut cmd = Command::new(&python);
        let child = cmd
            .args(["-P", "-c", "import os; os.write(0, b'real-worker-result')"])
            .stdin(Stdio::from(OwnedFd::from(child_end)))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        drop(cmd);
        let child_start = proc_starttime(child.id());
        let running = Running {
            #[cfg(target_os = "macos")]
            memory: DEFAULT_MEMORY,
            child,
            child_start,
            descendants: BTreeMap::new(),
            stream,
            result: Vec::new(),
            progress: None,
            invalid: false,
            eof: false,
            group_stopped: false,
            group_killed: false,
            reaped: false,
            exit_status: None,
            cleaned: false,
            kill_at: Instant::now() + Duration::from_secs(10),
            deadline: Instant::now() + Duration::from_secs(10),
            timeout: Duration::from_secs(10),
        };
        let outcome = running.wait().unwrap();
        assert_eq!(
            outcome.result_line(),
            Some(b"real-worker-result".as_slice())
        );

        // 2. Oversized report triggers Err(InvalidData) and Running::drop kills
        //    and reaps even a setsid-detached descendant.
        let pid_file = std::env::temp_dir().join(format!(
            "fyrr-worker-oversize-test-{}.pid",
            std::process::id()
        ));
        let (stream, child_end) = result_pair().unwrap();
        let script = r#"
import socket, subprocess, sys, time
child = subprocess.Popen(["/bin/sleep", "60"], start_new_session=True)
with open(sys.argv[1], "w") as f:
    f.write(str(child.pid))
channel = socket.socket(fileno=0)
channel.sendall(b"x" * ((1 << 20) + 1))
time.sleep(60)
"#;
        let mut cmd = Command::new(&python);
        let child = cmd
            .args(["-P", "-c", script, pid_file.to_str().unwrap()])
            .stdin(Stdio::from(OwnedFd::from(child_end)))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        drop(cmd);
        let child_start = proc_starttime(child.id());
        let running = Running {
            #[cfg(target_os = "macos")]
            memory: DEFAULT_MEMORY,
            child,
            child_start,
            descendants: BTreeMap::new(),
            stream,
            result: Vec::new(),
            progress: None,
            invalid: false,
            eof: false,
            group_stopped: false,
            group_killed: false,
            reaped: false,
            exit_status: None,
            cleaned: false,
            kill_at: Instant::now() + Duration::from_secs(10),
            deadline: Instant::now() + Duration::from_secs(10),
            timeout: Duration::from_secs(10),
        };
        let err = running.wait().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let grandchild_pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let _ = std::fs::remove_file(&pid_file);
        assert!(
            proc_stat(grandchild_pid).is_none(),
            "detached descendant {grandchild_pid} survived oversized-report drop cleanup"
        );
    }

    #[test]
    fn cleanup_kills_surviving_descendants_after_worker_dies_abnormally() {
        #[cfg(target_os = "linux")]
        set_child_subreaper(Some(Pid::INIT)).unwrap();
        let python = crate::repo().join("connectors/.venv/bin/python");
        assert!(python.exists(), "run scripts/doctor");

        // Covers: (1) direct child in worker pgrp; (2) setsid grandchild under
        // a reparented host in worker pgrp; (3) direct setsid child observed by
        // `poll()` before worker SIGKILL.
        let cases = [
            (
                "same-pgrp",
                r#"
import os, signal, subprocess, sys
child = subprocess.Popen(["/bin/sleep", "60"])
with open(sys.argv[1], "w") as f:
    f.write(str(child.pid))
os.kill(os.getpid(), signal.SIGKILL)
"#,
            ),
            (
                "host-detached",
                r#"
import os, signal, subprocess, sys, time
host_script = '''
import subprocess, sys, time
c = subprocess.Popen(["/bin/sleep", "60"], start_new_session=True)
with open(sys.argv[1], "w") as f:
    f.write(str(c.pid))
time.sleep(60)
'''
subprocess.Popen([sys.executable, "-P", "-c", host_script, sys.argv[1]])
while not os.path.exists(sys.argv[1]) or os.path.getsize(sys.argv[1]) == 0:
    time.sleep(0.005)
os.kill(os.getpid(), signal.SIGKILL)
"#,
            ),
            (
                "observed-detached",
                r#"
import os, signal, subprocess, sys, time
child = subprocess.Popen(["/bin/sleep", "60"], start_new_session=True)
with open(sys.argv[1], "w") as f:
    f.write(str(child.pid))
go = sys.argv[1] + ".go"
while not os.path.exists(go):
    time.sleep(0.005)
os.kill(os.getpid(), signal.SIGKILL)
"#,
            ),
        ];

        for (label, script) in cases {
            let (stream, child_end) = UnixStream::pair().unwrap();
            stream.set_nonblocking(true).unwrap();
            let pid_file = std::env::temp_dir().join(format!(
                "fyrr-worker-abort-test-{}-{label}.pid",
                std::process::id()
            ));
            let go_file = std::env::temp_dir().join(format!(
                "fyrr-worker-abort-test-{}-{label}.pid.go",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&pid_file);
            let _ = std::fs::remove_file(&go_file);
            let mut cmd = Command::new(&python);
            let child = cmd
                .args(["-P", "-c", script, pid_file.to_str().unwrap()])
                .stdin(Stdio::from(OwnedFd::from(child_end)))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .process_group(0)
                .spawn()
                .unwrap();
            drop(cmd);
            let child_start = proc_starttime(child.id());
            let mut running = Running {
                #[cfg(target_os = "macos")]
                memory: DEFAULT_MEMORY,
                child,
                child_start,
                descendants: BTreeMap::new(),
                stream,
                result: Vec::new(),
                progress: None,
                invalid: false,
                eof: false,
                group_stopped: false,
                group_killed: false,
                reaped: false,
                exit_status: None,
                cleaned: false,
                kill_at: Instant::now() + Duration::from_secs(10),
                deadline: Instant::now() + Duration::from_secs(10),
                timeout: Duration::from_secs(10),
            };
            let outcome = if label == "observed-detached" {
                let mut signaled = false;
                loop {
                    if let Some(outcome) = running.poll().unwrap() {
                        break outcome;
                    }
                    if !signaled && !running.descendants.is_empty() {
                        std::fs::write(&go_file, b"go").unwrap();
                        signaled = true;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            } else {
                running.wait().unwrap()
            };
            let _ = std::fs::remove_file(&go_file);
            assert!(matches!(outcome, Outcome::Exited { status, .. } if !status.success()));
            let grandchild_pid: u32 = std::fs::read_to_string(&pid_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let _ = std::fs::remove_file(&pid_file);
            assert!(
                proc_stat(grandchild_pid).is_none(),
                "surviving descendant ({label}) {grandchild_pid} was not killed/reaped after worker SIGKILL"
            );
        }
    }

    #[test]
    fn cleanup_preserves_non_worker_children_and_bounds_timeout() {
        let mut innocent = Command::new("/bin/sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let (stream, _child_end) = UnixStream::pair().unwrap();
        stream.set_nonblocking(true).unwrap();
        let worker_child = Command::new("/bin/sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let child_start = proc_starttime(worker_child.id());
        // Spawn the unrelated setsid child AFTER the worker so its starttime >=
        // worker_start, catching any regression to session/start heuristics.
        let mut innocent_detached_cmd = Command::new("/bin/sleep");
        innocent_detached_cmd
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[allow(unsafe_code)]
        unsafe {
            innocent_detached_cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut innocent_detached = innocent_detached_cmd.spawn().unwrap();

        let mut running = Running {
            #[cfg(target_os = "macos")]
            memory: DEFAULT_MEMORY,
            child: worker_child,
            child_start,
            descendants: BTreeMap::new(),
            stream,
            result: Vec::new(),
            progress: None,
            invalid: false,
            eof: false,
            group_stopped: false,
            // Skip kill_group on the first cleanup call to trigger TimedOut
            // deterministically while the worker child is still running.
            group_killed: true,
            reaped: false,
            exit_status: None,
            cleaned: false,
            kill_at: Instant::now() - Duration::from_secs(1),
            deadline: Instant::now() - Duration::from_secs(1),
            timeout: Duration::ZERO,
        };
        let error = running.cleanup().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);

        // Now perform actual cleanup of the worker and verify both non-worker
        // children (including one in its own session) survive untouched.
        running.group_killed = false;
        running.deadline = Instant::now() + Duration::from_secs(5);
        running.cleanup().unwrap();
        assert!(
            innocent.try_wait().unwrap().is_none(),
            "cleanup killed an unrelated non-worker child process"
        );
        assert!(
            innocent_detached.try_wait().unwrap().is_none(),
            "cleanup killed an unrelated setsid direct child process"
        );
        let _ = innocent.kill();
        let _ = innocent.wait();
        let _ = innocent_detached.kill();
        let _ = innocent_detached.wait();
    }

    /// A worker that finishes naturally after the first exit check and before
    /// `SIGSTOP` in the deadline path must report `Outcome::Exited` with its
    /// real status and drained result, never `Outcome::TimedOut`.
    #[test]
    fn deadline_preserves_natural_exit_before_kill() {
        use std::io::Write;
        let (stream, mut child_end) = UnixStream::pair().unwrap();
        stream.set_nonblocking(true).unwrap();
        child_end.write_all(b"{\"ok\":true}").unwrap();
        drop(child_end);
        let worker_child = Command::new("true")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let child_start = proc_starttime(worker_child.id());
        let wait_until = Instant::now() + Duration::from_secs(5);
        while !child_exited_unreaped(worker_child.id()).unwrap() {
            assert!(Instant::now() < wait_until, "child did not exit");
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut running = Running {
            #[cfg(target_os = "macos")]
            memory: DEFAULT_MEMORY,
            child: worker_child,
            child_start,
            descendants: BTreeMap::new(),
            stream,
            result: Vec::new(),
            progress: None,
            invalid: false,
            eof: false,
            group_stopped: false,
            group_killed: false,
            reaped: false,
            exit_status: None,
            cleaned: false,
            kill_at: Instant::now() - Duration::from_secs(1),
            deadline: Instant::now() + Duration::from_secs(5),
            timeout: Duration::from_secs(1),
        };
        match running.handle_deadline().unwrap() {
            Outcome::Exited { status, result } => {
                assert!(status.success(), "expected exit 0, got {status:?}");
                assert_eq!(result, b"{\"ok\":true}");
            }
            Outcome::TimedOut(t) => panic!("natural exit misclassified as TimedOut({t:?})"),
        }
    }

    #[test]
    fn worker_command_disables_jemalloc_retention() {
        let cmd = command(&Job::Discover).unwrap();
        let conf = cmd
            .get_envs()
            .find(|(key, _)| *key == "_RJEM_MALLOC_CONF")
            .and_then(|(_, val)| val)
            .and_then(|val| val.to_str());
        assert_eq!(conf, Some(WORKER_MALLOC_CONF));
    }
}

//! Bounded worker result channel, process-group cleanup and memory limits.
//! Provider stdout and stderr are discarded at the OS descriptor boundary.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use fyrr_core::connector::SyncKind;
use ring::rand::{SecureRandom, SystemRandom};
use rustix::process::{
    Pid, Resource, Rlimit, Signal, WaitOptions, geteuid, getpgrp, getpid, getppid,
    kill_current_process_group, kill_process, kill_process_group, set_child_subreaper,
    set_parent_process_death_signal, setrlimit, waitpid,
};
use serde::{Deserialize, Serialize};

pub(crate) const POLL: Duration = Duration::from_millis(20);
pub(crate) const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const DEFAULT_MEMORY: u64 = 2 << 30;
pub(crate) const RESULT_MAX_BYTES: usize = 1 << 20;
const MAX_REJECTED_ACCEPTS: usize = 64;
const WORKER_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Closed worker diagnostics: no provider-controlled free text crosses here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Diagnostic {
    ProviderFailure,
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
            Self::ProviderFailure => "provider_failure",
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
            Self::ProviderFailure => "the provider failed",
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

pub(crate) fn command(job: &Job) -> io::Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    match job {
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
            let children = direct_children_of(std::process::id());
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

/// Single-threaded worker process setup: redirects stdio to `/dev/null`,
/// applies memory/core limits, installs subreaper for detached provider
/// children, and exits immediately if the supervisor is already gone.
///
/// Spawns no threads so the caller can apply `writer.threads` before calling
/// [`follow_supervisor`].
pub(crate) fn initialize_process() -> io::Result<WorkerCleanup> {
    let null = std::fs::OpenOptions::new().write(true).open("/dev/null")?;
    rustix::stdio::dup2_stdout(&null)?;
    rustix::stdio::dup2_stderr(&null)?;
    let memory = std::env::var("FYRR_WORKER_MEMORY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MEMORY);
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
    set_child_subreaper(Some(Pid::INIT))?;
    if let Some(supervisor) = supervisor_pid() {
        // Arm parent-death signal before config loading so a worker cannot hang
        // orphaned if the supervisor dies while the worker reads configuration.
        set_parent_process_death_signal(Some(Signal::TERM))?;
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
/// is in the result socket name, `fyrr-worker-<pid>-<token>`; a worker started
/// any other way is left alone.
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

/// Unpredictable Linux abstract socket name carrying the supervisor PID prefix.
fn result_socket_name() -> io::Result<String> {
    let mut token = [0u8; 16];
    SystemRandom::new()
        .fill(&mut token)
        .map_err(|_| io::Error::other("system randomness unavailable"))?;
    Ok(format!(
        "fyrr-worker-{}-{}",
        std::process::id(),
        hex::encode(token)
    ))
}

/// `(ppid, pgrp, starttime)` from `/proc/<pid>/stat`, or `None` if the process is gone.
fn proc_stat(pid: u32) -> Option<(u32, u32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(") ")?.1.split_whitespace();
    let ppid: u32 = fields.nth(1)?.parse().ok()?;
    let pgrp: u32 = fields.next()?.parse().ok()?;
    let starttime: u64 = fields.nth(16)?.parse().ok()?;
    Some((ppid, pgrp, starttime))
}

/// Start time of `pid` from `/proc/<pid>/stat`, or `None` if gone.
pub(crate) fn proc_starttime(pid: u32) -> Option<u64> {
    proc_stat(pid).map(|(_, _, start)| start)
}

/// Delivers `signal` to `pid` only if it still has `expected_start`, using a
/// Linux `pidfd` pinned *before* verifying `starttime` so PID reuse cannot
/// redirect the signal to an unrelated process.
#[allow(unsafe_code)]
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
        return;
    }
    if io::Error::last_os_error().raw_os_error() == Some(libc::ENOSYS)
        && proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start)
        && let Some(raw) = Pid::from_raw(raw_pid)
        && let Some(sig) = Signal::from_named_raw(signal)
    {
        let _ = kill_process(raw, sig);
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

fn direct_children_of(pid: u32) -> Vec<u32> {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for task in tasks.flatten() {
        let Ok(text) = std::fs::read_to_string(task.path().join("children")) else {
            continue;
        };
        for child in text.split_whitespace() {
            if let Ok(child_pid) = child.parse::<u32>() {
                found.push(child_pid);
            }
        }
    }
    found
}

/// Walks the live descendant tree rooted at `(root_pid, root_start)`, recording
/// `(pid -> starttime)` while verifying parent-child lineage and start times.
pub(crate) fn descendants_of(root_pid: u32, root_start: Option<u64>) -> BTreeMap<u32, u64> {
    let mut collected = BTreeMap::new();
    extend_descendants_verified(&mut collected, root_pid, root_start, None);
    collected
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
    let mut visited = BTreeSet::from([root_pid]);
    while let Some((current, current_start)) = stack.pop() {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        if !proc_stat(current).is_some_and(|(_, _, start)| start == current_start) {
            continue;
        }
        for child in direct_children_of(current) {
            if !visited.insert(child) {
                continue;
            }
            if let Some((ppid, _, child_start)) = proc_stat(child)
                && ppid == current
            {
                collected.entry(child).or_insert(child_start);
                stack.push((child, child_start));
            }
        }
    }
}

/// Collects direct children of `parent_pid` that belong to `target_pgrp` (for
/// example a Python host reparented to this subreaper after a worker crashed)
/// and their verified subtrees.
fn extend_children_in_pgrp(
    collected: &mut BTreeMap<u32, u64>,
    parent_pid: u32,
    target_pgrp: u32,
    deadline: Option<Instant>,
) {
    for child in direct_children_of(parent_pid) {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        if let Some((ppid, pgrp, start)) = proc_stat(child)
            && ppid == parent_pid
            && pgrp == target_pgrp
        {
            collected.entry(child).or_insert(start);
            extend_descendants_verified(collected, child, Some(start), deadline);
        }
    }
}

/// Sends `SIGKILL` (via verified `pidfd`) to every recorded `(pid, starttime)`
/// descendant, collecting any newly spawned verified grandchildren first in a
/// single visited pass.
pub(crate) fn kill_verified_descendants(descendants: &mut BTreeMap<u32, u64>) {
    let mut stack: Vec<(u32, u64)> = descendants.iter().map(|(&p, &s)| (p, s)).collect();
    let mut visited: BTreeSet<u32> = descendants.keys().copied().collect();
    while let Some((current, current_start)) = stack.pop() {
        if !proc_stat(current).is_some_and(|(_, _, start)| start == current_start) {
            continue;
        }
        for child in direct_children_of(current) {
            if !visited.insert(child) {
                continue;
            }
            if let Some((ppid, _, child_start)) = proc_stat(child)
                && ppid == current
            {
                descendants.entry(child).or_insert(child_start);
                stack.push((child, child_start));
            }
        }
    }
    for (&pid, &expected_start) in descendants.iter() {
        signal_verified(pid, expected_start, libc::SIGKILL);
    }
}

#[allow(unsafe_code)]
fn peer_cred(stream: &UnixStream) -> io::Result<libc::ucred> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: u32::MAX,
        gid: u32::MAX,
    };
    let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::ucred>())
        .map_err(|_| io::ErrorKind::InvalidData)?;
    // SAFETY: `stream.as_raw_fd()` is a valid Unix domain socket, `cred` is
    // aligned and writable for `len` bytes, and `len` is initialized to
    // `size_of::<libc::ucred>()`.
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred).cast(),
            &mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if len as usize != std::mem::size_of::<libc::ucred>() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(cred)
}

/// Authenticates a peer connecting to a worker's abstract result socket.
/// Only the worker process itself ever writes to the result socket; reject
/// every other UID or PID without trusting `/proc` fallbacks.
fn peer_authorized(stream: &UnixStream, worker_pid: u32) -> bool {
    let Ok(cred) = peer_cred(stream) else {
        return false;
    };
    cred.uid == geteuid().as_raw() && cred.pid > 0 && cred.pid as u32 == worker_pid
}

/// A separate local result socket, never stdout/stderr. Linux abstract sockets
/// leave no filesystem artifact and avoid path-length and cleanup races.
pub(crate) fn send(bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > RESULT_MAX_BYTES {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let name = std::env::var("FYRR_WORKER_RESULT").map_err(|_| io::ErrorKind::NotConnected)?;
    let address = SocketAddr::from_abstract_name(name)?;
    let mut stream = UnixStream::connect_addr(&address)?;
    stream.write_all(bytes)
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
    child_start: Option<u64>,
    listener: UnixListener,
    stream: Option<UnixStream>,
    result: Vec<u8>,
    invalid: bool,
    eof: bool,
    group_killed: bool,
    reaped: bool,
    cleaned: bool,
    kill_at: Instant,
    deadline: Instant,
    timeout: Duration,
}

impl Running {
    pub(crate) fn spawn_with_memory(job: &Job, timeout: Duration, memory: u64) -> io::Result<Self> {
        set_child_subreaper(Some(Pid::INIT))?;
        let name = result_socket_name()?;
        let listener = UnixListener::bind_addr(&SocketAddr::from_abstract_name(&name)?)?;
        listener.set_nonblocking(true)?;
        let child = command(job)?
            .env("FYRR_WORKER_RESULT", name)
            .env("FYRR_WORKER_MEMORY", memory.to_string())
            .spawn()?;
        let child_start = proc_starttime(child.id());
        let deadline = Instant::now() + timeout;
        // The timeout includes termination/reaping: reserve at most 100 ms
        // so cleanup uses the same absolute deadline as result draining.
        let kill_at = deadline - timeout.min(POLL * 5);
        Ok(Self {
            child,
            child_start,
            listener,
            stream: None,
            result: Vec::new(),
            invalid: false,
            eof: false,
            group_killed: false,
            reaped: false,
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
        let stream = match &mut self.stream {
            Some(stream) => stream,
            vacant @ None => {
                let mut accepted = None;
                for _ in 0..MAX_REJECTED_ACCEPTS {
                    match self.listener.accept() {
                        Ok((stream, _)) => {
                            if peer_authorized(&stream, self.child.id()) {
                                stream.set_nonblocking(true)?;
                                accepted = Some(stream);
                                break;
                            }
                            // Unauthorized peer: drop without consuming the slot.
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                        Err(error) => return Err(error),
                    }
                }
                let Some(stream) = accepted else {
                    return Ok(());
                };
                vacant.insert(stream)
            }
        };
        let mut buffer = [0u8; 8192];
        while Instant::now() < self.deadline && !self.invalid {
            match stream.read(&mut buffer) {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(count) if self.result.len() + count <= RESULT_MAX_BYTES => {
                    self.result.extend_from_slice(&buffer[..count]);
                }
                Ok(_) => self.invalid = true,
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
        // Peek exit with WNOWAIT before reaping so the worker PID stays
        // unrecyclable during final socket draining and process-group cleanup.
        if !self.reaped && child_exited_unreaped(self.child.id())? {
            self.drain()?;
            // Clean up any surviving process-group members or descendants even
            // after exit (e.g. worker died via SIGKILL/OOM before WorkerCleanup).
            let status = self.cleanup_and_reap()?;
            if self.invalid {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let result = if !self.eof {
                Vec::new()
            } else {
                std::mem::take(&mut self.result)
            };
            return Ok(Some(Outcome::Exited { status, result }));
        }
        if Instant::now() >= self.kill_at {
            self.cleanup()?;
            return Ok(Some(Outcome::TimedOut(self.timeout)));
        }
        Ok(None)
    }

    /// Kills any remaining process-group members / reparented descendants of an
    /// exited worker, reaps the worker itself to obtain its exit status, and
    /// reaps verified descendants within `self.deadline`.
    fn cleanup_and_reap(&mut self) -> io::Result<ExitStatus> {
        let mut descendants = BTreeMap::new();
        let worker_pid = self.child.id();
        extend_descendants_verified(
            &mut descendants,
            worker_pid,
            self.child_start,
            Some(self.deadline),
        );
        extend_children_in_pgrp(
            &mut descendants,
            std::process::id(),
            worker_pid,
            Some(self.deadline),
        );
        // Kill the process group while the leader PID is still unreaped so it
        // cannot have been recycled.
        self.kill_group();
        kill_verified_descendants(&mut descendants);
        let status = match self.child.try_wait()? {
            Some(status) => {
                self.reaped = true;
                status
            }
            None => {
                // Rare race: fall back to blocking wait bounded by deadline.
                loop {
                    if let Some(status) = self.child.try_wait()? {
                        self.reaped = true;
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
        extend_children_in_pgrp(
            &mut descendants,
            std::process::id(),
            worker_pid,
            Some(self.deadline),
        );
        kill_verified_descendants(&mut descendants);
        self.reap_verified_descendants(&mut descendants)?;
        self.cleaned = true;
        Ok(status)
    }

    fn reap_verified_descendants(
        &mut self,
        descendants: &mut BTreeMap<u32, u64>,
    ) -> io::Result<()> {
        loop {
            if !self.reaped && self.child.try_wait()?.is_some() {
                self.reaped = true;
            }
            descendants.retain(|&pid, &mut expected_start| {
                if !proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start) {
                    return false;
                }
                signal_verified(pid, expected_start, libc::SIGKILL);
                if let Some(raw) = Pid::from_raw(pid as i32) {
                    let _ = waitpid(Some(raw), WaitOptions::NOHANG);
                }
                proc_stat(pid).is_some_and(|(_, _, start)| start == expected_start)
            });
            if self.reaped && descendants.is_empty() {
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
    /// the worker's process group using verified pidfds, and reaps only the
    /// worker and its own verified descendants — never unrelated children of
    /// this process.
    fn cleanup(&mut self) -> io::Result<()> {
        if self.cleaned {
            return Ok(());
        }
        let mut descendants = BTreeMap::new();
        let worker_pid = self.child.id();
        if !self.reaped && !self.group_killed {
            if let Some(pid) = Pid::from_raw(worker_pid as i32) {
                let _ = kill_process_group(pid, Signal::STOP);
            }
            // Freeze detached descendants as we discover them so they cannot
            // fork grandchildren before we kill them, bounded by `self.deadline`.
            let mut stopped = BTreeSet::new();
            while Instant::now() < self.deadline {
                let before = descendants.len();
                extend_descendants_verified(
                    &mut descendants,
                    worker_pid,
                    self.child_start,
                    Some(self.deadline),
                );
                extend_children_in_pgrp(
                    &mut descendants,
                    std::process::id(),
                    worker_pid,
                    Some(self.deadline),
                );
                for (&pid, &expected_start) in &descendants {
                    if Instant::now() >= self.deadline {
                        break;
                    }
                    if stopped.insert(pid) {
                        signal_verified(pid, expected_start, libc::SIGSTOP);
                    }
                }
                if descendants.len() == before {
                    break;
                }
            }
        }
        self.kill_group();
        extend_children_in_pgrp(
            &mut descendants,
            std::process::id(),
            worker_pid,
            Some(self.deadline),
        );
        kill_verified_descendants(&mut descendants);
        self.reap_verified_descendants(&mut descendants)?;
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
    fn result_socket_name_is_unpredictable_and_keeps_supervisor_pid_prefix() {
        let prefix = format!("fyrr-worker-{}-", std::process::id());
        let first = result_socket_name().unwrap();
        let second = result_socket_name().unwrap();
        assert_ne!(first, second);
        for name in [&first, &second] {
            let token = name.strip_prefix(&prefix).expect("supervisor PID prefix");
            assert_eq!(token.len(), 32);
            assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
        }
    }

    #[test]
    fn proc_stat_matches_current_process() {
        let (ppid, pgrp, start) = proc_stat(std::process::id()).unwrap();
        assert_eq!(ppid, getppid().unwrap().as_raw_nonzero().get() as u32);
        assert_eq!(pgrp, getpgrp().as_raw_nonzero().get() as u32);
        assert!(start > 0);
    }

    #[test]
    fn drain_rejects_unauthorized_peer_without_consuming_accept_slot() {
        let name = result_socket_name().unwrap();
        let address = SocketAddr::from_abstract_name(&name).unwrap();
        let listener = UnixListener::bind_addr(&address).unwrap();
        listener.set_nonblocking(true).unwrap();

        let python = crate::repo().join("connectors/.venv/bin/python");
        assert!(python.exists(), "run scripts/doctor");
        let send_script = r#"
import os, socket, sys
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect("\0" + os.environ["FYRR_WORKER_RESULT"])
s.sendall(sys.argv[1].encode())
s.close()
"#;
        // 1. Live same-UID peer (this test process).
        let mut rogue = UnixStream::connect_addr(&address).unwrap();
        rogue.write_all(b"forged-live").unwrap();
        drop(rogue);

        // 2. Short-lived rogue child that connects, writes, and EXITS before
        // `poll()` runs so `/proc/<pid>` is already gone when `accept()` checks it.
        let rogue_exit = Command::new(&python)
            .args(["-P", "-c", send_script, "forged-exited"])
            .env("FYRR_WORKER_RESULT", &name)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(rogue_exit.success());

        // 3. Real worker process.
        let child = Command::new(&python)
            .args(["-P", "-c", send_script, "real-worker-result"])
            .env("FYRR_WORKER_RESULT", &name)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let child_start = proc_starttime(child.id());
        let running = Running {
            child,
            child_start,
            listener,
            stream: None,
            result: Vec::new(),
            invalid: false,
            eof: false,
            group_killed: false,
            reaped: false,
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
    }

    #[test]
    fn cleanup_kills_surviving_group_member_after_worker_dies_abnormally() {
        set_child_subreaper(Some(Pid::INIT)).unwrap();
        let name = result_socket_name().unwrap();
        let listener =
            UnixListener::bind_addr(&SocketAddr::from_abstract_name(&name).unwrap()).unwrap();
        listener.set_nonblocking(true).unwrap();

        let python = crate::repo().join("connectors/.venv/bin/python");
        assert!(python.exists(), "run scripts/doctor");
        let pid_file =
            std::env::temp_dir().join(format!("fyrr-worker-abort-test-{}.pid", std::process::id()));
        let script = r#"
import os, signal, subprocess, sys
child = subprocess.Popen(["/bin/sleep", "60"])
with open(sys.argv[1], "w") as f:
    f.write(str(child.pid))
os.kill(os.getpid(), signal.SIGKILL)
"#;
        let child = Command::new(&python)
            .args(["-P", "-c", script, pid_file.to_str().unwrap()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let child_start = proc_starttime(child.id());
        let running = Running {
            child,
            child_start,
            listener,
            stream: None,
            result: Vec::new(),
            invalid: false,
            eof: false,
            group_killed: false,
            reaped: false,
            cleaned: false,
            kill_at: Instant::now() + Duration::from_secs(10),
            deadline: Instant::now() + Duration::from_secs(10),
            timeout: Duration::from_secs(10),
        };
        let outcome = running.wait().unwrap();
        assert!(matches!(outcome, Outcome::Exited { status, .. } if !status.success()));
        let grandchild_pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let _ = std::fs::remove_file(&pid_file);
        assert!(
            proc_stat(grandchild_pid).is_none(),
            "surviving process-group child {grandchild_pid} was not killed/reaped after worker SIGKILL"
        );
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
        let name = result_socket_name().unwrap();
        let listener =
            UnixListener::bind_addr(&SocketAddr::from_abstract_name(&name).unwrap()).unwrap();
        listener.set_nonblocking(true).unwrap();
        let worker_child = Command::new("/bin/sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let child_start = proc_starttime(worker_child.id());

        let mut running = Running {
            child: worker_child,
            child_start,
            listener,
            stream: None,
            result: Vec::new(),
            invalid: false,
            eof: false,
            // Skip kill_group on the first cleanup call to trigger TimedOut
            // deterministically while the worker child is still running.
            group_killed: true,
            reaped: false,
            cleaned: false,
            kill_at: Instant::now() - Duration::from_secs(1),
            deadline: Instant::now() - Duration::from_secs(1),
            timeout: Duration::ZERO,
        };
        let error = running.cleanup().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);

        // Now perform actual cleanup of the worker and verify the non-worker
        // child survives untouched.
        running.group_killed = false;
        running.deadline = Instant::now() + Duration::from_secs(5);
        running.cleanup().unwrap();
        assert!(
            innocent.try_wait().unwrap().is_none(),
            "cleanup killed an unrelated non-worker child process"
        );
        let _ = innocent.kill();
        let _ = innocent.wait();
    }
}

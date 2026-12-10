//! Bounded worker result channel, process-group cleanup and memory limits.
//! Provider stdout and stderr are discarded at the OS descriptor boundary.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Mutex;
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
// Only supervisor-created workers belong here. Hold the lock across spawn
// and registration.
static LIVE_WORKERS: Mutex<BTreeSet<u32>> = Mutex::new(BTreeSet::new());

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
    if let Some(supervisor) = supervisor_pid()
        && getppid() != Some(supervisor)
    {
        end_worker_group();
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

/// `(pgrp, starttime)` from `/proc/<pid>/stat`, or `None` if the process is gone.
fn proc_stat(pid: u32) -> Option<(u32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(") ")?.1.split_whitespace();
    let pgrp: u32 = fields.nth(2)?.parse().ok()?;
    let starttime: u64 = fields.nth(16)?.parse().ok()?;
    Some((pgrp, starttime))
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

/// Walks the live descendant tree rooted at `root_pid`, recording
/// `(pid -> starttime)` so later signals cannot hit a reused PID.
pub(crate) fn descendants_of(root_pid: u32) -> BTreeMap<u32, u64> {
    let mut collected = BTreeMap::new();
    extend_descendants(&mut collected, root_pid);
    collected
}

/// Adds any newly discovered descendants of `root_pid` to `collected`.
pub(crate) fn extend_descendants(collected: &mut BTreeMap<u32, u64>, root_pid: u32) {
    let mut stack = vec![root_pid];
    let mut visited = BTreeSet::from([root_pid]);
    while let Some(current) = stack.pop() {
        for child in direct_children_of(current) {
            if visited.insert(child) {
                if let Some((_, starttime)) = proc_stat(child) {
                    collected.entry(child).or_insert(starttime);
                }
                stack.push(child);
            }
        }
    }
}

/// Sends `SIGKILL` to every recorded `(pid, starttime)` descendant that still
/// matches its recorded start time, collecting any grandchildren before killing.
pub(crate) fn kill_verified_descendants(descendants: &mut BTreeMap<u32, u64>) {
    let seeds: Vec<u32> = descendants.keys().copied().collect();
    for seed in seeds {
        extend_descendants(descendants, seed);
    }
    for (&pid, &expected_start) in descendants.iter() {
        if proc_stat(pid).is_some_and(|(_, start)| start == expected_start)
            && let Some(raw) = Pid::from_raw(pid as i32)
        {
            let _ = kill_process(raw, Signal::KILL);
        }
    }
}

#[allow(unsafe_code)]
fn peer_cred(stream: &UnixStream) -> io::Result<libc::ucred> {
    use std::os::fd::AsRawFd;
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
/// Rejects any other UID and any live same-UID process outside the worker's
/// process group.
fn peer_authorized(stream: &UnixStream, worker_pid: u32) -> bool {
    let Ok(cred) = peer_cred(stream) else {
        return false;
    };
    if cred.uid != geteuid().as_raw() || cred.pid <= 0 {
        return false;
    }
    let peer_pid = cred.pid as u32;
    if peer_pid == worker_pid {
        return true;
    }
    // Reject any live process outside this worker's process group.
    match proc_stat(peer_pid) {
        Some((pgrp, _)) => pgrp == worker_pid,
        None => true,
    }
}

fn unregister_worker(pid: u32) {
    if let Ok(mut live) = LIVE_WORKERS.lock() {
        live.remove(&pid);
    }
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
        let mut live = LIVE_WORKERS
            .lock()
            .map_err(|_| io::Error::other("worker registry unavailable"))?;
        let name = result_socket_name()?;
        let listener = UnixListener::bind_addr(&SocketAddr::from_abstract_name(&name)?)?;
        listener.set_nonblocking(true)?;
        let child = command(job)?
            .env("FYRR_WORKER_RESULT", name)
            .env("FYRR_WORKER_MEMORY", memory.to_string())
            .spawn()?;
        live.insert(child.id());
        let deadline = Instant::now() + timeout;
        // The timeout includes termination/reaping: reserve at most 100 ms
        // so cleanup uses the same absolute deadline as result draining.
        let kill_at = deadline - timeout.min(POLL * 5);
        Ok(Self {
            child,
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
        if let Some(status) = self.child.try_wait()? {
            self.reaped = true;
            unregister_worker(self.child.id());
            self.cleaned = true;
            self.drain()?;
            if self.eof || self.invalid || Instant::now() >= self.deadline {
                let result = if self.invalid || !self.eof {
                    Vec::new()
                } else {
                    std::mem::take(&mut self.result)
                };
                return Ok(Some(Outcome::Exited { status, result }));
            }
            // No report connection means there is nothing left to drain.
            if self.stream.is_none() {
                return Ok(Some(Outcome::Exited {
                    status,
                    result: Vec::new(),
                }));
            }
        }
        if Instant::now() >= self.kill_at {
            self.cleanup()?;
            return Ok(Some(Outcome::TimedOut(self.timeout)));
        }
        Ok(None)
    }

    /// Freezes and collects the worker's own descendant tree (including
    /// `setsid`-detached children), kills them and the worker's process group,
    /// and reaps only the worker and its own verified descendants — never
    /// unrelated children of this process.
    fn cleanup(&mut self) -> io::Result<()> {
        if self.cleaned {
            return Ok(());
        }
        let mut descendants = BTreeMap::new();
        if !self.reaped && !self.group_killed {
            if let Some(pid) = Pid::from_raw(self.child.id() as i32) {
                let _ = kill_process_group(pid, Signal::STOP);
            }
            // Freeze detached descendants as we discover them so they cannot
            // fork grandchildren before we kill them.
            loop {
                let before = descendants.len();
                extend_descendants(&mut descendants, self.child.id());
                for (&pid, &expected_start) in &descendants {
                    if proc_stat(pid).is_some_and(|(_, start)| start == expected_start)
                        && let Some(raw) = Pid::from_raw(pid as i32)
                    {
                        let _ = kill_process(raw, Signal::STOP);
                    }
                }
                if descendants.len() == before {
                    break;
                }
            }
        }
        self.kill_group();
        kill_verified_descendants(&mut descendants);
        loop {
            if !self.reaped && self.child.try_wait()?.is_some() {
                self.reaped = true;
                unregister_worker(self.child.id());
            }
            descendants.retain(|&pid, &mut expected_start| {
                if !proc_stat(pid).is_some_and(|(_, start)| start == expected_start) {
                    return false;
                }
                if let Some(raw) = Pid::from_raw(pid as i32) {
                    let _ = kill_process(raw, Signal::KILL);
                    let _ = waitpid(Some(raw), WaitOptions::NOHANG);
                }
                proc_stat(pid).is_some_and(|(_, start)| start == expected_start)
            });
            if self.reaped && descendants.is_empty() {
                self.cleaned = true;
                return Ok(());
            }
            if Instant::now() >= self.deadline {
                unregister_worker(self.child.id());
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(
                Duration::from_millis(1)
                    .min(self.deadline.saturating_duration_since(Instant::now())),
            );
        }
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
        unregister_worker(self.child.id());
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
    fn drain_rejects_unauthorized_peer_without_consuming_accept_slot() {
        let name = result_socket_name().unwrap();
        let address = SocketAddr::from_abstract_name(&name).unwrap();
        let listener = UnixListener::bind_addr(&address).unwrap();
        listener.set_nonblocking(true).unwrap();

        let python = crate::repo().join("connectors/.venv/bin/python");
        assert!(python.exists(), "run scripts/doctor");
        let script = r#"
import os, socket
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect("\0" + os.environ["FYRR_WORKER_RESULT"])
s.sendall(b"real-worker-result")
s.close()
"#;
        // Connect first from this test process (different process group from
        // the worker child) to simulate an unauthorized local peer.
        let mut rogue = UnixStream::connect_addr(&address).unwrap();
        rogue.write_all(b"forged").unwrap();
        drop(rogue);

        let child = Command::new(&python)
            .args(["-P", "-c", script])
            .env("FYRR_WORKER_RESULT", &name)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let running = Running {
            child,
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
    fn cleanup_preserves_non_worker_children_and_clears_live_workers_on_timeout() {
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
        let worker_pid = worker_child.id();
        LIVE_WORKERS.lock().unwrap().insert(worker_pid);

        let mut running = Running {
            child: worker_child,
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
        assert!(
            !LIVE_WORKERS.lock().unwrap().contains(&worker_pid),
            "LIVE_WORKERS leaked worker PID on cleanup timeout"
        );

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

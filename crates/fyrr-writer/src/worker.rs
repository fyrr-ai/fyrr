//! Bounded worker result channel, process-group cleanup and memory limits.
//! Provider stdout and stderr are discarded at the OS descriptor boundary.

use crate::WriterError;
use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fyrr_core::connector::SyncKind;
use rustix::process::{
    Pid, Resource, Rlimit, Signal, WaitOptions, getpgrp, getpid, getppid,
    kill_current_process_group, kill_process, kill_process_group, set_child_subreaper,
    set_parent_process_death_signal, setrlimit, waitpid,
};
use serde::{Deserialize, Serialize};

pub const POLL: Duration = Duration::from_millis(20);
pub const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
pub const DEFAULT_MEMORY: u64 = 2 << 30;
pub const RESULT_MAX_BYTES: usize = 1 << 20;
static NEXT: AtomicU64 = AtomicU64::new(0);
// Only supervisor-created workers belong here. Hold the lock across spawn
// and registration so orphan cleanup cannot mistake a new worker for an orphan.
static LIVE_WORKERS: Mutex<BTreeSet<u32>> = Mutex::new(BTreeSet::new());

/// Closed worker diagnostics: no provider-controlled free text crosses here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Diagnostic {
    ProviderFailure,
    BatchRejected,
    InvalidSource,
    WorkerFailure,
    TimedOut,
    InvalidReport,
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
pub enum Job {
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
        /// The kinds the provider offered in the parent's discovery, in its
        /// order. Empty when the parent ran none.
        offered: Vec<SyncKind>,
    },
}

/// How long a worker may run before its supervisor kills it, as the supervisor
/// passes it.
const TIMEOUT_ENV: &str = "FYRR_WORKER_TIMEOUT_MS";

/// The time limit of this worker: every moment it reads anything falls before
/// its start plus this. None when it was started without one.
pub fn timeout() -> Option<Duration> {
    std::env::var(TIMEOUT_ENV)
        .ok()?
        .parse()
        .ok()
        .map(Duration::from_millis)
}

pub fn command(job: &Job) -> io::Result<Command> {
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
            offered,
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
            for kind in offered {
                command.args(["--offered", kind.as_str()]);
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

/// Called first in a worker. DATA limits heap and anonymous mappings, without
/// restricting the allocator's virtual address-space reservations. The limit
/// is inherited by the Python provider host the worker starts, so it bounds
/// provider memory in that process and again in this one.
pub fn initialize() -> io::Result<()> {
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
    follow_supervisor()
}

/// Ends the worker's process group, the Python host and the provider's
/// children with it, when the supervisor dies without killing it: a
/// supervisor that ran no drop (`SIGKILL`, the OOM killer, `Ctrl-C` on
/// `writer sync`) would leave it holding the source's cursor lease. The
/// parent-death signal fires when the supervisor's spawning thread ends; each
/// supervisor spawns and reaps its workers on one thread. The supervisor's PID
/// is in the result socket name, `fyrr-worker-<pid>-<n>`; a worker started any
/// other way is left alone.
fn follow_supervisor() -> io::Result<()> {
    let supervisor = std::env::var("FYRR_WORKER_RESULT").ok().and_then(|name| {
        let (pid, _) = name.strip_prefix("fyrr-worker-")?.split_once('-')?;
        Pid::from_raw(pid.parse().ok()?)
    });
    let Some(supervisor) = supervisor else {
        return Ok(());
    };
    let end = || {
        // Only a group this worker leads: the supervisor starts each in its own.
        if getpgrp() == getpid() {
            let _ = kill_current_process_group(Signal::KILL);
        }
        std::process::exit(1);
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
        end();
    });
    set_parent_process_death_signal(Some(Signal::TERM))?;
    // A supervisor that died before the signal was set is no longer the parent.
    if getppid() != Some(supervisor) {
        end();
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

/// A separate local result socket, never stdout/stderr. Linux abstract sockets
/// leave no filesystem artifact and avoid path-length and cleanup races.
pub fn send(bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > RESULT_MAX_BYTES {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let name = std::env::var("FYRR_WORKER_RESULT").map_err(|_| io::ErrorKind::NotConnected)?;
    let address = SocketAddr::from_abstract_name(name)?;
    let mut stream = UnixStream::connect_addr(&address)?;
    stream.write_all(bytes)
}

#[derive(Debug)]
pub enum Outcome {
    Exited { status: ExitStatus, result: Vec<u8> },
    TimedOut(Duration),
}

impl Outcome {
    pub fn result_line(&self) -> Option<&[u8]> {
        match self {
            Self::Exited { result, .. } => Some(result),
            Self::TimedOut(_) => None,
        }
    }
    pub fn failure(&self) -> Option<Diagnostic> {
        match self {
            Self::Exited { status, .. } if status.success() => None,
            Self::Exited { .. } => Some(Diagnostic::WorkerFailure),
            Self::TimedOut(_) => Some(Diagnostic::TimedOut),
        }
    }
}

#[derive(Debug)]
pub struct Running {
    child: Child,
    listener: UnixListener,
    stream: Option<UnixStream>,
    result: Vec<u8>,
    invalid: bool,
    eof: bool,
    group_killed: bool,
    cleaned: bool,
    kill_at: Instant,
    deadline: Instant,
    timeout: Duration,
}

impl Running {
    pub fn spawn_with_memory(job: &Job, timeout: Duration, memory: u64) -> io::Result<Self> {
        set_child_subreaper(Some(Pid::INIT))?;
        let mut live = LIVE_WORKERS
            .lock()
            .map_err(|_| io::Error::other("worker registry unavailable"))?;
        let name = format!(
            "fyrr-worker-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let listener = UnixListener::bind_addr(&SocketAddr::from_abstract_name(&name)?)?;
        listener.set_nonblocking(true)?;
        let child = command(job)?
            .env("FYRR_WORKER_RESULT", name)
            .env("FYRR_WORKER_MEMORY", memory.to_string())
            .env(TIMEOUT_ENV, timeout.as_millis().to_string())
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
            vacant @ None => match self.listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(true)?;
                    vacant.insert(stream)
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(error),
            },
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

    pub fn poll(&mut self) -> io::Result<Option<Outcome>> {
        self.drain()?;
        if self.invalid {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if let Some(status) = self.child.try_wait()? {
            // Kill descendants even after success. Never join a blocking pipe reader.
            self.cleanup()?;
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

    /// Reap the worker, then all adopted descendants, including those that
    /// detached with setsid. Killing an adopted parent can reveal another
    /// generation, so enumerate every thread's children again until empty.
    fn cleanup(&mut self) -> io::Result<()> {
        if self.cleaned {
            return Ok(());
        }
        self.kill_group();
        loop {
            let reaped = self.child.try_wait()?.is_some();
            let mut live = LIVE_WORKERS
                .lock()
                .map_err(|_| io::Error::other("worker registry unavailable"))?;
            if reaped {
                live.remove(&self.child.id());
            }
            let mut orphans = BTreeSet::new();
            for task in std::fs::read_dir("/proc/self/task")? {
                let path = task?.path().join("children");
                let text = match std::fs::read_to_string(path) {
                    Ok(text) => text,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                for pid in text.split_whitespace() {
                    let pid: u32 = pid.parse().map_err(|_| io::ErrorKind::InvalidData)?;
                    if !live.contains(&pid) {
                        orphans.insert(pid);
                    }
                }
            }
            for pid in &orphans {
                if let Some(pid) = Pid::from_raw(*pid as i32) {
                    let _ = kill_process(pid, Signal::KILL);
                    match waitpid(Some(pid), WaitOptions::NOHANG) {
                        Ok(_) | Err(rustix::io::Errno::CHILD) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            drop(live);
            if reaped && orphans.is_empty() {
                self.cleaned = true;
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

    pub fn wait(mut self) -> io::Result<Outcome> {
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
pub(crate) fn closed_code(value: &serde_json::Value) -> Option<WriterError> {
    WriterError::parse(value.as_str()?)
}
#[cfg(test)]
#[path = "worker_codes_tests.rs"]
mod codes_tests;

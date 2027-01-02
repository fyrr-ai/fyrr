//! Checks that fyrr runs itself, so that a result never rests on a client's report.
use crate::project::Project;
use fyrr_core::clock::now;
use fyrr_core::exit;
use fyrr_core::limits::digest;
use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY, SHA256};
use rusqlite::{Connection, OptionalExtension, params};
use rustix::fs::{Mode, OFlags};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fmt::{self, Write};
use std::fs::{self, File};
use std::io::{self, ErrorKind, IsTerminal, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, ExitCode, ExitStatus};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::Duration;

const LIFETIME: i64 = 24 * 60 * 60;
const LISTED: usize = 20;
/// Changed files beyond this are too slow to read twice around every check.
const MAX_CHANGED_BYTES: u64 = 1 << 30;

#[derive(Debug, clap::Args)]
pub struct CheckArgs {
    /// Run the command approved under this name. Without a name, list recent results.
    #[arg(value_parser = name)]
    name: Option<String>,
    /// Show the command after `--` and approve it under this name for this repository.
    #[arg(long, requires_all = ["name", "command"])]
    approve: bool,
    /// Approve without a question, as needed without a terminal.
    #[arg(long, requires = "approve")]
    yes: bool,
    /// Program and arguments to approve. No shell reads them.
    #[arg(last = true, requires = "approve")]
    command: Vec<String>,
}

fn name(value: &str) -> Result<String, &'static str> {
    // Names reach a terminal. This refuses whatever Rust would escape there.
    if value.is_empty() || value.len() > 200 || !value.escape_debug().eq(value.chars()) {
        return Err("use 1 to 200 bytes without quotes, backslashes or control characters");
    }
    Ok(value.to_owned())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Passed,
    /// The exit code.
    Failed(i32),
    /// The signal number.
    Killed(i32),
    /// Still running, never started, or interrupted before it could finish.
    NoResult,
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Passed => f.write_str("passed"),
            Self::Failed(code) => write!(f, "failed with exit code {code}"),
            Self::Killed(signal) => write!(f, "killed by signal {signal}"),
            Self::NoResult => f.write_str("no result"),
        }
    }
}

/// One run of an approved command, without its output, arguments or environment.
#[derive(Debug)]
pub struct Confirmed {
    pub name: String,
    /// Whether the command that ran is still the one approved under this name.
    pub approved: bool,
    pub outcome: Outcome,
    /// Unix seconds.
    pub started: i64,
    pub ended: Option<i64>,
    pub worktree: String,
    /// Full symbolic ref, or None for a detached HEAD.
    pub branch: Option<String>,
    pub revision: Option<String>,
    /// Whether files differed from the commit, if Git could tell.
    pub dirty: Option<bool>,
    /// Whether the reading worktree has the files that the check ran on. None
    /// if they changed during the check or either side is unknown.
    pub same_files: Option<bool>,
}

fn open(project: &Project) -> rusqlite::Result<Connection> {
    let db = Connection::open(project.shared.join("checks.sqlite"))?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS approved (name TEXT PRIMARY KEY, argv TEXT NOT NULL) STRICT;
         CREATE TABLE IF NOT EXISTS results (
             id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, command TEXT NOT NULL,
             started INTEGER NOT NULL, ended INTEGER, code INTEGER, signal INTEGER,
             worktree TEXT NOT NULL, branch TEXT, revision TEXT, dirty INTEGER, files TEXT
         ) STRICT;",
    )?;
    db.execute(
        "DELETE FROM results WHERE coalesce(ended, started) <= ?",
        [now().timestamp() - LIFETIME],
    )?;
    Ok(db)
}

/// The results of the last 24 hours in every worktree of the repository,
/// latest start first. A started check without an end has no result.
pub fn recent(project: &Project) -> rusqlite::Result<Vec<Confirmed>> {
    let current = files(project).ok().map(|(files, _)| files);
    open(project)?
        .prepare(
            "SELECT name, command, argv, started, ended, code, signal, worktree, branch,
                    revision, dirty, files
             FROM results LEFT JOIN approved USING (name) ORDER BY id DESC",
        )?
        .query_map([], |row| {
            let command: String = row.get("command")?;
            let argv: Option<String> = row.get("argv")?;
            let files: Option<String> = row.get("files")?;
            Ok(Confirmed {
                name: row.get("name")?,
                approved: argv.is_some_and(|argv| digest(argv.as_bytes()) == command),
                outcome: match (row.get("code")?, row.get("signal")?) {
                    (Some(0), _) => Outcome::Passed,
                    (Some(code), _) => Outcome::Failed(code),
                    (None, Some(signal)) => Outcome::Killed(signal),
                    (None, None) => Outcome::NoResult,
                },
                started: row.get("started")?,
                ended: row.get("ended")?,
                worktree: row.get("worktree")?,
                branch: row.get("branch")?,
                revision: row.get("revision")?,
                dirty: row.get("dirty")?,
                same_files: files.zip(current.as_ref()).map(|(a, b)| a == *b),
            })
        })?
        .collect()
}

fn git(root: &Path, args: &[&str]) -> io::Result<Vec<u8>> {
    // Like the worktree lookup, ignore inherited Git settings and never fetch.
    let output = Command::new("git")
        .env_clear()
        .env("HOME", std::env::home_dir().unwrap_or_default())
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(root)
        .args(["-c", "core.fsmonitor=false"])
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(output.stdout)
}

/// A digest of the tracked and untracked files, and whether any differs from
/// the commit. Staging or committing the same bytes keeps the digest.
fn files(project: &Project) -> io::Result<(String, bool)> {
    let bad = ErrorKind::InvalidData;
    let mut tree = BTreeMap::new();
    let index = git(&project.root, &["ls-files", "--stage", "-z"])?;
    for entry in index.split(|b| *b == 0).filter(|entry| !entry.is_empty()) {
        // "<mode> <object> <stage>\t<path>"
        let tab = entry.iter().position(|b| *b == b'\t').ok_or(bad)?;
        let blob = str::from_utf8(&entry[..tab])
            .ok()
            .and_then(|s| s.rsplit_once(' '));
        tree.insert(&entry[tab + 1..], blob.ok_or(bad)?.0.to_owned());
    }
    let status = git(
        &project.root,
        &[
            "status",
            "--porcelain",
            "-z",
            "--untracked-files=all",
            "--no-renames",
            "--ignore-submodules=none",
        ],
    )?;
    let sha1 = project.revision.as_ref().is_none_or(|id| id.len() == 40);
    let mut left = MAX_CHANGED_BYTES;
    for entry in status.split(|b| *b == 0).filter(|entry| !entry.is_empty()) {
        // "XY <path>"
        let path = entry.get(3..).ok_or(bad)?;
        let indexed = tree.remove(path);
        let file = project.root.join(OsStr::from_bytes(path));
        let meta = match file.symlink_metadata() {
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                continue;
            }
            meta => meta?,
        };
        let mut data: Box<dyn Read> = if meta.is_symlink() {
            Box::new(io::Cursor::new(
                fs::read_link(&file)?.into_os_string().into_encoded_bytes(),
            ))
        } else if meta.is_file() {
            // Do not wait for a writer if a pipe takes the file's place.
            let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
            Box::new(File::from(rustix::fs::open(&file, flags, Mode::empty())?))
        } else if meta.is_dir() && !indexed.is_some_and(|blob| blob.starts_with("160000 ")) {
            // Git names a nested repository without looking inside.
            continue;
        } else {
            return Err(bad.into());
        };
        left = left
            .checked_sub(meta.len())
            .ok_or(ErrorKind::FileTooLarge)?;
        // Git's own object ID, so that a commit of these bytes changes nothing.
        let mut hash = Context::new(if sha1 {
            &SHA1_FOR_LEGACY_USE_ONLY
        } else {
            &SHA256
        });
        hash.update(format!("blob {}\0", meta.len()).as_bytes());
        let mut chunk = vec![0; 64 << 10];
        loop {
            match data.read(&mut chunk)? {
                0 => break,
                n => hash.update(&chunk[..n]),
            }
        }
        let mode = match meta.mode() {
            _ if meta.is_symlink() => "120000",
            mode if mode & 0o100 != 0 => "100755",
            _ => "100644",
        };
        tree.insert(path, format!("{mode} {}", hex::encode(hash.finish())));
    }
    let mut state = Vec::new();
    for (path, blob) in tree {
        state.extend_from_slice(blob.as_bytes());
        state.push(b' ');
        state.extend_from_slice(path);
        state.push(0);
    }
    Ok((digest(&state), !status.is_empty()))
}

#[allow(clippy::print_stderr)]
fn fail(code: u8, message: impl fmt::Display) -> ExitCode {
    eprintln!("error: {message}");
    ExitCode::from(code)
}

pub fn run(args: &CheckArgs) -> ExitCode {
    let project = match crate::project::open() {
        Ok(project) => project,
        Err(e) if e.kind() == ErrorKind::Other => return fail(exit::CONFIG, e),
        Err(_) => return fail(exit::CONFIG, "run `fyrr init` in this Git worktree first"),
    };
    match &args.name {
        None => list(&project),
        Some(name) if args.approve => approve(&project, name, &args.command, args.yes),
        Some(name) => check(&project, name),
    }
    .unwrap_or_else(|e| {
        fail(
            exit::FAILURE,
            format_args!("the private check store failed: {e}"),
        )
    })
}

#[allow(clippy::print_stdout)]
fn list(project: &Project) -> rusqlite::Result<ExitCode> {
    let results = recent(project)?;
    let mut text = String::new();
    for result in results.iter().take(LISTED) {
        let started = chrono::DateTime::from_timestamp(result.started, 0).unwrap_or_default();
        let _ = write!(
            text,
            "{}: {}. Started {started}",
            result.name, result.outcome
        );
        if let Some(ended) = result.ended {
            let _ = write!(text, ", took {} s", (ended - result.started).max(0));
        }
        let branch = result.branch.as_deref().map_or("detached HEAD", |branch| {
            branch.strip_prefix("refs/heads/").unwrap_or(branch)
        });
        let _ = write!(
            text,
            ".\n  {branch} at {}{}, {:?}\n  {}\n",
            result.revision.as_deref().unwrap_or("no commit"),
            match result.dirty {
                Some(true) => " with uncommitted changes",
                Some(false) => "",
                None => ", uncommitted changes unknown",
            },
            result.worktree,
            match result.same_files {
                Some(true) => "This worktree has the same files.",
                Some(false) => "This worktree has different files.",
                None => "The files changed during the check or cannot be compared.",
            },
        );
        if !result.approved {
            text.push_str("  Another command is approved under this name now.\n");
        }
    }
    if results.is_empty() {
        text.push_str("No check ran in this repository in the last 24 hours.\n");
    } else if results.len() > LISTED {
        let _ = writeln!(
            text,
            "{} older results are not shown.",
            results.len() - LISTED
        );
    }
    print!("{text}");
    Ok(ExitCode::SUCCESS)
}

fn approved(db: &Connection, name: &str) -> rusqlite::Result<Option<String>> {
    db.query_row("SELECT argv FROM approved WHERE name = ?", [name], |row| {
        row.get(0)
    })
    .optional()
}

#[allow(clippy::print_stderr)]
fn approve(
    project: &Project,
    name: &str,
    argv: &[String],
    yes: bool,
) -> rusqlite::Result<ExitCode> {
    let new = serde_json::json!(argv).to_string();
    // Debug formatting shows where each argument ends and escapes hidden characters.
    eprintln!(
        "{name:?} will run this command at the root of any worktree of this repository.\n  {argv:?}"
    );
    let old = approved(&open(project)?, name)?.filter(|old| *old != new);
    if let Some(old) = old.and_then(|old| serde_json::from_str::<Vec<String>>(&old).ok()) {
        eprintln!("It replaces this command.\n  {old:?}");
    }
    if !yes {
        if !io::stdin().is_terminal() || !io::stderr().is_terminal() {
            return Ok(fail(exit::USAGE, "add --yes to approve without a terminal"));
        }
        eprint!("Approve? [y/N] ");
        let mut answer = String::new();
        if io::stdin().read_line(&mut answer).is_err()
            || !matches!(answer.trim(), "y" | "Y" | "yes")
        {
            return Ok(fail(exit::FAILURE, "not approved"));
        }
    }
    open(project)?.execute(
        "INSERT OR REPLACE INTO approved VALUES (?, ?)",
        [name, &new],
    )?;
    eprintln!("Approved.");
    Ok(ExitCode::SUCCESS)
}

fn check(project: &Project, name: &str) -> rusqlite::Result<ExitCode> {
    let db = open(project)?;
    let Some(argv) = approved(&db, name)? else {
        return Ok(fail(
            exit::CONFIG,
            "no command is approved under this name in this repository. \
             Approve one with `fyrr check NAME --approve -- PROGRAM ARGUMENTS`",
        ));
    };
    let (before, dirty) = files(project).ok().unzip();
    // Nobody may be left to report a kill. Only a later end makes this a result.
    db.execute(
        "INSERT INTO results (name, command, started, worktree, branch, revision, dirty, files)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            name,
            digest(argv.as_bytes()),
            now().timestamp(),
            project.root.to_str(),
            project.branch,
            project.revision,
            dirty,
            before
        ],
    )?;
    let id = db.last_insert_rowid();
    drop(db);
    let argv: Vec<String> = serde_json::from_str(&argv).unwrap_or_default();
    let status = match start(project, &argv).and_then(wait) {
        Ok(status) => status,
        Err(e) => {
            // The codes of a shell for a missing and for an unusable program.
            let code = if e.kind() == ErrorKind::NotFound {
                127
            } else {
                126
            };
            return Ok(fail(
                code,
                format_args!("cannot run the approved program: {e}"),
            ));
        }
    };
    // A test runner that is told to stop often exits as if a test had failed.
    let code = status
        .code()
        .filter(|_| !INTERRUPTED.load(Ordering::Relaxed));
    let after = files(project).ok().map(|(files, _)| files);
    let saved = open(project).and_then(|db| {
        db.execute(
            "UPDATE results SET ended = ?, code = ?, signal = ?, files = ? WHERE id = ?",
            params![
                now().timestamp(),
                code,
                status.signal(),
                before.filter(|before| after.as_ref() == Some(before)),
                id
            ],
        )
    });
    if saved != Ok(1) {
        let _ = fail(
            exit::FAILURE,
            "the check ended, but its result was not saved",
        );
    }
    Ok(exit_like(status))
}

#[allow(unsafe_code)]
fn start(project: &Project, argv: &[String]) -> io::Result<Child> {
    let (program, args) = argv.split_first().ok_or(ErrorKind::InvalidData)?;
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(&project.root)
        .env("PWD", &project.root);
    // Stay in the terminal's foreground process group. A signal to the group
    // then reaches the command directly, and only SIGKILL needs more.
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{Signal, getpid, getppid, set_parent_process_death_signal};
        use std::os::unix::process::CommandExt;
        let fyrr = getpid();
        // SAFETY: between fork and exec the closure makes only the system
        // calls `prctl` and `getppid`, and it owns what it reads.
        unsafe {
            command.pre_exec(move || {
                set_parent_process_death_signal(Some(Signal::KILL))?;
                if getppid() != Some(fyrr) {
                    return Err(ErrorKind::BrokenPipe.into());
                }
                Ok(())
            });
        }
    }
    command.spawn()
}

static COMMAND: AtomicI32 = AtomicI32::new(0);
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// Passes on a signal that a process sent. The kernel's own, such as Ctrl-C,
/// reach the whole foreground group, and many programs quit hard on a second one.
#[allow(unsafe_code)]
extern "C" fn relay(signal: libc::c_int, info: *mut libc::siginfo_t, _: *mut libc::c_void) {
    if signal != libc::SIGUSR1 && signal != libc::SIGUSR2 {
        INTERRUPTED.store(true, Ordering::Relaxed);
    }
    let command = COMMAND.load(Ordering::Relaxed);
    // SAFETY: SA_SIGINFO passes a valid `info`, and `kill` is async-signal-safe.
    unsafe {
        // A sender outside this PID namespace has no PID, but a code of 0 on Linux.
        let sent = (*info).si_pid() != 0 || (cfg!(target_os = "linux") && (*info).si_code <= 0);
        if sent && command > 0 {
            libc::kill(command, signal);
        }
    }
}

#[allow(unsafe_code)]
fn wait(mut child: Child) -> io::Result<ExitStatus> {
    // A signal before this point ends fyrr, and the command with it.
    COMMAND.store(child.id().cast_signed(), Ordering::Relaxed);
    for signal in [
        libc::SIGINT,
        libc::SIGQUIT,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGUSR1,
        libc::SIGUSR2,
    ] {
        // SAFETY: both actions are valid for their calls, and `relay` only
        // uses atomics and `kill`. What `nohup` ignores stays ignored.
        unsafe {
            let mut action = std::mem::zeroed::<libc::sigaction>();
            libc::sigaction(signal, std::ptr::null(), &raw mut action);
            if action.sa_sigaction != libc::SIG_IGN {
                action.sa_sigaction = relay as *const () as usize;
                action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
                libc::sigaction(signal, &raw const action, std::ptr::null_mut());
            }
        }
    }
    let status = child.wait();
    COMMAND.store(0, Ordering::Relaxed);
    status
}

/// Ends fyrr as the command ended, so that the caller sees the same status.
#[allow(unsafe_code)]
fn exit_like(status: ExitStatus) -> ExitCode {
    use rustix::process::{Resource, Rlimit, setrlimit};
    let Some(signal) = status.signal() else {
        return ExitCode::from(
            status
                .code()
                .and_then(|c| u8::try_from(c).ok())
                .unwrap_or(1),
        );
    };
    // The command may have left a core dump. fyrr's own would replace it.
    let none = Rlimit {
        current: Some(0),
        maximum: Some(0),
    };
    let _ = setrlimit(Resource::Core, none);
    // SAFETY: the default action of a signal that ended a process ends this one.
    unsafe {
        libc::signal(signal, libc::SIG_DFL);
        libc::raise(signal);
    }
    // Only a blocked signal gets here.
    ExitCode::from(u8::try_from(128 + signal).unwrap_or(1))
}

//! Checks that fyrr runs itself, so that a result never rests on a client's report.
use crate::memory;
use crate::project::{Project, git};
use fyrr_core::clock::now;
use fyrr_core::exit;
use fyrr_core::limits::digest;
use rusqlite::{Connection, ErrorCode, OptionalExtension, TransactionBehavior, params};
use std::collections::HashSet;
use std::env;
use std::ffi::OsStr;
use std::fmt::{self, Write};
use std::fs::{self, File};
use std::io::{self, ErrorKind, IsTerminal, Read};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, ExitCode, ExitStatus};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::thread;
use std::time::Duration;

const LIFETIME: i64 = 24 * 60 * 60;
const LISTED: usize = 20;
const STORE: &str = "checks.sqlite";
/// Changed files beyond this are too slow to read twice around every check.
const MAX_CHANGED_BYTES: u64 = 256 << 20;
/// Paths and contents of the files of one failed attempt.
const MAX_ATTEMPT_BYTES: u64 = 1 << 20;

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
    /// Keep the changed files of a failed check until its next result.
    // Hidden until fyrr learns from them and `fyrr init` asks.
    #[arg(long, hide = true, value_name = "on|off", value_parser = switch, conflicts_with = "name")]
    learn: Option<bool>,
    /// Program and arguments to approve. No shell reads them.
    #[arg(last = true, requires = "approve")]
    command: Vec<String>,
}

fn name(value: &str) -> Result<String, &'static str> {
    // Names reach a terminal. This refuses whatever Rust would escape there.
    if value.trim().is_empty() || value.len() > 200 || !value.escape_debug().eq(value.chars()) {
        return Err(
            "use 1 to 200 bytes, not only spaces, without quotes, backslashes or control characters",
        );
    }
    Ok(value.to_owned())
}

fn switch(value: &str) -> Result<bool, &'static str> {
    match value {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err("use on or off"),
    }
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
    /// Whether files differed from the commit. None, as then are the branch and
    /// the commit, unless Git reported the same before and after the command.
    pub dirty: Option<bool>,
    /// Whether Git reports the same commit and changes in the reading worktree.
    /// None if either side is unknown. Files
    /// can still differ where Git reports nothing, as in a sparse checkout.
    pub same_state: Option<bool>,
}

fn failed(reason: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(reason.into())
}

fn open(project: &Project) -> rusqlite::Result<Connection> {
    let path = project.shared.join(STORE);
    memory::create(&path).map_err(failed)?;
    if !memory::is_private(&path) {
        return Err(failed(format!(
            "{path:?} must be a file that only you can access, not a link"
        )));
    }
    let mut db = memory::connect(&path)?;
    // Wait up to 30 s for other checks, or until the user interrupts.
    db.busy_handler(Some(|tries| {
        thread::sleep(Duration::from_millis(25));
        tries < 1200 && !INTERRUPTED.load(Ordering::Relaxed)
    }))?;
    prepare(&db)?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS repository (owner TEXT NOT NULL) STRICT;
         CREATE TABLE IF NOT EXISTS approved (name TEXT PRIMARY KEY, argv TEXT NOT NULL) STRICT;
         CREATE TABLE IF NOT EXISTS results (
             id TEXT PRIMARY KEY, name TEXT NOT NULL, command TEXT NOT NULL,
             started INTEGER NOT NULL, ended INTEGER, code INTEGER, signal INTEGER,
             worktree TEXT NOT NULL, branch TEXT, revision TEXT, dirty INTEGER, state TEXT
         ) STRICT;
         CREATE TABLE IF NOT EXISTS learning (
             id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL, switches INTEGER NOT NULL
         ) STRICT;
         CREATE TABLE IF NOT EXISTS attempts (
             result TEXT NOT NULL REFERENCES results ON DELETE CASCADE,
             path TEXT NOT NULL, content BLOB, PRIMARY KEY (result, path)
         ) STRICT;",
    )?;
    // Look before writing. Every write waits for the others, and a result must get through.
    let stored = || {
        db.query_row("SELECT owner FROM repository", [], |row| row.get(0))
            .optional()
    };
    let owner = Some(memory::owner(project, "local"));
    if stored()?.is_none() {
        db.execute(
            "INSERT INTO repository SELECT ? WHERE NOT EXISTS (SELECT 1 FROM repository)",
            [&owner],
        )?;
    }
    // A file copied from another repository must not bring its approvals along.
    if stored()? != owner {
        return Err(failed(format!("{path:?} belongs to another repository")));
    }
    Ok(db)
}

/// Makes a deletion remove the contents from the file too. Otherwise they stay
/// in free pages, or in the main file while a reader holds up the WAL.
fn prepare(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch("PRAGMA secure_delete=ON; PRAGMA foreign_keys=ON")?;
    let mode: String = db.query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))?;
    if mode != "delete" {
        return Err(failed("another program uses it in WAL mode"));
    }
    Ok(())
}

/// Deletes results after 24 hours, together with the files of a failed attempt.
/// Also deletes what an interrupted `--learn off` left.
fn expire(db: &Connection) -> rusqlite::Result<()> {
    let limit = now().timestamp() - LIFETIME;
    for old in [
        &format!("results WHERE coalesce(ended, started) <= {limit}"),
        "attempts WHERE NOT EXISTS (SELECT 1 FROM learning WHERE enabled)",
    ] {
        let found = format!("SELECT EXISTS (SELECT 1 FROM {old})");
        if db.query_row(&found, [], |row| row.get(0))? {
            db.execute(&format!("DELETE FROM {old}"), [])?;
        }
    }
    Ok(())
}

/// Opens the store without creating it. Does not wait if another check uses it.
fn existing(project: &Project) -> rusqlite::Result<Option<Connection>> {
    let path = project.shared.join(STORE);
    if !path.try_exists().map_err(failed)? {
        return Ok(None);
    }
    if !memory::is_private(&path) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let db = memory::connect(&path)?;
    db.busy_timeout(Duration::ZERO)?;
    prepare(&db)?;
    Ok(Some(db))
}

/// Runs with every command that opens the project, as nobody may run another
/// check. A failure must not stop the command, and the next one tries again.
pub(crate) fn expire_unasked(project: &Project) -> rusqlite::Result<()> {
    existing(project)?.map_or(Ok(()), |db| expire(&db))
}

pub(crate) fn is_learning(project: &Project) -> rusqlite::Result<bool> {
    existing(project)?.map_or(Ok(false), |db| Ok(consent(&db)?.is_some()))
}

/// Also deletes failed attempts here with a file that Git no longer tracks or
/// now ignores.
fn prune(project: &Project, db: &Connection) -> rusqlite::Result<()> {
    expire(db)?;
    let here = "result IN (SELECT id FROM results WHERE worktree = ?)";
    let paths = db
        .prepare(&format!(
            "SELECT path FROM attempts WHERE content IS NOT NULL AND {here}"
        ))?
        .query_map([project.root.to_str()], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    if !tracked(project, &paths) {
        db.execute(
            &format!("DELETE FROM attempts WHERE {here}"),
            [project.root.to_str()],
        )?;
    }
    Ok(())
}

/// The number of the switch that turned learning on, or None while it is off.
fn consent(db: &Connection) -> rusqlite::Result<Option<i64>> {
    db.query_row("SELECT switches FROM learning WHERE enabled", [], |row| {
        row.get(0)
    })
    .optional()
}

/// Keeps what a failed check ran on, if learning stayed on since it started.
/// The commit has every other file.
fn keep(
    project: &Project,
    db: &mut Connection,
    started_with: i64,
    result: &str,
    changed: &Changed,
) -> rusqlite::Result<()> {
    let present = changed.iter().filter(|(_, content)| content.is_some());
    if !tracked(project, &present.map(|(path, _)| path).collect::<Vec<_>>()) {
        return Ok(());
    }
    db.busy_timeout(Duration::from_secs(1))?;
    let attempt = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if consent(&attempt)? != Some(started_with) {
        return Ok(());
    }
    for (path, content) in changed {
        attempt.execute(
            "INSERT INTO attempts VALUES (?, ?, ?)",
            params![result, path, content],
        )?;
    }
    attempt.commit()
}

/// Deletes the files of the last failed attempt of this check here.
fn forget(project: &Project, db: &Connection, name: &str) -> rusqlite::Result<usize> {
    db.execute(
        "DELETE FROM attempts WHERE result IN
             (SELECT id FROM results WHERE name = ? AND worktree = ?)",
        params![name, project.root.to_str()],
    )
}

/// Whether Git tracks all these files and ignores none of them.
fn tracked<T: AsRef<str>>(project: &Project, paths: &[T]) -> bool {
    let list = |options: &[&str]| {
        let mut args = vec!["--literal-pathspecs", "ls-files", "-z"];
        args.extend(options);
        args.push("--");
        args.extend(paths.iter().map(AsRef::as_ref));
        git(&env::home_dir().unwrap_or_default(), &project.root, &args)
    };
    paths.is_empty()
        || list(&["--cached", "--ignored", "--exclude-standard"]).is_ok_and(|all| all.is_empty())
            && list(&["--cached"]).is_ok_and(|all| {
                let all: HashSet<&[u8]> = all.split(|b| *b == 0).collect();
                paths
                    .iter()
                    .all(|path| all.contains(path.as_ref().as_bytes()))
            })
}

fn outcome(ended: Option<i64>, code: Option<i32>, signal: Option<i32>) -> Outcome {
    match (ended, code, signal) {
        (Some(_), Some(0), _) => Outcome::Passed,
        (Some(_), Some(code), _) => Outcome::Failed(code),
        (Some(_), None, Some(signal)) => Outcome::Killed(signal),
        _ => Outcome::NoResult,
    }
}

/// The results of the last 24 hours in every worktree of the repository,
/// latest start first. A started check without an end has no result.
pub fn recent(project: &Project) -> rusqlite::Result<Vec<Confirmed>> {
    let db = open(project)?;
    prune(project, &db)?;
    let results = db
        .prepare(
            "SELECT name, command, argv, started, ended, code, signal, worktree, branch,
                    revision, dirty, state
             FROM results LEFT JOIN approved USING (name) ORDER BY started DESC, results.rowid DESC",
        )?
        .query_map([], |row| {
            let command: String = row.get("command")?;
            let argv: Option<String> = row.get("argv")?;
            let ended: Option<i64> = row.get("ended")?;
            let result = Confirmed {
                name: row.get("name")?,
                approved: argv.is_some_and(|argv| digest(argv.as_bytes()) == command),
                outcome: outcome(ended, row.get("code")?, row.get("signal")?),
                started: row.get("started")?,
                ended,
                worktree: row.get("worktree")?,
                branch: row.get("branch")?,
                revision: row.get("revision")?,
                dirty: row.get("dirty")?,
                same_state: None,
            };
            Ok((result, row.get("state")?))
        })?
        .collect::<rusqlite::Result<Vec<(Confirmed, Option<String>)>>>()?;
    // Git may report something else after a wait for the store.
    let current = look(project, false).ok().map(|look| look.state);
    Ok(results
        .into_iter()
        .map(|(result, state)| Confirmed {
            same_state: state.zip(current.as_ref()).map(|(a, b)| a == *b),
            ..result
        })
        .collect())
}

/// Each changed file that Git does not call untracked, with its contents unless
/// it is gone.
type Changed = Vec<(String, Option<Vec<u8>>)>;

/// What Git reports about a worktree.
#[derive(PartialEq)]
struct Look {
    branch: Option<String>,
    revision: Option<String>,
    dirty: bool,
    /// A digest of the commit, the changes and the contents of changed files.
    state: String,
    changed: Option<Changed>,
}

/// Fails if Git reports something else once the changed files are read. Their
/// contents are part of the result only with `learning`.
fn look(project: &Project, learning: bool) -> io::Result<Look> {
    let report = || {
        git(
            &env::home_dir().unwrap_or_default(),
            &project.root,
            &[
                "-c",
                "core.fsmonitor=false",
                "status",
                "--porcelain=v2",
                "--branch",
                "--no-ahead-behind",
                "-z",
                "--untracked-files=all",
                "--no-renames",
                "--ignore-submodules=none",
            ],
        )
    };
    let status = report()?;
    let entries = || status.split(|b| *b == 0).filter(|entry| !entry.is_empty());
    let header = |key: &str| {
        let value = entries().find_map(|entry| entry.strip_prefix(key.as_bytes()))?;
        String::from_utf8(value.to_vec()).ok()
    };
    let state = state(project, entries())?;
    let changed = learning.then(|| changed(project, entries())).flatten();
    if report()? != status {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(Look {
        branch: header("# branch.head ")
            .filter(|branch| branch != "(detached)")
            .map(|branch| format!("refs/heads/{branch}")),
        revision: header("# branch.oid ").filter(|id| id != "(initial)"),
        dirty: entries().any(|entry| entry[0] != b'#'),
        state,
        changed,
    })
}

fn state<'a>(project: &Project, entries: impl Iterator<Item = &'a [u8]>) -> io::Result<String> {
    let bad = ErrorKind::InvalidData;
    let (mut state, mut left) = (Vec::new(), MAX_CHANGED_BYTES);
    for entry in entries {
        // The path is the last field and can contain spaces.
        let fields = match entry[0] {
            b'#' if entry.starts_with(b"# branch.oid ") => 0,
            b'#' => continue,
            b'?' => 2,
            b'1' => 9,
            b'u' => 11,
            _ => return Err(bad.into()),
        };
        state.extend_from_slice(entry);
        state.push(0);
        if fields == 0 {
            continue;
        }
        let path = entry.splitn(fields, |b| *b == b' ').last().ok_or(bad)?;
        let file = project.root.join(OsStr::from_bytes(path));
        // Git reports a deleted file, a submodule or a nested repository without contents.
        let data = match file.symlink_metadata() {
            Ok(meta) if meta.is_symlink() => fs::read_link(&file)?.into_os_string().into_vec(),
            Ok(meta) if meta.is_file() => {
                // It may be a link or a pipe by now.
                let file = File::options()
                    .read(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .open(&file)?;
                let meta = file.metadata()?;
                if !meta.is_file() {
                    return Err(bad.into());
                }
                left = left.checked_sub(meta.len()).ok_or(bad)?;
                let mut data = Vec::new();
                file.take(meta.len()).read_to_end(&mut data)?;
                data
            }
            _ => continue,
        };
        state.extend_from_slice(digest(&data).as_bytes());
    }
    Ok(digest(&state))
}

/// The changed files as a failed check needs them. None if fyrr must not keep
/// one of them. Git decides what a file is, and no link is followed.
fn changed<'a>(project: &Project, entries: impl Iterator<Item = &'a [u8]>) -> Option<Changed> {
    let root = memory::directory(&project.root)?;
    let (mut changed, mut room) = (Vec::new(), MAX_ATTEMPT_BYTES);
    for entry in entries {
        // The modes in the commit, in the index and last in the worktree.
        let (fields, modes) = match entry[0] {
            b'1' => (9, 3..6),
            b'u' => (11, 3..7),
            _ => continue,
        };
        let entry = str::from_utf8(entry).ok()?;
        let fields: Vec<&str> = entry.splitn(fields, ' ').collect();
        let (path, modes) = (*fields.last()?, fields.get(modes)?);
        if !modes
            .iter()
            .all(|mode| ["000000", "100644", "100755"].contains(mode))
        {
            return None;
        }
        room = room.checked_sub(path.len() as u64)?;
        let content = if *modes.last()? == "000000" {
            // Something is there after all, perhaps behind a link.
            if project.root.join(path).symlink_metadata().is_ok() {
                return None;
            }
            None
        } else {
            Some(memory::read(&root, path, &mut room)?)
        };
        changed.push((path.to_owned(), content));
    }
    Some(changed)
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
    let store = project.shared.join(STORE);
    if memory::is_private(&store)
        && let Err(e) = crate::project::writable(&store)
    {
        return fail(exit::CONFIG, e);
    }
    match &args.name {
        _ if args.learn.is_some() => learn(&project, args.learn == Some(true)),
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
        text.push_str(".\n  ");
        if let Some(dirty) = result.dirty {
            let _ = write!(
                text,
                "{branch} at {}{}, ",
                result.revision.as_deref().unwrap_or("no commit"),
                if dirty {
                    " with uncommitted changes"
                } else {
                    ""
                }
            );
        }
        let _ = write!(
            text,
            "{:?}\n  {}\n",
            result.worktree,
            match result.same_state {
                Some(true) => "Git reports the same commit and changes in this worktree.",
                Some(false) => "Git reports another commit or other changes in this worktree.",
                None =>
                    "The commit, branch or files changed during the check or cannot be compared.",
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
    if argv.first().is_none_or(|program| program.trim().is_empty()) {
        return Ok(fail(exit::USAGE, "name the program to approve"));
    }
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

/// Turning learning off deletes what it kept.
#[allow(clippy::print_stderr)]
fn learn(project: &Project, on: bool) -> rusqlite::Result<ExitCode> {
    if on && !can_replay() {
        return Ok(fail(
            exit::UNAVAILABLE,
            "learning is not available here. It needs Linux and a working `bwrap` 0.11 or newer, \
             which Ubuntu 24.04 does not have",
        ));
    }
    let db = open(project)?;
    let vacuum: i64 = db.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if on && vacuum == 0 {
        // SQLite does not journal a free page it writes to, so storing that fails or is
        // interrupted would leave contents there. This way there are no free pages.
        db.execute_batch("PRAGMA auto_vacuum=FULL; VACUUM")?;
    }
    db.execute(
        "INSERT INTO learning VALUES (1, ?, 1)
         ON CONFLICT DO UPDATE SET enabled = excluded.enabled, switches = switches + 1",
        [on],
    )?;
    if !on {
        // On its own, so that learning is off even if this is interrupted.
        db.execute("DELETE FROM attempts", [])?;
    }
    eprintln!(
        "{}",
        if on {
            "Learning is on in every worktree of this repository.\n\
             When an approved check fails, fyrr now keeps the full contents of your changed files\n\
             that Git tracks, up to 1 MiB, in its private state on this computer. That includes a\n\
             password or key inside them. The next result of that check deletes the contents, and\n\
             so does `fyrr check --learn off`. After 24 hours the next `fyrr init`, `check`, `mcp`,\n\
             `remember` or `recall` in this repository does. Until somebody runs one of these, they\n\
             stay on the disk. Deleting overwrites them in the database, but not in its short-lived\n\
             journal file, nor in snapshots or backups of the disk. fyrr does not create lessons\n\
             from them yet."
        } else {
            "Learning is off. Everything it kept is deleted."
        }
    );
    Ok(ExitCode::SUCCESS)
}

/// Whether a command can run on a copy of the worktree that it cannot leave.
fn can_replay() -> bool {
    let options = "--ro-bind / / --overlay-src /usr --tmp-overlay /usr --unshare-all true";
    cfg!(target_os = "linux")
        && Command::new("bwrap")
            .args(options.split(' '))
            .output()
            .is_ok_and(|out| out.status.success())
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
    let id = crate::random_hex_16().map_err(failed)?;
    prune(project, &db)?;
    let consent = consent(&db)?;
    // Nobody may be left to report a kill. Only a later end makes this a result.
    db.execute(
        "INSERT INTO results (id, name, command, started, worktree) VALUES (?, ?, ?, ?, ?)",
        params![
            id,
            name,
            digest(argv.as_bytes()),
            now().timestamp(),
            project.root.to_str()
        ],
    )?;
    drop(db);
    let argv: Vec<String> = serde_json::from_str(&argv).unwrap_or_default();
    // No wait may come between this look and the start.
    let before = look(project, consent.is_some()).ok();
    let started = now().timestamp();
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
    let ended = now().timestamp();
    // A test runner that is told to stop often exits as if a test had failed.
    // A later interrupt only ends the wait for the store.
    let interrupted = INTERRUPTED.swap(false, Ordering::Relaxed);
    let code = status.code().filter(|_| !interrupted);
    // The commit and branch count only if nothing changed around the command.
    let ran_on = before
        .filter(|before| look(project, consent.is_some()).is_ok_and(|after| after == *before));
    let outcome = outcome(Some(ended), code, status.signal());
    let saved = open(project).and_then(|mut db| {
        // No trouble with the files of an attempt may cost the result.
        if outcome != Outcome::NoResult
            && let Err(e) = forget(project, &db, name)
        {
            if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) {
                return Err(e);
            }
            let _ = fail(
                exit::FAILURE,
                format_args!("the files kept from the last failure were not deleted: {e}"),
            );
        }
        let saved = db.execute(
            "UPDATE results SET started = ?, ended = ?, code = ?, signal = ?,
                 branch = ?, revision = ?, dirty = ?, state = ? WHERE id = ?",
            params![
                started,
                ended,
                code,
                status.signal(),
                ran_on.as_ref().and_then(|look| look.branch.as_ref()),
                ran_on.as_ref().and_then(|look| look.revision.as_ref()),
                ran_on.as_ref().map(|look| look.dirty),
                ran_on.as_ref().map(|look| &look.state),
                id
            ],
        )?;
        if matches!(outcome, Outcome::Failed(_))
            && let Some(changed) = ran_on.and_then(|look| look.changed)
            && let Some(consent) = consent
        {
            let _ = keep(project, &mut db, consent, &id, &changed);
        }
        Ok(saved)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_ended_check_has_a_result() {
        for (code, signal, ended) in [
            (Some(0), None, Outcome::Passed),
            (Some(3), None, Outcome::Failed(3)),
            (None, Some(9), Outcome::Killed(9)),
            (None, None, Outcome::NoResult),
        ] {
            assert_eq!(outcome(Some(1), code, signal), ended);
            assert_eq!(outcome(None, code, signal), Outcome::NoResult);
        }
    }
}

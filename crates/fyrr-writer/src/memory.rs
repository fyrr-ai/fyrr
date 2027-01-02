//! Private findings shared across the user's initialized worktrees of one repository.
mod evidence;
mod mcp;
pub use mcp::serve;

use crate::code::{Lost, supported};
use crate::project::Project;
use evidence::Search;
use fyrr_core::clock::now;
use fyrr_core::limits::{Json, digest, digest_json, json_len};
use fyrr_reader::cli::handoff::{Edit, Finding, valid_id};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs::File;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::{Duration, Instant};

const LIFETIME: i64 = 24 * 60 * 60;
/// Add other findings only while the reply with its newline fits. The requested
/// finding is returned whole even if it alone is larger.
const MAX_GROUP: usize = 8 * 1024;

/// Only the full binary resolves a local project. Neither the worktree nor the
/// worker request supplies an actor, state path or access token.
pub fn open_local() -> Option<impl FnOnce(Value) -> Value> {
    let project = crate::project::open().ok()?;
    Some(move |request| handle(&project, "local", request))
}

#[derive(Deserialize, Serialize)]
struct Record {
    note: Finding,
    hashes: Vec<String>,
    // Keep the original provenance across corrections and worktree removal.
    worktree_id: String,
    branch: Option<String>,
    revision: String,
}

impl Record {
    /// Each citation with its content hash, regardless of order.
    fn evidence(&self) -> Option<BTreeSet<(&str, &str)>> {
        let refs = &self.note.evidence_refs;
        (!refs.is_empty() && refs.len() == self.hashes.len()).then(|| {
            let hashes = self.hashes.iter().map(String::as_str);
            refs.iter().map(String::as_str).zip(hashes).collect()
        })
    }

    /// Where the finding was first saved, from the record alone. A lookup of
    /// that worktree would delay the reply after its last permission check.
    fn origin(&self, project: &Project) -> Value {
        let branch = self.branch.as_deref().map(|name| {
            // Git allows C1 terminal controls in branch names.
            let name = name.strip_prefix("refs/heads/").unwrap_or(name);
            name.replace(char::is_control, " ")
        });
        json!({
            "this_worktree":self.worktree_id == project.worktree_id,
            "branch":branch,"commit":self.revision
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: Value,
    argv: Vec<String>,
    body: Value,
}

enum Action {
    Remember(Finding),
    /// One page in ID order without text, or the findings saved last with their
    /// text. Only [`serve`] asks for the newest.
    List {
        newest: bool,
    },
    Recall,
    SameEvidence,
    Inspect,
    Replace(i64, Edit),
    Withdraw(i64),
}

fn parse(request: Value) -> Option<(Option<String>, Action)> {
    let Request { id, argv, body } = serde_json::from_value(request).ok()?;
    let id = match id {
        Value::Null => None,
        Value::String(id) if valid_id(&id) => Some(id),
        _ => return None,
    };
    let valid = |s: &str| !s.trim().is_empty() && !s.contains('\0');
    let version = |s: &str| s.parse::<i64>().ok().filter(|v| (1..i64::MAX).contains(v));
    let action = match argv
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["remember"] => {
            let note: Finding = serde_json::from_value(body).ok()?;
            if !valid(&note.text)
                || !valid(&note.reason)
                || note.evidence_refs.is_empty()
                || !note.evidence_refs.iter().all(|s| valid(s))
            {
                return None;
            }
            Action::Remember(note)
        }
        ["list"] if body.is_null() => Action::List { newest: false },
        ["newest"] if body.is_null() && id.is_none() => Action::List { newest: true },
        _ if id.is_none() => return None,
        ["inspect"] if body.is_null() => Action::Inspect,
        ["recall"] if body.is_null() => Action::Recall,
        ["recall", "--same-evidence"] if body.is_null() => Action::SameEvidence,
        ["withdraw", v] if body.is_null() => Action::Withdraw(version(v)?),
        ["replace", v] => {
            let edit: Edit = serde_json::from_value(body).ok()?;
            if !valid(&edit.text) || !valid(&edit.reason) {
                return None;
            }
            Action::Replace(version(v)?, edit)
        }
        _ => return None,
    };
    Some((id, action))
}

/// The service supplies the initialized project for the current directory.
/// A local actor must run as the user whose access is checked on disk.
pub fn handle(project: &Project, actor: &str, request: Value) -> Value {
    let Some((id, action)) = parse(request) else {
        return json!({"error":"invalid_request"});
    };
    if actor.is_empty()
        || project.revision.is_none()
        || !project
            .shared
            .symlink_metadata()
            .is_ok_and(|m| fyrr_storage::is_private_directory(&m))
    {
        return withheld();
    }
    let id = match action {
        Action::List { .. } => Some(id.unwrap_or_default()),
        Action::Remember(_) if id.is_none() => crate::random_hex_16().ok(),
        _ => id,
    };
    let Some(id) = id else {
        return json!({"error":"unavailable"});
    };
    let path = project.shared.join("memory.sqlite");
    let guard = project.shared.join("memory.guard");
    if matches!(action, Action::List { .. })
        && [&path, &guard].iter().all(|p| {
            p.symlink_metadata()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        })
    {
        return json!({"findings":[]});
    }
    // Never reconstruct the guard from a restored payload database. Only
    // open brand new files here, as closing a second descriptor on an open
    // database can release SQLite's process-wide locks.
    if matches!(action, Action::Remember(_)) && matches!(path.try_exists(), Ok(false)) {
        for file in [&guard, &path] {
            if create(file).is_err() {
                return json!({"error":"unavailable"});
            }
        }
    }
    if ![&path, &guard].into_iter().all(|file| is_private(file)) {
        return withheld();
    }
    run(&path, &guard, project, actor, &id, action)
        .unwrap_or_else(|_| json!({"error":"unavailable"}))
}

fn withheld() -> Value {
    json!({"error":"withheld"})
}

/// Creates a missing state file for this user only.
pub(crate) fn create(file: &Path) -> std::io::Result<()> {
    match File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(file)
    {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => Err(e),
        _ => Ok(()),
    }
}

/// Whether a state file is this user's alone, and not a link.
pub(crate) fn is_private(file: &Path) -> bool {
    file.symlink_metadata().is_ok_and(|meta| {
        meta.is_file()
            && meta.nlink() == 1
            && meta.mode() & 0o077 == 0
            && meta.uid() == rustix::process::geteuid().as_raw()
    })
}

/// Binds stored rows to the repository, so that a copied file grants nothing.
pub(crate) fn owner(project: &Project, actor: &str) -> String {
    digest_json(&(&project.shared, actor), Json::Compact)
}

pub(crate) fn connect(path: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
}

fn open(path: &Path, guard: &Path) -> rusqlite::Result<Connection> {
    let db = connect(path)?;
    db.execute(
        "ATTACH DATABASE ? AS guard",
        [guard.to_str().ok_or(rusqlite::Error::InvalidQuery)?],
    )?;
    // SQLite's multi-file commit uses a super-journal. WAL would commit
    // each database independently, so refuse it on either side.
    for pragma in ["PRAGMA main.journal_mode", "PRAGMA guard.journal_mode"] {
        if db.query_row(pragma, [], |row| row.get::<_, String>(0))? != "delete" {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    db.execute_batch(
        "PRAGMA secure_delete=ON; PRAGMA main.synchronous=FULL; PRAGMA guard.synchronous=FULL;",
    )?;
    Ok(db)
}

fn current_project(project: &Project) -> Option<Project> {
    let same = |current: &Project| {
        current.branch == project.branch && current.revision == project.revision
    };
    current_worktree(project).filter(same)
}

/// The project here now, if it is still the same worktree of the same repository.
fn current_worktree(project: &Project) -> Option<Project> {
    let current = crate::project::open().ok()?;
    (current.worktree_id == project.worktree_id && current.shared == project.shared)
        .then_some(current)
}

fn run(
    path: &Path,
    guard: &Path,
    project: &Project,
    actor: &str,
    id: &str,
    action: Action,
) -> rusqlite::Result<Value> {
    let mut db = open(path, guard)?;
    let actor = owner(project, actor);
    answer(&mut db, &action, |db| match current_project(project) {
        Some(project) => decide(db, &project, &actor, id, &action),
        None => Ok(withheld()),
    })
}

/// Why a decision ended without a reply.
#[derive(Debug)]
enum Stop {
    /// An edit raced the proof. Reauthorize the new version from scratch.
    Changed,
    /// These IDs passed their deadlines and are not retired yet.
    Expired(Vec<(String, i64)>),
    Db(rusqlite::Error),
}

impl From<rusqlite::Error> for Stop {
    fn from(e: rusqlite::Error) -> Self {
        Self::Db(e)
    }
}

impl Stop {
    /// Only a busy database leaves the retirement to the next attempt.
    fn retiring(e: rusqlite::Error, rows: Vec<(String, i64)>) -> Self {
        if busy(&e) {
            Self::Expired(rows)
        } else {
            Self::Db(e)
        }
    }
}

fn busy(e: &rusqlite::Error) -> bool {
    e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
}

fn answer(
    db: &mut Connection,
    action: &Action,
    mut attempt: impl FnMut(&mut Connection) -> Result<Value, Stop>,
) -> rusqlite::Result<Value> {
    // Never let SQLite wait with a successful permission check in hand.
    // On contention discard the entire decision, including the Git binding.
    db.busy_timeout(Duration::ZERO)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut expired = Vec::new();
    loop {
        // Keep to what the clock said, even if it has moved back since.
        let reply = match retire(db, &expired) {
            Err(e) => Err(Stop::Db(e)),
            Ok(())
                if expired.is_empty()
                    || matches!(action, Action::List { .. } | Action::SameEvidence) =>
            {
                expired.clear();
                attempt(db)
            }
            Ok(()) => Ok(withheld()),
        };
        match reply {
            Ok(reply) => return Ok(reply),
            Err(Stop::Expired(rows)) => expired = rows,
            Err(Stop::Changed) if Instant::now() < deadline => {}
            Err(Stop::Changed) => return Ok(withheld()),
            Err(Stop::Db(e)) if busy(&e) && Instant::now() < deadline => {
                // Wait without a proof, then start over outside the lock.
                db.busy_timeout(deadline.saturating_duration_since(Instant::now()))?;
                db.transaction_with_behavior(TransactionBehavior::Immediate)?
                    .rollback()?;
                db.busy_timeout(Duration::ZERO)?;
            }
            Err(Stop::Db(e)) => return Err(e),
        }
    }
}

type Head = (String, i64, i64, Option<String>);

fn head(db: &Connection, id: &str) -> rusqlite::Result<Option<Head>> {
    db.query_row(
        "SELECT actor, version, expires, checksum FROM guard.heads WHERE id=?",
        [id],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        },
    )
    .optional()
}

fn record(db: &Connection, id: &str, checksum: &str) -> rusqlite::Result<Option<Record>> {
    let Some(record) = db
        .query_row("SELECT record FROM main.findings WHERE id=?", [id], |r| {
            r.get::<_, String>(0)
        })
        .optional()?
    else {
        return Ok(None);
    };
    if digest(record.as_bytes()) != checksum {
        return Ok(None);
    }
    Ok(serde_json::from_str(&record).ok())
}

/// Whether every citation still has its recorded hash, and which declarations have
/// moved to another file since. Otherwise the reply to the owner, which gives a reason
/// only if all cited whole files are unchanged.
fn unchanged(
    project: &Project,
    refs: &[String],
    hashes: &[String],
    saved_at: &BTreeSet<&str>,
    search: &mut Search,
) -> Result<Vec<Value>, Value> {
    let mut places = refs.to_vec();
    let mut searched = false;
    loop {
        let found = evidence::revisions(&project.root, &places)
            .filter(|found| found.len() == hashes.len())
            .ok_or_else(withheld)?;
        let mut lost = Vec::new();
        for (at, (hash, found)) in hashes.iter().zip(found).enumerate() {
            match found {
                Ok(found) if found == *hash => {}
                _ if !refs[at].contains(':') => return Err(withheld()),
                Ok(_) => lost.push((at, Lost::Changed)),
                Err(why) => lost.push((at, why)),
            }
        }
        if lost.is_empty() {
            let moved = refs.iter().zip(&places).filter(|(from, to)| from != to);
            return Ok(moved
                .map(|(from, to)| json!({"from":from,"to":to}))
                .collect());
        }
        if !searched
            && lost
                .iter()
                .all(|(_, why)| matches!(why, Lost::NoFile | Lost::Removed))
        {
            lost.retain_mut(|(at, why)| {
                match search.find(project, &refs[*at], &hashes[*at], saved_at) {
                    Ok(place) => places[*at] = place,
                    Err(Lost::Removed) => return true,
                    Err(other) => *why = other,
                }
                places[*at] == refs[*at]
            });
        }
        if let Some(why) = lost.iter().map(|(_, why)| why).min() {
            return Err(json!({"error":"withheld","declaration":why}));
        }
        // The search took time. Check every citation again, now at the new places.
        searched = true;
    }
}

fn decide(
    db: &mut Connection,
    project: &Project,
    actor: &str,
    id: &str,
    action: &Action,
) -> Result<Value, Stop> {
    if let Action::List { newest } = action {
        return list(db, project, actor, id, *newest);
    }
    if matches!(action, Action::SameEvidence) {
        return same_evidence(db, project, actor, id);
    }
    // All statements are finished before touching a citation. Owners can
    // withdraw without reading any citation or even loading the payload.
    let withdraw = matches!(action, Action::Withdraw(_));
    let observed = if withdraw {
        None
    } else if db.table_exists(Some("guard"), "heads")? {
        head(db, id)?
    } else if db.table_exists(Some("main"), "findings")? {
        return Ok(withheld());
    } else {
        None
    };
    if let Some((owner, _, expires, Some(_))) = &observed
        && owner == actor
        && now().timestamp() >= *expires
    {
        return Err(Stop::Expired(vec![(id.to_owned(), *expires)]));
    }
    let checked = match (&observed, action) {
        // Only the extension in a citation decides this, before any file is read.
        (None, Action::Remember(note))
            if note.evidence_refs.iter().any(|cited| {
                cited
                    .split_once(':')
                    .is_some_and(|(path, _)| !supported(path))
            }) =>
        {
            Err(json!({"error":"withheld","declaration":"unsupported_language"}))
        }
        (None, Action::Remember(note)) => evidence::revisions(&project.root, &note.evidence_refs)
            .and_then(|found| found.into_iter().collect::<Result<_, _>>().ok())
            .map(|hashes| (hashes, Vec::new()))
            .ok_or_else(withheld),
        (Some((owner, _, _, Some(checksum))), _)
            if owner == actor && db.table_exists(Some("main"), "findings")? =>
        {
            match record(db, id, checksum)? {
                Some(record) => {
                    let refs = &record.note.evidence_refs;
                    let mut search = Search::new();
                    search.batch(refs.iter());
                    let saved_at = BTreeSet::from([&*record.revision]);
                    unchanged(project, refs, &record.hashes, &saved_at, &mut search)
                        .map(|moved| (record.hashes, moved))
                }
                None => Err(withheld()),
            }
        }
        _ => Err(withheld()),
    };
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // The guard owns the version, lifetime and retirement state. A restored
    // database can supply only the bytes of the exact current version.
    if !tx.table_exists(Some("guard"), "heads")? && tx.table_exists(Some("main"), "findings")? {
        return Ok(withheld());
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS main.findings (id TEXT PRIMARY KEY, record TEXT NOT NULL) STRICT;
         CREATE TABLE IF NOT EXISTS guard.heads (
        id TEXT PRIMARY KEY, actor TEXT NOT NULL, version INTEGER NOT NULL,
        expires INTEGER NOT NULL, checksum TEXT
    ) STRICT",
    )?;
    let stored = head(&tx, id)?;
    if !withdraw && stored != observed {
        return Err(Stop::Changed);
    }
    apply(tx, project, actor, id, action, stored, checked)
}

fn expire(tx: &rusqlite::Transaction<'_>, id: &str) -> rusqlite::Result<()> {
    // Keep the ID retired even if the wall clock subsequently moves back.
    if tx.table_exists(Some("main"), "findings")? {
        tx.execute("DELETE FROM main.findings WHERE id=?", [id])?;
    }
    tx.execute(
        "UPDATE guard.heads SET checksum=NULL, expires=0 WHERE id=?",
        [id],
    )?;
    Ok(())
}

fn apply(
    tx: rusqlite::Transaction<'_>,
    project: &Project,
    actor: &str,
    id: &str,
    action: &Action,
    stored: Option<Head>,
    checked: Result<(Vec<String>, Vec<Value>), Value>,
) -> Result<Value, Stop> {
    let Some(revision) = &project.revision else {
        return Ok(withheld());
    };
    let Some((owner, version, expires, checksum)) = stored else {
        let Action::Remember(note) = action else {
            return Ok(withheld());
        };
        let hashes = match checked {
            Ok((hashes, _)) => hashes,
            Err(reply) => return Ok(reply),
        };
        let record = Record {
            note: note.clone(),
            hashes,
            worktree_id: project.worktree_id.clone(),
            branch: project.branch.clone(),
            revision: revision.clone(),
        };
        return save(tx, id, actor, 1, now().timestamp() + LIFETIME, record);
    };
    if actor != owner {
        return Ok(withheld());
    }
    let withdrawn = || json!({"id":id,"version":version,"status":"withdrawn"});
    let Some(checksum) = checksum else {
        return Ok(match action {
            Action::Inspect if expires != 0 => withdrawn(),
            Action::Withdraw(v) if expires != 0 && *v == version => withdrawn(),
            _ => withheld(),
        });
    };
    // Use the lock in hand.
    let retired = |tx: rusqlite::Transaction<'_>| {
        expire(&tx, id)
            .and_then(|()| tx.commit())
            .map(|()| withheld())
            .map_err(|e| Stop::retiring(e, vec![(id.to_owned(), expires)]))
    };
    if now().timestamp() >= expires {
        return retired(tx);
    }
    let stale = || json!({"error":"stale_edit"});
    // An owner can stop pickup after losing access to a citation.
    if let Action::Withdraw(v) = action {
        if *v != version {
            return Ok(stale());
        }
        tx.execute("DELETE FROM main.findings WHERE id=?", [id])?;
        tx.execute("UPDATE guard.heads SET checksum=NULL WHERE id=?", [id])?;
        tx.commit()?;
        return Ok(withdrawn());
    }
    let Some(mut record) = record(&tx, id, &checksum)? else {
        return Ok(withheld());
    };
    let note = &mut record.note;
    if now().timestamp() >= expires {
        return retired(tx);
    }
    let moved = match checked {
        Ok((hashes, moved)) if hashes == record.hashes => moved,
        Ok(_) => return Ok(withheld()),
        Err(reply) => return Ok(reply),
    };
    match action {
        Action::Inspect => Ok(with_moved(finding(id, version, note), moved)),
        Action::Recall => {
            let mut reply = finding(id, version, note);
            reply["origin"] = record.origin(project);
            Ok(with_moved(reply, moved))
        }
        Action::Remember(input) if version == 1 && note == input => Ok(saved(id, version)),
        Action::Replace(v, edit) if *v == version => {
            note.text.clone_from(&edit.text);
            note.reason.clone_from(&edit.reason);
            save(tx, id, actor, version + 1, expires, record)
        }
        Action::Replace(v, edit)
            if v + 1 == version && edit.text == note.text && edit.reason == note.reason =>
        {
            Ok(saved(id, version))
        }
        _ => Ok(stale()),
    }
}

// The guard never deletes rows or replaces an existing rowid. Bound both
// ends so inserts behind the largest ID cannot extend an in-flight walk.
fn bounds(db: &Connection) -> rusqlite::Result<(String, i64)> {
    db.query_row(
        "SELECT coalesce((SELECT max(id) FROM guard.heads),''),
                coalesce((SELECT max(rowid) FROM guard.heads),0)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

// Include expired receipts with their deadlines, so the walk retires them.
fn candidates(
    db: &Connection,
    actor: &str,
    after: &str,
    upper: &(String, i64),
    newest: bool,
) -> rusqlite::Result<Vec<(String, i64)>> {
    db.prepare(if newest {
        "SELECT id, expires FROM guard.heads
                WHERE (?1='' OR rowid<(SELECT rowid FROM guard.heads WHERE id=?1))
                AND id<=?2 AND rowid<=?3 AND actor=?4 AND checksum IS NOT NULL
                ORDER BY rowid DESC LIMIT 32"
    } else {
        "SELECT id, expires FROM guard.heads
                WHERE id>? AND id<=? AND rowid<=? AND actor=? AND checksum IS NOT NULL
                ORDER BY id LIMIT 32"
    })?
    .query_map(params![after, upper.0, upper.1, actor], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?
    .collect()
}

/// The next batch of IDs in order, after retiring the already expired ones.
fn scan(
    db: &Connection,
    actor: &str,
    after: &str,
    upper: &(String, i64),
    newest: bool,
) -> Result<Vec<String>, Stop> {
    let batch = candidates(db, actor, after, upper, newest)?;
    let start = now().timestamp();
    let expired = batch.iter().filter(|(_, expires)| *expires <= start);
    let expired: Vec<_> = expired.cloned().collect();
    retire(db, &expired).map_err(|e| Stop::retiring(e, expired))?;
    Ok(batch.into_iter().map(|(id, _)| id).collect())
}

fn list(
    db: &Connection,
    project: &Project,
    actor: &str,
    after: &str,
    newest: bool,
) -> Result<Value, Stop> {
    match (
        db.table_exists(Some("guard"), "heads")?,
        db.table_exists(Some("main"), "findings")?,
    ) {
        (true, true) => {}
        (false, false) => return Ok(json!({"findings":[]})),
        _ => return Ok(withheld()),
    }
    let upper = bounds(db)?;
    let mut cursor = after.to_owned();
    let mut ids = Vec::new();
    let mut search = Search::new();
    loop {
        // Drop the SQLite read before touching any file. Only a live receipt
        // can consume a page slot or supply the caller's next cursor.
        let batch = scan(db, actor, &cursor, &upper, newest)?;
        if let Some(last) = batch.last() {
            cursor.clone_from(last);
            let rows = qualify(db, project, actor, &batch, 8 - ids.len(), &mut search)?;
            ids.extend(rows.into_iter().map(|(id, _)| id));
            if ids.len() < 8 {
                continue;
            }
        }
        let exhausted = batch.is_empty();
        // The scan may have been slow. Reopen the worktree and prove only
        // the bounded page again, then fence edits that raced those checks.
        let Some(current) = current_project(project) else {
            return Ok(withheld());
        };
        let rows = qualify(db, &current, actor, &ids, 8, &mut Search::new())?;
        ids.clear();
        let findings = finish_page(db, &current, actor, rows, newest)?;
        if exhausted || !findings.is_empty() {
            return Ok(json!({"findings":findings}));
        }
    }
}

/// The caller's unexpired findings with the same citations and contents.
struct Group {
    paths: Vec<String>,
    hashes: Vec<String>,
    /// The commits at which the findings were saved.
    saved_at: BTreeSet<String>,
    /// The requested finding comes first, then the others in ID order.
    rows: Vec<(String, Head)>,
    /// The last row does not fit in the reply.
    truncated: bool,
}

fn same_evidence(db: &Connection, project: &Project, actor: &str, id: &str) -> Result<Value, Stop> {
    let Some(group) = group(db, actor, id)? else {
        return Ok(withheld());
    };
    // The scan may have been slow. Check the worktree and files only now.
    match current_project(project) {
        Some(current) => finish_group(db, &current, actor, group),
        None => Ok(withheld()),
    }
}

/// Compare recorded evidence only, without opening any cited file.
fn group(db: &Connection, actor: &str, id: &str) -> Result<Option<Group>, Stop> {
    if !db.table_exists(Some("guard"), "heads")? || !db.table_exists(Some("main"), "findings")? {
        return Ok(None);
    }
    let upper = bounds(db)?;
    let Some((observed, requested)) = live(db, actor, id)? else {
        return Ok(None);
    };
    let Some(evidence) = requested.evidence() else {
        return Ok(None);
    };
    let (paths, hashes): (Vec<_>, Vec<_>) = evidence
        .iter()
        .map(|(path, hash)| ((*path).to_owned(), (*hash).to_owned()))
        .unzip();
    let first = vec![finding(id, observed.1, &requested.note)];
    let mut size = json_len(&together(&paths, &first, true), Json::Compact) + 1;
    let mut group = Group {
        paths,
        hashes,
        saved_at: BTreeSet::from([requested.revision.clone()]),
        rows: vec![(id.to_owned(), observed)],
        truncated: false,
    };
    let mut cursor = String::new();
    loop {
        let batch = scan(db, actor, &cursor, &upper, false)?;
        if batch.is_empty() {
            // Nothing else is left out, so the last row must also fit with
            // `false`, which is one byte longer than `true`.
            group.truncated = group.rows.len() > 1 && size >= MAX_GROUP;
            return Ok(Some(group));
        }
        for next in batch {
            cursor = next;
            if cursor == id || !valid_id(&cursor) {
                continue;
            }
            let Some((head, record)) = live(db, actor, &cursor)? else {
                continue;
            };
            if record.evidence().as_ref() != Some(&evidence) {
                continue;
            }
            size += json_len(&finding(&cursor, head.1, &record.note), Json::Compact) + 1;
            group.saved_at.insert(record.revision.clone());
            group.rows.push((cursor.clone(), head));
            // Keep this row. Only a finding that passes the final check may
            // reveal that the reply is incomplete.
            if size > MAX_GROUP {
                group.truncated = true;
                return Ok(Some(group));
            }
        }
    }
}

/// One check of the shared files covers every finding in the group.
fn finish_group(
    db: &Connection,
    project: &Project,
    actor: &str,
    group: Group,
) -> Result<Value, Stop> {
    let mut search = Search::new();
    search.batch(group.paths.iter());
    let saved_at = group.saved_at.iter().map(String::as_str).collect();
    let checked = unchanged(project, &group.paths, &group.hashes, &saved_at, &mut search);
    let count = group.rows.len();
    let mut rows = fence(db, actor, group.rows)?;
    // An edit, withdrawal or expiry raced the proof. Group them again.
    if rows.len() != count {
        return Err(Stop::Changed);
    }
    let moved = match checked {
        Ok(moved) => moved,
        Err(reply) => return Ok(reply),
    };
    if group.truncated {
        rows.pop();
    }
    let findings: Vec<_> = rows
        .iter()
        .map(|(id, head, record)| finding(id, head.1, &record.note))
        .collect();
    let reply = together(&group.paths, &findings, group.truncated);
    Ok(with_moved(reply, moved))
}

fn together(paths: &[String], findings: &[Value], truncated: bool) -> Value {
    json!({"evidence_refs":paths,"truncated":truncated,"findings":findings})
}

/// The first findings of a batch that the caller can read now, up to `max`.
fn qualify(
    db: &Connection,
    project: &Project,
    actor: &str,
    batch: &[String],
    max: usize,
    search: &mut Search,
) -> Result<Vec<(String, Head)>, Stop> {
    let mut rows = Vec::new();
    for id in batch.iter().filter(|id| valid_id(id)) {
        if let Some((head, record)) = live(db, actor, id)? {
            rows.push((id, head, record));
        }
    }
    search.batch(rows.iter().flat_map(|(_, _, r)| &r.note.evidence_refs));
    let readable = rows.into_iter().filter(|(_, _, record)| {
        let saved_at = BTreeSet::from([&*record.revision]);
        let refs = &record.note.evidence_refs;
        unchanged(project, refs, &record.hashes, &saved_at, search).is_ok()
    });
    let heads = readable.map(|(id, head, _)| (id.clone(), head));
    Ok(heads.take(max).collect())
}

/// The caller's own intact finding before its deadline. Cited files are not
/// checked here.
fn live(db: &Connection, actor: &str, id: &str) -> Result<Option<(Head, Record)>, Stop> {
    let Some(observed) = head(db, id)? else {
        return Ok(None);
    };
    let (owner, _, expires, Some(checksum)) = &observed else {
        return Ok(None);
    };
    if owner != actor {
        return Ok(None);
    }
    if now().timestamp() >= *expires {
        let expired = vec![(id.to_owned(), *expires)];
        retire(db, &expired).map_err(|e| Stop::retiring(e, expired))?;
        return Ok(None);
    }
    Ok(record(db, id, checksum)?.map(|record| (observed, record)))
}

/// Persist observed expiries in one write, outside any page or file check.
/// Edits keep the deadline, so a racing correction is retired as well.
fn retire(db: &Connection, rows: &[(String, i64)]) -> rusqlite::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let tx = db.unchecked_transaction()?;
    for (id, expires) in rows {
        if head(&tx, id)?.is_some_and(|(_, _, at, checksum)| at == *expires && checksum.is_some()) {
            expire(&tx, id)?;
        }
    }
    tx.commit()
}

fn finish_page(
    db: &Connection,
    project: &Project,
    actor: &str,
    rows: Vec<(String, Head)>,
    text: bool,
) -> Result<Vec<Value>, Stop> {
    let receipt = |(id, head, record): &(String, Head, Record)| {
        let mut receipt = if text {
            finding(id, head.1, &record.note)
        } else {
            saved(id, head.1)
        };
        receipt["origin"] = record.origin(project);
        receipt
    };
    Ok(fence(db, actor, rows)?.iter().map(receipt).collect())
}

/// Read the rows that are still current and unexpired in one transaction.
fn fence(
    db: &Connection,
    actor: &str,
    mut rows: Vec<(String, Head)>,
) -> Result<Vec<(String, Head, Record)>, Stop> {
    loop {
        let tx = db.unchecked_transaction()?;
        let mut current = Vec::new();
        for (id, observed) in rows {
            if let (owner, _, _, Some(checksum)) = &observed
                && owner == actor
                && head(&tx, &id)?.as_ref() == Some(&observed)
                && let Some(record) = record(&tx, &id, checksum)?
            {
                current.push((id, observed, record));
            }
        }
        drop(tx);
        let end = now().timestamp();
        let (live, expired): (Vec<_>, Vec<_>) =
            current.into_iter().partition(|(_, head, _)| head.2 > end);
        if expired.is_empty() {
            return Ok(live);
        }
        let expired: Vec<_> = expired
            .into_iter()
            .map(|(id, head, _)| (id, head.2))
            .collect();
        retire(db, &expired).map_err(|e| Stop::retiring(e, expired))?;
        // Retiring took time. Fence the remaining receipts once more.
        rows = live.into_iter().map(|(id, head, _)| (id, head)).collect();
    }
}

fn finding(id: &str, version: i64, note: &Finding) -> Value {
    json!({
        "id":id,"version":version,"status":"saved","text":note.text,"reason":note.reason
    })
}

/// Say where each moved declaration is now. The stored finding keeps the old place.
fn with_moved(mut reply: Value, moved: Vec<Value>) -> Value {
    if !moved.is_empty() {
        reply["moved"] = moved.into();
    }
    reply
}

fn saved(id: &str, version: i64) -> Value {
    json!({"id":id,"version":version,"status":"saved"})
}

fn save(
    tx: rusqlite::Transaction<'_>,
    id: &str,
    actor: &str,
    version: i64,
    expires: i64,
    record: Record,
) -> Result<Value, Stop> {
    let record = json!(record).to_string();
    if record.len() > 16 * 1024 {
        return Ok(json!({"error":"invalid_request"}));
    }
    tx.execute(
        "INSERT INTO guard.heads VALUES (?,?,?,?,?)
         ON CONFLICT(id) DO UPDATE SET version=excluded.version, checksum=excluded.checksum",
        params![id, actor, version, expires, digest(record.as_bytes())],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO main.findings VALUES (?,?)",
        params![id, record],
    )?;
    tx.commit()?;
    if now().timestamp() >= expires {
        return Err(Stop::Expired(vec![(id.to_owned(), expires)]));
    }
    Ok(saved(id, version))
}

#[test]
fn private_scope_and_expiry_survive_reopening() {
    use fyrr_core::clock::VirtualClock;
    use fyrr_test_support::temp::TempDir;
    use std::fs;

    let clock = VirtualClock::start(now());
    let root = TempDir::new("memory");
    let state = TempDir::new("state");
    fs::create_dir(&root).unwrap();
    fyrr_storage::private_directory(&state).unwrap();
    fs::write(root.join("file"), "text").unwrap();
    let project = Project {
        root: root.path().to_owned(),
        shared: state.path().to_owned(),
        state: state.join("tree"),
        worktree_id: "1".repeat(64),
        branch: None,
        revision: Some("a".repeat(40)),
    };
    let id = crate::random_hex_16().unwrap();
    let path = state.join("memory.sqlite");
    let guard = state.join("memory.guard");
    File::create(&path).unwrap();
    File::create(&guard).unwrap();
    let run = |actor, action| {
        let mut db = open(&path, &guard).unwrap();
        let actor = digest_json(&(&project.shared, actor), Json::Compact);
        answer(&mut db, &action, |db| {
            decide(db, &project, &actor, &id, &action)
        })
        .unwrap()
    };
    let save = || {
        Action::Remember(Finding {
            text: "private".into(),
            reason: "test".into(),
            evidence_refs: vec!["file".into()],
        })
    };
    assert_eq!(run("owner", save()), saved(&id, 1));
    let backup = fs::read(&path).unwrap();
    assert_eq!(run("other", Action::Recall), withheld());
    clock.advance(chrono::Duration::seconds(LIFETIME - 1));
    assert_eq!(run("owner", save()), saved(&id, 1));
    clock.advance(chrono::Duration::seconds(1));
    assert_eq!(run("owner", Action::Recall), withheld());
    clock.advance(chrono::Duration::seconds(-10));
    fs::write(&path, backup).unwrap();
    assert_eq!(run("owner", Action::Recall), withheld());
    assert_eq!(run("owner", save()), withheld());

    let owner = digest_json(&(&project.shared, "owner"), Json::Compact);
    let other = digest_json(&(&project.shared, "other"), Json::Compact);
    let mut db = open(&path, &guard).unwrap();
    let empty = Vec::<Value>::new();
    let qualified = |db: &Connection, actor: &str, id: &String| {
        let batch = std::slice::from_ref(id);
        let rows = qualify(db, &project, actor, batch, 1, &mut Search::new());
        rows.unwrap().pop().map(|(_, head)| head)
    };
    for action in [
        Action::Withdraw(1),
        Action::Replace(
            1,
            Edit {
                text: "corrected".into(),
                reason: "test".into(),
            },
        ),
    ] {
        let id = crate::random_hex_16().unwrap();
        assert_eq!(
            decide(&mut db, &project, &owner, &id, &save()).unwrap(),
            saved(&id, 1)
        );
        assert!(qualified(&db, &other, &id).is_none());
        let row = qualified(&db, &owner, &id).unwrap();
        let payload: String = db
            .query_row("SELECT record FROM main.findings WHERE id=?", [&id], |r| {
                r.get(0)
            })
            .unwrap();
        // Even a restored payload cannot undo an edit between proof and output.
        decide(&mut db, &project, &owner, &id, &action).unwrap();
        db.execute(
            "INSERT OR REPLACE INTO main.findings VALUES (?,?)",
            params![id, payload],
        )
        .unwrap();
        let expires = row.2;
        assert_eq!(
            finish_page(&db, &project, &owner, vec![(id.clone(), row)], false).unwrap(),
            empty
        );
        // An edit keeps the deadline. A withdrawal is already final.
        retire(&db, &[(id.clone(), expires)]).unwrap();
        let retired = head(&db, &id).unwrap().unwrap().2 == 0;
        assert_eq!(retired, matches!(action, Action::Replace(..)));
    }
    let id = crate::random_hex_16().unwrap();
    decide(&mut db, &project, &owner, &id, &save()).unwrap();
    clock.advance(chrono::Duration::seconds(5));
    let newer = crate::random_hex_16().unwrap();
    decide(&mut db, &project, &owner, &newer, &save()).unwrap();
    let rows = [&id, &newer].map(|id| {
        let row = qualified(&db, &owner, id).unwrap();
        (id.clone(), row)
    });
    clock.advance(chrono::Duration::seconds(LIFETIME - 5));
    let mut receipt = saved(&newer, 1);
    receipt["origin"] = json!({"this_worktree":true,"branch":null,"commit":project.revision});
    assert_eq!(
        finish_page(&db, &project, &owner, rows.into(), false).unwrap(),
        [receipt]
    );
    clock.advance(chrono::Duration::seconds(-10));
    assert!(qualified(&db, &owner, &id).is_none());

    // A lower ID inserted later must wait for a new walk.
    let upper = bounds(&db).unwrap();
    let late = "0".repeat(32);
    assert_eq!(
        decide(&mut db, &project, &owner, &late, &save()).unwrap(),
        saved(&late, 1)
    );
    for (upper, found) in [(upper, false), (bounds(&db).unwrap(), true)] {
        let batch = candidates(&db, &owner, "", &upper, false).unwrap();
        assert_eq!(batch.iter().any(|(id, _)| *id == late), found);
    }

    // Everything in a group passes the final check, or the reply starts over.
    fs::write(root.join("shared"), "text").unwrap();
    let cite = Action::Remember(Finding {
        text: "private".into(),
        reason: "test".into(),
        evidence_refs: vec!["shared".into()],
    });
    let [first, foreign, second] = [(); 3].map(|()| crate::random_hex_16().unwrap());
    decide(&mut db, &project, &owner, &first, &cite).unwrap();
    decide(&mut db, &project, &other, &foreign, &cite).unwrap();
    clock.advance(chrono::Duration::seconds(5));
    decide(&mut db, &project, &owner, &second, &cite).unwrap();
    let show = |db: &Connection, id: &str, race: &dyn Fn()| -> Result<Value, Stop> {
        let Some(found) = group(db, &owner, id)? else {
            return Ok(withheld());
        };
        race();
        finish_group(db, &project, &owner, found)
    };
    let shown = |rows: &[(&String, i64, &str)]| {
        let note = |(id, version, text): &(&String, i64, &str)| {
            let note = Finding {
                text: (*text).into(),
                reason: "test".into(),
                evidence_refs: Vec::new(),
            };
            finding(id, *version, &note)
        };
        let findings: Vec<_> = rows.iter().map(note).collect();
        json!({"evidence_refs":["shared"],"truncated":false,"findings":findings})
    };
    let both = shown(&[(&second, 1, "private"), (&first, 1, "private")]);
    assert_eq!(show(&db, &second, &|| ()).unwrap(), both);
    assert_eq!(show(&db, &foreign, &|| ()).unwrap(), withheld());
    let change = || fs::write(root.join("shared"), "changed").unwrap();
    assert_eq!(show(&db, &second, &change).unwrap(), withheld());
    fs::write(root.join("shared"), "text").unwrap();
    let correct = || {
        let edit = Edit {
            text: "corrected".into(),
            reason: "test".into(),
        };
        let mut db = open(&path, &guard).unwrap();
        decide(&mut db, &project, &owner, &first, &Action::Replace(1, edit)).unwrap();
    };
    assert!(matches!(show(&db, &second, &correct), Err(Stop::Changed)));
    let both = shown(&[(&second, 1, "private"), (&first, 2, "corrected")]);
    assert_eq!(show(&db, &second, &|| ()).unwrap(), both);
    // The older finding expires after the scan and stays retired.
    let lapse = || clock.advance(chrono::Duration::seconds(LIFETIME - 5));
    assert!(matches!(show(&db, &second, &lapse), Err(Stop::Changed)));
    clock.advance(chrono::Duration::seconds(-10));
    let alone = shown(&[(&second, 1, "private")]);
    assert_eq!(show(&db, &second, &|| ()).unwrap(), alone);
    assert_eq!(show(&db, &first, &|| ()).unwrap(), withheld());
    // An expiry that a busy database left behind does not withhold the rest.
    let mut stop = Some(Stop::Expired(vec![(first.clone(), 0)]));
    let reply = answer(&mut db, &Action::SameEvidence, |db| match stop.take() {
        Some(stop) => Err(stop),
        None => show(db, &second, &|| ()),
    });
    assert_eq!(reply.unwrap(), alone);
    // `true` is one byte shorter than `false`. The second finding fits only
    // once a third one makes the reply incomplete.
    fs::write(root.join("README.md"), "text").unwrap();
    let id = |n: usize| format!("{n:032x}");
    let paths = ["README.md".into()];
    let mut all = Vec::new();
    for (text, kept) in [("A".into(), 1), ("B".repeat(7935), 1), ("C".into(), 2)] {
        let note = Finding {
            text,
            reason: "test".into(),
            evidence_refs: paths.to_vec(),
        };
        let n = all.len() + 1;
        all.push(finding(&id(n), 1, &note));
        decide(&mut db, &project, &owner, &id(n), &Action::Remember(note)).unwrap();
        let reply = show(&db, &id(1), &|| ()).unwrap();
        assert_eq!(reply, together(&paths, &all[..kept], n > 1), "{n}");
    }
    let full = together(&paths, &all[..2], true);
    assert_eq!(json_len(&full, Json::Compact) + 1, MAX_GROUP);
    // The omitted finding passes the final check too.
    let withdraw = || {
        let mut db = open(&path, &guard).unwrap();
        decide(&mut db, &project, &owner, &id(3), &Action::Withdraw(1)).unwrap();
    };
    assert!(matches!(show(&db, &id(1), &withdraw), Err(Stop::Changed)));
    let reply = show(&db, &id(1), &|| ()).unwrap();
    assert_eq!(reply, together(&paths, &all[..1], true));

    // The deadline passes at a different reading of the clock each time, or
    // only the first reading sees it pass. The ID must stay retired.
    let ask = |db: &mut Connection, id: &str, action: &Action| {
        answer(db, action, |db| decide(db, &project, &owner, id, action))
    };
    let edit = Edit {
        text: "corrected".into(),
        reason: "test".into(),
    };
    for action in [Action::Recall, Action::Replace(1, edit)] {
        for (left, tick) in [(0, -1), (0, 1), (1, 1), (2, 1), (3, 1), (4, 1)] {
            let id = crate::random_hex_16().unwrap();
            let start = clock.now();
            ask(&mut db, &id, &save()).unwrap();
            clock.advance(chrono::Duration::seconds(LIFETIME - left));
            clock.tick(chrono::Duration::seconds(tick));
            let reply = ask(&mut db, &id, &action).unwrap();
            clock.tick(chrono::Duration::zero());
            let passed = tick < 0 || (clock.now() - start).num_seconds() > LIFETIME;
            clock.set(start);
            assert_eq!(reply == withheld(), passed, "{left} {tick}");
            let after = ask(&mut db, &id, &Action::Recall).unwrap();
            assert_eq!(after == withheld(), passed, "{left} {tick}");
        }
    }

    // A write still open on this connection makes COMMIT report a busy
    // database. The next attempt retires exactly what this one saw expire.
    db.execute_batch("CREATE TEMP TABLE open_write (n)")
        .unwrap();
    for (case, count) in [("list", 2), ("page", 2), ("proof", 1), ("apply", 1)] {
        let ids = [(); 2].map(|()| crate::random_hex_16().unwrap());
        for id in &ids {
            ask(&mut db, id, &save()).unwrap();
        }
        let observed = |db: &Connection, id: &String| head(db, id).unwrap().unwrap();
        let mut attempts = 0;
        answer(&mut db, &Action::List { newest: false }, |db| {
            attempts += 1;
            if attempts > 1 {
                return Ok(Value::Null);
            }
            let rows = ids.clone().map(|id| (id.clone(), observed(db, &id)));
            clock.advance(chrono::Duration::seconds(LIFETIME));
            let mut write = db.prepare("INSERT INTO open_write VALUES (1),(2) RETURNING n")?;
            let mut write = write.query([])?;
            write.next()?;
            let id = &ids[0];
            let stop = match case {
                "list" => list(db, &project, &owner, "", false).err(),
                "page" => finish_page(db, &project, &owner, rows.into(), false).err(),
                "proof" => qualify(db, &project, &owner, &ids[..1], 1, &mut Search::new()).err(),
                _ => {
                    let tx = db.unchecked_transaction()?;
                    let stored = Some(observed(db, id));
                    let none = Err(withheld());
                    apply(tx, &project, &owner, id, &Action::Withdraw(1), stored, none).err()
                }
            };
            clock.advance(chrono::Duration::seconds(-LIFETIME));
            Err(stop.unwrap())
        })
        .unwrap();
        let retired = ids.iter().filter(|id| observed(&db, id).2 == 0).count();
        assert_eq!((attempts, retired), (2, count), "{case}");
    }
    // Any other failure is reported at once. This trigger would let a second
    // write through.
    let id = crate::random_hex_16().unwrap();
    ask(&mut db, &id, &save()).unwrap();
    db.execute_batch(&format!(
        "CREATE TEMP TRIGGER failure BEFORE UPDATE ON guard.heads
         WHEN total_changes()={} BEGIN SELECT RAISE(ABORT,'failure'); END",
        db.total_changes() + 1
    ))
    .unwrap();
    clock.advance(chrono::Duration::seconds(LIFETIME));
    assert!(ask(&mut db, &id, &Action::Withdraw(1)).is_err());
    assert!(head(&db, &id).unwrap().unwrap().3.is_some());
    // An empty database in place of the payload does not block retirement.
    let id = crate::random_hex_16().unwrap();
    ask(&mut db, &id, &save()).unwrap();
    db.execute_batch("DROP TABLE main.findings").unwrap();
    clock.advance(chrono::Duration::seconds(LIFETIME));
    assert_eq!(ask(&mut db, &id, &Action::Recall).unwrap(), withheld());
    assert_eq!(head(&db, &id).unwrap().unwrap().2, 0);
}

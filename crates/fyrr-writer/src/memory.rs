//! Private findings shared across the user's initialized worktrees of one repository.
mod evidence;

use crate::project::Project;
use fyrr_core::clock::now;
use fyrr_core::limits::{Json, digest, digest_json};
use fyrr_reader::cli::handoff::{Edit, Finding, valid_id};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::File;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::{Duration, Instant};

const LIFETIME: i64 = 24 * 60 * 60;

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: Value,
    argv: Vec<String>,
    body: Value,
}

enum Action {
    Remember(Finding),
    Recall,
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
        _ if id.is_none() => return None,
        ["inspect"] if body.is_null() => Action::Inspect,
        ["recall"] if body.is_null() => Action::Recall,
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
    let Some(id) = id.or_else(|| crate::random_hex_16().ok()) else {
        return json!({"error":"unavailable"});
    };
    let path = project.shared.join("memory.sqlite");
    let guard = project.shared.join("memory.guard");
    // Never reconstruct the guard from a restored payload database. Only
    // open brand new files here, as closing a second descriptor on an open
    // database can release SQLite's process-wide locks.
    if matches!(action, Action::Remember(_)) && matches!(path.try_exists(), Ok(false)) {
        for file in [&guard, &path] {
            if let Err(e) = File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(file)
                && e.kind() != std::io::ErrorKind::AlreadyExists
            {
                return json!({"error":"unavailable"});
            }
        }
    }
    for file in [&path, &guard] {
        if !file.symlink_metadata().is_ok_and(|meta| {
            meta.is_file()
                && meta.nlink() == 1
                && meta.mode() & 0o077 == 0
                && meta.uid() == rustix::process::geteuid().as_raw()
        }) {
            return withheld();
        }
    }
    run(&path, &guard, project, actor, &id, action)
        .unwrap_or_else(|_| json!({"error":"unavailable"}))
}

fn withheld() -> Value {
    json!({"error":"withheld"})
}

fn open(path: &Path, guard: &Path) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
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

fn run(
    path: &Path,
    guard: &Path,
    project: &Project,
    actor: &str,
    id: &str,
    action: Action,
) -> rusqlite::Result<Value> {
    let mut db = open(path, guard)?;
    let actor = digest_json(&(&project.shared, actor), Json::Compact);
    // Never let SQLite wait with a successful permission check in hand.
    // On contention discard the entire decision, including the Git binding.
    db.busy_timeout(Duration::ZERO)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let Ok(current) = crate::project::open() else {
            return Ok(withheld());
        };
        if current.worktree_id != project.worktree_id
            || current.shared != project.shared
            || current.branch != project.branch
            || current.revision != project.revision
        {
            return Ok(withheld());
        }
        match decide(&mut db, &current, &actor, id, &action) {
            Ok(Some(reply)) => return Ok(reply),
            Ok(None) if Instant::now() < deadline => continue,
            Ok(None) => return Ok(withheld()),
            Err(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && Instant::now() < deadline =>
            {
                // Wait without a proof, then start over outside the lock.
                db.busy_timeout(deadline.saturating_duration_since(Instant::now()))?;
                db.transaction_with_behavior(TransactionBehavior::Immediate)?
                    .rollback()?;
                db.busy_timeout(Duration::ZERO)?;
            }
            Err(e) => return Err(e),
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

fn decide(
    db: &mut Connection,
    project: &Project,
    actor: &str,
    id: &str,
    action: &Action,
) -> rusqlite::Result<Option<Value>> {
    // All statements are finished before touching a citation. Owners can
    // withdraw without reading any citation or even loading the payload.
    let withdraw = matches!(action, Action::Withdraw(_));
    let observed = if withdraw {
        None
    } else if db.table_exists(Some("guard"), "heads")? {
        head(db, id)?
    } else if db.table_exists(Some("main"), "findings")? {
        return Ok(Some(withheld()));
    } else {
        None
    };
    let hashes = match (&observed, action) {
        (None, Action::Remember(note)) => evidence::revisions(&project.root, &note.evidence_refs),
        (Some((owner, _, expires, Some(checksum))), _)
            if owner == actor
                && now().timestamp() < *expires
                && db.table_exists(Some("main"), "findings")? =>
        {
            record(db, id, checksum)?
                .and_then(|r| evidence::revisions(&project.root, &r.note.evidence_refs))
        }
        _ => None,
    };
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // The guard owns the version, lifetime and retirement state. A restored
    // database can supply only the bytes of the exact current version.
    if !tx.table_exists(Some("guard"), "heads")? && tx.table_exists(Some("main"), "findings")? {
        return Ok(Some(withheld()));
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
        // An edit raced the proof. Reauthorize the new version from scratch.
        return Ok(None);
    }
    apply(tx, project, actor, id, action, stored, hashes).map(Some)
}

fn apply(
    tx: rusqlite::Transaction<'_>,
    project: &Project,
    actor: &str,
    id: &str,
    action: &Action,
    stored: Option<Head>,
    hashes: Option<Vec<String>>,
) -> rusqlite::Result<Value> {
    let Some(revision) = &project.revision else {
        return Ok(withheld());
    };
    let Some((owner, version, expires, checksum)) = stored else {
        let Action::Remember(note) = action else {
            return Ok(withheld());
        };
        let Some(hashes) = hashes else {
            return Ok(withheld());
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
    if now().timestamp() >= expires {
        // Keep the ID retired even if the wall clock subsequently moves back.
        tx.execute("DELETE FROM main.findings WHERE id=?", [id])?;
        tx.execute(
            "UPDATE guard.heads SET checksum=NULL, expires=0 WHERE id=?",
            [id],
        )?;
        tx.commit()?;
        return Ok(withheld());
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
    if hashes.as_ref() != Some(&record.hashes) || now().timestamp() >= expires {
        return Ok(withheld());
    }
    match action {
        Action::Inspect | Action::Recall => Ok(json!({
            "id":id,"version":version,"status":"saved","text":note.text,"reason":note.reason
        })),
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
) -> rusqlite::Result<Value> {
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
        return Ok(withheld());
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
        decide(&mut db, &project, &actor, &id, &action)
            .unwrap()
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
}

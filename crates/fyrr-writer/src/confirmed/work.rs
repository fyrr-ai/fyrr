//! What a session left behind, for another client after the first one dies.
use super::{Confirmed, Outcome, open, recent};
use crate::project::Project;
use fyrr_core::clock::now;
use rusqlite::{OptionalExtension, params};
use std::cmp::Reverse;
use std::collections::BTreeSet;

/// What an agent said about its own work. Nothing confirms it.
#[derive(Debug)]
pub struct Note {
    pub worktree: String,
    pub goal: String,
    pub question: Option<String>,
    /// Unix seconds.
    pub noted: i64,
    pub branch: Option<String>,
    pub revision: Option<String>,
}

/// The note and the check come from the same worktree. At least one is there.
#[derive(Debug)]
pub struct Work {
    pub worktree: String,
    pub note: Option<Note>,
    pub check: Option<Confirmed>,
}

/// Replaces the one note of the current worktree, or removes it if the goal is
/// empty. Repeated calls end in the same state, and no check or approval changes.
pub fn note(project: &Project, goal: &str, question: Option<&str>) -> rusqlite::Result<()> {
    let db = open(project)?;
    let worktree = project.root.to_str();
    if goal.is_empty() {
        db.execute("DELETE FROM notes WHERE worktree = ?", [worktree])?;
    } else {
        db.execute(
            "INSERT OR REPLACE INTO notes VALUES (?, ?, ?, ?, ?, ?)",
            params![
                worktree,
                goal,
                question,
                now().timestamp(),
                project.branch,
                project.revision
            ],
        )?;
    }
    Ok(())
}

/// The note of this worktree, or else the newest one, with the latest check
/// there. Without any note, only the latest check that did not pass.
pub fn unfinished(project: &Project) -> rusqlite::Result<Option<Work>> {
    // Reading creates no store.
    if !project.shared.join(super::STORE).exists() {
        return Ok(None);
    }
    let here = project.root.to_str().unwrap_or_default();
    // This also deletes what has expired.
    let mut checks = recent(project)?;
    checks.sort_by_key(|check| Reverse(check.order));
    let newest = "SELECT * FROM notes ORDER BY worktree = ? DESC, rowid DESC LIMIT 1";
    let note = open(project)?.query_row(newest, [here], |row| {
        Ok(Note {
            worktree: row.get("worktree")?,
            goal: row.get("goal")?,
            question: row.get("question")?,
            noted: row.get("noted")?,
            branch: row.get("branch")?,
            revision: row.get("revision")?,
        })
    });
    let note = note.optional()?;
    // A later run of the same check in the same worktree replaces an earlier one,
    // also if it was interrupted or still runs.
    let mut seen = BTreeSet::new();
    checks.retain(|check| {
        check.approved
            && note.as_ref().is_none_or(|n| n.worktree == check.worktree)
            && seen.insert((check.name.clone(), check.worktree.clone()))
    });
    // The sort is stable, so the latest run stays first.
    checks.sort_by_key(|check| (check.outcome == Outcome::Passed, check.worktree != here));
    checks.retain(|check| note.is_some() || check.outcome != Outcome::Passed);
    let check = checks.into_iter().next();
    let worktree = match (&note, &check) {
        (Some(note), _) => note.worktree.clone(),
        (None, Some(check)) => check.worktree.clone(),
        (None, None) => return Ok(None),
    };
    Ok(Some(Work {
        worktree,
        note,
        check,
    }))
}

//! Disconnects the clients and deletes the private data of one repository.
use super::{
    ErrorKind, Identity, ask, changed, children, clients, git, here, lock_directory, paths, place,
    refused, state_base, worktree,
};
use crate::memory;
use fyrr_core::clock::now;
use fyrr_core::exit;
use std::env;
use std::fmt::Write;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const COUNTS: [(&str, &str, &str); 4] = [
    (
        "findings",
        "memory.guard",
        "SELECT count(*) FROM heads WHERE checksum IS NOT NULL AND expires > ?",
    ),
    (
        "notes of unfinished work",
        "checks.sqlite",
        "SELECT count(*) FROM notes WHERE noted > ? - 86400",
    ),
    (
        "check results",
        "checks.sqlite",
        "SELECT count(*) FROM results WHERE coalesce(ended, started) > ? - 86400",
    ),
    (
        "approved commands",
        "checks.sqlite",
        "SELECT count(*) FROM approved WHERE ? > 0",
    ),
];

/// Where a removal moves the directory of a repository, before it deletes it.
fn removed(active: &Path) -> PathBuf {
    active.with_extension("removed")
}

/// Under the setup lock, complete a removal that was interrupted.
pub(super) fn finish(active: &Path) -> io::Result<()> {
    let removed = removed(active);
    contents(&removed)?;
    match fs::remove_dir_all(removed) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Whether fyrr or SQLite gives a file this name. A backup beside it has another.
fn is_store(name: &str) -> bool {
    let stores = ["memory.sqlite", "memory.guard", "checks.sqlite"];
    stores.iter().any(|store| {
        name.strip_prefix(store).is_some_and(|suffix| {
            // One commit to two stores also has a super-journal.
            let id = suffix.strip_prefix("-mj").unwrap_or_default();
            matches!(suffix, "" | "-journal") || (id.len() == 9 && is_hex(id))
        })
    })
}

fn is_hex(name: &str) -> bool {
    name.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Every file and directory below `path`. Fails at anything that fyrr did not
/// create, by its name. The mode of a file does not matter.
fn contents(path: &Path) -> io::Result<Vec<PathBuf>> {
    let mut all = Vec::new();
    for path in children(path)? {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let meta = match path.symlink_metadata() {
            // A journal comes and goes.
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            meta => meta?,
        };
        let directory = name == super::PENDING || (matches!(name.len(), 32 | 64) && is_hex(&name));
        if meta.is_dir() && directory {
            all.extend(contents(&path)?);
        } else if !meta.is_file() || !is_store(&name) {
            return Err(io::Error::other(format!(
                "fyrr did not create {path:?}. Move it away first"
            )));
        }
        all.push(path);
    }
    Ok(all)
}

/// The number of rows that are less than a day old, for the question only.
fn count(contents: &[PathBuf], file: &str, query: &str) -> Option<i64> {
    let files = contents.iter().filter(|path| path.ends_with(file));
    files
        .map(|path| {
            if path.metadata().ok()?.len() == 0 {
                return Some(0);
            }
            let db = memory::is_private(path).then(|| memory::connect(path).ok())??;
            db.query_row(query, [now().timestamp()], |row| row.get(0))
                .ok()
        })
        .sum()
}

/// What the person agrees to delete: the directories, one of which names the
/// setup, and the text that shows the rest. None if there is nothing.
fn stored(
    home: &Path,
    cwd: &Path,
    common: &Identity,
    base: &Path,
) -> io::Result<Option<(Vec<PathBuf>, String)>> {
    let (active, id) = place(common, base);
    let mut contents = contents(&active)?;
    // Another repository was at this path when it was set up.
    if children(&active)?.iter().any(|path| !path.ends_with(id)) {
        return Err(changed());
    }
    if !active.try_exists()? {
        return Ok(None);
    }
    let mut text = String::new();
    for (name, file, query) in COUNTS {
        let count = count(&contents, file, query);
        let count = count.map_or_else(|| "an unknown number".to_owned(), |n| n.to_string());
        let _ = writeln!(text, "  {name}: {count}");
    }
    text += "  All worktrees of this repository share it:\n";
    let list = git(home, cwd, &["worktree", "list", "--porcelain", "-z"])?;
    // Git also lists the directory of a bare repository.
    for path in paths(&list).filter(|path| *path != common.path) {
        let reachable = worktree(home, path).is_ok_and(|(_, other)| other == *common);
        let note = if reachable {
            ""
        } else {
            " (not reachable now)"
        };
        let _ = writeln!(text, "    {path:?}{note}");
    }
    contents.retain(|path| path.is_dir());
    Ok(Some((contents, text)))
}

/// Only an empty directory can go.
fn tidy(base: &Path) {
    for path in [&*base.join("repositories")]
        .into_iter()
        .chain(base.ancestors().take(2))
    {
        let _ = fs::remove_dir(path);
    }
}

/// Returns the exit code.
#[allow(clippy::print_stdout)]
fn delete(sure: bool, home: &Path, cwd: &Path, common: &Identity) -> io::Result<u8> {
    println!("\nPrivate data of this repository");
    let base = match state_base(home).canonicalize() {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            println!("  none");
            return Ok(0);
        }
        base => base?,
    };
    let (active, _) = place(common, &base);
    let repositories = base.join("repositories");
    let Some(shown) = stored(home, cwd, common, &base)? else {
        if removed(&active).try_exists()? {
            let _lock = lock_directory(&repositories)?;
            finish(&active)?;
        }
        tidy(&base);
        println!("  none");
        return Ok(0);
    };
    print!("{}", shown.1);
    println!("  Deleting it cannot be undone. `fyrr init` then starts empty.\n");
    match ask("Delete it?", sure) {
        Some(true) => {}
        Some(false) => {
            println!("  Nothing was deleted.");
            return Ok(0);
        }
        None => {
            println!(
                "  Nothing was deleted. To delete it without a question, add `--delete-data`."
            );
            return Ok(exit::USAGE);
        }
    }
    // No setup runs while this is locked. Another removal can take it away.
    let lock = match lock_directory(&repositories) {
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        lock => Some(lock?),
    };
    let (Some(lock), true) = (lock, stored(home, cwd, common, &base)? == Some(shown)) else {
        println!("  Nothing was deleted, because it changed after you saw it.");
        println!("  Run `fyrr init --remove` again.");
        return Ok(exit::FAILURE);
    };
    if worktree(home, cwd)?.1 != *common {
        return Err(changed());
    }
    finish(&active)?;
    // One step takes everything away. An interruption after it leaves only
    // files that the next setup or removal deletes.
    fs::rename(&active, removed(&active))?;
    lock.sync_all()?;
    finish(&active)?;
    lock.sync_all()?;
    tidy(&base);
    println!("  Deleted.");
    Ok(0)
}

/// Undo `init`. `yes` answers the questions about the clients, which `init` can
/// connect again. Only `delete_data` answers the one about the data. With the
/// address of a team server, disconnect that one and touch nothing else.
#[allow(clippy::print_stderr)]
pub fn remove(yes: bool, delete_data: bool, server: Option<&str>) -> ExitCode {
    if let Some(url) = server {
        let home = env::home_dir().and_then(|home| home.canonicalize().ok());
        let home = home.unwrap_or_default();
        let code = clients::leave(yes, &home, url);
        tidy(&state_base(&home));
        return ExitCode::from(code);
    }
    let (home, cwd, root, common) = match here() {
        Ok(here) => here,
        Err(error) => return refused(&error),
    };
    let clients = clients::disconnect(yes, &home, &root.path);
    let data = delete(delete_data, &home, &cwd, &common).unwrap_or_else(|error| {
        let _ = refused(&error);
        eprintln!(
            "The private data is not deleted, or only a part of it. Run `fyrr init --remove` again."
        );
        exit::CONFIG
    });
    ExitCode::from(clients.max(data))
}

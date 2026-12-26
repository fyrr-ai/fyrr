//! Private, disposable SQLite files; no scratch data is restart authority.
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use rusqlite::Connection;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// The writer's local scratch space (`TMPDIR`) could not be used.
pub(crate) const ERROR: WriterError = WriterError::ScratchUnavailable;
/// [`ERROR`] where a commit retries it as a storage failure: the operator's log
/// names the scratch space as its cause.
pub(crate) const UNAVAILABLE: WriterError = WriterError::Storage(crate::StorageCause::Scratch);

pub(crate) mod index;

const STALE_FOREIGN_SCRATCH_AGE: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// Identifies this host boot and PID namespace so `reap_dead_commands` never
/// deletes active scratch directories belonging to another PID namespace or
/// host sharing `TMPDIR`. Returns `None` when `/proc` metadata is restricted.
#[cfg(target_os = "linux")]
pub(crate) fn process_scope() -> Option<String> {
    let boot_id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let pid_ns = std::fs::read_link("/proc/self/ns/pid").ok()?;
    let input = format!("{}:{}", boot_id.trim(), pid_ns.to_string_lossy());
    Some(fyrr_core::limits::digest(input.as_bytes())[7..23].to_owned())
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub(crate) fn process_scope() -> Option<String> {
    let mut uuid = [0u8; 37];
    let mut len = uuid.len();
    // SAFETY: sysctl receives a writable buffer and its capacity, with no new value.
    let rc = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            uuid.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && len == uuid.len()).then(|| fyrr_core::limits::digest(&uuid)[7..23].to_owned())
}

pub(crate) fn process_gone(pid: u32) -> bool {
    #[cfg(target_os = "macos")]
    {
        use rustix::process::{Pid, test_kill_process};
        i32::try_from(pid)
            .ok()
            .and_then(Pid::from_raw)
            .is_some_and(|pid| test_kill_process(pid) == Err(rustix::io::Errno::SRCH))
    }
    #[cfg(target_os = "linux")]
    matches!(
        std::fs::symlink_metadata(format!("/proc/{pid}")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    )
}

/// A sync worker holds no namespace lease and never removes another index.
pub(crate) fn command_directory(config: &Config) -> Result<PathBuf> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let base = base(config)?;
    let scope = process_scope();
    reap_dead_commands(&base, scope.as_deref())?;
    let label = scope.as_deref().unwrap_or("unscoped");
    let scratch = base.join(format!(
        "command-{label}-{}-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().ok_or(ERROR)?,
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    create(&scratch)?;
    Ok(scratch)
}

fn reap_dead_commands(base: &Path, current_scope: Option<&str>) -> Result<()> {
    let now = std::time::SystemTime::from(fyrr_core::clock::now());
    for entry in std::fs::read_dir(base).map_err(|_| ERROR)? {
        let entry = entry.map_err(|_| ERROR)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let parts: Vec<_> = name.split('-').collect();
        if parts.len() != 5
            || parts[0] != "command"
            || parts[3].parse::<i64>().is_err()
            || parts[4].parse::<u64>().is_err()
        {
            continue;
        }
        let Ok(pid) = parts[2].parse::<u32>() else {
            continue;
        };
        if pid == 0 {
            continue;
        }
        let meta = match entry.path().symlink_metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(ERROR),
        };
        let same_scope = current_scope.is_some_and(|scope| parts[1] == scope);
        if same_scope {
            // PID reuse conservatively retains a directory until that process exits.
            if !process_gone(pid) {
                continue;
            }
        } else {
            // Foreign boot or PID namespace: reap only after 24 h of inactivity
            // across the directory and all direct entries; fail closed if any
            // entry or metadata cannot be inspected.
            let Ok(mut newest) = meta.modified() else {
                continue;
            };
            let Ok(entries) = std::fs::read_dir(entry.path()) else {
                continue;
            };
            let mut inspected_all = true;
            for child in entries {
                let Ok(child) = child else {
                    inspected_all = false;
                    break;
                };
                let Ok(child_meta) = child.metadata() else {
                    inspected_all = false;
                    break;
                };
                let Ok(modified) = child_meta.modified() else {
                    inspected_all = false;
                    break;
                };
                newest = newest.max(modified);
            }
            if !inspected_all {
                continue;
            }
            let stale = now
                .duration_since(newest)
                .ok()
                .is_some_and(|age| age >= STALE_FOREIGN_SCRATCH_AGE);
            if !stale {
                continue;
            }
        }
        if fyrr_storage::is_private_directory(&meta) {
            match std::fs::remove_dir_all(entry.path()) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(ERROR),
            }
        }
    }
    Ok(())
}

fn base(config: &Config) -> Result<PathBuf> {
    let base = base_path(config)?;
    private_base(&base).map_err(|_| ERROR)?;
    Ok(base)
}

pub(crate) fn base_path(config: &Config) -> Result<PathBuf> {
    let uid = rustix::process::geteuid().as_raw();
    let base = if let Some(directory) = std::env::var_os("TMPDIR") {
        PathBuf::from(directory)
    } else {
        config
            .mirror_directory(&fyrr_core::config::ProcessEnvironment)
            .and_then(|mirror| mirror.parent().map(Path::to_owned))
            .ok_or(ERROR)?
    }
    .join(format!("fyrr-writer-{uid}"));
    Ok(base)
}

/// Creates the scratch base `base` when it is missing and checks it: private
/// ([`fyrr_storage::is_private_directory`]) and one its owner can read, write
/// and search, since scratch files are made, listed and removed in it.
fn private_base(base: &Path) -> std::io::Result<()> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(base)?;
    let owner = std::fs::symlink_metadata(base)?;
    if !fyrr_storage::is_private_directory(&owner) || owner.mode() & 0o700 != 0o700 {
        return Err(std::io::Error::other("scratch directory ownership invalid"));
    }
    Ok(())
}

/// Private, immediately-unlinked scratch file (`0o600`) inside the writer's
/// owner-verified `0o700` scratch directory, so temporary byte copies consume
/// no heap RAM and leave no files behind even on abrupt process exit.
pub(crate) fn unlinked_file(config: &Config) -> std::io::Result<std::fs::File> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = match base(config) {
        Ok(dir) => dir,
        Err(_) => {
            let uid = rustix::process::geteuid().as_raw();
            let dir = std::env::temp_dir().join(format!("fyrr-writer-{uid}"));
            private_base(&dir)?;
            dir
        }
    };
    let path = dir.join(format!(
        "staged-{}-{}-{}.tmp",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap_or(0),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

fn create(scratch: &Path) -> Result<()> {
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(scratch)
        .map_err(|_| ERROR)
}

pub(crate) fn check_space(scratch: &Path, bytes: u64) -> Result<()> {
    let space = rustix::fs::statvfs(scratch).map_err(|_| ERROR)?;
    if space.f_bavail.saturating_mul(space.f_frsize) < bytes {
        return Err(ERROR);
    }
    Ok(())
}

pub(crate) fn open(scratch: &Path) -> Result<Connection> {
    let path = scratch.join(format!(
        "fyrr-writer-history-{}-{}.sqlite",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().ok_or(ERROR)?
    ));
    // Do not let SQLite create a named file while probing a deleted inode.
    #[cfg(target_os = "linux")]
    let anonymous = rustix::fs::open(
        scratch,
        rustix::fs::OFlags::TMPFILE | rustix::fs::OFlags::RDWR | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::from_bits_truncate(0o600),
    )
    .ok()
    .and_then(|fd| {
        Connection::open_with_flags(
            format!("/proc/self/fd/{}", fd.as_raw_fd()),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .ok()
    });
    #[cfg(target_os = "linux")]
    if let Some(db) = anonymous {
        return Ok(db);
    }
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|_| ERROR)?;
    let opened = Connection::open(&path);
    let removed = std::fs::remove_file(&path);
    drop(file);
    removed.map_err(|_| ERROR)?;
    opened.map_err(|_| ERROR)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn command_start_reaps_dead_owners_and_preserves_live_owners() {
        let (config, root) = crate::lease::tests::local_config("scratch-reap");
        let base = base(&config).unwrap();
        let uid = rustix::process::geteuid().as_raw();
        assert_eq!(
            base.file_name().and_then(|name| name.to_str()),
            Some(format!("fyrr-writer-{uid}").as_str())
        );
        let scope = process_scope().unwrap();
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        let dead = base.join(format!("command-{scope}-{pid}-1-0"));
        let live = base.join(format!("command-{scope}-{}-2-0", std::process::id()));
        let foreign_scope = base.join(format!("command-0000000000000000-{pid}-3-0"));
        create(&dead).unwrap();
        create(&live).unwrap();
        create(&foreign_scope).unwrap();
        let own = command_directory(&config).unwrap();
        assert!(!dead.exists());
        assert!(live.exists());
        assert!(
            foreign_scope.exists(),
            "scratch directory of another PID namespace or host must not be reaped"
        );
        std::fs::remove_dir(live).unwrap();
        std::fs::remove_dir(foreign_scope).unwrap();
        std::fs::remove_dir(own).unwrap();
        let _ = std::fs::remove_dir_all(root);
    }

    /// Work that needs more space than the volume has free is refused.
    #[test]
    fn more_working_space_than_is_free_is_refused() {
        let (config, _) = crate::lease::tests::local_config("scratch-space");
        let base = base(&config).unwrap();
        assert_eq!(
            check_space(&base, u64::MAX),
            Err(WriterError::ScratchUnavailable)
        );
        check_space(&base, 0).unwrap();
    }

    /// A scratch base must be private and one its owner can write and search:
    /// the shared rule alone accepts `0o500`.
    #[test]
    fn a_scratch_base_its_owner_cannot_use_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let (_, root) = crate::lease::tests::local_config("scratch-base");
        let base = root.join("base");
        private_base(&base).unwrap();
        for (mode, usable) in [
            (0o500, false),
            (0o300, false),
            (0o750, false),
            (0o700, true),
        ] {
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(private_base(&base).is_ok(), usable, "{mode:o}");
        }
        std::fs::remove_dir_all(&root).unwrap();
    }
}

//! Darwin has no child subreaper. Keep tracking observed descendants by
//! start time and find orphaned hosts by group while the leader is pinned.
use super::{BTreeMap, Instant, POLL, end_worker_group, getppid, io, supervisor_pid};

#[allow(unsafe_code)]
pub(crate) fn info(pid: u32) -> Option<libc::proc_taskallinfo> {
    let mut record = std::mem::MaybeUninit::<libc::proc_taskallinfo>::uninit();
    let size = i32::try_from(size_of::<libc::proc_taskallinfo>()).ok()?;
    // SAFETY: PROC_PIDTASKALLINFO writes this record. Only read a complete reply.
    unsafe {
        let written = libc::proc_pidinfo(
            i32::try_from(pid).ok()?,
            libc::PROC_PIDTASKALLINFO,
            0,
            record.as_mut_ptr().cast(),
            size,
        );
        (written == size).then(|| record.assume_init())
    }
}

fn start(info: &libc::proc_taskallinfo) -> u64 {
    info.pbsd.pbi_start_tvsec * 1_000_000 + info.pbsd.pbi_start_tvusec
}

pub(super) fn proc_stat(pid: u32) -> Option<(u32, u32, u64)> {
    let info = info(pid)?;
    Some((info.pbsd.pbi_ppid, info.pbsd.pbi_pgid, start(&info)))
}

#[allow(unsafe_code)]
pub(super) fn signal_verified(pid: u32, expected_start: u64, signal: libc::c_int) {
    if pid > 1 && super::proc_starttime(pid) == Some(expected_start) {
        // SAFETY: info accepted a positive pid_t. Darwin has no pidfd, so
        // minimize the interval between checking its identity and signaling.
        unsafe { libc::kill(pid as i32, signal) };
    }
}

#[allow(unsafe_code)]
fn list(pid: u32, group: bool, deadline: Option<Instant>) -> Vec<u32> {
    let query = if group {
        libc::proc_listpgrppids
    } else {
        libc::proc_listchildpids
    };
    let mut pids = vec![0u32; 32];
    while deadline.is_none_or(|end| Instant::now() < end) {
        let Ok(bytes) = i32::try_from(std::mem::size_of_val(pids.as_slice())) else {
            break;
        };
        // SAFETY: both libproc functions accept the buffer size in bytes
        // and return a count of pid_t values, each four bytes on Darwin.
        let count = unsafe { query(pid as i32, pids.as_mut_ptr().cast(), bytes) };
        let count = count.max(0) as usize;
        if count < pids.len() {
            pids.truncate(count);
            return pids;
        }
        pids.resize(pids.len() * 2, 0);
    }
    Vec::new()
}

pub(super) fn direct_children_of(pid: u32, deadline: Option<Instant>) -> Vec<u32> {
    list(pid, false, deadline)
}

pub(super) fn extend_group(collected: &mut BTreeMap<u32, u64>, leader: u32, deadline: Instant) {
    for pid in list(leader, true, Some(deadline)) {
        if pid != leader
            && let Some((_, group, start)) = proc_stat(pid)
            && group == leader
        {
            collected.insert(pid, start);
            super::extend_descendants_verified(collected, pid, Some(start), Some(deadline));
        }
    }
}

pub(super) fn over_limit(pid: u32, descendants: &BTreeMap<u32, u64>, memory: u64) -> bool {
    info(pid).is_some_and(|task| task.ptinfo.pti_resident_size > memory)
        || descendants.iter().any(|(&child, &expected)| {
            info(child).is_some_and(|task| {
                start(&task) == expected && task.ptinfo.pti_resident_size > memory
            })
        })
}

pub(crate) fn follow_supervisor() -> io::Result<()> {
    let Some(supervisor) = supervisor_pid() else {
        return Ok(());
    };
    std::thread::Builder::new().spawn(move || {
        while getppid() == Some(supervisor) {
            std::thread::sleep(POLL);
        }
        let deadline = Some(Instant::now() + super::WORKER_CLEANUP_TIMEOUT);
        let mut children = BTreeMap::new();
        let pid = std::process::id();
        super::extend_descendants_verified(
            &mut children,
            pid,
            super::proc_starttime(pid),
            deadline,
        );
        super::kill_verified_descendants(&mut children, deadline);
        end_worker_group();
    })?;
    Ok(())
}

//! `writer.threads` bounds every CPU pool through variables that the libraries
//! read from the environment once per process.
//!
//! They are set only while the process is single-threaded, and nothing else
//! writes the environment. Worker subprocesses inherit them and apply them
//! before spawning any thread.

/// Environment settings that bound the pools for `threads` CPU threads, and
/// the full-text build workers for the same bound.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pools {
    pub(crate) env: [(&'static str, String); 4],
    pub(crate) fts_workers: usize,
}

/// Full-text workers tokenize and hold posting lists in memory (Lance sizes
/// each at 2 GiB by default), so they take half the threads, as Lance does.
pub(crate) fn pools(threads: usize) -> Pools {
    let threads = threads.max(1);
    let fts_workers = (threads / 2).max(1);
    Pools {
        env: [
            // The writer's Tokio runtimes (`Runtime::new`).
            ("TOKIO_WORKER_THREADS", threads.to_string()),
            // Lance's compute runtime, read once per process.
            ("LANCE_CPU_THREADS", threads.to_string()),
            // The rayon global pool (k-means, quantization), which
            // `LANCE_CPU_THREADS` does not size.
            ("RAYON_NUM_THREADS", threads.to_string()),
            // Full-text builds that take no explicit worker count, such as
            // index optimization.
            ("LANCE_FTS_NUM_SHARDS", fts_workers.to_string()),
        ],
        fts_workers,
    }
}

/// Whether this process currently has exactly one OS thread.
#[cfg(target_os = "macos")]
pub(crate) fn single_threaded() -> bool {
    crate::worker::macos::info(std::process::id())
        .is_some_and(|info| info.ptinfo.pti_threadnum == 1)
}

#[cfg(target_os = "linux")]
pub(crate) fn single_threaded() -> bool {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return false;
    };
    let mut count = 0usize;
    for entry in tasks {
        if entry.is_err() {
            return false;
        }
        count += 1;
        if count > 1 {
            return false;
        }
    }
    count == 1
}

/// Applies `writer.threads` to the process; absent changes nothing.
///
/// Must be called before the first Tokio runtime, Lance call or other thread
/// of the process. Returns `false` without mutating the environment if more
/// than one OS thread already exists.
#[allow(unsafe_code)]
pub(crate) fn apply(writer: &fyrr_core::config::WriterConfig) -> bool {
    let Some(threads) = writer.threads else {
        return true;
    };
    let target = pools(threads).env;
    // Already satisfied (e.g. inherited by a worker subprocess): no mutation needed.
    if target
        .iter()
        .all(|(name, value)| std::env::var(name).ok().as_deref() == Some(value.as_str()))
    {
        return true;
    }
    if !single_threaded() {
        return false;
    }
    for (name, value) in target {
        // SAFETY: `single_threaded()` just confirmed this process has exactly
        // one OS thread, so no other thread
        // can read or write the process environment concurrently.
        unsafe { std::env::set_var(name, value) };
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{apply, pools};

    #[test]
    fn threads_size_every_pool_and_the_full_text_workers() {
        let pools = pools(8);
        assert_eq!(
            pools.env,
            [
                ("TOKIO_WORKER_THREADS", "8".to_owned()),
                ("LANCE_CPU_THREADS", "8".to_owned()),
                ("RAYON_NUM_THREADS", "8".to_owned()),
                ("LANCE_FTS_NUM_SHARDS", "4".to_owned()),
            ]
        );
        assert_eq!(pools.fts_workers, 4);
        assert_eq!(super::pools(1).fts_workers, 1);
        assert_eq!(super::pools(3).fts_workers, 1);
    }

    #[test]
    fn apply_refuses_to_mutate_environment_when_multithreaded() {
        let config = fyrr_core::config::WriterConfig {
            threads: Some(2),
            ..Default::default()
        };
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = std::sync::mpsc::channel();
        let applied = std::thread::scope(|scope| {
            scope.spawn(move || {
                ready_tx.send(()).unwrap();
                let _ = stop_rx.recv();
            });
            ready_rx.recv().unwrap();
            let applied = apply(&config);
            let _ = stop_tx.send(());
            applied
        });
        assert!(
            !applied,
            "apply must not call set_var in a multi-threaded process"
        );
    }
}

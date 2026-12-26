//! Optional scheduling; all durable state remains in S3 and the published head.
pub(crate) mod file;
mod namespace;
mod router;
mod supervisor;

use crate::{Result, WriterError};
use fyrr_core::config::LoadedConfig;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

/// A successful scan only stages changes. Keep every folder session blocked
/// until a later commit has drained them, including after a worker takeover.
#[derive(Debug)]
struct FolderRecovery {
    root: crate::folder::Root,
    marker: PathBuf,
    pending: PathBuf,
    scanned: std::sync::Mutex<Option<Instant>>,
    /// The last session did not end cleanly, and no scan of ours is published yet.
    recovering: AtomicBool,
}

impl FolderRecovery {
    fn observe(&self, report: Option<&crate::sync::PreparedReport>) {
        let mut scanned = self
            .scanned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A busy lease means another scan owns the cursor. Every other
        // failure, including a worker without a report, blocks cached reads.
        if report.is_none_or(|r| {
            r.error
                .into_iter()
                .chain(r.kinds.iter().flatten().filter_map(|k| k.error))
                .any(|error| error != WriterError::SyncBusy)
        }) {
            *scanned = None;
            let _ = std::fs::File::create_new(&self.marker);
        } else if report.is_some_and(crate::sync::PreparedReport::failed) {
            // Only sync_busy. Never clear a previous failure on contention. The
            // worker of a killed session is no healthy peer: it can take a lease
            // until its signal arrives, and dies without a scan.
            if !self.recovering.load(Ordering::Acquire) {
                let _ = std::fs::remove_file(&self.pending);
            }
        } else if let Some(report) = report
            && report.kinds.iter().flatten().any(|k| {
                k.kind == fyrr_core::connector::SyncKind::Content
                    && k.stats.is_some()
                    && k.skipped.is_none()
            })
            && (self.marker.exists() || self.pending.exists())
        {
            scanned.get_or_insert_with(Instant::now);
        }
    }
}

impl namespace::Observer for FolderRecovery {
    fn committed(&self, began: Instant) {
        let mut scanned = self
            .scanned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if scanned.is_some_and(|at| at <= began) && self.root.readable() {
            let _ = std::fs::remove_file(&self.pending);
            let _ = std::fs::remove_file(&self.marker);
            self.recovering.store(false, Ordering::Release);
            *scanned = None;
        }
    }
}

/// Workers have their existing independent process deadlines even during commits.
#[allow(clippy::print_stderr)]
pub(crate) async fn run(
    loaded: &LoadedConfig,
    path: &Path,
    jobs: usize,
    timeout: Duration,
    client: Option<(tokio_util::sync::CancellationToken, &crate::folder::Root)>,
) -> Result<serde_json::Value> {
    if jobs == 0 || timeout.is_zero() {
        return Err(WriterError::ConfigInvalid);
    }
    let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    else {
        unreachable!("SIGTERM is not forbidden and the runtime's signal driver runs");
    };
    let stop = Arc::new(AtomicBool::new(false));
    // The administration listener stops where `stop` is set.
    let stop_admin = tokio_util::sync::CancellationToken::new();
    let (requested, requested_admin) = (stop.clone(), stop_admin.clone());
    let recovery = client.as_ref().map(|(_, root)| {
        Arc::new(FolderRecovery {
            root: (*root).clone(),
            marker: path.with_extension("failed"),
            pending: path.with_extension("pending"),
            scanned: Default::default(),
            recovering: Default::default(),
        })
    });
    let _session = if let Some(folder) = &recovery {
        // Only the elected writer reaches here. A surviving marker means that its
        // predecessor or that one's worker was killed and may have left a lease.
        // End it, so that our own scan can start now. If that fails, it runs out.
        let running = path.with_extension("running");
        if running.exists() {
            folder.recovering.store(true, Ordering::Release);
            let _ = crate::lease::end_killed(&loaded.config).await;
        }
        // Standby readers can detect our exit before the next election.
        let session =
            std::fs::File::create(running).map_err(|_| WriterError::StorageUnavailable)?;
        session
            .lock()
            .map_err(|_| WriterError::StorageUnavailable)?;
        Some(session)
    } else {
        None
    };
    let client_closed = client.map(|(closed, _)| closed);
    let shutdown = tokio::spawn(async move {
        let client_closed = client_closed.unwrap_or_default();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
            () = client_closed.cancelled() => {},
        }
        requested.store(true, Ordering::Release);
        requested_admin.cancel();
    });
    let config = &loaded.config;
    let (changed, changed_admin) = (stop.clone(), stop_admin.clone());
    file::loaded(config, path, move || {
        changed.store(true, Ordering::Release);
        changed_admin.cancel();
    });
    let period = config.writer.commit.coalescing_timer.as_duration();
    // Only sources need a head watcher. Count changes independently so that a
    // long commit cannot delay a worker retry after a rejection.
    let supervised = (!config.sources.is_empty()).then(|| Arc::new(config.clone()));
    let heads = Arc::new(AtomicU64::new(0));
    let watch = if let Some(config) = supervised.clone() {
        let heads = heads.clone();
        let mut head = served(&config).await;
        Some(tokio::spawn(async move {
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                let now = served(&config).await;
                if now.is_some() && now != head {
                    heads.fetch_add(1, Ordering::Release);
                    head = now;
                }
            }
        }))
    } else {
        None
    };
    let mut reads = config
        .writer
        .serve
        .metrics_listen
        .as_ref()
        .map(|_| crate::telemetry::SourceReads::new(config));
    let metrics = match &config.writer.serve.metrics_listen {
        Some(address) => Some(
            fyrr_reader::metrics::listen(address)
                .await
                .map_err(|_| WriterError::MetricsListenUnavailable)?,
        ),
        None => None,
    };
    let (writes, intake) = tokio::sync::mpsc::unbounded_channel();
    let scheduler = crate::scheduler::Scheduler::new(&config.namespace.name);
    let admin = crate::admin::start(config, stop_admin.clone(), writes, scheduler.clone()).await?;
    let (found, idle) = tokio::sync::mpsc::channel(1);
    let serve = &config.writer.serve;
    let api = config.namespace.settings.write_api.is_some() && admin.is_some();
    let sweep = (api && serve.committer && serve.maintenance)
        .then(|| tokio::spawn(crate::sweep::run(config.clone(), found)));
    let supervisor = supervised.map(|config| {
        let path = path.to_owned();
        let stopped = stop.clone();
        let folder = recovery.clone();
        tokio::task::spawn_blocking(move || {
            let running = supervisor::run(
                &config,
                &path,
                jobs,
                timeout,
                &stopped,
                &heads,
                |i, report| {
                    if let (Some(reads), Some(report)) = (&mut reads, report) {
                        reads.observe(i, report, fyrr_core::clock::now());
                    }
                    if let Some(folder) = &folder {
                        folder.observe(report);
                    }
                },
            );
            if let Some(folder) = &folder {
                // Let the local scan release its lease. `running` outlives a
                // worker that we stop and a recovery without a published scan,
                // so that the next session recovers.
                let until = Instant::now() + Duration::from_secs(2);
                let mut stopped = false;
                for mut worker in running {
                    loop {
                        match worker.poll() {
                            Ok(None) if Instant::now() < until => {
                                std::thread::sleep(crate::worker::POLL);
                            }
                            Ok(Some(outcome)) => {
                                let report = outcome
                                    .result_line()
                                    .and_then(|line| crate::sync::prepared_report("folder", line));
                                folder.observe(report.as_ref());
                                break;
                            }
                            _ => {
                                // Other clients wait for the next session's scan.
                                let _ = std::fs::File::create_new(&folder.pending);
                                stopped = true;
                                break;
                            }
                        }
                    }
                }
                if !stopped && !folder.recovering.load(Ordering::Acquire) {
                    let _ = std::fs::remove_file(path.with_extension("running"));
                }
            }
        })
    });
    let mut timer = tokio::time::interval(period);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer.tick().await; // First publication waits for the configured coalescing period.
    // The committer's timer runs from here.
    eprintln!("writer_service event=started");
    let mut directory =
        tokio::time::interval(config.identity.directory.sync_interval.as_duration());
    directory.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let (ticks, ticked) = tokio::sync::watch::channel(0);
    let (reports, reported) = tokio::sync::mpsc::unbounded_channel();
    // Between two rounds no turn or commit of a task holds a lease (admin paths and sync workers
    // take theirs outside them): a test moves the clock only while every task is between two
    // (`fyrr_core::clock::park`, test builds only).
    let park = fyrr_core::clock::PARKS.then(Arc::default);
    let shared = Arc::new(namespace::Shared {
        config: config.clone(),
        scheduler,
        stop: stop.clone(),
        stop_admin: stop_admin.clone(),
        park: park.clone(),
        observer: recovery.map(|folder| folder as Arc<dyn namespace::Observer>),
        ticks: ticked,
        reports,
        timeout,
    });
    let parks = park.map(|park| tokio::spawn(park_between_rounds(park)));
    let mut timers = Some(namespace::Timers {
        timer,
        directory,
        ticks,
    });
    let spawn = {
        let shared = shared.clone();
        move |owner: namespace::Owner| {
            let timers = (owner.namespace == shared.config.namespace.name)
                .then(|| timers.take())
                .flatten();
            namespace::serve(shared.clone(), owner, timers)
        }
    };
    let panic = router::run(shared, intake, idle, reported, spawn).await;
    stop.store(true, Ordering::Release);
    stop_admin.cancel();
    if let Some(parks) = parks {
        parks.abort();
        let _ = parks.await;
    }
    if let Some(metrics) = metrics {
        metrics.abort();
    }
    for task in [watch, sweep, Some(shutdown)].into_iter().flatten() {
        task.abort();
        let _ = task.await;
    }
    if let Some(supervisor) = supervisor {
        supervisor.await.map_err(|_| WriterError::WorkerFailure)?;
    }
    // Nothing aborts the admin task: it fails only by a panic, which goes on here.
    if let Some(task) = admin
        && let Err(failure) = task.await
    {
        std::panic::resume_unwind(failure.into_panic());
    }
    // A task that panicked ends the service as the panic of its one loop did before.
    if let Some(panic) = panic {
        std::panic::resume_unwind(panic);
    }
    if file::changed() {
        return Err(WriterError::ConfigurationChanged);
    }
    Ok(serde_json::json!({"stopped":true}))
}

/// Holds every task between two rounds while a test parks the service.
async fn park_between_rounds(park: Arc<tokio::sync::RwLock<()>>) {
    loop {
        tokio::time::sleep(crate::worker::POLL).await;
        if fyrr_core::clock::park_asked("maintenance") {
            let _every = park.write().await;
            while fyrr_core::clock::park_wanted("maintenance") {
                tokio::time::sleep(crate::worker::POLL).await;
            }
        }
    }
}

/// The served head, as far as it matters to a worker; `None` when unreadable.
async fn served(config: &fyrr_core::config::Config) -> Option<fyrr_core::publication::ServingHead> {
    let head = fyrr_storage::optional_head(config).await.ok()??;
    Some(crate::python::served_identity(&head))
}

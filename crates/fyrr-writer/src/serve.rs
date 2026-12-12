//! Optional scheduling; all durable state remains in S3 and the published head.
mod namespace;
mod router;
pub(crate) mod scheduler;

use crate::worker::{Diagnostic, Job, Outcome, Running};
use crate::{Result, WriterError};
use fyrr_core::config::LoadedConfig;
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

/// Logs a failed worker with the service's time of the failure and the time
/// its source is retried, both RFC 3339 in UTC, its source and its closed code.
#[allow(clippy::print_stderr)]
fn failed_worker(
    at: chrono::DateTime<chrono::Utc>,
    retry_at: chrono::DateTime<chrono::Utc>,
    source: &str,
    code: &str,
) {
    let format = |time: chrono::DateTime<chrono::Utc>| {
        time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
    };
    let line = format!(
        "writer_service event=worker_failed at={} retry_at={} source={source} code={code}\n",
        format(at),
        format(retry_at)
    );
    // One write, so a reader never sees part of the line.
    eprint!("{line}");
}

/// Workers have their existing independent process deadlines even during commits.
#[allow(clippy::print_stderr)]
pub(crate) async fn run(
    loaded: &LoadedConfig,
    path: &Path,
    jobs: usize,
    timeout: Duration,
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
    let shutdown = tokio::spawn(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
        }
        requested.store(true, Ordering::Release);
        requested_admin.cancel();
    });
    // A change of the served head, which carries rejections, makes
    // every source due: a task of its own counts them, so that a long commit
    // does not delay them; the supervisor reads the count. Without sources
    // nobody reads it, and the head is not watched.
    let heads = Arc::new(AtomicU64::new(0));
    let watch = if loaded.config.sources.is_empty() {
        None
    } else {
        let config = loaded.config.clone();
        let heads = heads.clone();
        let period = config.writer.commit.coalescing_timer.as_duration();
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
    };
    let metrics = match &loaded.config.writer.serve.metrics_listen {
        Some(address) => Some(
            fyrr_reader::metrics::listen(address)
                .await
                .map_err(|_| WriterError::MetricsListenUnavailable)?,
        ),
        None => None,
    };
    let (writes, intake) = tokio::sync::mpsc::unbounded_channel();
    let scheduler = scheduler::Scheduler::new(&loaded.config.namespace.name);
    let admin = crate::admin::start(
        &loaded.config,
        stop_admin.clone(),
        writes,
        scheduler.clone(),
    )
    .await?;
    let (found, idle) = tokio::sync::mpsc::channel(1);
    let serve = &loaded.config.writer.serve;
    let api = loaded.config.namespace.settings.write_api.is_some() && admin.is_some();
    let sweep = (api && serve.committer && serve.maintenance)
        .then(|| tokio::spawn(crate::sweep::run(loaded.config.clone(), found)));
    let stopped = stop.clone();
    let config = loaded.config.clone();
    let path = path.to_owned();
    let observed = heads.clone();
    // Without sources nothing is supervised, and no thread wakes to look.
    let supervisor = (!config.sources.is_empty()).then(|| tokio::task::spawn_blocking(move || {
        let mut due = vec![fyrr_core::clock::now(); config.sources.len()];
        // Where a pass starts, so that a source is not always the first to be served.
        let mut first = 0;
        // The head count each source's last worker started under.
        let mut started = vec![0; config.sources.len()];
        // Consecutive failed workers per source, for the retry backoff.
        // shortcut: in memory only, so a restart of the service retries at the
        // base delay; keep it in the source's cursors if that ever costs.
        let mut failures = vec![0u32; config.sources.len()];
        let mut running = Vec::<(usize, Running)>::new();
        let mut last = fyrr_core::clock::now();
        // Clock steps back so far, and the count each source's last worker started under.
        let (mut steps, mut started_steps) = (0, vec![0; config.sources.len()]);
        while !stopped.load(Ordering::Relaxed) {
            let heads = observed.load(Ordering::Acquire);
            let now = fyrr_core::clock::now();
            // A clock stepped back leaves the cursors' times in the future,
            // which the worker treats as due; wake every source to let it.
            if now < last {
                due.fill(now);
                steps += 1;
            }
            last = now;
            let mut waiting = Vec::new();
            for (i, mut worker) in running {
                match worker.poll() {
                    Ok(None) => waiting.push((i, worker)),
                    result => {
                        let intervals = &config.sources[i].intervals;
                        let interval = [
                            Some(intervals.content),
                            intervals.permissions,
                            intervals.members,
                            Some(intervals.reconcile),
                        ]
                        .into_iter()
                        .flatten()
                        .map(|v| v.as_duration())
                        .min()
                        .unwrap_or(Duration::from_secs(60));
                        // The cursors' timestamps decide what is due; a worker
                        // that failed backs off, and one that reported no schedule
                        // is retried at the base delay.
                        let failed =
                            !matches!(&result, Ok(Some(outcome)) if outcome.failure().is_none());
                        failures[i] = if failed {
                            failures[i].saturating_add(1)
                        } else {
                            0
                        };
                        let wait = match &result {
                            Ok(Some(outcome)) if !failed => next_due(outcome),
                            _ => None,
                        };
                        due[i] = wait.unwrap_or_else(|| {
                            now + chrono::TimeDelta::from_std(retry_delay(interval, failures[i]))
                                .unwrap_or_default()
                        });
                        // A schedule computed before a clock step back is stale.
                        if started_steps[i] != steps {
                            due[i] = now;
                        }
                        if failed {
                            let source = &config.sources[i].id;
                            failed_worker(now, due[i], source, failure_code(source, &result));
                        }
                    }
                }
            }
            running = waiting;
            let start = first;
            for k in 0..config.sources.len() {
                let i = (start + k) % config.sources.len();
                let source = &config.sources[i];
                if running.len() >= jobs {
                    break;
                }
                // A head that changed since the source's worker started makes it
                // due, unless the source is backing off: a broken source is not
                // retried on every publication of the others.
                if (due[i] > now && (started[i] == heads || failures[i] > 0))
                    || running.iter().any(|(n, _)| *n == i)
                {
                    continue;
                }
                started[i] = heads;
                started_steps[i] = steps;
                let job = Job::Sync {
                    config: path.clone(),
                    source: source.id.clone(),
                    kinds: Vec::new(),
                    prepare: true,
                    embedding_cap: config
                        .embedding
                        .spend
                        .as_ref()
                        .map(|spend| spend.limit_microusd),
                    full: false,
                    due: true,
                };
                match Running::spawn_with_memory(
                    &job,
                    timeout,
                    config.writer.worker_memory_max_bytes.as_u64(),
                ) {
                    Ok(worker) => running.push((i, worker)),
                    Err(_) => {
                        due[i] = now + chrono::TimeDelta::seconds(1);
                        failed_worker(now, due[i], &source.id, Diagnostic::WorkerFailure.code());
                    }
                }
                first = (i + 1) % config.sources.len();
            }
            std::thread::sleep(crate::worker::POLL);
        }
        // Running::drop kills and reaps only supervisor-owned worker groups.
        drop(running);
    }));
    let mut timer =
        tokio::time::interval(loaded.config.writer.commit.coalescing_timer.as_duration());
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer.tick().await; // First publication waits for the configured coalescing period.
    // The committer's timer runs from here.
    eprintln!("writer_service event=started");
    let mut directory =
        tokio::time::interval(loaded.config.identity.directory.sync_interval.as_duration());
    directory.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let (ticks, ticked) = tokio::sync::watch::channel(0);
    let (reports, reported) = tokio::sync::mpsc::unbounded_channel();
    // Between two rounds no turn or commit of a task holds a lease (admin paths and sync workers
    // take theirs outside them): a test moves the clock only while every task is between two
    // (`fyrr_core::clock::park`, test builds only).
    let park = fyrr_core::clock::PARKS.then(Arc::default);
    let shared = Arc::new(namespace::Shared {
        config: loaded.config.clone(),
        scheduler,
        stop: stop.clone(),
        stop_admin: stop_admin.clone(),
        park: park.clone(),
        observer: None,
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
    if let Some(watch) = watch {
        watch.abort();
        let _ = watch.await;
    }
    if let Some(sweep) = sweep {
        sweep.abort();
        let _ = sweep.await;
    }
    if !shutdown.is_finished() {
        shutdown.abort();
        let _ = shutdown.await;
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
    let head = fyrr_reader::storage::optional_head(config).await.ok()??;
    Some(crate::python::served_identity(&head))
}

/// The wait before a source's next worker after `failures` consecutive failed
/// ones (at least 1): 60 s, doubling with each failure, never beyond the
/// source's shortest interval; an interval under 60 s is the whole wait.
fn retry_delay(interval: Duration, failures: u32) -> Duration {
    let base = Duration::from_secs(60).min(interval);
    base.saturating_mul(2u32.saturating_pow(failures.saturating_sub(1)))
        .min(interval)
}

/// The closed code a failed worker of `source` reported, or else why it failed.
fn failure_code(source: &str, result: &std::io::Result<Option<Outcome>>) -> &'static str {
    let Ok(Some(outcome)) = result else {
        return Diagnostic::WorkerFailure.code();
    };
    let reported = outcome
        .result_line()
        .and_then(|line| crate::sync::prepared_report(source, line))
        .and_then(|report| {
            (report.kinds.iter().flatten())
                .find_map(|kind| kind.error)
                .or(report.error)
        });
    reported.map_or_else(
        || {
            outcome
                .failure()
                .unwrap_or(Diagnostic::WorkerFailure)
                .code()
        },
        WriterError::as_str,
    )
}

/// When the source's kinds are next due, as its worker reported it.
fn next_due(outcome: &Outcome) -> Option<chrono::DateTime<chrono::Utc>> {
    #[derive(serde::Deserialize)]
    struct Due {
        next_due: Option<chrono::DateTime<chrono::Utc>>,
    }
    serde_json::from_slice::<Due>(outcome.result_line()?)
        .ok()?
        .next_due
}

#[cfg(test)]
mod tests {
    use super::{Outcome, failure_code, retry_delay};
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;
    use std::time::Duration;

    #[test]
    fn a_failed_worker_is_logged_with_the_code_its_report_names() {
        let exited = |report: &str| {
            Ok(Some(Outcome::Exited {
                status: ExitStatus::from_raw(1 << 8),
                result: report.as_bytes().to_vec(),
            }))
        };
        let top = r#"{"error":"provider_invalid"}"#;
        let stats = serde_json::to_string(&crate::batch::KindStats::default()).unwrap();
        let read = format!(
            r#"{{"error":"provider_invalid","kinds":[{{"kind":"content","stats":{stats},"cache_hits":0,"cache_misses":0,"paid_calls":0,"provider_calls":0,"reserved_microusd":0}}]}}"#
        );
        let kinds = r#"{"kinds":[{"kind":"content","error":"provider_failure","paid_calls":0,"provider_calls":0,"reserved_microusd":0}]}"#;
        for (result, code) in [
            (exited(top), "provider_invalid"),
            (exited(kinds), "provider_failure"),
            (exited(r#"{"error":"private-exception"}"#), "worker_failure"),
            // A top-level code next to kinds that all read is not the source's failure.
            (exited(&read), "worker_failure"),
            (exited("not json"), "worker_failure"),
            (
                Ok(Some(Outcome::TimedOut(Duration::from_secs(1)))),
                "timed_out",
            ),
            (Ok(None), "worker_failure"),
            (Err(std::io::Error::other("spawn")), "worker_failure"),
        ] {
            assert_eq!(failure_code("fixture", &result), code);
        }
    }

    #[test]
    fn the_retry_delay_doubles_from_the_base_up_to_the_interval() {
        let interval = Duration::from_secs(600);
        let waits: Vec<u64> = (1..=6)
            .map(|failures| retry_delay(interval, failures).as_secs())
            .collect();
        assert_eq!(waits, [60, 120, 240, 480, 600, 600]);
        // An interval under the base is the whole wait, and a large count does not overflow.
        assert_eq!(
            retry_delay(Duration::from_secs(10), 3),
            Duration::from_secs(10)
        );
        assert_eq!(retry_delay(interval, u32::MAX), interval);
    }
}

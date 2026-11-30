//! Optional scheduling; all durable state remains in S3 and the published head.
use crate::worker::{Job, Running};
use crate::{Result, WriterError};
use fyrr_core::config::{DirectoryProvider, LoadedConfig};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

/// Logs a failed worker with the service's time of the failure and the time
/// its source is retried, both RFC 3339 in UTC.
#[allow(clippy::print_stderr)]
fn failed_worker(at: chrono::DateTime<chrono::Utc>, retry_at: chrono::DateTime<chrono::Utc>) {
    let format = |time: chrono::DateTime<chrono::Utc>| {
        time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
    };
    let line = format!(
        "writer_service event=worker_failed at={} retry_at={}\n",
        format(at),
        format(retry_at)
    );
    // One write, so a reader never sees part of the line.
    eprint!("{line}");
}

/// Workers have their existing independent process deadlines even during commits.
#[allow(clippy::print_stderr)]
pub async fn run(
    loaded: &LoadedConfig,
    path: &Path,
    jobs: usize,
    timeout: Duration,
) -> Result<serde_json::Value> {
    if jobs == 0 || timeout.is_zero() {
        return Err(WriterError::ConfigInvalid);
    }
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| WriterError::SignalUnavailable)?;
    let stop = Arc::new(AtomicBool::new(false));
    let requested = stop.clone();
    let mut shutdown = tokio::spawn(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = term.recv() => {},
        }
        requested.store(true, Ordering::Release);
    });
    // A change of the served head, which carries rejections, makes
    // every source due: a task of its own counts them, so that a long commit
    // does not delay them; the supervisor reads the count.
    let heads = Arc::new(AtomicU64::new(0));
    let watch = {
        let config = loaded.config.clone();
        let heads = heads.clone();
        let period = config.writer.commit.coalescing_timer.as_duration();
        let mut head = served(&config).await;
        tokio::spawn(async move {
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
        })
    };
    let metrics = match &loaded.config.writer.serve.metrics_listen {
        Some(address) => Some(
            fyrr_reader::metrics::listen(address)
                .await
                .map_err(|_| WriterError::MetricsListenUnavailable)?,
        ),
        None => None,
    };
    let (writes, mut queue) = crate::commit::Queue::new();
    let admin = crate::admin::start(&loaded.config, stop.clone(), writes).await?;
    let stopped = stop.clone();
    let config = loaded.config.clone();
    let path = path.to_owned();
    let observed = heads.clone();
    let supervisor = tokio::task::spawn_blocking(move || {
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
                            failed_worker(now, due[i]);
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
                        failed_worker(now, due[i]);
                    }
                }
                first = (i + 1) % config.sources.len();
            }
            std::thread::sleep(crate::worker::POLL);
        }
        // Running::drop kills and reaps only supervisor-owned worker groups.
        drop(running);
    });
    let mut timer =
        tokio::time::interval(loaded.config.writer.commit.coalescing_timer.as_duration());
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer.tick().await; // First publication waits for the configured coalescing period.
    // The committer's timer runs from here.
    eprintln!("writer_service event=started");
    let mut directory_timer =
        tokio::time::interval(loaded.config.identity.directory.sync_interval.as_duration());
    directory_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Whether it was said that the configured namespace does not exist.
    let mut missing = false;
    'serving: loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = directory_timer.tick(), if matches!(loaded.config.identity.directory.provider, DirectoryProvider::Keycloak|DirectoryProvider::Snapshot) => {
                if crate::directory_pull::pull(&loaded.config, timeout).await.is_err() {
                    eprintln!("writer_service event=directory_pull_failed");
                }
            },
            // The timer commits the configured namespace; the writes of the API wait
            // for no timer.
            timer_fired = round(&mut timer, &mut queue), if loaded.config.writer.serve.committer => {
                let namespaces = if timer_fired {
                    vec![loaded.config.clone()]
                } else {
                    queue.namespaces().iter().map(|name| crate::write_api::named(&loaded.config, name)).collect()
                };
                for config in namespaces {
                    let began = std::time::Instant::now();
                    let tick = if timer_fired {
                        crate::commit::commit_until_stopped(&config, false, Some(&stop)).await.map(|(_, tick)| tick)
                    } else {
                        crate::commit::direct(&config, &mut queue, &stop).await
                    };
                    let failed = tick.is_err();
                    let mut maintenance = None;
                    let outcome = match tick {
                        Ok(tick) => {
                            let outcome = if tick.published { "published" } else { "idle" };
                            eprintln!("writer_service event={outcome}");
                            maintenance = tick.maintenance;
                            if tick.published {
                                fyrr_reader::metrics::observe(&crate::telemetry::COMMIT_DURATION, &[], began.elapsed());
                            }
                            outcome
                        }
                        Err(WriterError::CommitterBusy) => {
                            eprintln!("writer_service event=committer_busy");
                            "busy"
                        }
                        // The write API may serve other namespaces only. A missing
                        // bucket is reported alike.
                        Err(WriterError::NamespaceUnavailable) if timer_fired => {
                            if !std::mem::replace(&mut missing, true) {
                                eprintln!("writer_service event=namespace_unavailable");
                            }
                            "idle"
                        }
                        Err(error) => {
                            eprintln!("writer_service event=commit_failed code={}", error.as_str());
                            "failed"
                        }
                    };
                    fyrr_reader::metrics::add(&crate::telemetry::COMMIT_ROUNDS, &[("outcome", outcome)], 1);
                    if stop.load(Ordering::Acquire) {
                        break 'serving;
                    }
                    // The tick judged this from the manifest it read anyway. A signal
                    // waits for the maintenance in progress, as it does for a commit group.
                    if let Some(config) = maintenance.filter(|_| loaded.config.writer.serve.maintenance) {
                        match crate::maintenance::maintain(&config).await {
                            Ok(done) => {
                                eprintln!("writer_service event=maintained");
                                for (step, key) in [("compaction", "compaction_steps"), ("index_merge", "index_merge_steps")] {
                                    let steps = done[key].as_i64().unwrap_or(0);
                                    fyrr_reader::metrics::add(&crate::telemetry::MAINTENANCE_STEPS, &[("step", step)], steps);
                                }
                            }
                            Err(WriterError::CommitterBusy) => eprintln!("writer_service event=committer_busy"),
                            Err(_) => eprintln!("writer_service event=maintenance_failed"),
                        }
                        if stop.load(Ordering::Acquire) {
                            break 'serving;
                        }
                    }
                    if !timer_fired {
                        queue.end(&config.namespace.name, failed);
                    }
                }
            }
        }
    }
    queue.close().await;
    stop.store(true, Ordering::Release);
    if let Some(metrics) = metrics {
        metrics.abort();
    }
    watch.abort();
    let _ = watch.await;
    if !shutdown.is_finished() {
        shutdown.abort();
        let _ = shutdown.await;
    }
    supervisor.await.map_err(|_| WriterError::WorkerFailure)?;
    if let Some(task) = admin {
        task.await.map_err(|_| WriterError::AdminServiceFailed)??;
    }
    Ok(serde_json::json!({"stopped":true}))
}

/// The next commit round: at the coalescing timer (`true`), or of the writes.
async fn round(timer: &mut tokio::time::Interval, queue: &mut crate::commit::Queue) -> bool {
    tokio::select! {
        _ = timer.tick() => true,
        () = queue.ready() => false,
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

/// When the source's kinds are next due, as its worker reported it.
fn next_due(outcome: &crate::worker::Outcome) -> Option<chrono::DateTime<chrono::Utc>> {
    let report: serde_json::Value = serde_json::from_slice(outcome.result_line()?).ok()?;
    serde_json::from_value(report["next_due"].clone()).ok()
}

#[cfg(test)]
mod tests {
    use super::retry_delay;
    use std::time::Duration;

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

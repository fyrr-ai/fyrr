//! Optional scheduling; all durable state remains in S3 and the published head.
use crate::maintenance::{Due, Outcome, Run};
use crate::worker::{Job, Running};
use crate::{Result, WriterError};
use fyrr_core::config::{Config, DirectoryProvider, LoadedConfig};
use std::collections::VecDeque;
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
    // The administration listener stops where `stop` is set.
    let stop_admin = tokio_util::sync::CancellationToken::new();
    let (requested, requested_admin) = (stop.clone(), stop_admin.clone());
    let mut shutdown = tokio::spawn(async move {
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
    let (writes, mut queue) = crate::commit::Queue::new();
    let admin = crate::admin::start(&loaded.config, stop_admin.clone(), writes).await?;
    let (found, mut idle) = tokio::sync::mpsc::channel(1);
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
    }));
    let mut timer =
        tokio::time::interval(loaded.config.writer.commit.coalescing_timer.as_duration());
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer.tick().await; // First publication waits for the configured coalescing period.
    // The committer's timer runs from here.
    eprintln!("writer_service event=started");
    let mut directory_timer =
        tokio::time::interval(loaded.config.identity.directory.sync_interval.as_duration());
    directory_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut runs = Runs::new();
    // The pinned dataset of each namespace's served version, between ticks.
    let pins = crate::commit::Pins::default();
    // The directory pull reads beside the loop. It takes the lease where its
    // timer fires, as it did inside the loop, and the loop leaves the configured
    // namespace alone until the pull ends, as when the pull ran in it: its
    // commit timer is not read (a tick it missed comes at once after the pull),
    // its writes and maintenance wait without asking for the lease, and they go
    // on at once when the pull gives it back. Other namespaces go on.
    let mut pull: Option<tokio::task::JoinHandle<Result<serde_json::Value>>> = None;
    'serving: loop {
        // Between two rounds no turn or commit of this loop holds a lease (admin
        // paths and sync workers take theirs outside it), and no directory pull
        // does: a test moves the clock only here (`fyrr_core::clock::park`, test
        // builds only).
        while pull.is_none() && fyrr_core::clock::park_wanted("maintenance") {
            tokio::time::sleep(crate::worker::POLL).await;
        }
        // A pull that ended is taken in before anything else.
        if pull
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
        {
            ended_pull(pulled(&mut pull).await);
            pull = None;
        }
        // The configured namespace is left alone while a pull holds its lease.
        let pulling = pull.is_some();
        tokio::select! {
            _ = &mut shutdown => break,
            _ = directory_timer.tick(), if !pulling && matches!(loaded.config.identity.directory.provider, DirectoryProvider::Keycloak|DirectoryProvider::Snapshot) => {
                match crate::lease::Held::acquire(&loaded.config).await {
                    Ok(lease) => {
                        let hold = queue.hold(&loaded.config.namespace.name);
                        let (config, stop) = (loaded.config.clone(), stop_admin.clone());
                        pull = Some(tokio::spawn(async move {
                            // Given back to the queue as the pull ends, panics included.
                            let _hold = hold;
                            crate::directory_pull::pull_held(&config, timeout, lease, Some(stop)).await
                        }));
                    }
                    Err(error) => eprintln!("writer_service event=directory_pull_failed code={}", error.as_str()),
                }
            },
            pulled = pulled(&mut pull), if pulling => {
                pull = None;
                ended_pull(pulled);
            },
            // One at a time, so that the timer and the writes pass between two of them. One that
            // got no turn for a while gives its place up.
            Some(found) = idle.recv(), if !runs.iter().any(|(_, run)| run.is_idle() && !run.waited_out()) => {
                runs.retain(|(_, run)| !run.waited_out());
                // A write that waits judges its namespace as it is published.
                if !queue.holds(&found.namespace) && !runs.iter().any(|(name, _)| *name == found.namespace) {
                    runs.push_back((found.namespace, Run::idle(&found.due, found.completed)));
                }
            },
            // The timer commits the configured namespace; the writes of the API wait
            // for no timer.
            // No turn of maintenance, of any namespace, while a pull runs: on
            // main none ran during it.
            round = next_round(&mut timer, &mut queue, !runs.is_empty() && !pulling, !pulling), if loaded.config.writer.serve.committer => {
                let namespaces = match round {
                    Round::Timer => vec![loaded.config.clone()],
                    Round::Writes => queue.namespaces().iter().map(|name| crate::write_api::named(&loaded.config, name)).collect(),
                    Round::Pause => Vec::new(),
                };
                let mut ended = Vec::new();
                for config in namespaces {
                    // The pull gave the configured namespace back during this
                    // round: it goes first, before any other turn.
                    if pulling && !queue.holding() {
                        break;
                    }
                    let name = &config.namespace.name;
                    let began = std::time::Instant::now();
                    let tick = if let Round::Timer = round {
                        crate::commit::commit_until_stopped(&config, false, Some(&stop), Some(&pins)).await.map(|(_, tick)| tick)
                    } else {
                        // While a pull holds the configured namespace, another
                        // namespace publishes one group a turn: the configured one
                        // waits for at most that group once the pull ends.
                        let one_group = pulling || runs.iter().any(|(of, run)| of == name && run.next_step());
                        crate::commit::direct(&config, &mut queue, one_group, &stop).await
                    };
                    let failed = tick.is_err();
                    let outcome = match tick {
                        Ok(tick) => {
                            let outcome = if tick.published { "published" } else { "idle" };
                            eprintln!("writer_service event={outcome}");
                            // The tick judged this from the manifest it read anyway. Of writes that
                            // gave up it read none.
                            if loaded.config.writer.serve.maintenance && (tick.published || matches!(round, Round::Timer)) {
                                note(&mut runs, name, &tick.maintenance);
                            }
                            if tick.published {
                                fyrr_reader::metrics::observe(&crate::telemetry::COMMIT_DURATION, &[], began.elapsed());
                            }
                            outcome
                        }
                        Err(WriterError::CommitterBusy) => {
                            eprintln!("writer_service event=committer_busy");
                            "busy"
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
                    if failed && matches!(round, Round::Writes) {
                        queue.end(name, true);
                    } else {
                        ended.push(name.clone());
                    }
                }
                let written = matches!(round, Round::Writes);
                if pulling {
                    // Maintenance waits for the pull's end; the configured
                    // namespace goes first once it is given back.
                    for name in ended {
                        queue.end(&name, false);
                    }
                    continue 'serving;
                }
                maintain(&loaded.config, &mut runs, &mut queue, written, &stop).await;
                if stop.load(Ordering::Acquire) {
                    break 'serving;
                }
                if written {
                    for name in ended {
                        queue.end(&name, false);
                    }
                }
            }
        }
    }
    queue.close().await;
    stop.store(true, Ordering::Release);
    stop_admin.cancel();
    // A pull ends its read at the stop and releases the lease.
    if let Some(pull) = pull {
        let _ = pull.await;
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
    if let Some(task) = admin {
        task.await.map_err(|_| WriterError::AdminServiceFailed)??;
    }
    Ok(serde_json::json!({"stopped":true}))
}

/// Logs a pull that failed.
#[allow(clippy::print_stderr)]
fn ended_pull(pulled: Result<serde_json::Value>) {
    if let Err(error) = pulled {
        eprintln!(
            "writer_service event=directory_pull_failed code={}",
            error.as_str()
        );
    }
}

/// The end of the running directory pull; never, without one.
async fn pulled(
    pull: &mut Option<tokio::task::JoinHandle<Result<serde_json::Value>>>,
) -> Result<serde_json::Value> {
    match pull {
        Some(task) => task.await.unwrap_or(Err(WriterError::DirectoryPullFailed)),
        None => std::future::pending().await,
    }
}

enum Round {
    /// The coalescing timer fired.
    Timer,
    /// There is a write of the API to publish.
    Writes,
    /// Nothing came for the gap in which another process takes a lease: maintenance goes on.
    Pause,
}

async fn next_round(
    timer: &mut tokio::time::Interval,
    queue: &mut crate::commit::Queue,
    maintains: bool,
    timed: bool,
) -> Round {
    tokio::select! {
        _ = timer.tick(), if timed => Round::Timer,
        () = queue.ready() => Round::Writes,
        () = tokio::time::sleep(crate::commit::GAP), if maintains => Round::Pause,
    }
}

/// The runs of maintenance that are not over, by namespace, the one whose turn is next first.
type Runs = VecDeque<(String, Run)>;

/// Begins the run of `namespace` that is `due`, unless it has one.
fn note(runs: &mut Runs, namespace: &str, due: &Due) {
    if let Some((_, run)) = runs.iter_mut().find(|(name, _)| name == namespace) {
        run.note(due);
    } else if due.any() {
        let mut run = Run::default();
        run.note(due);
        runs.push_back((namespace.to_owned(), run));
    }
}

/// A turn of each run, until a write waits: none goes before a write that waited behind one.
/// After a round of writes (`written`) only
/// what keeps a namespace bounded is done, one step of it, and what is overdue.
async fn maintain(
    config: &Config,
    runs: &mut Runs,
    queue: &mut crate::commit::Queue,
    written: bool,
    stop: &AtomicBool,
) {
    let (turned, took) = take_turns(config, runs, queue, written, stop).await;
    for (name, run) in runs.iter_mut() {
        if !turned.contains(name) {
            run.passed_over(took);
        }
    }
}

/// [`maintain`]: the namespaces that had a turn, and how long their turns took.
#[allow(clippy::print_stderr)]
async fn take_turns(
    config: &Config,
    runs: &mut Runs,
    queue: &mut crate::commit::Queue,
    written: bool,
    stop: &AtomicBool,
) -> (Vec<String>, Duration) {
    let (mut turned, mut took) = (Vec::new(), Duration::ZERO);
    let waits = |queue: &mut crate::commit::Queue| {
        stop.load(Ordering::Acquire) || crate::write_api::schema_change_waits() || queue.waits()
    };
    if !written && waits(queue) {
        return (turned, took);
    }
    for _ in 0..runs.len() {
        if queue.passed() {
            break;
        }
        let Some((name, mut run)) = runs.pop_front() else {
            break;
        };
        let one_step = written && !run.overdue();
        // Another process has the lease, which a write of this one is to get next.
        if one_step && !run.next_step() || queue.asks(&name) {
            runs.push_back((name, run));
            continue;
        }
        let namespace = crate::write_api::named(config, &name);
        let began = std::time::Instant::now();
        let turn =
            crate::maintenance::turn(&namespace, &mut run, one_step, &mut || waits(queue)).await;
        took += began.elapsed();
        turned.push(name.clone());
        queue.pass();
        match turn {
            Ok(Outcome::Completed) => eprintln!("writer_service event=maintained"),
            Ok(Outcome::Ended) => {}
            Ok(Outcome::GoesOn) => runs.push_back((name, run)),
            Err(WriterError::CommitterBusy) => {
                eprintln!("writer_service event=committer_busy");
                // What another process works on is not idle.
                if !run.is_idle() {
                    runs.push_back((name, run));
                }
            }
            Err(WriterError::StorageUnavailable)
                if run.is_idle()
                    && matches!(
                        fyrr_reader::storage::optional_head(&namespace).await,
                        Ok(None)
                    ) => {}
            Err(_) => eprintln!("writer_service event=maintenance_failed"),
        }
        if waits(queue) {
            break;
        }
    }
    (turned, took)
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
    use super::{Due, Runs, maintain, note, retry_delay};
    use crate::WriterError;
    use crate::commit::{Queue, direct};
    use crate::lease::Held;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    /// No turn begins before a write that is to be published, unless it comes after a round and
    /// the write waited behind none, nor in a namespace whose lease a write of it asks for. A turn
    /// that begins here fails, as the namespace has no policy, and its run is forgotten.
    #[tokio::test]
    async fn a_turn_does_not_go_before_a_write_that_waits() {
        let (config, root) = crate::lease::tests::local_config("turns");
        crate::lease::tests::put_head(&config).await;
        let name = config.namespace.name.as_str();
        let stop = AtomicBool::new(false);
        let run = || {
            let mut runs = Runs::new();
            let due = Due {
                step: true,
                ..Default::default()
            };
            note(&mut runs, name, &due);
            runs
        };
        let begins = async |queue: &mut Queue, written| {
            let mut runs = run();
            maintain(&config, &mut runs, queue, written, &stop).await;
            runs.is_empty()
        };
        let (writes, mut queue) = Queue::new();
        assert!(begins(&mut queue, false).await);
        let (waits, _answer) = crate::commit::direct::tests::write(&config, "");
        assert!(writes.send(waits).is_ok());
        assert!(!begins(&mut queue, false).await, "the timer fired");
        assert!(begins(&mut queue, true).await, "it came meanwhile");
        assert!(
            !begins(&mut queue, true).await,
            "it waited behind that turn"
        );

        // Another process has the lease: the namespace is asked for it.
        let other = Held::acquire(&config).await.unwrap();
        let busy = direct(&config, &mut queue, false, &stop).await.err();
        assert_eq!(busy, Some(WriterError::CommitterBusy));
        queue.end(name, true);
        other.release().await.unwrap();
        assert!(!begins(&mut queue, false).await);
        queue.close().await;
        std::fs::remove_dir_all(root).unwrap();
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

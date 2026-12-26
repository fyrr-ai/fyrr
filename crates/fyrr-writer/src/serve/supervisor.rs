//! Source workers run independently of the namespace commit loop.
use crate::failures::{Failure, Recorder};
use crate::worker::{Diagnostic, Job, Outcome, Running};
use chrono::{DateTime, TimeDelta, Utc};
use fyrr_core::config::{Config, SourceConfig};
use fyrr_core::connector::SyncKind;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

#[derive(Clone, Copy)]
enum Due {
    At(DateTime<Utc>),
    Running,
    // A worker started before a clock rollback must finish before we retry it.
    Stale,
}

#[derive(Clone)]
struct Schedule {
    due: Due,
    // Head changes wake successful sources but never bypass failure backoff.
    started: u64,
    failures: u32,
    // A spawn failure counts for health but does not advance the retry backoff.
    reported_failed: bool,
    // What the source's worker reads: every kind if empty. When one ended
    // without a report, the retry begins with a worker of the rights alone,
    // which content that is stopped each time would keep from being read.
    kinds: Vec<SyncKind>,
}

impl Schedule {
    fn report_failure(&mut self, failed: bool) {
        if self.reported_failed != failed {
            self.reported_failed = failed;
            fyrr_reader::metrics::add(
                &crate::telemetry::FAILED_SOURCES,
                &[],
                if failed { 1 } else { -1 },
            );
        }
    }

    fn finish(
        &mut self,
        source: &SourceConfig,
        now: DateTime<Utc>,
        result: &std::io::Result<Option<Outcome>>,
        reported: bool,
    ) -> Option<DateTime<Utc>> {
        let failed = !matches!(result, Ok(Some(outcome)) if outcome.failure().is_none());
        let read = std::mem::take(&mut self.kinds);
        let rights_alone = !read.is_empty();
        if !reported {
            self.kinds = crate::sync::unread_rights(source, &read);
        }
        // A worker of the rights alone is no turn of the source: the whole
        // source follows at once, or after the first delay if it failed.
        let failures = if rights_alone {
            1
        } else {
            self.report_failure(failed);
            self.failures = if failed {
                self.failures.saturating_add(1)
            } else {
                0
            };
            self.failures
        };
        let due = if matches!(self.due, Due::Stale) || (rights_alone && !failed) {
            now
        } else if let Ok(Some(outcome)) = result
            && !failed
            && let Some(next) = next_due(outcome)
        {
            next
        } else {
            // A successful worker without a schedule retries at the base delay.
            let i = &source.intervals;
            let shortest = [i.permissions, i.members]
                .into_iter()
                .flatten()
                .fold(i.content.min(i.reconcile), Ord::min);
            let mut delay = retry_delay(shortest.as_duration(), failures);
            if !reported && (rights_alone || !self.kinds.is_empty()) {
                // The worker may have left behind the lease of the rights that
                // the next one reads.
                delay = delay.max(fyrr_storage::lease_ttl());
            }
            now + TimeDelta::from_std(delay).unwrap_or_default()
        };
        self.due = Due::At(due);
        failed.then_some(due)
    }
}

pub(super) struct Observer<'a> {
    pub(super) metrics: Option<(crate::telemetry::SourceReads, super::health::Health)>,
    pub(super) folder: Option<&'a super::FolderRecovery>,
}

impl Observer<'_> {
    fn finished(&mut self, index: usize, report: Option<&crate::sync::PreparedReport>) {
        if let Some((reads, health)) = &mut self.metrics {
            health.finished(index, report);
            if let Some(report) = report {
                reads.observe(index, report, fyrr_core::clock::now());
            }
        }
        if let Some(folder) = self.folder {
            folder.observe(report);
        }
    }
}

pub(super) fn run(
    config: &Config,
    path: &Path,
    jobs: usize,
    timeout: Duration,
    stopped: &AtomicBool,
    observed: &AtomicU64,
    mut observer: Observer<'_>,
) -> impl Iterator<Item = Running> {
    let memory = config.writer.worker_memory_max_bytes.as_u64();
    let embedding_cap = config.embedding.spend.as_ref().map(|s| s.limit_microusd);
    let count = config.sources.len();
    let mut schedules = vec![
        Schedule {
            due: Due::At(fyrr_core::clock::now()),
            started: 0,
            failures: 0,
            reported_failed: false,
            kinds: Vec::new(),
        };
        count
    ];
    let records = Recorder::new(config);
    let mut running = Vec::<(usize, Running)>::new();
    let mut first = 0;
    let mut last = fyrr_core::clock::now();
    while !stopped.load(Ordering::Relaxed) {
        let heads = observed.load(Ordering::Acquire);
        let now = fyrr_core::clock::now();
        if now < last {
            for schedule in &mut schedules {
                schedule.due = match schedule.due {
                    Due::At(_) => Due::At(now),
                    Due::Running | Due::Stale => Due::Stale,
                };
            }
        }
        last = now;
        running.retain_mut(|(i, worker)| {
            let result = worker.poll();
            if let (Some((_, health)), Some(progress)) =
                (&mut observer.metrics, &mut worker.progress)
            {
                for (kind, event) in SyncKind::ALL.into_iter().zip(&mut progress.events) {
                    if let Some(event) = event.take() {
                        health.progress(*i, kind, event, now.timestamp_millis());
                    }
                }
            }
            match result {
                Ok(None) => true,
                result => {
                    let source = &config.sources[*i];
                    let line = match &result {
                        Ok(Some(outcome)) => outcome.result_line(),
                        _ => None,
                    };
                    let report =
                        line.and_then(|line| crate::sync::prepared_report(&source.id, line));
                    observer.finished(*i, report.as_ref());
                    let schedule = &mut schedules[*i];
                    let rights_alone = !schedule.kinds.is_empty();
                    if let Some(due) = schedule.finish(source, now, &result, report.is_some()) {
                        let failure = failure(report.as_ref(), &result, now, due);
                        failed_worker(now, due, &source.id, failure.codes());
                        records.failed(source, failure);
                    } else if !rights_alone && let Some(report) = report {
                        records.completed(source, &report);
                    }
                    false
                }
            }
        });
        // Resume after the last launch attempt so each source gets a turn.
        let start = first;
        for k in 0..count {
            if running.len() >= jobs {
                break;
            }
            let i = (start + k) % count;
            let schedule = &mut schedules[i];
            let Due::At(due) = schedule.due else { continue };
            if due > now && (schedule.started == heads || schedule.failures > 0) {
                continue;
            }
            let source = &config.sources[i];
            schedule.started = heads;
            let job = Job::Sync {
                config: path.to_owned(),
                source: source.id.clone(),
                kinds: schedule.kinds.clone(),
                prepare: true,
                embedding_cap,
                full: false,
                due: true,
            };

            match Running::spawn_with_memory(&job, timeout, memory) {
                Ok(worker) => {
                    schedule.due = Due::Running;
                    running.push((i, worker));
                }
                Err(_) => {
                    schedule.report_failure(true);
                    observer.finished(i, None);
                    let retry = now + TimeDelta::seconds(1);
                    schedule.due = Due::At(retry);
                    let failure = Failure::new(None, Diagnostic::WorkerFailure, now, Some(retry));
                    failed_worker(now, retry, &source.id, failure.codes());
                    records.failed(source, failure);
                }
            }
            first = (i + 1) % count;
        }
        std::thread::sleep(crate::worker::POLL);
    }
    // Dropping these reaps only the supervisor's worker groups.
    running.into_iter().map(|(_, worker)| worker)
}

/// Logs a failed worker ([`failed_line`]).
#[allow(clippy::print_stderr)]
fn failed_worker(
    at: DateTime<Utc>,
    retry_at: DateTime<Utc>,
    source: &str,
    failure: (&str, Option<&str>),
) {
    // One write, so a reader never sees part of the line.
    eprint!("{}", failed_line(at, retry_at, source, failure));
}

/// The line of a failed worker: the service's time of the failure and the time
/// its source is retried, both RFC 3339 in UTC, its source, its closed code
/// and, when it is known why the provider failed, the closed code of that.
fn failed_line(
    at: DateTime<Utc>,
    retry_at: DateTime<Utc>,
    source: &str,
    (code, cause): (&str, Option<&str>),
) -> String {
    let format = |time: DateTime<Utc>| time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let cause = cause.map_or(String::new(), |cause| format!(" cause={cause}"));
    format!(
        "writer_service event=worker_failed at={} retry_at={} source={source} code={code}{cause}\n",
        format(at),
        format(retry_at)
    )
}

/// The wait before a source's next worker after `failures` consecutive failed
/// ones (at least 1): 60 s, doubling with each failure, never beyond the
/// source's shortest interval; an interval under 60 s is the whole wait.
fn retry_delay(interval: Duration, failures: u32) -> Duration {
    let base = Duration::from_secs(60).min(interval);
    base.saturating_mul(2u32.saturating_pow(failures.saturating_sub(1)))
        .min(interval)
}

fn failure(
    report: Option<&crate::sync::PreparedReport>,
    result: &std::io::Result<Option<Outcome>>,
    at: DateTime<Utc>,
    retry_at: DateTime<Utc>,
) -> Failure {
    let fallback = result
        .as_ref()
        .ok()
        .and_then(Option::as_ref)
        .and_then(Outcome::failure)
        .unwrap_or(Diagnostic::WorkerFailure);
    Failure::new(report, fallback, at, Some(retry_at))
}

/// When the source's kinds are next due, as its worker reported it.
fn next_due(outcome: &Outcome) -> Option<DateTime<Utc>> {
    #[derive(serde::Deserialize)]
    struct Report {
        next_due: Option<DateTime<Utc>>,
    }
    serde_json::from_slice::<Report>(outcome.result_line()?)
        .ok()?
        .next_due
}

#[cfg(test)]
mod tests {
    use super::{Due, Outcome, Schedule, SourceConfig, failed_line, failure, retry_delay};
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
        let kind = |error: &str, cause: &str| {
            format!(
                r#"{{"kinds":[{{"kind":"content","error":"{error}","paid_calls":0,"provider_calls":0,"reserved_microusd":0{cause}}}]}}"#
            )
        };
        let at = chrono::DateTime::from_timestamp(0, 0).unwrap();
        let retry_at = chrono::DateTime::from_timestamp(60, 0).unwrap();
        for (result, logged) in [
            (exited(top), "code=provider_invalid"),
            (
                exited(r#"{"error":"provider_invalid","cause":"python_unavailable"}"#),
                "code=provider_invalid cause=python_unavailable",
            ),
            (
                exited(&kind("provider_failure", "")),
                "code=provider_failure",
            ),
            (
                exited(&kind("provider_failure", r#","cause":"sdk_unavailable""#)),
                "code=provider_failure cause=sdk_unavailable",
            ),
            (
                exited(&kind("provider_failure", r#","cause":"protocol_mismatch""#)),
                "code=provider_failure cause=protocol_mismatch",
            ),
            (
                exited(&kind(
                    "provider_failure",
                    r#","cause":"github_rate_wait_budget""#,
                )),
                "code=provider_failure cause=github_rate_wait_budget",
            ),
            // Only a closed code is logged, never a report's text.
            (
                exited(&kind(
                    "provider_failure",
                    r#","cause":"/home/user/.venv secret""#,
                )),
                "code=provider_failure cause=python_failure",
            ),
            (
                exited(&kind("scratch_unavailable", "")),
                "code=scratch_unavailable",
            ),
            // A cause names only a failure of the provider.
            (
                exited(&kind(
                    "storage_unavailable",
                    r#","cause":"sdk_unavailable""#,
                )),
                "code=storage_unavailable",
            ),
            (
                exited(r#"{"error":"private-exception"}"#),
                "code=worker_failure",
            ),
            // A top-level code next to kinds that all read is not the source's failure.
            (exited(&read), "code=worker_failure"),
            (exited("not json"), "code=worker_failure"),
            (
                Ok(Some(Outcome::TimedOut(Duration::from_secs(1)))),
                "code=timed_out",
            ),
            (Ok(None), "code=worker_failure"),
            (Err(std::io::Error::other("spawn")), "code=worker_failure"),
        ] {
            let report = result
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .and_then(Outcome::result_line)
                .and_then(|line| crate::sync::prepared_report("fixture", line));
            let failure = failure(report.as_ref(), &result, at, retry_at);
            assert_eq!(
                failed_line(at, retry_at, "fixture", failure.codes()),
                format!(
                    "writer_service event=worker_failed at=1970-01-01T00:00:00.000000Z \
                     retry_at=1970-01-01T00:01:00.000000Z source=fixture {logged}\n"
                )
            );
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

    /// The rights are read alone after a worker that was killed, when the lease
    /// that it may have left is over, however short the source's intervals are.
    #[test]
    fn the_rights_wait_for_the_lease_of_a_killed_worker() {
        type Ended = std::io::Result<Option<Outcome>>;
        let source = |permissions: &str| -> SourceConfig {
            serde_json::from_value(serde_json::json!({
                "id": "s",
                "type": "t",
                "permissions": permissions,
                "intervals": {"content": "35s", "permissions": "15m"},
            }))
            .unwrap()
        };
        let killed = || -> Ended { Ok(Some(Outcome::TimedOut(Duration::from_secs(1)))) };
        let exited = |code: i32| -> Ended {
            Ok(Some(Outcome::Exited {
                status: ExitStatus::from_raw(code << 8),
                result: b"{}".to_vec(),
            }))
        };
        // How a worker ended and whether it reported. Then the seconds until the
        // next one, whether that reads the rights alone, and the failures.
        let synced = vec![
            (killed(), false, 60, true, 1),
            (killed(), false, 60, false, 1),
            (killed(), false, 60, true, 2),
            (exited(0), true, 0, false, 2),
            (exited(1), true, 35, false, 3),
        ];
        let fixed = vec![(killed(), false, 35, false, 1)];
        let now = chrono::DateTime::from_timestamp(0, 0).unwrap();
        for (permissions, turns) in [("sync", synced), ("fixed", fixed)] {
            let mut schedule = Schedule {
                due: Due::Running,
                started: 0,
                failures: 0,
                reported_failed: false,
                kinds: Vec::new(),
            };
            for (result, reported, wait, rights_alone, failures) in turns {
                schedule.finish(&source(permissions), now, &result, reported);
                let Due::At(due) = schedule.due else {
                    panic!("no next worker");
                };
                assert_eq!((due - now).num_seconds(), wait, "{permissions}, {failures}");
                assert_eq!(!schedule.kinds.is_empty(), rights_alone);
                assert_eq!(schedule.failures, failures);
            }
        }
    }
}

//! Source workers run independently of the namespace commit loop.
use crate::WriterError;
use crate::worker::{Diagnostic, Job, Outcome, Running};
use chrono::{DateTime, TimeDelta, Utc};
use fyrr_core::config::{Config, SourceConfig};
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

#[derive(Clone, Copy)]
struct Schedule {
    due: Due,
    // Head changes wake successful sources but never bypass failure backoff.
    started: u64,
    failures: u32,
}

impl Schedule {
    fn finish(
        &mut self,
        source: &SourceConfig,
        now: DateTime<Utc>,
        result: std::io::Result<Option<Outcome>>,
    ) {
        let failed = !matches!(&result, Ok(Some(outcome)) if outcome.failure().is_none());
        self.failures = if failed {
            self.failures.saturating_add(1)
        } else {
            0
        };
        let due = if matches!(self.due, Due::Stale) {
            now
        } else if let Ok(Some(outcome)) = &result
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
            now + TimeDelta::from_std(retry_delay(shortest.as_duration(), self.failures))
                .unwrap_or_default()
        };
        self.due = Due::At(due);
        if failed {
            failed_worker(now, due, &source.id, failure_code(&source.id, &result));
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
) {
    let memory = config.writer.worker_memory_max_bytes.as_u64();
    let embedding_cap = config.embedding.spend.as_ref().map(|s| s.limit_microusd);
    let count = config.sources.len();
    let mut schedules = vec![
        Schedule {
            due: Due::At(fyrr_core::clock::now()),
            started: 0,
            failures: 0
        };
        count
    ];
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
        running.retain_mut(|(i, worker)| match worker.poll() {
            Ok(None) => true,
            result => {
                schedules[*i].finish(&config.sources[*i], now, result);
                false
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
                kinds: Vec::new(),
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
                    let retry = now + TimeDelta::seconds(1);
                    schedule.due = Due::At(retry);
                    failed_worker(now, retry, &source.id, Diagnostic::WorkerFailure.code());
                }
            }
            first = (i + 1) % count;
        }
        std::thread::sleep(crate::worker::POLL);
    }
    // Dropping running reaps only the supervisor's worker groups.
}

/// Logs a failed worker with the service's time of the failure and the time
/// its source is retried, both RFC 3339 in UTC, its source and its closed code.
#[allow(clippy::print_stderr)]
fn failed_worker(at: DateTime<Utc>, retry_at: DateTime<Utc>, source: &str, code: &str) {
    let format = |time: DateTime<Utc>| time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let line = format!(
        "writer_service event=worker_failed at={} retry_at={} source={source} code={code}\n",
        format(at),
        format(retry_at)
    );
    // One write, so a reader never sees part of the line.
    eprint!("{line}");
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
    outcome
        .result_line()
        .and_then(|line| crate::sync::prepared_report(source, line))
        .and_then(|report| {
            (report.kinds.iter().flatten())
                .find_map(|kind| kind.error)
                .or(report.error)
        })
        .map(WriterError::as_str)
        .or_else(|| outcome.failure().map(|failure| failure.code()))
        .unwrap_or(Diagnostic::WorkerFailure.code())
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

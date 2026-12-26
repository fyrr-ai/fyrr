//! One clock per scheduled kind. Only the supervisor changes them. The
//! listener sees just the earliest deadline for each source, in UTC millis.
use crate::worker::Progress;
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

struct Read {
    active: bool,
    grace: i64,
    completed: Option<i64>,
    batch: Option<i64>,
    saved: Option<i64>,
}

pub(super) struct Health {
    started: i64,
    reads: Vec<BTreeMap<SyncKind, Read>>,
    deadlines: Arc<[AtomicI64]>,
}

impl Health {
    pub(super) fn new(config: &Config) -> Self {
        let started = fyrr_core::clock::now().timestamp_millis();
        let reads = config
            .sources
            .iter()
            .map(|source| {
                SyncKind::ALL
                    .into_iter()
                    .filter_map(|kind| {
                        let interval = crate::sync::interval(source, kind)?;
                        let grace = i64::try_from(interval.as_millis())
                            .unwrap_or(i64::MAX)
                            .saturating_mul(3);
                        Some((
                            kind,
                            Read {
                                // A queued worker has yet to discover optional kinds.
                                active: kind == SyncKind::Content,
                                grace,
                                completed: None,
                                batch: None,
                                saved: None,
                            },
                        ))
                    })
                    .collect()
            })
            .collect();
        let health = Self {
            started,
            reads,
            deadlines: (0..config.sources.len())
                .map(|_| AtomicI64::new(0))
                .collect(),
        };
        for index in 0..health.reads.len() {
            health.publish(index);
        }
        health
    }

    pub(super) fn route(&self) -> axum::routing::MethodRouter {
        let deadlines = self.deadlines.clone();
        axum::routing::get(move || async move {
            use axum::http::StatusCode;
            let now = fyrr_core::clock::now().timestamp_millis();
            if deadlines.iter().any(|at| at.load(Ordering::Relaxed) <= now) {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::OK
            }
        })
    }

    fn publish(&self, index: usize) {
        let next = self.reads[index]
            .values()
            .filter(|read| read.active)
            .map(|read| {
                read.completed
                    .or(read.batch.max(read.saved))
                    .unwrap_or(self.started)
                    .saturating_add(read.grace)
            })
            .min()
            .unwrap_or(i64::MAX);
        self.deadlines[index].store(next, Ordering::Relaxed);
    }

    pub(super) fn progress(&mut self, index: usize, kind: SyncKind, event: Progress, now: i64) {
        let reads = &mut self.reads[index];
        let Some(read) = reads.get_mut(&kind) else {
            return;
        };
        read.active = true;
        match event {
            Progress::Scheduled => {}
            Progress::Saved => read.saved = Some(now),
            Progress::Batch => read.batch = Some(now),
            Progress::Complete => read.completed = Some(now),
            Progress::Failed => read.batch = None,
        }
        self.publish(index);
    }

    // A worker that died mid-read must not leave a provisional batch behind.
    pub(super) fn finished(&mut self, index: usize, report: Option<&crate::sync::PreparedReport>) {
        let reads = &mut self.reads[index];
        for read in reads.values_mut() {
            read.batch = None;
        }
        // A nonblocking notification may be dropped. The final report
        // carries the actual completion time, never the end of another kind.
        let now = fyrr_core::clock::now();
        for outcome in report.and_then(|r| r.kinds.as_deref()).unwrap_or_default() {
            if outcome.error == Some(crate::WriterError::SourceRetired) {
                reads.clear();
                break;
            }
            let Some(read) = reads.get_mut(&outcome.kind) else {
                continue;
            };
            read.active = true;
            if outcome.error.is_none()
                && let Some(at) = outcome.last_read_at
                && at <= now
                && at.timestamp_millis() >= self.started
            {
                read.completed = Some(at.timestamp_millis());
            }
        }
        self.publish(index);
    }
}

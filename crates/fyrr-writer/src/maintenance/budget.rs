//! The step cost model: what a maintenance step may take within its time budget.

use crate::{Result, WriterError};

use chrono::Utc;
use fyrr_core::config::Config;
use fyrr_core::knobs::Knob;
use lance_index::vector::ivf::builder::recommended_num_partitions;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

// Rows × partitions × dimensions that a step encodes per second: a row is compared with every
// centroid of the model. The slowest step measured on #319, its own work included: 150,000 rows
// of 128 dimensions against 4,096 partitions in 104.0 s (350,000 rows took 80-108 s), on `writer
// maintain`, cores 0-3, `writer.threads = 2`, a host at load 10 to 20. Re-measure with
// `scripts/bench-scale` when the step changes.
pub(super) const ENCODE_DISTANCES_PER_SECOND: f64 = 750e6;
// Partitions² × `VECTOR_SAMPLE_RATE` × dimensions that training computes per second: k-means over
// the sample and its loss against every centroid. Measured on #319: 4,096 partitions × 64 × 128
// dimensions in 66-101 s, and 1,090 × 128 × 128 in 14.2 s.
pub(super) const TRAIN_DISTANCES_PER_SECOND: f64 = 1.3e9;
// Rows × dimensions that a step copies per second into one segment. The slowest measured on #319:
// 3,000,000 rows of 128 dimensions in 37.7 s on a host at load 20.
pub(super) const COPY_DIMENSIONS_PER_SECOND: f64 = 9.6e6;
// Bytes of data files that a compaction reads, writes again and adds to every index per second,
// against small models. The slowest step measured on #332: 80,000 rows of 500 words, 293 MB, in
// 19.1 s, a debug build on tmpfs, a host at load 20; a third less for slower storage.
pub(super) const REWRITE_BYTES_PER_SECOND: f64 = 10e6;
// Bytes of full-text index files that a step merges into one segment per second: it decodes the
// postings of every partition it merges and writes them again, so its time follows the bytes and
// not the rows (a row of 240 words costs ten of 24). The slowest step measured on #319: 3,000,000
// rows of 24 words, about 231 MB once merged, in 110.8 s, Lance 14, a host at load 10 to 20. On
// Lance 15 a debug build merged 13 to 38 MB a second (#381). Re-measure with `scripts/bench-scale`:
// a higher rate only makes the next run merge what there is into larger segments.
pub(super) const TEXT_BYTES_PER_SECOND: f64 = 2e6;
// Rows × names of scalar indexes that a merge of all their segments rewrites per second. The
// slowest measured on #377: 3,000,000 rows of one index in 28.1 s.
pub(super) const SCALAR_ROWS_PER_SECOND: f64 = 3e6 / 28.1;
// The seconds a step that merges several scalar indexes at once may take: a write waits behind
// it (#1098). One index that costs more merges alone, as before.
pub(super) const SCALAR_GROUP_SECONDS: f64 = 1.0;
// A vector index gets a new model when its rows ask for this many times the partitions of the
// model it has, or for Lance's ceiling: each model serves until the rows about double.
pub(super) const MODEL_GROWTH: usize = 2;

/// The work of one maintenance step, priced by `step_cost`.
#[derive(Clone, Copy)]
pub(super) enum Work<'a> {
    /// Rows encoded into every vector index of `models`, each `(partitions, dimensions)`: an
    /// encode step, the encoding of a step that trains, or a compaction.
    Encode {
        rows: u64,
        models: &'a [(usize, usize)],
    },
    /// Data files read, written as new ones and added to the indexes that are no vector index.
    Rewrite { bytes: u64 },
    /// Rows of `dimensions` copied into one segment.
    Copy { rows: u64, dimensions: usize },
    /// Full-text segments of `rows`, whose files hold `bytes`, merged into one.
    Text { rows: u64, bytes: u64 },
    /// Scalar indexes of `names`, each merged whole over `rows`.
    Scalar { rows: u64, names: u64 },
    /// Training a model of `partitions` of `dimensions` on `VECTOR_SAMPLE_RATE` vectors each.
    Train {
        partitions: usize,
        dimensions: usize,
    },
}

/// The seconds `work` takes at the slowest rates measured, the one estimate every step, the
/// compaction and `due` decide by. With [`Knob::StepRows`] (debug builds) an encoded, copied or
/// merged row costs one and the rest nothing, so that a test does not depend on how fast its host
/// is.
pub(super) fn step_cost(work: Work) -> f64 {
    let test = Knob::StepRows.value::<u64>().is_some();
    match work {
        Work::Encode { rows, models } if test => (rows * models.len().max(1) as u64) as f64,
        Work::Encode { rows, models } => {
            models
                .iter()
                .map(|&(partitions, dimensions)| rows as f64 * (partitions * dimensions) as f64)
                .sum::<f64>()
                / ENCODE_DISTANCES_PER_SECOND
        }
        Work::Copy { rows, .. } if test => rows as f64,
        Work::Text { rows, bytes } if test => Knob::TextRowBytes
            .value::<f64>()
            .map_or(rows as f64, |row| bytes as f64 / row),
        Work::Scalar { rows, names } if test => (rows * names) as f64,
        Work::Train { .. } | Work::Rewrite { .. } if test => 0.0,
        Work::Scalar { rows, names } => (rows * names) as f64 / SCALAR_ROWS_PER_SECOND,
        Work::Rewrite { bytes } => bytes as f64 / REWRITE_BYTES_PER_SECOND,
        Work::Copy { rows, dimensions } => {
            rows as f64 * dimensions as f64 / COPY_DIMENSIONS_PER_SECOND
        }
        Work::Text { bytes, .. } => bytes as f64 / TEXT_BYTES_PER_SECOND,
        Work::Train {
            partitions,
            dimensions,
        } => {
            (partitions * partitions * crate::commit::VECTOR_SAMPLE_RATE * dimensions) as f64
                / TRAIN_DISTANCES_PER_SECOND
        }
    }
}

/// What a step's main work may cost: half of `step_max_duration`, in the units of `step_cost`.
/// The other half covers opening the segments, writing the version and publishing it.
pub(super) fn step_budget(config: &Config) -> f64 {
    Knob::StepRows.value::<u64>().map_or_else(
        || {
            config
                .writer
                .maintenance
                .step_max_duration
                .as_duration()
                .as_secs_f64()
                / 2.0
        },
        |rows| rows as f64,
    )
}

/// What a step that merges several scalar indexes may cost: `step_budget`, and no more than
/// `SCALAR_GROUP_SECONDS` outside tests.
pub(super) fn scalar_group_budget(config: &Config) -> f64 {
    let budget = step_budget(config);
    match Knob::StepRows.value::<u64>() {
        Some(_) => budget,
        None => budget.min(SCALAR_GROUP_SECONDS),
    }
}

/// Cooperative deadline for a maintenance step (`step_max_duration`).
///
/// Read-only planning phases may be bounded with [`Self::within`]; destructive
/// cleanup loops check [`Self::exceeded`] between bounded chunks so an active
/// `io::delete_all` or `lease.publish` is never dropped mid-flight.
#[derive(Clone, Copy)]
pub(crate) struct StepDeadline {
    at: tokio::time::Instant,
}

impl StepDeadline {
    pub(crate) fn start(config: &Config) -> Self {
        Self {
            at: tokio::time::Instant::now()
                + config.writer.maintenance.step_max_duration.as_duration(),
        }
    }

    pub(crate) fn exceeded(self) -> bool {
        tokio::time::Instant::now() >= self.at
    }

    /// Runs a cancel-safe read/planning future up to this step's deadline.
    pub(crate) async fn within<T>(self, work: impl Future<Output = Result<T>>) -> Result<T> {
        if self.exceeded() {
            return Err(WriterError::MaintenanceStepDeadline);
        }
        tokio::time::timeout_at(self.at, Box::pin(work))
            .await
            .unwrap_or(Err(WriterError::MaintenanceStepDeadline))
    }
}

struct StepGuard {
    deadline: tokio::time::Instant,
    critical: AtomicBool,
}

tokio::task_local! {
    static STEP_GUARD: Arc<StepGuard>;
}

/// Prevents an enclosing [`within_step`] from cancelling the future until dropped.
pub(crate) struct CriticalGuard {
    guard: Option<Arc<StepGuard>>,
}

impl Drop for CriticalGuard {
    fn drop(&mut self) {
        if let Some(guard) = &self.guard {
            guard.critical.store(false, Ordering::Release);
        }
    }
}

/// Marks the start of an uncancellable critical section (head CAS publication)
/// inside [`within_step`]. Fails with `MaintenanceStepDeadline` if the step
/// deadline has already expired before the critical section begins; once
/// entered, [`within_step`] waits for it to complete instead of dropping it
/// mid-flight.
pub(crate) fn enter_critical() -> Result<CriticalGuard> {
    let guard = STEP_GUARD.try_with(Arc::clone).ok();
    if let Some(guard) = &guard {
        if tokio::time::Instant::now() >= guard.deadline {
            return Err(WriterError::MaintenanceStepDeadline);
        }
        guard.critical.store(true, Ordering::Release);
    }
    Ok(CriticalGuard { guard })
}

/// `work` as one step: it ends after `step_max_duration`, unless it has
/// entered an uncancellable critical section via [`enter_critical`], which is
/// always allowed to complete.
pub(super) async fn within_step<T>(
    config: &Config,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let deadline =
        tokio::time::Instant::now() + config.writer.maintenance.step_max_duration.as_duration();
    let guard = Arc::new(StepGuard {
        deadline,
        critical: AtomicBool::new(false),
    });
    let mut work = Box::pin(work);
    Box::pin(STEP_GUARD.scope(guard.clone(), async move {
        let sleep = tokio::time::sleep_until(deadline);
        tokio::pin!(sleep);
        let mut expired = false;
        std::future::poll_fn(|cx| {
            if let Poll::Ready(result) = work.as_mut().poll(cx) {
                return Poll::Ready(result);
            }
            if !expired && sleep.as_mut().poll(cx).is_ready() {
                expired = true;
            }
            if expired && !guard.critical.load(Ordering::Acquire) {
                return Poll::Ready(Err(WriterError::MaintenanceStepDeadline));
            }
            Poll::Pending
        })
        .await
    }))
    .await
}

/// The time since `at`; none if `at` is in the future.
pub(crate) fn age(at: chrono::DateTime<Utc>) -> Option<std::time::Duration> {
    (fyrr_core::clock::now() - at).to_std().ok()
}

/// The most rows of which `work` (given for one row) fits `budget`, at least 1.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub(super) fn rows_within(budget: f64, one_row: f64) -> u64 {
    if one_row <= 0.0 {
        return u64::MAX;
    }
    (budget / one_row).clamp(1.0, u64::MAX as f64) as u64
}

/// The rows a step copies into one segment of `dimensions`: 11,250,000 of 128 dimensions by
/// default.
pub(super) fn copy_rows(config: &Config, dimensions: usize) -> u64 {
    rows_within(
        step_budget(config),
        step_cost(Work::Copy {
            rows: 1,
            dimensions,
        }),
    )
}

/// The partitions a model of `dimensions` grows to: Lance's ceiling of 4,096, or fewer where its
/// training must fit a step's main work (about 1,720 of 1,024 dimensions by default).
pub(super) fn largest_model(config: &Config, dimensions: usize) -> usize {
    let ceiling = recommended_num_partitions(usize::MAX, 1);
    let one = step_cost(Work::Train {
        partitions: 1,
        dimensions,
    });
    let fits = rows_within(step_budget(config), one) as f64;
    usize::try_from(rows_within(fits.sqrt(), 1.0))
        .unwrap_or(ceiling)
        .min(Knob::ModelPartitions.value().unwrap_or(ceiling))
        .min(ceiling)
}

/// What a compaction step rewrites: fragments, their rows and the bytes of their data files.
#[derive(Clone, Copy, Default)]
pub(super) struct Extent {
    pub(super) fragments: usize,
    pub(super) rows: u64,
    pub(super) bytes: u64,
}

impl Extent {
    pub(super) fn and(self, other: Self) -> Self {
        Self {
            fragments: self.fragments + other.fragments,
            rows: self.rows + other.rows,
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }
}

/// Whether one compaction step may rewrite `rows` in data files of `bytes`. Lance encodes them
/// again into every vector index, so they must fit half a step against the largest models of all
/// of them at once: no fragment it makes outgrows a later encode step, nor the half of one that
/// the step that trains encodes. 107,000 rows for one column of 128 dimensions by default. With
/// the rest of the work, the other indexes included, they must fit the step's whole main work.
pub(super) fn compaction_fits(config: &Config, Extent { rows, bytes, .. }: Extent) -> bool {
    let settings = &config.namespace.settings;
    let encode: f64 = settings
        .vectors
        .iter()
        .map(|(name, vector)| (name.as_str(), vector.dimensions))
        .chain([("vector", config.embedding.dimensions)])
        .map(|(name, dimensions)| {
            let dimensions = dimensions as usize;
            step_cost(Work::Encode {
                rows: settings.vectors_held(name, rows, bytes),
                models: &[(largest_model(config, dimensions), dimensions)],
            })
        })
        .sum();
    let budget = step_budget(config);
    encode <= budget / 2.0 && encode + step_cost(Work::Rewrite { bytes }) <= budget
}

/// The widest vector column of the namespace.
pub(super) fn max_dimensions(config: &Config) -> usize {
    config
        .namespace
        .settings
        .vectors
        .values()
        .map(|vector| vector.dimensions)
        .chain([config.embedding.dimensions])
        .max()
        .unwrap_or(1) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn step_config(seconds: u64) -> Config {
        fyrr_core::config::parse(&format!(
            "[namespace]\nname='step-budget'\n[storage]\nuri='file:///tmp/step-budget'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [writer.maintenance]\nstep_max_duration='{seconds}s'\n"
        ))
        .unwrap()
        .config
    }

    /// `within_step` must cancel work that exceeds `step_max_duration` before entering
    /// a critical section, reject critical-section entry once the deadline has passed,
    /// and never cancel an active critical section (such as `lease.publish(head)`) in flight.
    #[tokio::test(start_paused = true)]
    async fn within_step_completes_active_critical_section_past_deadline() {
        let config = step_config(2);

        // Work outside a critical section is cancelled at the step deadline.
        let cancelled = within_step(&config, async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<_, WriterError>(())
        })
        .await;
        assert_eq!(cancelled, Err(WriterError::MaintenanceStepDeadline));

        // Once inside a critical section, the step runs to completion even past deadline.
        let completed = Arc::new(AtomicBool::new(false));
        let flag = completed.clone();
        let published = within_step(&config, async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let _critical = enter_critical()?;
            tokio::time::sleep(Duration::from_secs(5)).await;
            flag.store(true, Ordering::SeqCst);
            Ok::<_, WriterError>(42usize)
        })
        .await;
        assert_eq!(published, Ok(42));
        assert!(completed.load(Ordering::SeqCst));

        // Entering a critical section after the deadline already elapsed fails immediately.
        let zero = step_config(0);
        let refused = within_step(&zero, async {
            let _critical = enter_critical()?;
            Ok::<_, WriterError>(())
        })
        .await;
        assert_eq!(refused, Err(WriterError::MaintenanceStepDeadline));
    }

    /// Inside `within_step`, `commit::publish` must stay cancellable before the
    /// head CAS (never starting a late CAS when pre-CAS work exceeds the deadline),
    /// while an in-flight `lease.publish(head)` CAS past the deadline must run to
    /// completion instead of being dropped mid-flight.
    #[tokio::test]
    async fn within_step_cancels_before_cas_and_completes_during_cas() {
        use std::sync::atomic::AtomicUsize;

        let (_, root) = crate::lease::tests::local_config("within-step-cas");
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='within-step-cas'\n\
             [namespace.write_api]\nopen=true\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [writer.maintenance]\nstep_max_duration='2s'\n",
            root.display()
        ))
        .unwrap()
        .config;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();

        let initial_head = fyrr_reader::storage::optional_head(&config)
            .await
            .unwrap()
            .unwrap();
        let (writes, mut queue) = crate::commit::Queue::new();
        let (write, reply) =
            crate::commit::direct::tests::write(&config, &initial_head.incarnation);
        assert!(writes.send(write).is_ok());
        crate::commit::direct(&config, &mut queue, false, &AtomicBool::new(false), &|| {
            false
        })
        .await
        .unwrap();
        assert!(matches!(reply.await, Ok(Ok(_))));

        let mut lease = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
        let cas_puts = Arc::new(AtomicUsize::new(0));
        let cas_delay = Arc::new(AtomicBool::new(false));
        crate::lease::LeaseGuard::swap_store(&mut lease, |inner| {
            let cas_puts = cas_puts.clone();
            let cas_delay = cas_delay.clone();
            Arc::new(fyrr_reader::storage::hooked::Hooked::new(inner).on_put(
                move |inner, path, payload, options| {
                    let cas_puts = cas_puts.clone();
                    let delay = cas_delay.load(Ordering::SeqCst);
                    async move {
                        if path.as_ref().ends_with("/head.json") {
                            cas_puts.fetch_add(1, Ordering::SeqCst);
                            if delay {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                            }
                        }
                        inner.put_opts(&path, payload, options).await
                    }
                },
            ))
        });

        let head = lease.head().await.unwrap();
        let dataset = fyrr_reader::storage::pinned(&config, &head).await.unwrap();
        let served = crate::commit::served_manifest(&config, &head)
            .await
            .unwrap()
            .unwrap();
        let pointer = head.content.clone().unwrap();

        tokio::time::pause();

        // Case 1: delay inside `lease.publish(head)` before `self.write` (`checked: None`
        // runs `write_manifest` + `verify_lineage` + enters `lease.publish`, then blocks on
        // `self.state.lock()` across the step deadline) -> cancelled cleanly with
        // `MaintenanceStepDeadline` and zero head CAS started.
        let held_state = lease.lock_state_for_test().await;
        let work = crate::maintenance::lineage(&lease, &head);
        let pre_cas = within_step(
            &config,
            crate::commit::publish(
                &config,
                &lease,
                &dataset,
                head.clone(),
                work,
                crate::commit::PublishOptions::default(),
            ),
        )
        .await;
        drop(held_state);
        assert_eq!(pre_cas.err(), Some(WriterError::MaintenanceStepDeadline));
        assert_eq!(
            cas_puts.load(Ordering::SeqCst),
            0,
            "delay before self.write inside lease.publish must not start a late head.json publish"
        );

        // Case 2: under a fresh lease epoch (matching a retry after Case 1's
        // cancelled step), delay during CAS (`lease.publish(head)`'s `self.write`
        // sleeps 5 s > 2 s step deadline) -> critical section protects the
        // in-flight CAS to completion.
        tokio::time::resume();
        let _ = lease.release().await;
        cas_puts.store(0, Ordering::SeqCst);
        let mut lease = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
        crate::lease::LeaseGuard::swap_store(&mut lease, |inner| {
            let cas_puts = cas_puts.clone();
            let cas_delay = cas_delay.clone();
            Arc::new(fyrr_reader::storage::hooked::Hooked::new(inner).on_put(
                move |inner, path, payload, options| {
                    let cas_puts = cas_puts.clone();
                    let delay = cas_delay.load(Ordering::SeqCst);
                    async move {
                        if path.as_ref().ends_with("/head.json") {
                            cas_puts.fetch_add(1, Ordering::SeqCst);
                            if delay {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                            }
                        }
                        inner.put_opts(&path, payload, options).await
                    }
                },
            ))
        });
        let head = lease.head().await.unwrap();
        tokio::time::pause();
        cas_delay.store(true, Ordering::SeqCst);
        let work = crate::maintenance::lineage(&lease, &head);
        let published = within_step(
            &config,
            crate::commit::publish(
                &config,
                &lease,
                &dataset,
                head.clone(),
                work,
                crate::commit::PublishOptions {
                    checked: Some((&pointer, &served)),
                    ..crate::commit::PublishOptions::default()
                },
            ),
        )
        .await;
        let (new_pointer, _) = published.expect("in-flight head CAS must complete past deadline");
        assert_eq!(cas_puts.load(Ordering::SeqCst), 1);
        assert_eq!(
            lease.head().await.unwrap().content.as_ref(),
            Some(&new_pointer)
        );

        tokio::time::resume();
        cas_delay.store(false, Ordering::SeqCst);
        let _ = lease.release().await;
        std::fs::remove_dir_all(root).unwrap();
    }
}

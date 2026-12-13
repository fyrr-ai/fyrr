//! The step guard: what keeps a step deadline from cancelling a head publication.

use crate::{Result, WriterError};

use fyrr_core::config::Config;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

struct StepGuard {
    deadline: tokio::time::Instant,
    critical: AtomicBool,
}

tokio::task_local! {
    static STEP_GUARD: Arc<StepGuard>;
}

/// Prevents an enclosing [`within_step`] from cancelling the future until dropped.
pub(super) struct CriticalGuard {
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
pub(super) fn enter_critical() -> Result<CriticalGuard> {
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
pub(crate) async fn within_step<T>(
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

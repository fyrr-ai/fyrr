use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SampleSkip {
    InFlight,
    ForegroundQueued,
    Preparation,
    Timeout,
    AuthorizationChanged,
    Cancelled,
    ReferenceFailed,
    EmptyReference,
}
impl SampleSkip {
    fn label(self) -> &'static str {
        match self {
            Self::InFlight => "in_flight",
            Self::ForegroundQueued => "foreground_queued",
            Self::Preparation => "preparation",
            Self::Timeout => "timeout",
            Self::AuthorizationChanged => "authorization_changed",
            Self::Cancelled => "cancelled",
            Self::ReferenceFailed => "reference_failed",
            Self::EmptyReference => "empty_reference",
        }
    }
}
pub(super) fn recall_telemetry(
    successful: u64,
    selected: u64,
    completed: u64,
    result: Result<Value, SampleSkip>,
) -> Value {
    let Value::Object(mut metrics) = json!({"recall_successful":successful,
        "recall_selected":selected, "recall_completed":completed,
        "recall_coverage":completed as f64 / successful.max(1) as f64})
    else {
        unreachable!("recall metrics are numeric objects");
    };
    // A sample is counted once, when it ends: completed, or skipped for a
    // reason. Its start is reported, but not counted.
    let outcome = match &result {
        Err(reason) => Some(reason.label()),
        Ok(Value::Object(values)) if values.contains_key("recall_started") => None,
        Ok(_) => Some("completed"),
    };
    if let Some(outcome) = outcome {
        crate::metrics::add(&crate::metrics::RECALL_SAMPLES, &[("outcome", outcome)], 1);
    }
    match result {
        Ok(Value::Object(values)) => metrics.extend(values),
        Err(reason) => {
            metrics.insert(format!("recall_skip_{}", reason.label()), json!(1));
        }
        _ => unreachable!("recall metrics are numeric objects"),
    }
    let event = Value::Object(metrics);
    emit(format_args!("telemetry {event}"));
    event
}

pub(super) type SampleResult = (PreparedReader, Result<Value, SampleSkip>, Option<i64>);

/// Owned native turn and generation pin for one background recall reference.
pub(super) struct SampleWork {
    pub(super) reader: PreparedReader,
    pub(super) sample: crate::search::RecallSample,
    pub(super) pin: Result<crate::mirror::MirrorRequest>,
    pub(super) native: Option<tokio::sync::OwnedSemaphorePermit>,
    pub(super) cancelled: CancellationToken,
    pub(super) expires: Option<i64>,
}
/// Run an async recall future on a blocking thread off the scheduler loop so
/// flat-KNN CPU scans cannot stall job intake, dispatch, cancellation, or stall
/// detection.
pub(super) fn spawn_sample<F, T>(future: F) -> tokio::task::JoinHandle<T>
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || handle.block_on(future))
}

impl SampleWork {
    pub(super) fn spawn(self) -> tokio::task::JoinHandle<SampleResult> {
        spawn_sample(self.run())
    }
    pub(super) async fn run(self) -> SampleResult {
        let Self {
            mut reader,
            sample,
            pin,
            native,
            cancelled,
            expires,
        } = self;

        let _native = native;
        let result = {
            let work = async {
                let _pin = pin.map_err(|_| SampleSkip::AuthorizationChanged)?;
                let (at_10, at_75, rows) = match reader.recall_reference(&sample, true).await {
                    Ok(Some(scores)) => scores,
                    Ok(None) => return Err(SampleSkip::EmptyReference),
                    Err(AuthorizationUnavailable) => return Err(SampleSkip::AuthorizationChanged),
                    Err(_) => return Err(SampleSkip::ReferenceFailed),
                };
                Ok(json!({"recall_at_10":at_10,"recall_at_75":at_75,"recall_admitted_rows":rows}))
            };
            tokio::select! { biased;
                () = cancelled.cancelled() =>Err(SampleSkip::Cancelled),
                result=tokio::time::timeout(Duration::from_secs(2),
                    work)=>result.unwrap_or(Err(SampleSkip::Timeout)),
            }
        }; // Drop the waiter; Lance's bounded native residue has no public join.
        (reader, result, expires)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The samples counted as completed, from the metrics endpoint's text.
    fn completed() -> u64 {
        crate::metrics::render()
            .lines()
            .find_map(|line| {
                line.strip_prefix("fyrr_reader_recall_samples_total{outcome=\"completed\"} ")
            })
            .map_or(0, |count| count.parse().unwrap())
    }

    /// A sample that starts and completes counts once (#925, E595-01).
    #[test]
    fn a_completed_sample_counts_once() {
        let before = completed();
        recall_telemetry(
            1,
            1,
            0,
            Ok(json!({"recall_started":1,"recall_in_flight":1})),
        );
        recall_telemetry(1, 1, 1, Ok(json!({"recall_at_10":1.0})));
        assert_eq!(completed() - before, 1);
    }

    /// Recall work runs off the scheduler loop task on a blocking thread so
    /// synchronous CPU scans cannot stall the loop, and cancellation wakes the
    /// off-loop task promptly without leaking it.
    #[tokio::test]
    async fn sample_runs_off_scheduler_loop_and_cancels_responsively() {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let cpu_sample = spawn_sample(async move {
            let _ = entered_tx.send(());
            // Simulate a synchronous flat-KNN CPU step that blocks its thread
            // without yielding until the foreground task makes progress.
            release_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("scheduler loop must stay responsive while recall blocks");
            42usize
        });

        // Wait for the sample to enter its synchronous CPU step, then prove
        // this single-threaded runtime task stays responsive while it is still
        // blocked off-loop.
        tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
            .await
            .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<&str>(1);
        tx.send("foreground").await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), "foreground");
        assert!(
            !cpu_sample.is_finished(),
            "recall must still be running off-loop while the foreground task makes progress"
        );
        release_tx.send(()).unwrap();
        assert_eq!(cpu_sample.await.unwrap(), 42);

        // Cancelling the token resolves a parked off-loop sample immediately.
        let cancelled = CancellationToken::new();
        let token = cancelled.clone();
        let parked = spawn_sample(async move {
            tokio::select! { biased;
                () = token.cancelled() => Err::<(), SampleSkip>(SampleSkip::Cancelled),
                () = std::future::pending::<()>() => Ok(()),
            }
        });
        cancelled.cancel();
        let outcome = tokio::time::timeout(Duration::from_millis(500), parked)
            .await
            .expect("cancelled off-loop sample must finish promptly")
            .unwrap();
        assert_eq!(outcome, Err(SampleSkip::Cancelled));
    }
}

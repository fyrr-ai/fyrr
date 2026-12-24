//! Background cache fills share the scheduler's event loop and copy budget.
//! An explicit prewarm can span multiple attempts and a version change.
use super::*;
use crate::generation::GenerationState;

const WARM_DELAY: Duration = Duration::from_secs(30);

/// The two cancellation paths have different outcomes. A version change
/// discards the result. A foreground request yields the copy for a retry.
pub(super) struct WarmTask {
    // Identifies the source without keeping its session or memory claim alive.
    source: std::sync::Weak<crate::search::Generation>,
    pub(super) task: VersionPreparation,
    pub(super) cancel: CancellationToken,
    pub(super) yield_to_request: CancellationToken,
}

impl WarmTask {
    fn matches(&self, reader: &PreparedReader) -> bool {
        self.source.as_ptr() == Arc::as_ptr(&reader.generation)
    }
}

pub(super) struct Warming {
    pub(super) active: Option<WarmTask>,
    /// How long an explicit prewarm keeps the scheduler awake.
    pub(super) requested_until: Option<Instant>,
    pub(super) next: Instant,
    delay: Duration,
    loss: Option<&'static str>,
    pub(super) room: Option<Room>,
    /// Room was made for this loss. Do not evict another idle namespace.
    room_made: bool,
}

impl Warming {
    pub(super) fn new(reader: &PreparedReader, started: Instant, room: Option<Room>) -> Self {
        Self {
            active: None,
            requested_until: None,
            next: started,
            delay: WARM_DELAY,
            loss: (!reader.generation.reservation.warm()).then_some("memory_budget"),
            room,
            room_made: false,
        }
    }

    pub(super) fn cancel(&self) {
        if let Some(active) = &self.active {
            active.cancel.cancel();
        }
    }

    pub(super) fn replaced(&mut self, reader: &PreparedReader) {
        self.next = Instant::now();
        if self.requested_until.is_none() {
            self.next += WARM_DELAY;
        }
        self.delay = WARM_DELAY;
        self.room_made = false;
        self.loss = (reader.generation_state == GenerationState::Cold).then_some("memory_budget");
    }

    pub(super) fn room_made(&mut self) {
        self.next = Instant::now();
        self.room_made = true;
    }
    /// Record the loss and report whether an idle namespace was asked for room,
    /// which helps only if the files fit the mirror alone (`fits`).
    fn failed(&mut self, error: ReaderError, fits: impl FnOnce() -> bool) -> bool {
        let reason = match error {
            MirrorCapacityExhausted => "mirror_capacity",
            PreparationBudgetExhausted => "memory_budget",
            _ => "warming_failed",
        };
        let first = self.loss != Some(reason);
        if first {
            emit(format_args!(
                "telemetry generation_preparation=degraded reason={reason}"
            ));
            self.loss = Some(reason);
        }
        let Some(room) = &self.room else { return false };
        let denied = room
            .reply
            .denied
            .swap(false, std::sync::atomic::Ordering::Relaxed);
        // Retry only after a denial. Once room was made, pins prevent a fill.
        if error != MirrorCapacityExhausted || self.room_made || !(first || denied) {
            return false;
        }
        if !fits() {
            // Its disk may have room later: the next failure looks again.
            room.reply
                .denied
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return false;
        }
        room.asks
            .send((room.name.clone(), room.reply.clone()))
            .is_ok()
    }
}

impl crate::readiness::Readiness {
    /// Only a version check sets or clears a failed check. A sequential
    /// handover stays unready until the replacement activates.
    fn refresh_cache(&mut self, reader: &PreparedReader, handover: bool) {
        let failed = self.check_failed;
        *self = reader.readiness_state();
        self.check_failed = failed;
        self.ready &= !handover;
    }
}

impl Scheduler {
    /// An invalid estimate cannot recover by retrying the same generation.
    fn can_warm(reader: &PreparedReader) -> bool {
        reader.generation_state != GenerationState::WarmReady
            && reader.generation.reservation.estimate_valid()
    }

    pub(super) fn warm_at(&self) -> Option<Instant> {
        (!self.checks.dormant() && self.template.as_ref().is_some_and(Self::can_warm))
            .then_some(self.warm.next)
    }

    pub(super) fn warm_due(&self, now: Instant) -> bool {
        self.warm_at().is_some_and(|at| now >= at)
    }

    pub(super) fn start_warming(&mut self, now: Instant) {
        // A request can keep its mirror pin after its query has returned.
        if !self.handover
            && self.pending.is_empty()
            && self.running.is_empty()
            && self.preparation.is_none()
            && self.warm.active.is_none()
            && self.warm_due(now)
            && self.context.namespace.mirror.requests() == 0
            && let Some(reader) = &self.template
            && let Ok(copy) = self.copies.clone().try_acquire_owned()
        {
            let cancel = CancellationToken::new();
            let yield_to_request = CancellationToken::new();
            self.warm.active = Some(WarmTask {
                source: Arc::downgrade(&reader.generation),
                task: prepare_warm(reader, copy, cancel.clone(), yield_to_request.clone()),
                cancel,
                yield_to_request,
            });
        }
    }

    pub(super) async fn refresh_template_state(&mut self) {
        if let Some(reader) = &mut self.template {
            reader.expire_pin();
            if reader.observe_reservation() {
                self.served
                    .write()
                    .await
                    .refresh_cache(reader, self.handover);
                self.warm.loss = Some("memory_budget");
            }
        }
    }

    /// A prewarm ends once the version it asked for is warm (or cannot warm),
    /// and no later than its time is up.
    pub(super) fn end_prewarm(&mut self, now: Instant) {
        let Some(until) = self.warm.requested_until else {
            return;
        };
        let settled = !self.checks.dormant()
            && self.preparation.is_none()
            && self.warm.active.is_none()
            && self
                .template
                .as_ref()
                .is_some_and(|reader| !Self::can_warm(reader));
        if settled || now >= until {
            self.warm.requested_until = None;
        }
    }
    /// Warms now rather than later and, like any request, wakes the scheduler.
    /// One more while a prewarm is in progress changes nothing.
    pub(super) fn on_prewarm(&mut self, until: Instant) {
        if self.warm.requested_until.is_some() {
            return;
        }
        let woke = self.checks.wake(self.preparation.is_some());
        self.warm.requested_until = Some(until);
        // A warming that failed is repeated when its delay has passed.
        if self.warm.loss.is_none() {
            self.warm.next = woke;
        }
    }

    pub(super) async fn on_warmed(&mut self, warmed: PreparationCompletion) {
        let Some(active) = self.warm.active.take() else {
            unreachable!("a warming completion owns its source generation");
        };
        let cut_off = self.handover || active.cancel.is_cancelled();
        let superseded = matches!(warmed, Ok(Err(PreparationSuperseded)));
        let mut asked = false;
        if !cut_off {
            match warmed {
                Ok(Ok(Some(mut new)))
                    if self.template.as_ref().is_some_and(|r| {
                        active.matches(r) && r.manifest.sequence == new.manifest.sequence
                    }) =>
                {
                    new.report_cache_degradation(self.served.read().await.cache_degraded);
                    let old_copy = new.current.copy_claim.take();
                    let reader = self.template.insert(new);
                    drop(old_copy);
                    // Warming never sets or clears a failed check.
                    self.served.write().await.refresh_cache(reader, false);
                    self.warm.loss = None;
                    self.warm.room_made = false;
                    log_refresh("ready", reader.manifest.sequence);
                    emit(format_args!(
                        "telemetry namespace=warmed name={}",
                        self.context.namespace.config.namespace.name
                    ));
                }
                // Requests came first: warm again once none holds a pin.
                Ok(Err(Busy)) => {
                    #[cfg(test)]
                    self.context.test_hooks.warming_busy.notify_one();
                    self.warm.next = Instant::now();
                    return;
                }
                Ok(Err(reason)) if !superseded => {
                    asked = self.warm.failed(reason, || {
                        self.template.as_ref().is_some_and(|reader| {
                            let files = reader.manifest.files.iter().map(|f| f.size_bytes);
                            files.sum::<u64>() <= reader.mirror.capacity()
                        })
                    });
                }
                _ => {}
            }
            if superseded {
                // Newer than the version the reader holds: look for it now.
                if self.warm.requested_until.is_some() {
                    self.checks.check_by(Instant::now());
                }
            } else if !asked {
                self.warm.requested_until = None;
            }
        }
        // The version that took the place of this one is warmed for the prewarm.
        if self.warm.requested_until.is_some()
            && self
                .template
                .as_ref()
                .is_none_or(|reader| !active.matches(reader))
        {
            return;
        }
        self.warm.next = Instant::now() + self.warm.delay;
        self.warm.delay = (self.warm.delay * 2).min(Duration::from_secs(300));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Files that do not fit the mirror alone ask no namespace for room, until
    /// a later failure finds that they do. That asks once.
    #[test]
    fn a_namespace_that_did_not_fit_asks_for_room_once_it_does() {
        let (asks, mut asked) = tokio::sync::mpsc::unbounded_channel();
        let mut warm = Warming {
            active: None,
            requested_until: None,
            next: Instant::now(),
            delay: WARM_DELAY,
            loss: None,
            room: Some(Room {
                name: "a".into(),
                asks,
                reply: Arc::default(),
            }),
            room_made: false,
        };
        for (fits, asks) in [(false, false), (false, false), (true, true), (true, false)] {
            assert_eq!(warm.failed(MirrorCapacityExhausted, || fits), asks);
            assert_eq!(asked.try_recv().is_ok(), asks);
        }
    }
}

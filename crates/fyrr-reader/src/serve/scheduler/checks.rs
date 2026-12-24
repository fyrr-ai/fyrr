//! When to read the head and which requests must wait for that read.
//! The scheduler owns the work and decides when the namespace is idle.
use super::*;

/// Busy schedulers tick often enough to cancel work and enforce deadlines.
pub(super) const TICK: Duration = Duration::from_millis(10);
/// Active loops tick even when idle so a longer gap indicates suspension.
const IDLE_TICK: Duration = Duration::from_millis(500);
const STALL: Duration = Duration::from_secs(1);
/// Maximum wait for a fresh version after a stall on a cached read.
const VERSION_WAIT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Activity {
    /// Keep checking even with no traffic.
    AlwaysOn,
    Active,
    Dormant,
    /// Requests arrived while dormant. Wait for a check started at or after the wake.
    Waking(Instant),
}

pub(super) struct VersionChecks {
    activity: Activity,
    last_request: Instant,
    next: Instant,
    /// Independent of head reads brought forward by strong requests.
    collect_at: Instant,
    interval: Duration,
    /// Start of the latest check.
    started: Instant,
    /// Start of the last successful check, used by strong reads.
    checked: Option<Instant>,
    /// A gap that interrupted a check or let one fall due.
    stalled: Option<Instant>,
    alive: (Instant, chrono::DateTime<chrono::Utc>),
}

impl VersionChecks {
    pub(super) fn new(
        now: Instant,
        interval: Duration,
        first: Option<Duration>,
        sleeps: bool,
    ) -> Self {
        let interval = interval.min(Duration::from_secs(30));
        let next = now + first.unwrap_or(interval).min(interval);
        Self {
            activity: if sleeps {
                Activity::Active
            } else {
                Activity::AlwaysOn
            },
            last_request: now,
            next,
            collect_at: next,
            interval,
            started: now,
            checked: None,
            stalled: None,
            alive: (now, fyrr_core::clock::now()),
        }
    }

    pub(super) fn dormant(&self) -> bool {
        matches!(self.activity, Activity::Dormant | Activity::Waking(_))
    }

    /// Neither asleep nor after a gap: only strong reads wait for a check.
    pub(super) fn steady(&self) -> bool {
        !self.dormant() && self.stalled.is_none()
    }

    fn idle_at(&self) -> Option<Instant> {
        (self.activity == Activity::Active).then_some(self.last_request + self.interval)
    }

    pub(super) fn sleep_if_due(&mut self, now: Instant) -> bool {
        if self.idle_at().is_some_and(|at| now >= at) {
            self.activity = Activity::Dormant;
            return true;
        }
        false
    }

    /// Advance the periodic deadline only when starting a scheduled check.
    pub(super) fn advance_if_due(&mut self, now: Instant) -> bool {
        if now < self.next {
            return false;
        }
        self.next = now + self.interval;
        true
    }

    pub(super) fn collection_due(&mut self, now: Instant) -> bool {
        if self.dormant() || now < self.collect_at {
            return false;
        }
        self.collect_at = now + self.interval;
        true
    }

    /// Retry a failed mirror collection after 1 s, matching failed version checks.
    pub(super) fn retry_collection(&mut self, now: Instant) {
        self.collect_at = self.collect_at.min(now + Duration::from_secs(1));
    }

    pub(super) fn timer(&self, now: Instant) -> Option<Instant> {
        if self.dormant() {
            return None;
        }
        let next = self.next.min(self.collect_at).min(now + IDLE_TICK);
        Some(self.idle_at().map_or(next, |idle| idle.min(next)))
    }

    /// Count traffic toward the idle deadline without waking.
    pub(super) fn touch(&mut self) {
        self.last_request = Instant::now();
    }

    /// Wake for a request or prewarm and return its timestamp.
    /// While `checking` is true, an in-flight wake check already satisfies
    /// concurrent cached arrivals without resetting `next` or moving the wake
    /// anchor past its start time.
    pub(super) fn wake(&mut self, checking: bool) -> Instant {
        self.touch();
        match self.activity {
            Activity::Dormant => {
                self.next = self.last_request;
                self.activity = Activity::Waking(self.last_request);
            }
            Activity::Waking(_) if !checking => {
                self.next = self.last_request;
            }
            Activity::AlwaysOn | Activity::Active | Activity::Waking(_) => {}
        }
        self.last_request
    }

    /// Bring the next check forward to `at`, never postpone it.
    pub(super) fn check_by(&mut self, at: Instant) {
        self.next = self.next.min(at);
    }

    pub(super) fn start(&mut self) {
        self.started = Instant::now();
    }

    /// Whether the most recent check started at or after `at`.
    pub(super) fn started_at_or_after(&self, at: Instant) -> bool {
        self.started >= at
    }

    pub(super) fn on_job(&mut self, job: &Job, checking: bool) {
        self.wake(checking);
        #[cfg(feature = "test-store")]
        if fyrr_storage::test_store::version_check()
            == Some(fyrr_storage::test_store::VersionCheck::Every)
        {
            let now = Instant::now();
            self.next = now;
            self.stalled = Some(now);
        }
        // A strong read starts a check, unless the one running began after it arrived.
        if self.unchecked(job) && (!checking || !self.started_at_or_after(job.timing.arrived)) {
            self.next = self.last_request;
        }
    }

    fn predates_stall(&self) -> bool {
        self.stalled.is_some_and(|at| !self.started_at_or_after(at))
    }

    pub(super) fn finish(&mut self, success: bool) {
        if success {
            self.checked = Some(self.started);
        }
        // A check begun before a gap or wake cannot clear that wait.
        let predates_wake = matches!(
            self.activity,
            Activity::Waking(woke_at) if !self.started_at_or_after(woke_at)
        );
        if self.predates_stall() || predates_wake {
            self.next = Instant::now();
        } else if success {
            self.stalled = None;
            if self.dormant() {
                self.activity = Activity::Active;
            }
        }
    }

    pub(super) fn retry(&mut self, strong_waiting: bool) {
        if strong_waiting {
            self.next = Instant::now();
        } else if !self.predates_stall() {
            self.next = Instant::now() + Duration::from_secs(1);
        }
    }

    /// Detect a suspended host or a process frozen between requests on
    /// either clock. A dormant loop can legitimately wait until its timer
    /// or the next event. A busy or active loop always has a tick.
    pub(super) fn notice_stall(&mut self, now: Instant, idle_wait: Option<Option<Instant>>) {
        if let Some(timer) = idle_wait.filter(|_| self.dormant()) {
            let ran = timer
                .map_or(now, |timer| timer.min(now))
                .saturating_duration_since(self.alive.0);
            self.alive.0 += ran;
            self.alive.1 += chrono::Duration::from_std(ran).unwrap_or_default();
        }
        if self.stalled.is_some_and(|at| now >= at + VERSION_WAIT) {
            self.stalled = None;
        }
        let wall = fyrr_core::clock::now();
        let (seen, seen_wall) = std::mem::replace(&mut self.alive, (now, wall));
        let gap = now - seen;
        // A monotonic clock may stand still while the process is frozen.
        // Below a tick the difference is the distance between the two reads.
        let hidden = (wall - seen_wall)
            .to_std()
            .unwrap_or_default()
            .saturating_sub(gap);
        if hidden >= TICK {
            self.next = self.next.checked_sub(hidden).unwrap_or(now);
            self.collect_at = self.collect_at.checked_sub(hidden).unwrap_or(now);
        }
        if gap + hidden >= STALL && now >= self.next {
            self.stalled = Some(now);
        }
    }

    /// Whether `job` still waits for a check. After a gap it waits no longer
    /// than [`VERSION_WAIT`], and no longer than half of the time it has. A
    /// dormant scheduler must confirm the version before serving any request.
    pub(super) fn awaits_check(&self, job: &Job, now: Instant) -> bool {
        let wait = VERSION_WAIT.min((job.timing.deadline - job.timing.arrived) / 2);
        self.dormant()
            || self.unchecked(job)
            || (self.stalled.is_some() && now < job.timing.arrived + wait)
    }

    /// A strong read needs a successful check started at or after arrival.
    fn unchecked(&self, job: &Job) -> bool {
        job.strong && !self.checked.is_some_and(|at| at >= job.timing.arrived)
    }
}

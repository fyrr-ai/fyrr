//! The writes of the API: a request hands its envelope, which is never stored,
//! to the committer of its process and is answered under the writer lease.

use super::*;
use crate::lease::Held;
use crate::write_api::{ApiError, Retry};
use fyrr_core::http_api::WriteResponse;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// How long the writes to a namespace wait before they are tried again when
/// their publication failed or another holds the lease.
pub(crate) const RETRY: Duration = Duration::from_millis(500);
/// How long a process publishes to a namespace with no gap of [`GAP`], and
/// holds its lease for writes that the committer does not come to.
pub(crate) const TURN: Duration = Duration::from_secs(10);
/// How long it leaves the lease then: a process that waits for it tries again
/// meanwhile, after [`RETRY`].
pub(crate) const GAP: Duration = Duration::from_millis(550);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) response: WriteResponse,
    pub(crate) replayed: bool,
}

/// A request retains its prepared rows or the references to its spill files through retries.
pub(crate) struct Write {
    pub(crate) retry: Option<Retry>,
    pub(crate) counts: WriteResponse,
    pub(crate) namespace: String,
    /// The namespace the request was checked against.
    pub(crate) incarnation: String,
    pub(crate) envelope: PreparedEnvelope,
    pub(crate) rows: Option<crate::prepare::QueuedRows>,
    /// Set by the committer as it begins to publish the write, and by the request
    /// as it gives up waiting: a request that finds it set does not know.
    pub(crate) taken: Arc<AtomicBool>,
    /// It waited while a turn of maintenance ran.
    pub(crate) passed: bool,
    /// Closed once the request gave up. What is served of it, or why it was refused.
    pub(crate) reply: oneshot::Sender<std::result::Result<Answer, ApiError>>,
    /// Its place in the order of the publications of `writer serve`, while it waits.
    pub(crate) ticket: Option<crate::scheduler::Ticket>,
}
impl Write {
    /// The same calculation for the stored receipt and the HTTP answer.
    pub(super) fn result(&self, outcome: &Outcome) -> Result<WriteResponse, ApiError> {
        let id = &self.envelope.envelope_id;
        if outcome.stale.contains(id) {
            return Err(ApiError::KEY_INVALID);
        }
        if outcome.rejected.contains(id) {
            return Err(ApiError::REJECTED);
        }
        if outcome.unread.contains(id) {
            return Err(ApiError::UNAVAILABLE);
        }
        let applied = outcome.applied.get(id).copied().unwrap_or_default();
        let mut response = self.counts;
        response.upserted += applied.upserted;
        response.deleted += applied.deleted;
        response.patched = response.patched.map(|_| applied.patched);
        response.skipped = response
            .skipped
            .map(|n| n - applied.patched - applied.upserted - applied.deleted);
        response.delete_where_matched = response
            .delete_where_matched
            .map(|_| applied.matches.delete);
        response.patch_where_matched = response.patch_where_matched.map(|_| applied.matches.patch);
        Ok(response)
    }

    fn answer(self, answer: Result<Answer, ApiError>) {
        let _ = self.reply.send(answer);
    }
}

/// What a head CAS whose outcome is uncertain attempted to publish.
enum TriedKind {
    /// A new content manifest at `sequence` carrying this `lease`.
    Content { sequence: u64, lease: Lease },
    /// A head-only `head.writes` update for skipped keyed writes (no new
    /// content manifest or `head.content.sequence` bump).
    WritesOnly {
        incarnation: String,
        before_generation: u64,
        keys: Vec<(String, String, WriteResponse)>,
        /// Whether any unkeyed write shared this skipped group: `head.writes`
        /// carries no lease identity, so matching receipts alone cannot prove
        /// whether our CAS landed or another writer replayed the keyed writes.
        has_unkeyed: bool,
    },
}

/// A publication whose head failed to be written and may be served nevertheless: no
/// other manifest of its sequence names its lease.
struct Tried {
    kind: TriedKind,
    /// Its writes, and what it did with them.
    writes: Vec<String>,
    outcome: Outcome,
}
impl Tried {
    /// Whether it is served, or was before what is: none when the kept history does
    /// not reach it. Under a later lease, so that its head cannot land any more.
    async fn published(&self, config: &Config, head: &ServingHead) -> Result<Option<bool>> {
        match &self.kind {
            TriedKind::Content { sequence, lease } => {
                let content = head.content.as_ref();
                let Some(content) = content.filter(|content| content.sequence >= *sequence) else {
                    return Ok(Some(false));
                };
                let (store, root) = namespace_store(config)?;
                let mut chain =
                    fyrr_storage::manifest_chain(store, root, Some(content.manifest.clone()));
                while let Some(manifest) = chain.try_next().await? {
                    if manifest.sequence == *sequence {
                        let CommitLineage { holder, epoch, .. } = &manifest.lineage;
                        return Ok(Some((holder, epoch) == (&lease.holder, &lease.epoch)));
                    }
                    if manifest.sequence < *sequence {
                        // A gap (e.g. from `restore_missing_held` skipping a missing
                        // manifest while keeping its Lance data) means we cannot prove
                        // `sequence` was never served: stop early with unknown.
                        return Ok(None);
                    }
                }
                Ok(None)
            }
            TriedKind::WritesOnly {
                incarnation,
                before_generation,
                keys,
                has_unkeyed,
            } => {
                if head.incarnation != *incarnation {
                    return Ok(Some(false));
                }
                if keys.is_empty() {
                    return Ok(None);
                }
                let current = crate::write_api::generation(head);
                let Some(last_gen) =
                    before_generation.checked_add(u64::try_from(keys.len()).unwrap_or(u64::MAX))
                else {
                    return Ok(None);
                };
                // Our atomic CAS would have bumped `head.writes.generation` to
                // `last_gen`, recording `keys[offset]` at `before_generation + 1 + offset`.
                if current < last_gen {
                    return Ok(Some(false));
                }
                let receipts = head
                    .writes
                    .as_ref()
                    .map_or(&[][..], |window| window.receipts.as_slice());
                let Some(first_gen) = current
                    .checked_sub(u64::try_from(receipts.len()).unwrap_or(u64::MAX))
                    .and_then(|base| base.checked_add(1))
                else {
                    return Ok(None);
                };
                if last_gen < first_gen {
                    return Ok(None);
                }
                let all_visible_match =
                    keys.iter()
                        .enumerate()
                        .all(|(offset, (key, payload, response))| {
                            let target = before_generation + 1 + offset as u64;
                            let Some(index) = target.checked_sub(first_gen) else {
                                return true;
                            };
                            usize::try_from(index)
                                .ok()
                                .and_then(|i| receipts.get(i))
                                .is_some_and(|receipt| {
                                    receipt.key == *key
                                        && receipt.payload == *payload
                                        && receipt.response == *response
                                })
                        });
                if !all_visible_match {
                    Ok(Some(false))
                } else if before_generation + 1 >= first_gen && !*has_unkeyed {
                    Ok(Some(true))
                } else {
                    // Evicted prefix cannot distinguish our atomic A+B CAS from
                    // another writer publishing X at 11 and B at 12; similarly,
                    // receipts carry no lease identity, so a mixed group with
                    // unkeyed writes resolves keyed writes individually and
                    // reports unknown for unkeyed writes.
                    Ok(None)
                }
            }
        }
    }
}

/// When this process publishes to a namespace.
struct Turn {
    /// Since when it has, with no gap; none when its turn is over.
    began: Option<Instant>,
    /// Since when it may go on, or from when on it may begin again.
    due: Instant,
    /// Its turn is over: it leaves the lease to another process, not to its own maintenance.
    gap: bool,
}

/// The lease of a namespace that another process holds, asked for beside what
/// the committer does: a publication to another namespace may outlast the gap in
/// which the lease is free.
struct Asked {
    /// The committer is to come: the lease is held, or cannot be asked for.
    ready: Arc<AtomicBool>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Option<(Held, Instant)>>,
}
impl Asked {
    fn new(config: &Config, wake: &Arc<Notify>, also: Option<&Arc<Notify>>) -> Self {
        let ready = Arc::<AtomicBool>::default();
        let (stop, stopped) = oneshot::channel();
        let task = ask(
            config.clone(),
            ready.clone(),
            wake.clone(),
            also.cloned(),
            stopped,
        );
        let task = tokio::spawn(task);
        Self { ready, stop, task }
    }

    /// The lease, and since when it is held, if it is.
    async fn take(self) -> Option<(Held, Instant)> {
        let _ = self.stop.send(());
        self.task.await.ok().flatten()
    }
}

/// Tries every [`RETRY`] until the committer takes the lease, and more often once
/// another got it before: whoever waits longest comes next. Only a wait is ever
/// stopped, never a conditional write.
async fn ask(
    config: Config,
    ready: Arc<AtomicBool>,
    wake: Arc<Notify>,
    also: Option<Arc<Notify>>,
    mut stopped: oneshot::Receiver<()>,
) -> Option<(Held, Instant)> {
    let asked = Instant::now();
    let mut next = asked + RETRY;
    loop {
        tokio::select! {
            biased;
            _ = &mut stopped => return None,
            () = tokio::time::sleep_until(next) => {}
        }
        let since = Instant::now();
        let passed_over = since - asked > TURN + 2 * GAP;
        next = since + if passed_over { RETRY / 10 } else { RETRY };
        let held = match Held::acquire(&config).await {
            Err(WriterError::CommitterBusy) => continue,
            held => held.ok(),
        };
        ready.store(true, Ordering::Release);
        wake.notify_one();
        if let Some(also) = &also {
            also.notify_waiters();
        }
        let Some(held) = held else {
            let _ = stopped.await;
            return None;
        };
        tokio::select! {
            biased;
            _ = &mut stopped => return Some((held, since)),
            () = tokio::time::sleep_until(since + TURN) => {}
        }
        ready.store(false, Ordering::Release);
        let _ = held.release().await;
        next = Instant::now() + GAP;
    }
}

/// The writes that are not published yet, in the order they came.
pub(crate) struct Queue {
    arriving: mpsc::UnboundedReceiver<Write>,
    waiting: Vec<Write>,
    /// The router creates one queue per namespace.
    tried: Option<Tried>,
    turn: Option<Turn>,
    asked: Option<Asked>,
    wake: Arc<Notify>,
    /// Told too when one of `asked` is ready.
    also: Option<Arc<Notify>>,
    /// How many writes it took in.
    received: u64,
}
impl Queue {
    pub(crate) fn new() -> (mpsc::UnboundedSender<Write>, Self) {
        let (queue, arriving) = mpsc::unbounded_channel();
        (
            queue,
            Self {
                arriving,
                waiting: Vec::new(),
                tried: None,
                turn: None,
                asked: None,
                wake: Arc::default(),
                also: None,
                received: 0,
            },
        )
    }

    /// Answers the writes that were not begun: nothing of them is written.
    pub(crate) async fn close(self) {
        drop((self.arriving, self.waiting));
        if let Some(asked) = self.asked
            && let Some((held, _)) = asked.take().await
        {
            let _ = held.release().await;
        }
    }

    /// Returns when there is a write to publish: at once when one comes, unless
    /// its namespace has to wait. Cancel safe.
    pub(crate) async fn ready(&mut self) {
        loop {
            let now = Instant::now();
            let due = self.due(now);
            let wake = self.wake.clone();
            let wait = async {
                match due {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                Some(write) = self.arriving.recv() => {
                    self.received += 1;
                    self.waiting.push(write);
                }
                () = wake.notified() => {}
                () = wait => return,
            }
        }
    }

    /// Refresh the queue before starting a round. A caller may have left
    /// since the task woke up, or another process may still hold the lease.
    pub(crate) fn due_now(&mut self) -> bool {
        self.take_in();
        let now = Instant::now();
        if self.turn.as_ref().is_some_and(|t| now >= t.due + GAP) {
            self.turn = None;
        }
        self.due(now).is_some_and(|due| due <= now)
    }

    pub(crate) fn in_gap(&self) -> bool {
        self.turn
            .as_ref()
            .is_some_and(|t| t.gap && Instant::now() < t.due)
    }

    pub(crate) fn waits(&mut self) -> bool {
        self.take_in();
        self.waits_for_turn()
    }

    fn waits_for_turn(&self) -> bool {
        let now = Instant::now();
        self.due(now).is_some_and(|due| due <= now || self.in_gap())
    }

    /// A turn of maintenance ended: no other one goes before the writes that wait now.
    pub(crate) fn pass(&mut self) {
        self.take_in();
        for write in &mut self.waiting {
            write.passed = true;
        }
    }

    /// Whether a write is to be published now that a turn went before.
    pub(crate) fn passed(&self) -> bool {
        self.waiting.iter().any(|write| write.passed) && self.waits_for_turn()
    }

    pub(crate) fn holds(&mut self) -> bool {
        self.take_in();
        !self.waiting.is_empty() || self.asks()
    }

    pub(crate) fn asks(&self) -> bool {
        self.asked.is_some()
    }

    pub(crate) fn asks_another(&self) -> bool {
        self.asked
            .as_ref()
            .is_some_and(|asked| !asked.ready.load(Ordering::Acquire))
    }

    /// Also tells `also` when a lease asked for is ready.
    pub(crate) fn tell(&mut self, also: Arc<Notify>) {
        self.also = Some(also);
    }

    /// How many writes it took in.
    pub(crate) fn received(&mut self) -> u64 {
        self.take_in();
        self.received
    }

    /// When the writes are due, for the scheduler of `writer serve`.
    pub(crate) fn due_of(&self) -> crate::scheduler::Due {
        crate::scheduler::Due {
            turn: self.turn.as_ref().map(|turn| turn.due),
            asked: self.asked.as_ref().map(|asked| asked.ready.clone()),
        }
    }

    /// From when on it holds nothing: no write, no lease asked for, no publication whose
    /// outcome is unknown and no turn. None while it holds one of the first three. A try that no
    /// write waits for is forgotten unread, as the next group would.
    pub(crate) fn empty_from(&mut self) -> Option<Instant> {
        self.take_in();
        if !self.waiting.is_empty() {
            return None;
        }
        self.tried = None;
        if self.asks() {
            return None;
        }
        let now = Instant::now();
        Some(
            self.turn
                .as_ref()
                .map_or(now, |turn| (turn.due + GAP).max(now)),
        )
    }

    /// Gives back the requested lease, unless a write to it waits: a round that
    /// only does this publishes nothing. False when a write waits; its round gives the lease back.
    pub(crate) async fn give_back(&mut self) -> Result<bool> {
        self.take_in();
        if !self.waiting.is_empty() {
            return Ok(false);
        }
        if let Some(asked) = self.asked.take()
            && let Some((held, _)) = asked.take().await
        {
            held.release().await?;
        }
        Ok(true)
    }

    fn due(&self, now: Instant) -> Option<Instant> {
        match &self.asked {
            Some(asked) => asked.ready.load(Ordering::Acquire).then_some(now),
            None if self.waiting.is_empty() => None,
            None => Some(self.turn.as_ref().map_or(now, |turn| turn.due)),
        }
    }

    /// Starts or continues publication, with the lease held since
    /// `since`. Returns when the turn ends.
    fn begin(&mut self, since: Instant) -> Instant {
        let new = Turn {
            began: None,
            due: since,
            gap: false,
        };
        let turn = self.turn.get_or_insert(new);
        *turn.began.get_or_insert(since) + TURN
    }

    /// The process gave the lease back, or did not get it.
    pub(crate) fn end(&mut self, failed: bool) {
        self.end_after(failed, Duration::ZERO);
    }

    /// Same as [`Self::end`], excluding `excluded` (the time spent in
    /// maintenance after the write round) from `TURN` so maintenance does not
    /// trigger spurious `GAP` delays, while starting any real `GAP` only after
    /// maintenance has released the lease.
    pub(crate) fn end_after(&mut self, failed: bool, excluded: Duration) {
        if let Some(turn) = self.turn.as_mut() {
            let over = turn
                .began
                .is_some_and(|began| began.elapsed().saturating_sub(excluded) >= TURN);
            let wait = match (failed, over) {
                (true, _) => RETRY,
                (false, true) => GAP,
                (false, false) => Duration::ZERO,
            };
            let now = Instant::now();
            turn.due = now + wait;
            turn.gap = over && !failed;
            if !wait.is_zero() {
                turn.began = None;
            } else if let Some(began) = &mut turn.began {
                *began = (*began + excluded).min(now);
            }
        }
    }

    /// Also forgets the writes whose requests gave up.
    fn take_in(&mut self) {
        while let Ok(write) = self.arriving.try_recv() {
            self.received += 1;
            self.waiting.push(write);
        }
        self.waiting.retain(|write| !write.reply.is_closed());
    }

    /// The first write to `namespace`, by its place.
    fn first(&self, namespace: &str) -> Option<usize> {
        self.waiting.iter().position(|w| w.namespace == namespace)
    }
}

fn answer(begun: &mut Vec<Write>, outcome: &Outcome) {
    for write in begun.drain(..) {
        let answer = write.result(outcome).map(|response| Answer {
            response,
            replayed: false,
        });
        write.answer(answer);
    }
}

/// Publishes the writes of `queue` to the namespace of `config` under one lease,
/// group by group, and answers them, with those that come meanwhile until the
/// turn of the process ends: after one group when another namespace is to be gone to
/// (`contended`), or with `one_group`, when a step of maintenance is to come after each.
/// When a publication fails, or another holds the lease, what is not published
/// stays in `queue` and is tried again until its requests give up, unless the
/// failure is one a retry cannot pass. The caller ends the turn.
pub(crate) async fn direct(
    config: &Config,
    queue: &mut Queue,
    one_group: bool,
    stop: &AtomicBool,
    contended: &Contended<'_>,
) -> Result<Tick> {
    direct_with(config, queue, one_group, stop, contended, None).await
}

/// As `direct`, borrowing the directory pull's lease when it is already held.
/// The pull remains responsible for renewal and release.
pub(crate) async fn direct_with(
    config: &Config,
    queue: &mut Queue,
    one_group: bool,
    stop: &AtomicBool,
    contended: &Contended<'_>,
    borrowed: Option<Arc<LeaseGuard>>,
) -> Result<Tick> {
    let name = &config.namespace.name;
    let asked = match queue.asked.take() {
        Some(asked) => asked.take().await,
        None => None,
    };
    queue.take_in();
    if queue.first(name).is_none() {
        if let Some((held, _)) = asked {
            held.release().await?;
        }
        return Ok(Tick {
            published: false,
            maintenance: Due::default(),
            settings: None,
        });
    }
    let since = asked
        .as_ref()
        .map_or_else(Instant::now, |(_, since)| *since);
    let turn = queue.begin(since);
    let groups = Groups {
        until: if one_group { since } else { turn },
        stop,
        contended,
    };
    let mut begun = Vec::new();
    let mut published = None;
    let mut uncertain = false;
    let publish = {
        let (queue, begun, published, uncertain) =
            (&mut *queue, &mut begun, &mut published, &mut uncertain);
        move |lease: Arc<LeaseGuard>| async move {
            publish_groups(config, &lease, queue, begun, published, uncertain, groups).await
        }
    };
    let result = if let Some(lease) = borrowed {
        debug_assert!(asked.is_none());
        if let Ok(head) = lease.head().await {
            crate::sidecars::after_acquire(config, &head);
        }
        publish(lease).await
    } else {
        let held = match asked {
            Some((held, _)) => Ok(held),
            None => Held::acquire(config).await,
        };
        let result = match held {
            Ok(held) => held.with(publish).await,
            Err(error) => Err(error),
        };
        if result.as_ref().err() == Some(&WriterError::CommitterBusy) {
            let asked = Asked::new(config, &queue.wake, queue.also.as_ref());
            queue.asked = Some(asked);
        }
        result
    };
    settle(config, name, queue, begun, published, uncertain, result).await
}

/// Settles `begun` and remaining waiting writes for `name` after a `direct`
/// attempt: published writes are answered first, and if `result` failed any
/// unbegun or remaining writes still receive retry/refusal cleanup.
async fn settle(
    config: &Config,
    name: &str,
    queue: &mut Queue,
    mut begun: Vec<Write>,
    published: Option<Outcome>,
    uncertain: bool,
    result: Result<Tick>,
) -> Result<Tick> {
    // Published is published, also when a follow-up step or release fails.
    if let Some(outcome) = published {
        answer(&mut begun, &outcome);
    }
    if let Err(error) = result {
        // The head may have been written although its answer was lost (or an S3
        // retry turned a committed 504 into 412): the next try finds out. After
        // any certain uncommitted failure nothing was published.
        if !uncertain {
            for write in &begun {
                write.taken.store(false, Ordering::Release);
            }
        }
        queue.waiting.splice(..0, begun);
        let mut refuse_all = |refusal: &dyn Fn(&Write) -> ApiError| {
            queue.tried = None;
            while let Some(at) = queue.first(name) {
                let write = queue.waiting.remove(at);
                let refused = refusal(&write);
                write.answer(Err(refused));
            }
        };
        // The file is only read again when the next write comes: none waits for its repair.
        let file = matches!(
            error,
            WriterError::ConfigurationInvalid | WriterError::ConfigurationChanged
        );
        if file
            || !ApiError::from(error).retryable()
            || error == WriterError::PublicationSequenceOverflow
        {
            // The head of an earlier try may hold one that is still taken.
            refuse_all(&|write| match write.taken.load(Ordering::Acquire) {
                true => ApiError::OUTCOME_UNKNOWN,
                false => error.into(),
            });
        }
        if error.is_storage_unavailable() {
            match fyrr_storage::optional_head(config).await {
                Ok(None) => refuse_all(&|write| match write.taken.load(Ordering::Acquire) {
                    true => ApiError::OUTCOME_UNKNOWN,
                    false => WriterError::NamespaceChanged.into(),
                }),
                Ok(Some(_)) if error == WriterError::Storage(crate::StorageCause::NotFound) => {
                    refuse_all(&|write| match write.taken.load(Ordering::Acquire) {
                        true => ApiError::OUTCOME_UNKNOWN,
                        false => error.into(),
                    });
                }
                _ => {}
            }
        }
    }
    result
}

/// Whether another namespace waits for the publication in hand to end.
pub(crate) type Contended<'a> = dyn Fn() -> bool + Send + Sync + 'a;

/// When [`publish_groups`] ends: at `until`, at a stop, or after a group that another namespace
/// waits for.
struct Groups<'a> {
    until: Instant,
    stop: &'a AtomicBool,
    contended: &'a Contended<'a>,
}

/// The inputs of an API group, prepared under one lease. Its policy is
/// reusable only while the head still names the generation we read.
pub(crate) struct ApiGroup<'a> {
    pub(super) writes: &'a [Write],
    pub(super) generation: &'a GenerationPointer,
    pub(super) policy: &'a PolicyArtifact,
    pub(super) queued: BTreeMap<&'a str, &'a crate::prepare::QueuedRows>,
}

/// `begun` are the writes of the group in hand, and `published` what came of them
/// once they are published: the caller answers the last group, which is the first
/// one that ends after `until`, or while another namespace is to be gone to.
async fn publish_groups(
    config: &Config,
    lease: &LeaseGuard,
    queue: &mut Queue,
    begun: &mut Vec<Write>,
    published: &mut Option<Outcome>,
    uncertain: &mut bool,
    Groups {
        until,
        stop,
        contended,
    }: Groups<'_>,
) -> Result<Tick> {
    let (store, root) = namespace_store(config)?;
    let before = lease.publications().await;
    let initial = lease.head().await?;
    // The namespace as it is now, which decides whatever the requests saw.
    let policy = rewritable_policy(config, store.as_ref(), &root, &initial).await?;
    let config = &config
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)?;
    if config.namespace.settings.write_api.is_none() {
        return Err(WriterError::ApiNamespaceHasSources);
    }
    let mut processed = false;
    while queue.first(&config.namespace.name).is_some() && !stop.load(Ordering::Acquire) {
        let head = lease.head().await?;
        // The group before this one is served, and the lease kept.
        if let Some(outcome) = published.take() {
            answer(begun, &outcome);
        }
        let group = group(config, &head, policy.read_only, queue, begun).await?;
        if !group.is_empty() {
            let mut outcome = Outcome::default();
            let writes = group.iter().map(|e| e.envelope_id.clone()).collect();
            let queued = begun
                .iter()
                .filter_map(|write| {
                    let rows = write.rows.as_ref()?;
                    Some((write.envelope.envelope_id.as_str(), rows))
                })
                .collect();
            let result = Box::pin(commit_as(
                config,
                true,
                false,
                lease,
                group,
                &mut outcome,
                Some(ApiGroup {
                    writes: begun,
                    generation: &initial.policy,
                    policy: &policy,
                    queued,
                }),
            ))
            .await;
            if let Err(error) = result {
                // No other error is of a head that storage may have taken; on
                // local storage a 412 Precondition miss is guaranteed uncommitted,
                // while S3 412 stays uncertain because object_store retries 5xx.
                if error == WriterError::HeadCasFailed && lease.write_uncertain().await {
                    let kind = if outcome.writes_only {
                        let keys = begun
                            .iter()
                            .filter_map(|write| {
                                let retry = write.retry.as_ref()?;
                                let response = write.result(&outcome).ok()?;
                                Some((retry.key.clone(), retry.payload().to_owned(), response))
                            })
                            .collect();
                        let has_unkeyed = begun.iter().any(|write| write.retry.is_none());
                        TriedKind::WritesOnly {
                            incarnation: head.incarnation.clone(),
                            before_generation: crate::write_api::generation(&head),
                            keys,
                            has_unkeyed,
                        }
                    } else {
                        TriedKind::Content {
                            sequence: next_sequence(&head)?,
                            lease: lease.holder().clone(),
                        }
                    };
                    let tried = Tried {
                        kind,
                        writes,
                        outcome,
                    };
                    queue.tried = Some(tried);
                    *uncertain = true;
                }
                return Err(error);
            }
            *published = Some(outcome);
            processed = true;
        }
        queue.take_in();
        if Instant::now() >= until || contended() {
            break;
        }
    }
    // A group of skipped changes still answers its callers and checks
    // maintenance on the served version.
    let maintenance = if processed {
        served_receipt(config, &lease.head().await?).await?.1
    } else {
        Due::default()
    };
    Ok(Tick {
        published: lease.publications().await != before,
        maintenance,
        settings: None,
    })
}

/// The envelopes of the writes that the next publication takes, which go into
/// `begun`; those that it cannot take are answered.
async fn group(
    config: &Config,
    head: &ServingHead,
    read_only: bool,
    queue: &mut Queue,
    begun: &mut Vec<Write>,
) -> Result<Vec<PreparedEnvelope>> {
    // The answer of the try before this one may be lost: what it published stands.
    if let Some(tried) = queue.tried.as_ref() {
        let held = |write: &Write| tried.writes.contains(&write.envelope.envelope_id);
        // Nobody waits for it otherwise.
        let served = match queue.waiting.iter().any(held) {
            true => tried.published(config, head).await?,
            false => Some(false),
        };
        if served != Some(false) {
            let mut held: Vec<_> = queue.waiting.extract_if(.., |write| held(write)).collect();
            if served.is_some() {
                answer(&mut held, &tried.outcome);
            }
            for write in held {
                // A history cut can hide this publication while its receipt
                // remains. Keep any staged files the publication may use.
                let receipt = write
                    .retry
                    .as_ref()
                    .filter(|_| write.incarnation == head.incarnation)
                    .and_then(|retry| retry.lookup(head).ok().flatten());
                write.answer(
                    receipt
                        .map(|response| Answer {
                            response,
                            replayed: false,
                        })
                        .ok_or(ApiError::OUTCOME_UNKNOWN),
                );
            }
        } else {
            // Proven not landed on the same incarnation: clear `taken` so a
            // write left queued (or failing before re-entry) does not falsely
            // report `outcome_unknown` or leak staged files. Keep `taken` across
            // an incarnation change, which cannot prove the old incarnation's outcome.
            for write in &queue.waiting {
                if held(write) && write.incarnation == head.incarnation {
                    write.taken.store(false, Ordering::Release);
                }
            }
        }
        queue.tried = None;
    }
    let base_head = head.content.as_ref().map(|content| BaseHead {
        content_publication_id: content.publication_id.clone(),
        content_sequence: content.sequence,
        lance_version: content.lance_version,
    });
    let sequence = next_sequence(head)?;
    let mut envelopes: Vec<PreparedEnvelope> = Vec::new();
    let (mut rows, mut bytes) = (0u64, 0u64);
    while let Some(at) = queue.first(&config.namespace.name) {
        // A lone write shares the bounds with no other: it is not weighed here,
        // and the commit judges it on its own.
        if !envelopes.is_empty() || queue.waiting.len() > 1 {
            let write = &queue.waiting[at];
            let (mut more_rows, mut more_bytes) = envelope_work(config, &write.envelope)?;
            if let Some(crate::prepare::QueuedRows::Memory { batch, .. }) = &write.rows {
                more_rows = more_rows.saturating_add(batch.num_rows() as u64);
                more_bytes = more_bytes.saturating_add(batch.get_array_memory_size() as u64);
            }
            rows = rows.saturating_add(more_rows);
            bytes = bytes.saturating_add(more_bytes);
            if !envelopes.is_empty()
                && (rows > fyrr_storage::group_max_rows()
                    || bytes > config.writer.commit.group_max_bytes.as_u64())
            {
                break;
            }
        }
        if queue.waiting[at].reply.is_closed() {
            queue.waiting.remove(at);
            continue;
        }
        if queue.waiting[at].incarnation != head.incarnation {
            let write = queue.waiting.remove(at);
            let error = if write.taken.load(Ordering::Acquire) {
                ApiError::OUTCOME_UNKNOWN
            } else {
                WriterError::NamespaceChanged.into()
            };
            write.answer(Err(error));
            continue;
        }
        if let Some(retry) = &queue.waiting[at].retry {
            match retry.lookup(head) {
                Ok(Some(response)) => {
                    queue.waiting.remove(at).answer(Ok(Answer {
                        response,
                        replayed: true,
                    }));
                    continue;
                }
                Err(error) => {
                    queue.waiting.remove(at).answer(Err(error));
                    continue;
                }
                Ok(None) => {}
            }
            // Decide a duplicate against the next head, even in one process.
            // No group may evict a receipt of its own.
            let mut keys = begun.iter().filter_map(|w| w.retry.as_ref());
            if keys.clone().count() == WRITE_WINDOW || keys.any(|other| other.key == retry.key) {
                break;
            }
        }
        if read_only {
            let write = queue.waiting.remove(at);
            write.answer(Err(WriterError::NamespaceReadOnly.into()));
            continue;
        }
        let mut envelope = queue.waiting[at].envelope.clone();
        in_order(&mut envelope, sequence, envelopes.len())?;
        envelope.base_head.clone_from(&base_head);
        let write = queue.waiting.remove(at);
        // A request gives up the other way round: one of the two sees the other.
        write.taken.swap(true, Ordering::AcqRel);
        if write.reply.is_closed() {
            continue;
        }
        envelopes.push(envelope);
        begun.push(write);
    }
    Ok(envelopes)
}

/// The sequence of the publication after `head`.
fn next_sequence(head: &ServingHead) -> Result<u64> {
    let served = head.content.as_ref().map_or(0, |content| content.sequence);
    let next = served.checked_add(1);
    next.ok_or(WriterError::PublicationSequenceOverflow)
}

/// The place of a write: `at` in the group that publication `sequence` takes. A
/// document is written only by a later one than what it holds, and publication
/// sequences only grow, whichever process holds the lease.
fn in_order(envelope: &mut PreparedEnvelope, sequence: u64, at: usize) -> Result<()> {
    let sequence = u32::try_from(sequence).map_err(|_| WriterError::PublicationSequenceOverflow)?;
    let at = u32::try_from(at).map_err(|_| WriterError::PublicationSequenceOverflow)?;
    let order = i64::try_from((u64::from(sequence) << 32) | u64::from(at))
        .map_err(|_| WriterError::PublicationSequenceOverflow)?;
    envelope.sequence = order.unsigned_abs();
    // The wait for the lease is not the envelope's age.
    envelope.created_at = fyrr_core::clock::now();
    if let EnvelopePayload::Content(payload) = &mut envelope.payload {
        for document in &mut payload.documents {
            document.revision_order = Some(order);
        }
        if let Some(writes) = &mut payload.filter_writes {
            writes.revision_order = order;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A request that deletes the document `d`.
    pub(crate) fn envelope(config: &Config) -> PreparedEnvelope {
        PreparedEnvelope {
            schema_version: ENVELOPE_CONTRACT_VERSION,
            envelope_id: format!("env-{}", "0".repeat(32)),
            namespace: config.namespace.name.clone(),
            source_id: fyrr_core::connector::API_SOURCE_ID.into(),
            kind: SyncKind::Content,
            sequence: 0,
            rejection_generation: 0,
            cursor: fyrr_core::connector::CursorStep {
                start: None,
                end: "api".into(),
            },
            advances_cursor: false,
            base_head: None,
            created_at: fyrr_core::clock::now(),
            lease_generation: 0,
            previous: None,
            payload: EnvelopePayload::Content(ContentPayload {
                embedding: config.embedding.identity(),
                chunk_profile: chunk_identity(),
                table_schema_version: TABLE_SCHEMA_VERSION,
                documents: vec![EnvelopeDocument {
                    pre_index: None,
                    root_id: "d".into(),
                    intent: DocumentIntent::Delete,
                    source_revision: Some("rev-0".into()),
                    revision_order: None,
                    expected_prior_revision: None,
                    permission_revision: None,
                    records: 0,
                    patch: None,
                    condition: None,
                }],
                fragments: Vec::new(),
                quarantined: Vec::new(),
                filter_writes: None,
                longest_lists: std::collections::BTreeMap::new(),
            }),
        }
    }

    pub(crate) type Answer = oneshot::Receiver<std::result::Result<super::Answer, ApiError>>;

    pub(crate) fn write(config: &Config, incarnation: &str) -> (Write, Answer) {
        let (reply, answer) = oneshot::channel();
        let write = Write {
            retry: None,
            counts: WriteResponse::default(),
            namespace: config.namespace.name.clone(),
            incarnation: incarnation.into(),
            envelope: envelope(config),
            rows: None,
            taken: Arc::default(),
            passed: false,
            reply,
            ticket: None,
        };
        (write, answer)
    }

    /// A publication takes the writes that fit its bounds, the first one counted
    /// with those that follow.
    #[tokio::test]
    async fn a_group_counts_every_write_it_takes_against_its_bytes() {
        let (mut config, _) = crate::lease::tests::local_config("group-bytes");
        let head = crate::lease::tests::put_head(&config).await;
        let weight = envelope_work(&config, &envelope(&config)).unwrap().1;
        for (bound, taken) in [(2 * weight - 1, 1), (2 * weight, 2)] {
            config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(bound);
            let (_writes, mut queue) = Queue::new();
            let (first, _first) = write(&config, &head.incarnation);
            let (second, _second) = write(&config, &head.incarnation);
            queue.waiting.extend([first, second]);
            let envelopes = group(&config, &head, false, &mut queue, &mut Vec::new())
                .await
                .unwrap();
            assert_eq!((envelopes.len(), queue.waiting.len()), (taken, 2 - taken));
        }
    }

    /// A write waits while another holds the lease, and is refused, with nothing
    /// published, once its request gave up, its namespace was replaced, frozen
    /// or deleted.
    #[tokio::test]
    async fn what_the_lease_shows_decides_whether_a_waiting_write_is_published() {
        let (_, root) = crate::lease::tests::local_config("direct");
        let config = &fyrr_core::config::parse(&format!(
            "[namespace]\nname='direct'\n[namespace.write_api]\nopen=true\n\
             [storage]\nuri='file://{}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
            root.display()
        ))
        .unwrap()
        .config;
        let (store, ns) = namespace_store(config).unwrap();
        let policy = PolicyArtifact {
            fixed_grants: Default::default(),
            row_acl_sequence: None,
            retired_sources: Default::default(),
            hidden_documents: Default::default(),
            hidden_rows: None,
            read_only: false,
            schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
            namespace: "direct".into(),
            generation: 1,
            settings: config.namespace_settings(),
        };
        let mut head = crate::lease::tests::put_head(config).await;
        head.content = None;
        head.policy = crate::prepare::put_generation(store.as_ref(), &ns, "policy", 1, &policy)
            .await
            .unwrap();
        store
            .put(&ns.join("head.json"), write_contract(&head).into())
            .await
            .unwrap();
        let stop = AtomicBool::new(false);
        let (writes, mut queue) = Queue::new();
        let (held, mut answer) = write(config, &head.incarnation);
        assert!(writes.send(held).is_ok());
        let lease = crate::lease::LeaseGuard::acquire(config).await.unwrap();
        assert_eq!(
            direct(config, &mut queue, false, &stop, &|| false)
                .await
                .err(),
            Some(WriterError::CommitterBusy)
        );
        assert_eq!(lease.head().await.unwrap().content, None);
        lease.release().await.unwrap();
        assert!(answer.try_recv().is_err() && !queue.waiting[0].taken.load(Ordering::Acquire));
        // Its request gives up, and the lease is free.
        drop(answer);
        let tick = direct(config, &mut queue, false, &stop, &|| false)
            .await
            .unwrap();
        assert!(!tick.published && queue.waiting.is_empty());

        // A publication that fails leaves the write as it was: this namespace has
        // no identity.
        let (failing, mut answer) = write(config, &head.incarnation);
        assert!(writes.send(failing).is_ok());
        assert!(
            direct(config, &mut queue, false, &stop, &|| false)
                .await
                .is_err()
        );
        assert!(answer.try_recv().is_err() && !queue.waiting[0].taken.load(Ordering::Acquire));

        let refusal = async |incarnation: &str| {
            let (writes, mut queue) = Queue::new();
            let (write, answer) = write(config, incarnation);
            assert!(writes.send(write).is_ok());
            let tick = direct(config, &mut queue, false, &stop, &|| false).await;
            assert!(queue.waiting.is_empty() && !tick.is_ok_and(|tick| tick.published));
            let ApiError(status, code) = answer.await.unwrap().unwrap_err();
            (status, code)
        };
        assert_eq!(refusal("another").await, (409, "namespace_changed"));
        set_read_only(config, true).await.unwrap();
        assert_eq!(
            refusal(&head.incarnation).await,
            (409, "namespace_read_only")
        );
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(refusal(&head.incarnation).await, (409, "namespace_changed"));
    }

    /// What only a newer release can publish is answered at once, and a write that an
    /// earlier try may have published keeps its rows.
    #[tokio::test]
    async fn a_write_over_a_head_of_a_newer_minor_does_not_wait() {
        let (config, root) = crate::lease::tests::local_config("newer");
        let mut head = crate::lease::tests::put_head(&config).await;
        head.schema_version.minor += 1;
        let (store, ns) = namespace_store(&config).unwrap();
        store
            .put(&ns.join("head.json"), write_contract(&head).into())
            .await
            .unwrap();
        let (writes, mut queue) = Queue::new();
        let mut answers = Vec::new();
        for taken in [false, true] {
            let (write, answer) = write(&config, &head.incarnation);
            write.taken.store(taken, Ordering::Release);
            assert!(writes.send(write).is_ok());
            answers.push(answer);
        }
        let stop = AtomicBool::new(false);
        assert_eq!(
            direct(&config, &mut queue, false, &stop, &|| false)
                .await
                .err(),
            Some(WriterError::NewerReleaseRequired)
        );
        for (mut answer, code) in answers
            .into_iter()
            .zip(["newer_release_required", "outcome_unknown"])
        {
            let ApiError(status, answered) = answer.try_recv().unwrap().unwrap_err();
            assert_eq!((status, answered), (503, code));
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A publication that fails for a reason a retry cannot pass answers its writes
    /// at once, rather than trying again until their requests give up.
    #[tokio::test]
    async fn a_write_that_no_retry_can_publish_does_not_wait() {
        let (_, root) = crate::lease::tests::local_config("sources");
        let config = &fyrr_core::config::parse(&format!(
            "[namespace]\nname='sources'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='docs'\ntype='test'\npermissions='sync'\n",
            root.display()
        ))
        .unwrap()
        .config;
        let (store, ns) = namespace_store(config).unwrap();
        let policy = PolicyArtifact {
            fixed_grants: Default::default(),
            row_acl_sequence: None,
            retired_sources: Default::default(),
            hidden_documents: Default::default(),
            hidden_rows: None,
            read_only: false,
            schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
            namespace: "sources".into(),
            generation: 1,
            settings: config.namespace_settings(),
        };
        let mut head = crate::lease::tests::put_head(config).await;
        head.policy = crate::prepare::put_generation(store.as_ref(), &ns, "policy", 1, &policy)
            .await
            .unwrap();
        store
            .put(&ns.join("head.json"), write_contract(&head).into())
            .await
            .unwrap();
        let (writes, mut queue) = Queue::new();
        let (write, mut answer) = write(config, &head.incarnation);
        assert!(writes.send(write).is_ok());
        let stop = AtomicBool::new(false);
        assert_eq!(
            direct(config, &mut queue, false, &stop, &|| false)
                .await
                .err(),
            Some(WriterError::ApiNamespaceHasSources)
        );
        let ApiError(status, code) = answer.try_recv().unwrap().unwrap_err();
        assert_eq!((status, code), (409, "namespace_not_writable"));
        assert!(queue.waiting.is_empty() && !ApiError(status, code).retryable());
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A try that failed is looked up only for a write of it that still waits: it is
    /// forgotten unread when every one gave up, however far the served one is.
    #[tokio::test]
    async fn a_try_that_nobody_waits_for_is_not_looked_up() {
        let (config, root) = crate::lease::tests::local_config("tried");
        let mut head = crate::lease::tests::put_head(&config).await;
        // No manifest is stored: a look at the history fails.
        head.content = Some(ContentPointer {
            publication_id: "pub-50".into(),
            sequence: 50,
            lance_version: 50,
            manifest: "publications/pub-50.json".into(),
            committed_at: fyrr_core::clock::now(),
        });
        for waits in [false, true] {
            let (writes, mut queue) = Queue::new();
            let (failed, answer) = write(&config, &head.incarnation);
            let tried = Tried {
                kind: TriedKind::Content {
                    sequence: 2,
                    lease: crate::lease::new_lease(None, fyrr_core::clock::now(), TURN, b"x")
                        .unwrap(),
                },
                writes: vec![failed.envelope.envelope_id.clone()],
                outcome: Outcome::default(),
            };
            queue.tried = Some(tried);
            assert!(writes.send(failed).is_ok());
            let kept = waits.then_some(answer);
            let (mut next, _answer) = write(&config, &head.incarnation);
            next.envelope.envelope_id = format!("env-{}", "1".repeat(32));
            assert!(writes.send(next).is_ok());
            queue.take_in();
            let mut begun = Vec::new();
            let group = group(&config, &head, false, &mut queue, &mut begun).await;
            assert_eq!(group.map(|group| group.len()).ok(), (!waits).then_some(1));
            assert_eq!(queue.tried.is_none(), !waits);
            drop(kept);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A lease that another holds is asked for while the committer does nothing for
    /// it, and is given back when the committer does not come, or stops.
    #[tokio::test(start_paused = true)]
    async fn a_taken_lease_is_held_for_the_committer_for_a_turn() {
        let (config, root) = crate::lease::tests::local_config("asked");
        crate::lease::tests::put_head(&config).await;

        let (stop, (writes, mut queue)) = (AtomicBool::new(false), Queue::new());
        let (waits, answer) = write(&config, "");
        assert!(writes.send(waits).is_ok());
        let free = async || match Held::acquire(&config).await {
            Ok(held) => held.release().await.is_ok(),
            Err(error) => {
                assert_eq!(error, WriterError::CommitterBusy);
                false
            }
        };
        let other = Held::acquire(&config).await.unwrap();
        let busy = direct(&config, &mut queue, false, &stop, &|| false)
            .await
            .err();
        assert_eq!(busy, Some(WriterError::CommitterBusy));
        queue.end(true);
        tokio::time::sleep(RETRY * 3).await;
        assert!(!queue.due_now());
        other.release().await.unwrap();
        let released = Instant::now();
        queue.ready().await;
        assert!(released.elapsed() <= RETRY && !free().await);
        assert!(queue.due_now());
        // The committer is at another namespace for longer than a turn.
        tokio::time::sleep(TURN + GAP / 2).await;
        assert!(!queue.due_now() && free().await);
        queue.ready().await;
        assert!(!free().await);
        // What waited gave up.
        drop(answer);
        let tick = direct(&config, &mut queue, false, &stop, &|| false)
            .await
            .unwrap();
        assert!(!tick.published && !queue.due_now() && free().await);

        // The committer stops meanwhile.
        let (waits, _answer) = write(&config, "");
        assert!(writes.send(waits).is_ok());
        let other = Held::acquire(&config).await.unwrap();
        assert!(
            direct(&config, &mut queue, false, &stop, &|| false)
                .await
                .is_err()
        );
        // Passed over: others had the lease for a turn and more.
        tokio::time::sleep(TURN + 4 * GAP).await;
        other.release().await.unwrap();
        let released = Instant::now();
        queue.ready().await;
        assert!(released.elapsed() <= RETRY / 5 && !free().await);
        queue.close().await;
        assert!(free().await);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A process that always has a write leaves the lease once per turn, for longer
    /// than another that waits for it takes to try again, and one that pauses as
    /// long by itself leaves nothing more.
    #[tokio::test(start_paused = true)]
    async fn a_turn_ends_with_a_gap_in_which_a_process_that_waits_tries_again() {
        assert!(GAP > RETRY);
        let (config, _) = crate::lease::tests::local_config("turn");
        let (writes, mut queue) = Queue::new();
        let (waits, _answer) = write(&config, "");
        assert!(writes.send(waits).is_ok());

        let due = |queue: &mut Queue| queue.due_now();
        let start = Instant::now();
        queue.ready().await;
        assert!(due(&mut queue));
        // Short pauses are of the turn.
        for _ in 0..4 {
            assert_eq!(queue.begin(Instant::now()), start + TURN);
            tokio::time::advance(TURN / 5).await;
            queue.end(false);
            assert!(due(&mut queue));
            tokio::time::advance(GAP / 2).await;
            assert!(due(&mut queue));
        }
        assert_eq!(queue.begin(Instant::now()), start + TURN);
        tokio::time::advance(TURN).await;
        queue.end(false);
        let ended = Instant::now();
        // The gap is another process's, not that of this one's maintenance.
        assert!(!due(&mut queue) && queue.waits());
        queue.ready().await;
        assert!(ended.elapsed() >= GAP && due(&mut queue));
        assert_eq!(queue.begin(Instant::now()), Instant::now() + TURN);
        // A pause as long as the gap is one, and so is a failure's.
        queue.end(false);
        tokio::time::advance(GAP).await;
        assert!(due(&mut queue));
        assert_eq!(queue.begin(Instant::now()), Instant::now() + TURN);
        queue.end(true);
        let failed = Instant::now();
        assert!(!due(&mut queue) && !queue.waits());
        queue.ready().await;
        assert!(failed.elapsed() >= RETRY && due(&mut queue));
        // It counts from when the lease was taken.
        assert_eq!(queue.begin(failed), failed + TURN);
        queue.end(true);
        queue.ready().await;
        assert_eq!(queue.begin(Instant::now()), Instant::now() + TURN);
    }

    #[test]
    fn a_later_write_and_publication_is_always_ordered_after() {
        let (config, _) = crate::lease::tests::local_config("order");
        let order = |sequence, at| {
            let mut envelope = envelope(&config);
            in_order(&mut envelope, sequence, at).map(|()| {
                let EnvelopePayload::Content(payload) = &envelope.payload else {
                    unreachable!()
                };
                let order = payload.documents[0].revision_order.unwrap();
                assert_eq!(envelope.sequence, order.unsigned_abs());
                order
            })
        };
        assert!(order(1, 0).unwrap() < order(1, 1).unwrap());
        assert!(order(1, 100_000).unwrap() < order(2, 0).unwrap());
        assert!(order(1 << 31, 0).is_err(), "never wraps");
    }

    /// No publication follows the last sequence, and none whose sequence does
    /// not fit the order a write takes in it.
    #[test]
    fn a_publication_past_the_last_sequence_is_refused() {
        let (config, _) = crate::lease::tests::local_config("direct-sequence-limit");
        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.content.as_mut().unwrap().sequence = u64::MAX;
        assert_eq!(
            next_sequence(&head).unwrap_err(),
            WriterError::PublicationSequenceOverflow
        );
        let mut write = envelope(&config);
        assert_eq!(
            in_order(&mut write, 1 << 31, 0).unwrap_err(),
            WriterError::PublicationSequenceOverflow
        );
        in_order(&mut write, (1 << 31) - 1, 0).unwrap();
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            in_order(&mut write, 1, (u32::MAX as usize) + 1).unwrap_err(),
            WriterError::PublicationSequenceOverflow
        );
    }

    /// An `in_order` overflow leaves the write in `queue.waiting` with
    /// `taken == false`, rather than dropping it as `outcome_unknown`.
    #[tokio::test]
    async fn group_leaves_write_untaken_and_queued_when_in_order_fails() {
        let (config, _) = crate::lease::tests::local_config("in-order-overflow");
        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace = config.namespace.name.clone();
        head.content.as_mut().unwrap().sequence = (1 << 31) - 1;
        let (writes, mut queue) = Queue::new();
        let (w, mut answer) = write(&config, &head.incarnation);
        let taken = w.taken.clone();
        assert!(writes.send(w).is_ok());
        queue.take_in();
        let mut begun = Vec::new();
        let result = group(&config, &head, false, &mut queue, &mut begun).await;
        assert_eq!(result.err(), Some(WriterError::PublicationSequenceOverflow));
        assert!(begun.is_empty());
        assert_eq!(queue.waiting.len(), 1);
        assert!(!taken.load(Ordering::Acquire));
        assert!(answer.try_recv().is_err());
    }

    /// `Tried::published` stops walking the manifest chain as soon as
    /// `manifest.sequence < self.sequence`.
    #[tokio::test]
    async fn tried_published_stops_once_manifest_sequence_falls_below_target() {
        let (config, root) = crate::lease::tests::local_config("tried-early-stop");
        let (store, ns) = namespace_store(&config).unwrap();
        let base: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        // Sequence 5 points to sequence 3, which points to missing `pub-...02`.
        let pub_id = |n: u8| format!("pub-{:032x}", n);
        let mut m3 = base.clone();
        m3.namespace = config.namespace.name.clone();
        m3.publication_id = pub_id(3);
        m3.sequence = 3;
        m3.previous_publication_id = Some(pub_id(2));
        let mut m5 = base;
        m5.namespace = config.namespace.name.clone();
        m5.publication_id = pub_id(5);
        m5.sequence = 5;
        m5.previous_publication_id = Some(pub_id(3));
        for manifest in [&m3, &m5] {
            let path = Path::from(format!(
                "{ns}/publications/{}.json",
                manifest.publication_id
            ));
            store
                .put(&path, write_contract(manifest).into())
                .await
                .unwrap();
        }
        let mut head = crate::lease::tests::put_head(&config).await;
        head.content = Some(ContentPointer {
            publication_id: m5.publication_id.clone(),
            sequence: 5,
            lance_version: 5,
            manifest: format!("publications/{}.json", m5.publication_id),
            committed_at: fyrr_core::clock::now(),
        });
        let tried = Tried {
            kind: TriedKind::Content {
                sequence: 4,
                lease: crate::lease::new_lease(None, fyrr_core::clock::now(), TURN, b"stop")
                    .unwrap(),
            },
            writes: Vec::new(),
            outcome: Outcome::default(),
        };
        assert_eq!(tried.published(&config, &head).await, Ok(None));

        // Uncertain head-only CAS (`skipped && recorded`): checks `head.writes`
        // at exact generations rather than a non-existent content manifest at
        // `sequence + 1`.
        let skipped_resp = fyrr_core::http_api::WriteResponse {
            skipped: Some(1),
            ..Default::default()
        };
        let applied_resp = fyrr_core::http_api::WriteResponse {
            upserted: 1,
            skipped: Some(0),
            ..Default::default()
        };
        let receipt_with =
            |key: &str, payload: &str, response| fyrr_core::publication::WriteReceipt {
                key: key.to_owned(),
                payload: payload.to_owned(),
                response,
            };
        let receipt = |key: &str, payload: &str| receipt_with(key, payload, skipped_resp);
        let key_a = "sha256:key-a".to_owned();
        let payload_a = "sha256:payload-a".to_owned();
        let key_b = "sha256:key-b".to_owned();
        let payload_b = "sha256:payload-b".to_owned();
        let writes_tried = Tried {
            kind: TriedKind::WritesOnly {
                incarnation: head.incarnation.clone(),
                before_generation: 10,
                keys: vec![
                    (key_a.clone(), payload_a.clone(), skipped_resp),
                    (key_b.clone(), payload_b.clone(), skipped_resp),
                ],
                has_unkeyed: false,
            },
            writes: Vec::new(),
            outcome: Outcome::default(),
        };
        // Unchanged generation -> proven not landed.
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 10,
            receipts: Vec::new(),
        });
        assert_eq!(
            writes_tried.published(&config, &head).await,
            Ok(Some(false))
        );
        // Another writer published only A (and another write at generation 12):
        // must NOT falsely confirm the A+B group.
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12,
            receipts: vec![
                receipt(&key_a, &payload_a),
                receipt("sha256:other", "sha256:other"),
            ],
        });
        assert_eq!(
            writes_tried.published(&config, &head).await,
            Ok(Some(false))
        );
        // 16 unrelated writes (generations 11..=26) -> our target slots are still
        // in window and hold other keys -> proven not landed.
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 10 + fyrr_core::publication::WRITE_WINDOW as u64,
            receipts: (0..fyrr_core::publication::WRITE_WINDOW)
                .map(|i| receipt(&format!("sha256:other-{i}"), "sha256:other"))
                .collect(),
        });
        assert_eq!(
            writes_tried.published(&config, &head).await,
            Ok(Some(false))
        );
        // Both A and B present at exact generations 11..=12 with matching responses -> proven landed.
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12,
            receipts: vec![receipt(&key_a, &payload_a), receipt(&key_b, &payload_b)],
        });
        assert_eq!(writes_tried.published(&config, &head).await, Ok(Some(true)));
        // Same keys and payloads at exact generations, but a different committed
        // response (e.g. another writer applied A instead of skipping) -> proven not ours.
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12,
            receipts: vec![
                receipt_with(&key_a, &payload_a, applied_resp),
                receipt(&key_b, &payload_b),
            ],
        });
        assert_eq!(
            writes_tried.published(&config, &head).await,
            Ok(Some(false))
        );
        // A mixed group containing unkeyed writes cannot confirm those unkeyed
        // writes from receipts alone -> unknown (keyed resolve from live receipts,
        // unkeyed answer 503 outcome_unknown).
        let mixed_tried = Tried {
            kind: TriedKind::WritesOnly {
                incarnation: head.incarnation.clone(),
                before_generation: 10,
                keys: vec![
                    (key_a.clone(), payload_a.clone(), skipped_resp),
                    (key_b.clone(), payload_b.clone(), skipped_resp),
                ],
                has_unkeyed: true,
            },
            writes: Vec::new(),
            outcome: Outcome::default(),
        };
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12,
            receipts: vec![receipt(&key_a, &payload_a), receipt(&key_b, &payload_b)],
        });
        assert_eq!(mixed_tried.published(&config, &head).await, Ok(None));
        // Partial eviction: A (gen 11) was evicted while B matches at gen 12 ->
        // unknown (503 for A; B still resolves from its live receipt), never
        // falsely confirming A if another writer wrote X at 11 and B at 12.
        let mut landed_tail = vec![receipt(&key_b, &payload_b)];
        landed_tail.extend(
            (1..fyrr_core::publication::WRITE_WINDOW)
                .map(|i| receipt(&format!("sha256:later-{i}"), "sha256:later")),
        );
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12 + fyrr_core::publication::WRITE_WINDOW as u64 - 1,
            receipts: landed_tail,
        });
        assert_eq!(writes_tried.published(&config, &head).await, Ok(None));
        // One more write evicts B too (window 13..=28) -> unknown (503).
        head.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12 + fyrr_core::publication::WRITE_WINDOW as u64,
            receipts: (0..fyrr_core::publication::WRITE_WINDOW)
                .map(|i| receipt(&format!("sha256:later-{i}"), "sha256:later"))
                .collect(),
        });
        assert_eq!(writes_tried.published(&config, &head).await, Ok(None));
        // Different incarnation never matches a prior incarnation's head-only CAS.
        let mut recreated = head.clone();
        recreated.incarnation = format!("{}-recreated", head.incarnation);
        recreated.writes = Some(fyrr_core::publication::WriteWindow {
            generation: 12,
            receipts: vec![receipt(&key_a, &payload_a), receipt(&key_b, &payload_b)],
        });
        assert_eq!(
            writes_tried.published(&config, &recreated).await,
            Ok(Some(false))
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// `PublicationSequenceOverflow` and confirmed missing storage files (with
    /// `head.json` still readable) fail queued writes immediately rather than
    /// retrying until `ANSWER_DEADLINE`, while a missing `head.json` still
    /// answers `namespace_changed`.
    #[tokio::test]
    async fn settle_fails_fast_on_sequence_overflow_and_missing_data_files() {
        let (config, root) = crate::lease::tests::local_config("settle-fail-fast");
        crate::lease::tests::put_head(&config).await;

        for (error, expected) in [
            (
                WriterError::PublicationSequenceOverflow,
                ApiError::UNAVAILABLE,
            ),
            (
                WriterError::Storage(crate::StorageCause::NotFound),
                ApiError::UNAVAILABLE,
            ),
        ] {
            let (writes, mut queue) = Queue::new();
            let (w, mut answer) = write(&config, "inc-1");
            assert!(writes.send(w).is_ok());
            queue.take_in();
            let _ = settle(
                &config,
                &config.namespace.name,
                &mut queue,
                Vec::new(),
                None,
                false,
                Err(error),
            )
            .await;
            assert_eq!(answer.try_recv().unwrap().unwrap_err(), expected);
            assert!(queue.waiting.is_empty());
        }

        // A put answered `501` leaves the write in the queue, as any storage failure.
        let answered = fyrr_storage::hooked::Hooked::new(namespace_store(&config).unwrap().0)
            .on_put(|_, _, _, _| async {
                Err(object_store::Error::NotImplemented {
                    operation: "conditional PUT".into(),
                    implementer: "fixture".into(),
                })
            });
        let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        let error =
            crate::prepare::put_generation(&answered, &Path::from("ns"), "policy", 1, &policy)
                .await
                .unwrap_err();
        let (writes, mut queue) = Queue::new();
        let (w, mut answer) = write(&config, "inc-1");
        assert!(writes.send(w).is_ok());
        queue.take_in();
        let name = &config.namespace.name;
        let _ = settle(
            &config,
            name,
            &mut queue,
            Vec::new(),
            None,
            false,
            Err(error),
        )
        .await;
        assert!(answer.try_recv().is_err(), "{error:?}");
        assert_eq!(queue.waiting.len(), 1);

        // Remove head.json: missing head still maps to `namespace_changed`.
        std::fs::remove_file(root.join("namespaces/settle-fail-fast/head.json")).unwrap();
        let (writes, mut queue) = Queue::new();
        let (w, mut answer) = write(&config, "inc-1");
        assert!(writes.send(w).is_ok());
        queue.take_in();
        let _ = settle(
            &config,
            &config.namespace.name,
            &mut queue,
            Vec::new(),
            None,
            false,
            Err(WriterError::Storage(crate::StorageCause::NotFound)),
        )
        .await;
        assert_eq!(
            answer.try_recv().unwrap().unwrap_err(),
            WriterError::NamespaceChanged.into()
        );
        assert!(queue.waiting.is_empty());

        // An uncertain write (`taken == true`) whose namespace was deleted must
        // answer `outcome_unknown` rather than claiming `namespace_changed`.
        let (writes, mut queue) = Queue::new();
        let (w, mut answer) = write(&config, "inc-1");
        w.taken.store(true, Ordering::Release);
        assert!(writes.send(w).is_ok());
        queue.take_in();
        let _ = settle(
            &config,
            &config.namespace.name,
            &mut queue,
            Vec::new(),
            None,
            false,
            Err(WriterError::Storage(crate::StorageCause::NotFound)),
        )
        .await;
        assert_eq!(
            answer.try_recv().unwrap().unwrap_err(),
            ApiError::OUTCOME_UNKNOWN
        );
        assert!(queue.waiting.is_empty());

        // `group()` clears `taken` when `tried.published` proves non-application
        // on the same incarnation, and answers `outcome_unknown` (not
        // `namespace_changed`) when an uncertain write meets a new incarnation.
        crate::lease::tests::put_head(&config).await;
        let head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let (writes, mut queue) = Queue::new();
        let (w, mut answer) = write(&config, &head.incarnation);
        w.taken.store(true, Ordering::Release);
        let taken = w.taken.clone();
        queue.tried = Some(Tried {
            kind: TriedKind::Content {
                sequence: 1,
                lease: crate::lease::new_lease(None, fyrr_core::clock::now(), TURN, b"same")
                    .unwrap(),
            },
            writes: vec![w.envelope.envelope_id.clone()],
            outcome: Outcome::default(),
        });
        assert!(writes.send(w).is_ok());
        queue.take_in();
        let mut begun = Vec::new();
        assert!(
            group(&config, &head, true, &mut queue, &mut begun)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!taken.load(Ordering::Acquire));
        assert_eq!(
            answer.try_recv().unwrap().unwrap_err(),
            WriterError::NamespaceReadOnly.into()
        );

        let (writes, mut queue) = Queue::new();
        let (w, mut answer) = write(&config, "old-incarnation");
        w.taken.store(true, Ordering::Release);
        queue.tried = Some(Tried {
            kind: TriedKind::Content {
                sequence: 1,
                lease: crate::lease::new_lease(None, fyrr_core::clock::now(), TURN, b"old")
                    .unwrap(),
            },
            writes: vec![w.envelope.envelope_id.clone()],
            outcome: Outcome::default(),
        });
        assert!(writes.send(w).is_ok());
        queue.take_in();
        let mut begun = Vec::new();
        assert!(
            group(&config, &head, false, &mut queue, &mut begun)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            answer.try_recv().unwrap().unwrap_err(),
            ApiError::OUTCOME_UNKNOWN
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// When a group published (`published.is_some()`) and a subsequent step
    /// fails (`result.is_err()`), published writes get their answer AND
    /// remaining writes in `queue.waiting` still receive error cleanup.
    #[tokio::test]
    async fn settle_answers_published_and_cleans_up_remaining_waiting_writes() {
        let (config, _) = crate::lease::tests::local_config("settle-both");
        let (writes, mut queue) = Queue::new();
        let (published_write, mut published_answer) = write(&config, "inc-1");
        let (waiting_write, mut waiting_answer) = write(&config, "inc-1");
        assert!(writes.send(waiting_write).is_ok());
        queue.take_in();
        let outcome = Outcome::default();
        let result = settle(
            &config,
            &config.namespace.name,
            &mut queue,
            vec![published_write],
            Some(outcome),
            false,
            Err(WriterError::NewerReleaseRequired),
        )
        .await;
        assert_eq!(result.err(), Some(WriterError::NewerReleaseRequired));
        assert!(published_answer.try_recv().unwrap().is_ok());
        assert_eq!(
            waiting_answer.try_recv().unwrap().unwrap_err(),
            ApiError::NEWER_RELEASE_REQUIRED
        );
        assert!(queue.waiting.is_empty());
    }

    /// A guaranteed uncommitted `412 Precondition` failure resets `taken` and
    /// does not record `Tried`, unlike an ambiguous write error.
    #[tokio::test]
    async fn settle_resets_taken_on_certain_precondition_failure_and_keeps_on_uncertain() {
        let (config, _) = crate::lease::tests::local_config("settle-uncertain");
        for (uncertain, expected_taken) in [(false, false), (true, true)] {
            let (_writes, mut queue) = Queue::new();
            let (w, _answer) = write(&config, "inc-1");
            w.taken.store(true, Ordering::Release);
            let taken = w.taken.clone();
            let result = settle(
                &config,
                &config.namespace.name,
                &mut queue,
                vec![w],
                None,
                uncertain,
                Err(WriterError::HeadCasFailed),
            )
            .await;
            assert_eq!(result.err(), Some(WriterError::HeadCasFailed));
            assert_eq!(taken.load(Ordering::Acquire), expected_taken);
            assert_eq!(queue.waiting.len(), 1);
        }
    }
}

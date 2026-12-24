//! A strong read may search the held version while its version check runs.
//! Its job stays in the queue, where it waits, ends and is refused as if
//! nothing ran. Only a job that may run now gets the answer of its early
//! search, and only if the held head still names what was searched.
//!
//! The slot and the reserved copy of an early search are on loan. A request
//! that may run and finds none free gets them at once, so each request gets its
//! place when it would without early searches, and the same kind of place. It
//! begins once the search that had the copy has ended. No job is searched early
//! twice.
use super::*;
use crate::sync::lock;
use fyrr_core::http_api::QueryRequest;
use std::sync::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The threads counted for one search. `segment_width` gives it more only
/// while it runs alone.
const SEARCH_THREADS: usize = 4;

/// A search that no answer may show yet. It stays with its job once it has
/// ended, so that the job is not searched early again.
pub(in crate::serve) struct EarlySearch {
    /// The held head when the search started.
    pub(super) head: Arc<ServingHead>,
    /// `None` once the search was stopped.
    pub(super) place: Option<Place>,
}

/// The slot and the reserved copy of an early search. Dropped with `confirm`, it
/// stops the search and gives both up.
pub(super) struct Place {
    /// Hands the job over.
    confirm: Option<oneshot::Sender<Job>>,
    pub(super) slot: Arc<ExecutionSlot>,
    lent: Lent,
    stopped: Stopped,
}

/// A reserved copy that an early search had. Its memory is in use until `ended`
/// is cancelled.
#[derive(Clone)]
pub(super) struct Lent {
    pub(super) copy: Arc<OwnedSemaphorePermit>,
    pub(super) ended: CancellationToken,
}

/// The copies of the early searches that were stopped, for the next requests.
pub(super) type Stopped = Arc<Mutex<VecDeque<Lent>>>;

impl Place {
    fn give_up(&self) {
        self.slot.release();
        lock(&self.stopped).push_back(self.lent.clone());
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if self.confirm.is_some() {
            self.give_up();
        }
    }
}

impl EarlySearch {
    /// Whether a search under `held` finds the same version and rights.
    fn ran_under(&self, held: &ServingHead) -> bool {
        self.head.incarnation == held.incarnation
            && self.head.content == held.content
            && self.head.policy == held.policy
            && self.head.identity == held.identity
    }
}

/// Hands a job that may run now to its early search, which answers it in the
/// place that it has. A job without one stays in the queue, also if its search
/// has failed.
pub(super) fn hand_over(jobs: &mut VecDeque<Job>, at: usize) -> bool {
    let early = jobs[at].early.as_mut();
    let Some(mut place) = early.and_then(|early| early.place.take()) else {
        return false;
    };
    let (Some(confirm), Some(job)) = (place.confirm.take(), jobs.remove(at)) else {
        unreachable!("a place comes with its job");
    };
    let Err(unanswered) = confirm.send(job) else {
        return true;
    };
    jobs.insert(at, unanswered);
    place.give_up();
    false
}

/// Stops the early search of the last job that has one.
fn stop_last(jobs: &mut VecDeque<Job>) -> bool {
    let mut last_first = jobs.iter_mut().rev();
    let place = last_first.find_map(|job| job.early.as_mut()?.place.take());
    place.is_some()
}

/// The copy of an early search, for a request that finds no reserved one free.
pub(super) fn lend(stopped: &Stopped, jobs: &mut VecDeque<Job>) -> Option<Lent> {
    if lock(stopped).is_empty() {
        stop_last(jobs);
    }
    lock(stopped).pop_front()
}

/// A free slot, or that of an early search. A running request that waits to
/// take its slot back gets the first one.
pub(super) fn slot(
    slots: &Arc<Semaphore>,
    jobs: &mut VecDeque<Job>,
) -> Option<OwnedSemaphorePermit> {
    loop {
        if let Ok(slot) = slots.clone().try_acquire_owned() {
            return Some(slot);
        }
        if !stop_last(jobs) {
            return None;
        }
    }
}

impl Scheduler {
    /// The held head, if a search may run under it: it is young, so the search
    /// reads no head, policy or identity from storage, and it names a version
    /// whose files are local, because warming put them there and the pin keeps
    /// them. None may while a running request waits to take its slot back.
    fn early_head(&self) -> Option<Arc<ServingHead>> {
        let template = self.template.as_ref().filter(|template| {
            !self.handover
                && Arc::weak_count(&self.released) == 0
                && template.generation_state == crate::generation::GenerationState::WarmReady
                && !template.generation.publication.mirror_pin.retired()
        })?;
        let manifest = &template.manifest;
        let held = self.context.namespace.head_cache.held_in_memory()?;
        let serves = held.incarnation == manifest.incarnation
            && (held.content.as_ref()).is_some_and(|c| c.publication_id == manifest.publication_id);
        serves.then_some(held)
    }

    /// Stops the searches that no check can confirm any more, and all while a
    /// running request waits for a slot. Frees the copies of those that have
    /// ended.
    pub(super) fn stop_unconfirmable(&mut self) {
        let held = self.early_head();
        for early in self.pending.iter_mut().filter_map(|job| job.early.as_mut()) {
            if !held.as_ref().is_some_and(|held| early.ran_under(held)) {
                early.place = None;
            }
        }
        lock(&self.stopped).retain(|lent| !lent.ended.is_cancelled());
    }

    /// What an early search of `job` needs, unless it has to wait for its check.
    /// A search that is not plain can call a provider, or take memory that
    /// others are refused for.
    fn searchable<'a>(
        &'a self,
        job: &'a Job,
    ) -> Option<(
        &'a PreparedReader,
        &'a QueryRequest,
        &'a crate::auth::AuthenticatedSubject,
    )> {
        match (&self.template, &job.request, &job.access) {
            (Some(template), ToolCall::Search(args), RequestAccess::Authenticated(subject))
                if !subject.read_storage && template.is_plain(args) =>
            {
                Some((template, args, subject))
            }
            _ => None,
        }
    }

    /// Searches the held version for the strong reads that wait for their
    /// check, each once. Call it when no pending job can run. Beside others it
    /// starts one only where compute threads are idle: a search that waits for
    /// its check would slow those that already answer.
    pub(super) fn start_early(&mut self) {
        let Some(head) = self.early_head().filter(|_| self.checks.steady()) else {
            return;
        };
        for at in 0..self.pending.len() {
            let used = self
                .cap
                .saturating_sub(self.native_slots.available_permits());
            if used > 0 && (used + 1) * SEARCH_THREADS > self.compute_threads {
                return;
            }
            let job = &self.pending[at];
            let Some((template, args, subject)) =
                self.searchable(job).filter(|_| job.early.is_none())
            else {
                continue;
            };
            let (Ok(copy), Ok(permit)) = (
                self.copies.clone().try_acquire_owned(),
                self.native_slots.clone().try_acquire_owned(),
            ) else {
                return;
            };
            let pin = template.generation.publication.mirror_pin.request();
            let (confirm, confirmed) = oneshot::channel();
            let slot = self.execution_slot(permit);
            let lent = Lent {
                copy: Arc::new(copy),
                ended: slot.ended.clone(),
            };
            let search = search_early(
                self.request_copy(template, lent.copy.clone(), slot.clone()),
                Box::new(args.clone()),
                subject.clone(),
                job.timing.deadline,
                confirmed,
            );
            self.running.push(tokio::spawn(async move {
                let _pin = pin;
                search.await
            }));
            self.pending[at].early = Some(EarlySearch {
                head: head.clone(),
                place: Some(Place {
                    confirm: Some(confirm),
                    slot,
                    lent,
                    stopped: self.stopped.clone(),
                }),
            });
        }
    }
}

/// Searches, and answers the job once `confirmed` brings it. A search that
/// failed answers nothing: its job runs from the start.
async fn search_early(
    mut reader: PreparedReader,
    args: Box<QueryRequest>,
    subject: crate::auth::AuthenticatedSubject,
    deadline: Instant,
    mut confirmed: oneshot::Receiver<Job>,
) -> Finished {
    reader.mirror.start_request(false);
    reader.current.early = true;
    let answered = async {
        let mut search = std::pin::pin!(async {
            reader.bind_subject(&subject, true).await?;
            reader.search_input(&args, Some(deadline.into_std())).await
        });
        let (job, found) = tokio::select! { biased;
            job = &mut confirmed => {
                let job = job.ok()?;
                let waited = job.timing.arrived.elapsed();
                let found = bounded(&job.timing, search.as_mut()).await;
                (job, found.map(|found| (found, waited)))
            },
            found = search.as_mut() => {
                if found.is_err() {
                    // Closed, it still hands over a job that is already here.
                    confirmed.close();
                }
                let job = confirmed.await.ok()?;
                let waited = job.timing.arrived.elapsed();
                (job, found.map(|found| (found, waited)))
            },
        };
        Some((job, found.ok()))
    }
    .await;
    let Some((job, found)) = answered else {
        // Stopped, it gives all its memory back before it lets go of the slot,
        // and the copy is used again.
        let _slot = reader.current.execution_slot.take();
        let incarnation = reader.manifest.incarnation.clone();
        drop(reader);
        return Err(incarnation);
    };
    if found.is_some() {
        reader.current.early = false;
        return Ok(execute(reader, job, found).await);
    }
    reader.current = crate::search::RequestState {
        execution_slot: reader.current.execution_slot.take(),
        copy_claim: reader.current.copy_claim.take(),
        ..Default::default()
    };
    Ok(answer(reader, job).await)
}

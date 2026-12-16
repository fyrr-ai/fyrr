//! The order of serving-head reads that overlap.
//!
//! A read starts, its GET takes a snapshot of the head at some instant before
//! the read ends, and it ends. A read that started after another one was
//! processed saw a later snapshot than that one; reads that overlapped cannot
//! be ordered by their start or their end. Within one incarnation the
//! snapshots order themselves (content, identity and policy never go back);
//! across incarnations, and between a head and a deletion, nothing orders
//! them. So the cache keeps every observation that no later read has yet
//! superseded, and holds a head only when exactly one is left:
//!
//! - an observation is superseded by a read that started after it was
//!   processed; within one incarnation, the older snapshot by the newer one.
//!   Of two equal snapshots the one whose read started last is kept: a held
//!   copy ages from that start;
//! - a read that leaves two observations that cannot be ordered holds nothing
//!   and repeats once; a repeat that leaves two answers `StorageUnavailable`;
//! - a GET that found no head observes the deletion, as a head would;
//! - a failed GET observes nothing. As before, a failure drops the held head
//!   when no processed read started after it; it supersedes nothing, so a read
//!   that started before it is never held instead. A failed repeat may have
//!   been the deletion: nothing is held until a read that started after it.
//!   A repeat does not clear a failure processed during its own GET;
//! - a call never returns a head older than one the cache already processed:
//!   a GET that saw an older snapshot of the held incarnation returns the
//!   held one.
//!
//! A check that waited for a read takes what [`hand_over`] decides, from the
//! held copy at that moment: a check is handed only a young held head, or
//! nothing.
//!
//! `crate::head_cache::ordering_tests` checks the order against every
//! schedule of a few reads.

/// A snapshot of the head, compared with others of its incarnation.
pub(super) trait Snapshot: Clone {
    fn same_incarnation(&self, other: &Self) -> bool;
    /// Whether this names a later publication, identity or policy than `other`
    /// of the same incarnation.
    fn newer(&self, other: &Self) -> bool;
}

/// What one GET of the head returned.
pub(super) enum Seen<S> {
    Head(S),
    /// The object store answered that there is no head.
    NotFound,
    /// Anything else: no snapshot was observed.
    Failed,
}

/// A read that ended.
pub(super) struct Ended<I, S> {
    /// When its GET was issued.
    pub(super) started: I,
    /// [`Order::revision`] when it started.
    pub(super) revision: u64,
    pub(super) seen: Seen<S>,
    /// The first attempt of a call; a repeat is not.
    pub(super) first: bool,
    /// Whether a failure may drop the held head: not for `read_strong`.
    pub(super) clear_on_err: bool,
}

#[derive(Debug, PartialEq)]
pub(super) enum Decision<S> {
    /// The head is held and returned.
    Hold,
    /// The head is returned but not held: another observation that cannot be
    /// told older is still open, or a failure was processed after it started.
    Return,
    /// The GET saw an older snapshot of the incarnation the cache holds: this
    /// held, newer one is returned.
    Newer(S),
    /// `StorageUnavailable`.
    Refuse,
    /// The call reads once more.
    Repeat,
    /// The GET failed or found no head; its error is returned.
    Fail,
}

#[derive(Debug, Clone)]
enum Candidate<I, S> {
    /// A head and when the read that saw it started.
    Head(I, S),
    Deleted,
    /// A failed read. `Some(start)`: cleared by a read that started at or after
    /// `start`. `None` (a failed repeat): cleared by a read that started after
    /// it was processed.
    Unknown(Option<I>),
}

/// The observations no read has yet ordered, each with the count of processed
/// reads after it was processed.
#[derive(Debug, Clone)]
pub(super) struct Order<I, S> {
    candidates: Vec<(u64, Candidate<I, S>)>,
    done: u64,
    /// The latest start of a processed first attempt, or of a failure that
    /// dropped the held head.
    latest: Option<I>,
}

impl<I, S> Default for Order<I, S> {
    fn default() -> Self {
        Self {
            candidates: Vec::new(),
            done: 0,
            latest: None,
        }
    }
}

impl<I: Copy + Ord, S: Snapshot> Order<I, S> {
    /// The order after one read, alone, that started at `started` saw `head`.
    pub(super) fn first(started: I, head: S) -> Self {
        Self {
            candidates: vec![(0, Candidate::Head(started, head))],
            ..Self::default()
        }
    }

    /// What a read captures when it starts.
    pub(super) fn revision(&self) -> u64 {
        self.done
    }

    /// The head to hold: the one observation left, when it is a head.
    pub(super) fn held(&self) -> Option<&S> {
        match self.candidates.as_slice() {
            [(_, Candidate::Head(_, head))] => Some(head),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn held_mut(&mut self) -> Option<&mut S> {
        match self.candidates.as_mut_slice() {
            [(_, Candidate::Head(_, head))] => Some(head),
            _ => None,
        }
    }

    /// The latest start of a read that ordered the others.
    pub(super) fn latest(&self) -> Option<I> {
        self.latest
    }

    pub(super) fn end(&mut self, read: Ended<I, S>) -> Decision<S> {
        let mine = match read.seen {
            Seen::Head(head) => Candidate::Head(read.started, head),
            Seen::NotFound => Candidate::Deleted,
            Seen::Failed => {
                if !read.first {
                    self.done += 1;
                    self.candidates.push((self.done, Candidate::Unknown(None)));
                } else if read.clear_on_err {
                    self.done += 1;
                    if self.latest.is_none_or(|latest| latest <= read.started) {
                        self.latest = Some(read.started);
                        self.candidates
                            .push((self.done, Candidate::Unknown(Some(read.started))));
                    }
                }
                return Decision::Fail;
            }
        };
        self.candidates.retain(|(mark, candidate)| match candidate {
            Candidate::Unknown(Some(failed)) if read.first => *failed > read.started,
            _ => *mark > read.revision,
        });
        self.done += 1;
        if read.first {
            self.latest = Some(self.latest.map_or(read.started, |l| l.max(read.started)));
        }
        let (mut kept, mut same) = (true, false);
        self.candidates
            .retain_mut(|(_, other)| match (other, &mine) {
                (Candidate::Head(seen, other), Candidate::Head(started, head))
                    if other.same_incarnation(head) =>
                {
                    if head.newer(other) {
                        false
                    } else {
                        kept = false;
                        same = !other.newer(head);
                        // Of two equal copies the one whose read started last is
                        // kept: a held copy ages from that start.
                        if same && *started > *seen {
                            (*seen, *other) = (*started, head.clone());
                        }
                        true
                    }
                }
                (Candidate::Deleted, Candidate::Deleted) => {
                    kept = false;
                    true
                }
                _ => true,
            });
        let older = !kept && !same;
        let newer = match &mine {
            Candidate::Head(_, head) if older => {
                self.candidates.iter().find_map(|(_, c)| match c {
                    Candidate::Head(_, other) if other.same_incarnation(head) => {
                        Some(other.clone())
                    }
                    _ => None,
                })
            }
            _ => None,
        };
        let deleted = matches!(mine, Candidate::Deleted);
        if kept {
            self.candidates.push((self.done, mine));
        }
        let heads = self
            .candidates
            .iter()
            .filter(|(_, c)| !matches!(c, Candidate::Unknown(_)))
            .count();
        if heads > 1 {
            return if read.first {
                Decision::Repeat
            } else {
                Decision::Refuse
            };
        }
        if deleted {
            return Decision::Fail;
        }
        if older {
            return newer.map_or(Decision::Refuse, Decision::Newer);
        }
        if heads < self.candidates.len() {
            return Decision::Return;
        }
        Decision::Hold
    }
}

/// What a check that waited for a read of the head is handed (`read_for`).
#[derive(Debug, PartialEq)]
pub(super) enum Handover<H> {
    /// The held head.
    Held(H),
    /// `StorageUnavailable`: the read is not one a check may use.
    Unordered,
    /// `AuthorizationUnavailable`: the read outlasted the age limit.
    Outlasted,
    /// The read's own error.
    Error,
}

/// The decision of a check that waited for a read which started at
/// `read_started` and returned a head (`ok`) or an error, taken when it locks
/// the cache. `held` is the held copy then: when its read started, whether it
/// is young, and the head.
///
/// - A read that returned a head hands its checks the young held one: its own
///   copy, an equal one held before it, or a newer one. A failed read does so
///   only for a copy whose read started at or after its own.
/// - A read that started after this one was processed: `Unordered`.
/// - This read's own copy, no longer young: it outlasted the age limit.
/// - Any other head is not one a check may use: a held head that aged out,
///   or one nothing holds, whose age is not known here (`Unordered`). Only an
///   error passes.
pub(super) fn hand_over<I: Copy + Ord, H>(
    held: Option<(I, bool, H)>,
    latest: Option<I>,
    read_started: I,
    ok: bool,
) -> Handover<H> {
    match held {
        Some((started, true, head)) if started >= read_started || ok => Handover::Held(head),
        _ if latest.is_some_and(|latest| latest > read_started) => Handover::Unordered,
        Some((started, _, _)) if started == read_started => Handover::Outlasted,
        _ if ok => Handover::Unordered,
        _ => Handover::Error,
    }
}

/// What a `read_strong` caller whose read started at `read_started` and
/// returned a head is handed: the young held head, if its read started at or
/// after that one.
pub(super) fn hand_over_strong<I: Copy + Ord, H>(
    held: Option<(I, bool, H)>,
    read_started: I,
) -> Option<H> {
    held.and_then(|(started, young, head)| (young && started >= read_started).then_some(head))
}

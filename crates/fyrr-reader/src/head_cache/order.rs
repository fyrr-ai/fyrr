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
//!   copy ages from that start. It keeps the earlier mark: a head never goes
//!   back to an incarnation it left, so a read that started after the first
//!   was processed and saw anything else saw a later state than both. A
//!   deletion can recur (deleted, created again, deleted), so a deletion seen
//!   again takes the later mark;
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
//!   held one;
//! - failures are kept as at most one entry of each kind: the entry kept is
//!   cleared no earlier than the ones it replaces would have been.
//!
//! The order also keeps the copy that the order of starts alone, as
//! `fresh_inner` used it before, would hold: the head of the first attempt
//! that started at or after every one processed, unless it was older than
//! that copy; dropped when one that started earlier brings a newer snapshot
//! of its incarnation, or when such a first attempt fails or finds no head.
//! It does not see repeats, nor a check's read started while that copy was
//! young (it would have answered the check from memory). A `read_strong` of a
//! serving head is replayed as a read that order makes, also where it would
//! have answered the call from memory: only deployment keys, which do not use
//! this order, are read strong in production. The one
//! observation left is held for checks on arrival only while that copy
//! exists, and ages from the earlier of the two starts: a check is answered
//! from memory only where the order of starts would answer it, so a
//! publication is never seen later than with it. The observation stays in
//! the order either way: no later call returns an older head.
//!
//! A check that waited for a read takes what [`hand_over`] decides, from the
//! one observation left at that moment: a check is handed only a young head,
//! or nothing.
//!
//! `crate::head_cache::ordering_tests` checks the order against every
//! schedule of a few reads.

/// A snapshot of the head, compared with others of its incarnation.
pub(super) trait Snapshot: Clone {
    fn same_incarnation(&self, other: &Self) -> bool;
    /// Whether this names a later publication, identity or policy than `other`
    /// of the same incarnation.
    fn newer(&self, other: &Self) -> bool;
    /// Of two copies whose reads started at the same monotonic instant,
    /// whether this one's started later by the wall clock (after a suspend
    /// only one of them may be young by it).
    fn started_later(&self, _other: &Self) -> bool {
        false
    }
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
    /// A check's read started while the copy the order of starts would hold
    /// was young: that order would have made no such read.
    pub(super) extra: bool,
}

#[derive(Debug, PartialEq)]
pub(super) enum Decision<S> {
    /// The head is the one observation left and is returned. Checks are
    /// handed it from memory only while the order of starts would hold a
    /// copy as well ([`Order::held`]).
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
    /// The copy the order of starts alone would hold, and its `latest` (see
    /// the module doc).
    by_start: Option<S>,
    by_start_latest: Option<I>,
}

impl<I, S> Default for Order<I, S> {
    fn default() -> Self {
        Self {
            candidates: Vec::new(),
            done: 0,
            latest: None,
            by_start: None,
            by_start_latest: None,
        }
    }
}

impl<I: Copy + Ord, S: Snapshot> Order<I, S> {
    /// The order after one read, alone, that started at `started` saw `head`.
    pub(super) fn first(started: I, head: S) -> Self {
        Self {
            // Revision zero is for reads already in flight before a
            // prewarm registered this cache with its first observation.
            done: 1,
            candidates: vec![(1, Candidate::Head(started, head.clone()))],
            by_start: Some(head),
            ..Self::default()
        }
    }

    /// What a read captures when it starts.
    pub(super) fn revision(&self) -> u64 {
        self.done
    }

    /// The head to hold for checks on arrival: the one observation left,
    /// when it is a head and the order of starts alone would hold a copy,
    /// with that copy (the held head ages from the earlier start of the two).
    pub(super) fn held(&self) -> Option<(&S, &S)> {
        self.candidate().zip(self.by_start.as_ref())
    }

    /// The copy the order of starts alone would hold.
    pub(super) fn by_start(&self) -> Option<&S> {
        self.by_start.as_ref()
    }

    /// The one observation left, when it is a head: no processed observation
    /// is newer. What a read's waiting callers may be handed.
    pub(super) fn candidate(&self) -> Option<&S> {
        match self.candidates.as_slice() {
            [(_, Candidate::Head(_, head))] => Some(head),
            _ => None,
        }
    }

    /// Whether the one observation left is that the store holds no head.
    pub(super) fn absent(&self) -> bool {
        matches!(self.candidates.as_slice(), [(_, Candidate::Deleted)])
    }

    /// How many observations are kept.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.candidates.len()
    }

    /// The one observation left and the copy the order of starts would hold.
    #[cfg(test)]
    pub(super) fn copies_mut(&mut self) -> impl Iterator<Item = &mut S> {
        let left = match self.candidates.as_mut_slice() {
            [(_, Candidate::Head(_, head))] => Some(head),
            _ => None,
        };
        left.into_iter().chain(self.by_start.as_mut())
    }

    /// The latest start of a read that ordered the others.
    pub(super) fn latest(&self) -> Option<I> {
        self.latest
    }

    pub(super) fn end(&mut self, read: Ended<I, S>) -> Decision<S> {
        self.order_by_start(&read);
        let mine = match read.seen {
            Seen::Head(head) => Candidate::Head(read.started, head),
            Seen::NotFound => Candidate::Deleted,
            Seen::Failed => {
                if !read.first {
                    self.done += 1;
                    self.candidates
                        .retain(|(_, c)| !matches!(c, Candidate::Unknown(None)));
                    self.candidates.push((self.done, Candidate::Unknown(None)));
                } else if read.clear_on_err {
                    self.done += 1;
                    if self.latest.is_none_or(|latest| latest <= read.started) {
                        self.latest = Some(read.started);
                        self.candidates
                            .retain(|(_, c)| !matches!(c, Candidate::Unknown(Some(_))));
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
        let (mut kept, mut same, done) = (true, false, self.done);
        self.candidates
            .retain_mut(|(mark, other)| match (other, &mine) {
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
                        if same
                            && (*started > *seen
                                || (*started == *seen && head.started_later(other)))
                        {
                            (*seen, *other) = (*started, head.clone());
                        }
                        true
                    }
                }
                // The head can be deleted again after a re-creation: the
                // deletion seen now is as late as this read.
                (Candidate::Deleted, Candidate::Deleted) => {
                    (kept, *mark) = (false, done);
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

    /// The copy the order of starts alone would hold after `read`: that
    /// order's rule, applied to the reads it would have made.
    fn order_by_start(&mut self, read: &Ended<I, S>) {
        if !read.first || read.extra {
            return;
        }
        let last = self
            .by_start_latest
            .is_none_or(|latest| latest <= read.started);
        match &read.seen {
            Seen::Head(head) => {
                let held = self
                    .by_start
                    .as_ref()
                    .filter(|held| held.same_incarnation(head));
                if last {
                    self.by_start_latest = Some(read.started);
                    // An older snapshot leaves the held copy in place.
                    if !held.is_some_and(|held| held.newer(head)) {
                        self.by_start = Some(head.clone());
                    }
                } else if held.is_some_and(|held| head.newer(held)) {
                    self.by_start = None;
                }
            }
            _ if last && read.clear_on_err => {
                self.by_start_latest = Some(read.started);
                self.by_start = None;
            }
            _ => {}
        }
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
/// the cache. `held` is the one observation left then, if it is a head
/// ([`Order::candidate`]): when its read started, whether it is young, and the
/// head.
///
/// - A read that returned a head hands its checks the young copy left: its
///   own, an equal one processed before it, or a newer one. A failed read
///   does so only for a copy whose read started at or after its own.
/// - A read that started after this one was processed: `Unordered`.
/// - This read's own copy, no longer young: it outlasted the age limit.
/// - Any other head is not one a check may use: a copy that aged out, or a
///   head no single observation stands for (`Unordered`). Only an error
///   passes.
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

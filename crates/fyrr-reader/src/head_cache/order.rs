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
//!   processed; within one incarnation, the older snapshot by the newer one;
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
//! `crate::head_cache::ordering_tests` checks this against every schedule of a
//! few reads.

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
    Head(S),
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
    /// The order after one read, alone, saw `head`.
    pub(super) fn first(head: S) -> Self {
        Self {
            candidates: vec![(0, Candidate::Head(head))],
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
            [(_, Candidate::Head(head))] => Some(head),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn held_mut(&mut self) -> Option<&mut S> {
        match self.candidates.as_mut_slice() {
            [(_, Candidate::Head(head))] => Some(head),
            _ => None,
        }
    }

    /// The latest start of a read that ordered the others.
    pub(super) fn latest(&self) -> Option<I> {
        self.latest
    }

    pub(super) fn end(&mut self, read: Ended<I, S>) -> Decision<S> {
        let mine = match read.seen {
            Seen::Head(head) => Candidate::Head(head),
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
            .retain(|(_, other)| match (other, &mine) {
                (Candidate::Head(other), Candidate::Head(head)) if other.same_incarnation(head) => {
                    if head.newer(other) {
                        false
                    } else {
                        kept = false;
                        same = !other.newer(head);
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
            Candidate::Head(head) if older => self.candidates.iter().find_map(|(_, c)| match c {
                Candidate::Head(other) if other.same_incarnation(head) => Some(other.clone()),
                _ => None,
            }),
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

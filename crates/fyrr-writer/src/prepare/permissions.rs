//! Permission reads: what repeats the published rights, and the envelopes they make.

use super::{build_envelope, put_envelope};
use crate::scratch::index::{Evidence, Index};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{ConnectorBatch, CursorState, DocumentPermission, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::write_contract;
use std::collections::BTreeMap;
use std::sync::Arc;

/// What a permission read is compared with, to leave out what repeats the
/// published rights: a root whose permission revision is the one its rows hold,
/// which the committer would skip, and a container grant equal to the
/// published one. What the read keeps replaces them as it goes, so a later
/// batch is compared with the state the earlier ones make. It is used only
/// when nothing of the source waits to be published. A read a recovery gate
/// waits for compares its grants with none: the read that clears holds them all.
pub(crate) struct PermissionRepeats {
    dataset: Arc<lance::Dataset>,
    revisions: std::collections::BTreeMap<String, Option<String>>,
    grants: std::collections::BTreeMap<String, fyrr_core::connector::ContainerGrant>,
}

impl PermissionRepeats {
    /// `grants` are the published ones when the caller has read them; read
    /// here otherwise.
    pub(crate) async fn new(
        config: &Config,
        source: &str,
        dataset: Arc<lance::Dataset>,
        grants: Option<std::collections::BTreeMap<String, fyrr_core::connector::ContainerGrant>>,
    ) -> Result<Self> {
        let grants = match grants {
            Some(grants) => grants,
            None => crate::membership::published_container_grants(config, source).await?,
        };
        Ok(Self {
            dataset,
            revisions: Default::default(),
            grants,
        })
    }

    /// Leaves out of `batch` the roots and grants that change nothing.
    pub(crate) async fn retain_changes(
        &mut self,
        config: &Config,
        source: &str,
        batch: &mut ConnectorBatch,
        verified: Option<&Index>,
    ) -> Result<()> {
        let fyrr_core::connector::BatchBody::PermissionChanges {
            documents,
            container_grants,
        } = &mut batch.body
        else {
            return Err(WriterError::BatchInvalid);
        };
        let mut unknown: Vec<String> = documents
            .iter()
            .filter(|d| !self.revisions.contains_key(&d.root_id))
            .map(|d| d.root_id.clone())
            .collect();
        unknown.sort();
        unknown.dedup();
        // The group revision stream already read these rows at this head.
        if let Some(index) = verified {
            for root in &unknown {
                if let Some(state) =
                    index.get::<crate::apply::DocumentState>(Evidence::PublishedState, root)?
                {
                    self.revisions
                        .insert(root.clone(), state.permission.and_then(|p| p.revision));
                }
            }
            unknown.retain(|root| !self.revisions.contains_key(root));
        }
        if !unknown.is_empty() {
            let (states, _) = crate::apply::content_state(
                &self.dataset,
                source,
                &unknown,
                &std::collections::BTreeSet::new(),
            )
            .await?;
            for root in unknown {
                let revision = states
                    .get(&root)
                    .and_then(|s| s.permission.as_ref())
                    .and_then(|p| p.revision.clone());
                self.revisions.insert(root, revision);
            }
        }
        documents.retain(|d| {
            let repeat = self
                .revisions
                .get(&d.root_id)
                .is_some_and(|r| r.as_ref() == Some(&d.permission_revision));
            if !repeat {
                self.revisions
                    .insert(d.root_id.clone(), Some(d.permission_revision.clone()));
            }
            !repeat
        });
        let hasher = fyrr_storage::Hasher::new(config);
        let source_tokens = crate::apply::SourceTokens::new(config, &hasher, source);
        let mut kept = Vec::new();
        for grant in std::mem::take(container_grants) {
            let mut tokens = grant.clone();
            tokens.readers = grant
                .readers
                .iter()
                .map(|t| source_tokens.token(t))
                .collect::<Result<_>>()?;
            // Readers are a set: their order and repeats change no right.
            tokens.readers.sort();
            tokens.readers.dedup();
            if self.grants.get(&grant.container_id) != Some(&tokens) {
                self.grants.insert(grant.container_id.clone(), tokens);
                kept.push(grant);
            }
        }
        *container_grants = kept;
        Ok(())
    }
}

/// The permission batches of one read, held until they fill a part. A root or
/// container named twice keeps its last state, as the later batch observed it.
/// The roots go only into parts, which carry no end cursor, so a part is
/// measured exactly as it is put; the envelope that ends the read carries no
/// root, only its cursors, and the configuration makes room for it. What the
/// committer rewrites for the roots is its own to bound, in steps.
#[derive(Debug)]
pub(crate) struct HeldPermissions {
    /// Each root with what it adds to an envelope, as estimated: the estimate
    /// only proposes a part, which is measured as it encodes.
    pub(super) documents:
        std::collections::BTreeMap<String, (fyrr_core::connector::DocumentPermission, u64)>,
    pub(super) container_grants:
        std::collections::BTreeMap<String, (fyrr_core::connector::ContainerGrant, u64)>,
    /// The bounds of an envelope, as of a connector batch.
    pub(super) limits: crate::batch::Limits,
    /// The connector cursor after the last batch of the read.
    end: Option<String>,
    /// Whether a part of the read was put.
    parted: bool,
    /// Only a group read that may need a subset of its decisions spools
    /// unconfirmed parts locally. Keep just the first ID and the part count.
    pub(crate) cache: Option<Arc<Index>>,
    deferred: Option<(String, usize)>,
    pub(crate) restricted: bool,
}

pub(super) type PermissionRoots = (
    Vec<fyrr_core::connector::DocumentPermission>,
    Vec<fyrr_core::connector::ContainerGrant>,
);

/// What `item` adds to an envelope as `write_contract` lays it out: its lines,
/// each indented by the three levels above it, and the separator after it.
/// The first item of a list adds [`LIST_OPEN`] more.
pub(crate) fn item_bytes<T: serde::Serialize>(item: &T) -> u64 {
    let pretty = serde_json::to_vec_pretty(item)
        .unwrap_or_else(|error| unreachable!("permission roots serialize to JSON: {error}"));
    let lines = pretty.iter().filter(|b| **b == b'\n').count() as u64 + 1;
    pretty.len() as u64 + lines * 6 + 2
}

/// What a list of a permissions payload grows by when it stops being empty:
/// `[]` becomes `[`, a line break, its items with a separator after each but
/// the last, a line break and the indent of its `]`.
pub(super) const LIST_OPEN: u64 = 4;

#[derive(Clone, Copy)]
pub(crate) enum PermissionCheck<'a> {
    Refresh(Option<&'a Index>, &'a std::collections::BTreeSet<String>),
    Restate {
        fixed: Option<&'a BTreeMap<String, String>>,
        verified: Option<&'a Index>,
    },
    Remove {
        complete: bool,
        verified: &'a Index,
        fixed: Option<&'a BTreeMap<String, String>>,
    },
}

impl HeldPermissions {
    pub(crate) fn new(limits: crate::batch::Limits) -> Self {
        Self {
            documents: Default::default(),
            container_grants: Default::default(),
            limits,
            end: None,
            parted: false,
            cache: None,
            deferred: None,
            restricted: false,
        }
    }

    /// Holds `batch`, its readers as tokens. A root that does not fit a part
    /// alone, as the next part would be put, refuses the read.
    pub(crate) fn push(
        &mut self,
        config: &Config,
        source: &str,
        batch: ConnectorBatch,
        state: &CursorState,
        base: &Option<BaseHead>,
    ) -> Result<()> {
        let fyrr_core::connector::BatchBody::PermissionChanges {
            documents,
            container_grants,
        } = batch.body
        else {
            return Err(WriterError::BatchInvalid);
        };
        let hasher = fyrr_storage::Hasher::new(config);
        let source_tokens = crate::apply::SourceTokens::new(config, &hasher, source);
        let tokens = |readers: &[String]| -> Result<Vec<String>> {
            readers.iter().map(|t| source_tokens.token(t)).collect()
        };
        let largest = self.largest_header(config, source, state, base)?;
        for mut document in documents {
            document.readers = tokens(&document.readers)?;
            self.push_tokens(document, largest)?;
        }
        for mut grant in container_grants {
            grant.readers = tokens(&grant.readers)?;
            let bytes = item_bytes(&grant);
            self.alone(largest, bytes)?;
            self.container_grants
                .insert(grant.container_id.clone(), (grant, bytes));
        }
        self.end = Some(batch.cursor.end);
        Ok(())
    }

    fn push_tokens(&mut self, document: DocumentPermission, largest: u64) -> Result<()> {
        let bytes = item_bytes(&document);
        self.alone(largest, bytes)?;
        self.documents
            .insert(document.root_id.clone(), (document, bytes));
        Ok(())
    }

    pub(crate) fn decision(&self, root: &str) -> Result<Option<DocumentPermission>> {
        if let Some((current, _)) = self.documents.get(root) {
            return Ok(Some(current.clone()));
        }
        let (Some(index), Some((first, _))) = (&self.cache, &self.deferred) else {
            return Ok(None);
        };
        index.get(
            Evidence::UnconfirmedPermission,
            &format!("{first}/root/{root}"),
        )
    }

    pub(crate) fn take_documents(&mut self) -> Vec<DocumentPermission> {
        self.cache = None;
        self.deferred = None;
        std::mem::take(&mut self.documents)
            .into_values()
            .map(|(doc, _)| doc)
            .collect()
    }

    /// The pending documents already carry reader tokens. A failed whole
    /// read may subtract from the verified set but cannot extend it.
    pub(crate) async fn retain_verified(
        &mut self,
        source: &str,
        dataset: Option<&lance::Dataset>,
        documents: Vec<DocumentPermission>,
        largest: u64,
        check: PermissionCheck<'_>,
        literals: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut previous = BTreeMap::new();
        if let Some(dataset) = dataset
            && !matches!(check, PermissionCheck::Remove { complete: true, .. })
        {
            let mut missing = Vec::new();
            for doc in &documents {
                if let PermissionCheck::Restate {
                    verified: Some(index),
                    ..
                }
                | PermissionCheck::Remove {
                    verified: index, ..
                }
                | PermissionCheck::Refresh(Some(index), _) = check
                    && let Some(state) = index.get::<crate::apply::DocumentState>(
                        Evidence::PublishedState,
                        &doc.root_id,
                    )?
                {
                    previous.insert(doc.root_id.clone(), state);
                } else {
                    missing.push(doc.root_id.clone());
                }
            }
            if !missing.is_empty() {
                previous.extend(
                    crate::apply::content_state(dataset, source, &missing, &Default::default())
                        .await?
                        .0,
                );
            }
        }
        let mut keep = Vec::new();
        for mut document in documents {
            let prior = previous.get(&document.root_id).filter(|s| !s.deleted);
            let revision = prior.and_then(|s| s.revision.as_deref());
            let readers = prior
                .and_then(|s| s.permission.as_ref())
                .filter(|p| p.proves(revision))
                .map_or(&[][..], |p| p.readers.as_slice());
            match check {
                PermissionCheck::Refresh(_, fresh) => {
                    if !fresh.contains(&document.root_id) {
                        restrict(&mut document, readers, revision, literals);
                    }
                }
                PermissionCheck::Restate { fixed, .. } => {
                    let original = document.clone();
                    if let Some(fixed) = fixed {
                        restrict_fixed(&mut document, fixed, revision);
                    } else {
                        restrict(&mut document, readers, revision, literals);
                    }
                    self.restricted |= document != original;
                }
                PermissionCheck::Remove {
                    verified,
                    fixed,
                    complete,
                } => {
                    let saved = verified.get::<DocumentPermission>(
                        Evidence::VerifiedPermission,
                        &document.root_id,
                    )?;
                    let count = if let Some(saved) = saved {
                        let bound = crate::apply::PermissionState::proof_revision(
                            &saved.permission_revision,
                        );
                        if let Some(fixed) = fixed {
                            restrict_fixed(&mut document, fixed, bound);
                        }
                        restrict(&mut document, &saved.readers, bound, literals);
                        saved.readers.len()
                    } else if complete {
                        continue;
                    } else {
                        restrict(&mut document, readers, revision, literals);
                        readers.len()
                    };
                    if document.readers.len() == count {
                        continue;
                    }
                }
            }
            keep.push(document);
        }
        if let PermissionCheck::Restate {
            verified: Some(index),
            ..
        } = check
        {
            index.batch(|batch| {
                for doc in &keep {
                    let mut saved = doc.clone();
                    saved.readers.sort();
                    batch.put(Evidence::VerifiedPermission, &doc.root_id, &saved)?;
                }
                Ok(())
            })?;
        }
        for document in keep {
            self.push_tokens(document, largest)?;
        }
        Ok(())
    }

    /// The bytes of the largest header a part of this read can have, its
    /// lists empty: a `previous` and a sequence of the most digits, its other
    /// fields as they stay through the read.
    pub(crate) fn largest_header(
        &self,
        config: &Config,
        source: &str,
        state: &CursorState,
        base: &Option<BaseHead>,
    ) -> Result<u64> {
        let mut largest = state.clone();
        largest.sequence = u64::MAX - 1;
        largest.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: u64::MAX - 1,
            id: fyrr_core::envelope::leased_envelope_id(
                &config.namespace.name,
                source,
                SyncKind::Permissions,
                0,
                0,
                None,
                0,
            ),
        });
        let part = permission_envelope(
            config,
            source,
            (Vec::new(), Vec::new()),
            None,
            false,
            &largest,
            base,
        )?;
        Ok(write_contract(&part).len() as u64)
    }

    /// Refuses a root of `bytes` when it does not fit an otherwise empty part
    /// with the `largest` header. A root that passes fits any part it is put in.
    pub(super) fn alone(&self, largest: u64, bytes: u64) -> Result<()> {
        if self.limits.max_rows < 1
            || largest.saturating_add(LIST_OPEN + bytes) > self.limits.max_bytes
        {
            return Err(WriterError::PermissionRootOversized);
        }
        Ok(())
    }

    pub(super) fn len(&self) -> usize {
        self.documents.len() + self.container_grants.len()
    }

    /// The first `count` roots, in order: the documents, then the containers.
    pub(super) fn first(&self, count: usize) -> PermissionRoots {
        let documents: Vec<_> = self
            .documents
            .values()
            .take(count)
            .map(|(d, _)| d.clone())
            .collect();
        let grants = self
            .container_grants
            .values()
            .take(count - documents.len())
            .map(|(g, _)| g.clone())
            .collect();
        (documents, grants)
    }

    fn drop_first(&mut self, mut count: usize) {
        while count > 0 && self.documents.pop_first().is_some() {
            count -= 1;
        }
        while count > 0 && self.container_grants.pop_first().is_some() {
            count -= 1;
        }
        self.parted = true;
    }

    /// How many of the first roots a part whose header, its lists empty, is
    /// `header` bytes holds: the most that keep it within the bounds of an
    /// envelope, its bytes as `write_contract` lays them out, what the
    /// committer checks, inclusive. Each root adds what [`item_bytes`] counted
    /// and the first of each list [`LIST_OPEN`].
    pub(super) fn fitting(&self, header: u64) -> usize {
        let documents = self.documents.values().map(|(_, b)| *b);
        let grants = self.container_grants.values().map(|(_, b)| *b);
        let mut total = header;
        let mut count = 0;
        for (at, bytes) in documents.enumerate().chain(grants.enumerate()) {
            let open = if at == 0 { LIST_OPEN } else { 0 };
            let next = total.saturating_add(open + bytes);
            if count as u64 >= self.limits.max_rows || next > self.limits.max_bytes {
                break;
            }
            total = next;
            count += 1;
        }
        count
    }

    /// Puts parts while what is held does not fit one, or, with `all`, until
    /// nothing is held. Each part holds the most of the first roots that fit.
    pub(crate) async fn put_parts(
        &mut self,
        config: &Config,
        source: &str,
        state: &mut CursorState,
        lease: &crate::sync_lease::CursorLease,
        base: &Option<BaseHead>,
        all: bool,
    ) -> Result<()> {
        if all
            && let Some(index) = self.cache.take()
            && let Some((first, count)) = self.deferred.take()
        {
            for i in 0..count {
                let id = index
                    .get::<String>(Evidence::UnconfirmedPermission, &format!("{first}/{i}"))?
                    .ok_or(WriterError::PublicationInvalid)?;
                let part = index
                    .get(Evidence::UnconfirmedPermission, &id)?
                    .ok_or(WriterError::PublicationInvalid)?;
                put_envelope(config, part, false, state, lease).await?;
            }
        }
        while self.len() > 0 {
            let mut part = permission_envelope(
                config,
                source,
                (Vec::new(), Vec::new()),
                None,
                false,
                state,
                base,
            )?;
            let count = self.fitting(write_contract(&part).len() as u64);
            if count == self.len() && !all {
                return Ok(());
            }
            if count == 0 {
                return Err(WriterError::PermissionRootOversized);
            }
            let EnvelopePayload::Permissions(payload) = &mut part.payload else {
                unreachable!("a permissions envelope");
            };
            (payload.documents, payload.container_grants) = self.first(count);
            if let Some(index) = &self.cache {
                let (first, count) = self
                    .deferred
                    .get_or_insert_with(|| (part.envelope_id.clone(), 0));
                index.batch(|tx| {
                    for doc in &payload.documents {
                        tx.replace(
                            Evidence::UnconfirmedPermission,
                            &format!("{first}/root/{}", doc.root_id),
                            doc,
                        )?;
                    }
                    Ok(())
                })?;
                index.batch(|tx| {
                    tx.put(Evidence::UnconfirmedPermission, &part.envelope_id, &part)?;
                    tx.put(
                        Evidence::UnconfirmedPermission,
                        &format!("{first}/{count}"),
                        &part.envelope_id,
                    )
                })?;
                *count += 1;
                super::envelope::record(state, &part);
            } else {
                put_envelope(config, part, false, state, lease).await?;
            }
            self.drop_first(count);
        }
        Ok(())
    }
}

/// Puts what a permission read holds over the bounds of an envelope as parts
/// of the read, each within them. A part is not confirmed: the cursor is written
/// only by the envelope that ends the read, which chains after the parts, so
/// the committer publishes the read whole or not at all. A read that fails
/// leaves its parts inert.
pub(crate) async fn permission_parts(
    config: &Config,
    source: &str,
    held: &mut HeldPermissions,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base: &Option<BaseHead>,
) -> Result<()> {
    held.put_parts(config, source, state, lease, base, false)
        .await
}

/// Puts what a permission read still holds as parts, then the envelope that
/// ends the read, which holds no root and moves the cursor. A read that
/// `ends` with that envelope, one that replaces a rejection or that a recovery
/// gate waits for, or that put parts, ends with it; such a read keeps the
/// connector cursor when it produced no batch. Any other read that holds no
/// changes moves only the cursor in `state`, which the caller writes as the
/// read ends.
pub(crate) async fn permission_end(
    config: &Config,
    source: &str,
    held: &mut HeldPermissions,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base: Option<BaseHead>,
    ends: bool,
) -> Result<()> {
    if held.len() == 0 && !ends && !held.parted {
        if let Some(end) = held.end.take() {
            state.cursor = Some(end);
        }
        return Ok(());
    }
    held.put_parts(config, source, state, lease, &base, true)
        .await?;
    let last = permission_envelope(
        config,
        source,
        (Vec::new(), Vec::new()),
        held.end.clone(),
        true,
        state,
        &base,
    )?;
    put_envelope(config, last, true, state, lease).await
}

/// The permissions envelope of `roots`, as it would be put now: a part, or the
/// envelope that ends the read, which moves the cursor to `end` when there is
/// one.
pub(super) fn permission_envelope(
    config: &Config,
    source: &str,
    (documents, container_grants): PermissionRoots,
    end: Option<String>,
    complete: bool,
    state: &CursorState,
    base: &Option<BaseHead>,
) -> Result<PreparedEnvelope> {
    let advances = complete && end.is_some();
    let cursor = fyrr_core::connector::CursorStep {
        start: state.cursor.clone(),
        // A part leaves the cursor and carries no end of its own. An end that
        // leaves the cursor keeps the one it has.
        end: if complete {
            end.unwrap_or_else(|| state.cursor.clone().unwrap_or_else(|| "complete".into()))
        } else {
            String::new()
        },
    };
    let payload = EnvelopePayload::Permissions(PermissionsPayload {
        complete_read: complete,
        documents,
        container_grants,
    });
    build_envelope(
        config,
        source,
        SyncKind::Permissions,
        cursor,
        payload,
        advances,
        state,
        base.clone(),
    )
}

/// A missing page cannot prove that the pending readers are still current.
pub(crate) fn already_verified(
    index: &Index,
    doc: &mut DocumentPermission,
    literals: &BTreeMap<String, String>,
) -> Result<bool> {
    if doc.readers.is_empty() {
        return Ok(true);
    }
    let Some(prior) =
        index.get::<crate::apply::DocumentState>(Evidence::PublishedState, &doc.root_id)?
    else {
        return Ok(false);
    };
    let revision = prior.revision.as_deref();
    Ok(!prior.deleted
        && prior
            .permission
            .is_some_and(|p| p.proves(revision) && !restrict(doc, &p.readers, revision, literals)))
}

/// Keep only previously verified readers of this revision. A different
/// reader set gets its own revision so a retry can restore the full proof.
fn restrict(
    grant: &mut DocumentPermission,
    prior: &[String],
    revision: Option<&str>,
    literals: &BTreeMap<String, String>,
) -> bool {
    let verified = revision.filter(|r| {
        crate::apply::PermissionState::proof_revision(&grant.permission_revision) == Some(*r)
    });
    let mut changed = false;
    grant.readers.retain_mut(|reader| {
        if verified.is_some() {
            if prior.binary_search(reader).is_ok() {
                return true;
            }
            // A previous fixed-to-sync correction can leave a literal even
            // after the fixed list ends. Never widen it to a scoped grant.
            if let Some(literal) = literals.get(reader)
                && prior.binary_search(literal).is_ok()
            {
                reader.clone_from(literal);
                changed = true;
                return true;
            }
        }
        changed = true;
        false
    });
    if !changed {
        return false;
    }
    retained_revision(grant, verified);
    true
}

/// A fixed token admits only the original callers. The corresponding
/// source token can also belong to a linked account.
fn restrict_fixed(
    grant: &mut DocumentPermission,
    fixed: &BTreeMap<String, String>,
    revision: Option<&str>,
) {
    let verified = revision.filter(|r| {
        crate::apply::PermissionState::proof_revision(&grant.permission_revision) == Some(*r)
    });
    grant.readers = grant
        .readers
        .iter()
        .filter_map(|t| fixed.get(t).cloned())
        .collect();
    if verified.is_none() {
        grant.readers.clear();
    }
    retained_revision(grant, verified);
}

fn retained_revision(grant: &mut DocumentPermission, verified: Option<&str>) {
    use fyrr_core::limits::{Json, digest_json};
    grant.permission_revision = match verified {
        Some(revision) if !grant.readers.is_empty() => {
            let digest = digest_json(&grant.readers, Json::Contract);
            format!("fyrr:proof:v1:{revision}:retained-{}", &digest[7..])
        }
        _ => crate::apply::REQUIRE_PROOF.into(),
    };
}

#[cfg(test)]
mod tests {
    use crate::apply::{DocumentState, PermissionState};
    use fyrr_core::connector::DocumentPermission;

    #[test]
    fn a_repeated_read_keeps_only_shared_readers_of_the_same_revision() {
        let fixed = std::collections::BTreeMap::from([
            ("scoped-a".to_owned(), "literal-a".to_owned()),
            ("scoped-b".to_owned(), "literal-b".to_owned()),
        ]);
        for (revision, current, expected) in [
            (
                "first",
                vec!["scoped-a", "scoped-b"],
                vec!["literal-a", "literal-b"],
            ),
            ("first", vec!["scoped-b", "scoped-c"], vec!["literal-b"]),
            ("first", vec!["scoped-c"], vec![]),
            ("second", vec!["scoped-a", "scoped-b"], vec![]),
        ] {
            let mut grant = DocumentPermission {
                root_id: "root".into(),
                permission_revision: "fyrr:proof:v1:first:current".into(),
                readers: current.into_iter().map(String::from).collect(),
                containers: Vec::new(),
            };
            super::restrict_fixed(&mut grant, &fixed, Some(revision));
            assert_eq!(grant.readers, expected);
            assert_ne!(grant.permission_revision, "fyrr:proof:v1:first:current");
        }
    }

    #[test]
    fn retained_readers_require_both_proofs_for_the_same_revision() {
        let published = DocumentState {
            revision: Some("first".into()),
            permission: Some(PermissionState {
                revision: Some("fyrr:proof:v1:first:published".into()),
                readers: vec!["a".into(), "b".into()],
                ..Default::default()
            }),
            ..Default::default()
        };
        for (revision, pending, expected) in [
            ("first", vec!["a"], vec!["a"]),
            ("first", vec!["scoped-a"], vec!["a"]),
            ("first", vec!["a", "b", "c"], vec!["a", "b"]),
            ("first", vec!["c"], vec![]),
            ("first", vec!["b", "c"], vec!["b"]),
            ("second", vec!["a"], vec![]),
        ] {
            let mut grant = DocumentPermission {
                root_id: "root".into(),
                permission_revision: format!("fyrr:proof:v1:{revision}:pending"),
                readers: pending.into_iter().map(String::from).collect(),
                containers: Vec::new(),
            };
            let old = grant.clone();
            let changed = super::restrict(
                &mut grant,
                &published.permission.as_ref().unwrap().readers,
                published.revision.as_deref(),
                &std::collections::BTreeMap::from([("scoped-a".into(), "a".into())]),
            );
            assert_eq!(grant.readers, expected);
            assert_eq!(changed, grant.readers != old.readers);
            assert_eq!(
                changed,
                grant.permission_revision != old.permission_revision
            );
        }
    }
}

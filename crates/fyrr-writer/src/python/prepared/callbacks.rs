//! Revision lookup and streaming callbacks for prepared provider reads.
use super::*;
use crate::python::host::Revisions;

/// The most roots one `lookup_revisions` may ask for.
const MAX_ROOTS: usize = 256;
pub(super) const REFRESH: &str = "fyrr:pre-index:refresh";

/// Answers the provider's two callbacks from the namespace's published
/// content and the pending envelopes. A storage failure, or a request the worker
/// refuses (more than [`MAX_ROOTS`] roots), fails the call and is kept: the
/// provider may catch the error and finish, and the read still cannot be
/// treated as complete afterwards.
pub(super) struct RevisionCallbacks {
    dataset: Option<Arc<lance::Dataset>>,
    pending: Arc<PendingRevisions>,
    revisions: RevisionStream,
    failure: Option<WriterError>,
    refresh: bool,
}

impl RevisionCallbacks {
    pub(super) fn new(view: RevisionView<'_>, refresh: bool) -> Self {
        Self {
            dataset: view.dataset.clone(),
            pending: view.pending,
            revisions: view.revisions,
            failure: None,
            refresh,
        }
    }

    // Keep roots visible for deletion detection, but no revision is current
    // until the connector has offered its text under the new rules.
    fn offered(&self, revision: String) -> String {
        if self.refresh {
            REFRESH.into()
        } else {
            revision
        }
    }

    pub(super) fn failure(&self) -> Option<WriterError> {
        self.failure
    }
}

#[async_trait::async_trait]
impl Revisions for RevisionCallbacks {
    async fn lookup(&mut self, roots: &[String]) -> Option<BTreeMap<String, String>> {
        if roots.len() > MAX_ROOTS {
            self.failure = Some(WriterError::HostCallbackFailed);
            return None;
        }
        match lookup_revisions(self.dataset.as_deref(), &self.pending, roots).await {
            Ok(revisions) => Some(
                revisions
                    .into_iter()
                    .map(|(root, (revision, _))| (root, self.offered(revision)))
                    .collect(),
            ),
            Err(code) => {
                self.failure = Some(code);
                None
            }
        }
    }

    async fn next(&mut self) -> Option<Vec<(String, String)>> {
        loop {
            match self.revisions.next().await {
                Some(Ok(rows)) if rows.is_empty() => {}
                Some(Ok(mut rows)) => {
                    if self.refresh {
                        for (_, revision) in &mut rows {
                            REFRESH.clone_into(revision);
                        }
                    }
                    return Some(rows);
                }
                Some(Err(code)) => {
                    self.failure = Some(code);
                    return None;
                }
                None => return Some(Vec::new()),
            }
        }
    }
}

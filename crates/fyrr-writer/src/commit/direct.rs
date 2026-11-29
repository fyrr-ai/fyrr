//! The writes of the API: a request hands its envelope, which is never stored,
//! to the committer of its process and is answered from the publication.

use super::*;
use crate::write_api::ApiError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

/// How long the writes to a namespace wait before they are tried again when
/// their publication failed or another holds the lease.
const RETRY: Duration = Duration::from_millis(500);
/// How long a process publishes to a namespace with no gap of [`GAP`].
const TURN: Duration = Duration::from_secs(10);
/// How long it leaves the lease then: a process that waits for it tries again
/// meanwhile, after [`RETRY`].
const GAP: Duration = Duration::from_millis(550);

/// A request that waits for its publication. Its rows are data files that no
/// version of the table names, so a write that is dropped leaves nothing.
pub(crate) struct Write {
    pub(crate) namespace: String,
    /// The namespace the request was checked against.
    pub(crate) incarnation: String,
    pub(crate) envelope: PreparedEnvelope,
    /// Set by the committer as it begins to publish the write, and by the request
    /// as it gives up waiting: a request that finds it set does not know.
    pub(crate) taken: Arc<AtomicBool>,
    /// Closed once the request gave up. Served, or why it was refused.
    pub(crate) reply: oneshot::Sender<std::result::Result<(), ApiError>>,
}
impl Write {
    fn answer(self, answer: std::result::Result<(), ApiError>) {
        let _ = self.reply.send(answer);
    }
}

/// When this process publishes to a namespace.
struct Turn {
    /// Since when it has, with no gap; none when its turn is over.
    began: Option<Instant>,
    /// Since when it may go on, or from when on it may begin again.
    due: Instant,
}

/// The writes that are not published yet, in the order they came.
pub(crate) struct Queue {
    arriving: mpsc::UnboundedReceiver<Write>,
    waiting: Vec<Write>,
    /// By namespace, until it was left alone for [`GAP`].
    turns: BTreeMap<String, Turn>,
}
impl Queue {
    pub(crate) fn new() -> (mpsc::UnboundedSender<Write>, Self) {
        let (queue, arriving) = mpsc::unbounded_channel();
        let (waiting, turns) = (Vec::new(), BTreeMap::new());
        (
            queue,
            Self {
                arriving,
                waiting,
                turns,
            },
        )
    }

    /// Returns when there is a write to publish: at once when one comes, unless
    /// its namespace has to wait. Cancel safe.
    pub(crate) async fn ready(&mut self) {
        loop {
            let now = Instant::now();
            let due = self.waiting.iter();
            let due = due.map(|w| self.due(&w.namespace).unwrap_or(now)).min();
            let wait = async {
                match due {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                Some(write) = self.arriving.recv() => self.waiting.push(write),
                () = wait => return,
            }
        }
    }

    /// The namespaces with a write to publish now.
    pub(crate) fn namespaces(&mut self) -> BTreeSet<String> {
        self.take_in();
        let now = Instant::now();
        self.turns.retain(|_, turn| now < turn.due + GAP);
        let due = self
            .waiting
            .iter()
            .filter(|w| self.due(&w.namespace).is_none_or(|due| due <= now));
        due.map(|w| w.namespace.clone()).collect()
    }

    fn due(&self, namespace: &str) -> Option<Instant> {
        self.turns.get(namespace).map(|turn| turn.due)
    }

    /// Begins to publish to `namespace`, or goes on. Returns when the turn ends.
    fn begin(&mut self, namespace: &str) -> Instant {
        let now = Instant::now();
        let new = Turn {
            began: None,
            due: now,
        };
        let turn = self.turns.entry(namespace.to_owned()).or_insert(new);
        *turn.began.get_or_insert(now) + TURN
    }

    /// The process gave the lease of `namespace` back, or did not get it.
    pub(crate) fn end(&mut self, namespace: &str, failed: bool) {
        if let Some(turn) = self.turns.get_mut(namespace) {
            let over = turn.began.is_some_and(|began| began.elapsed() >= TURN);
            let wait = match (failed, over) {
                (true, _) => RETRY,
                (false, true) => GAP,
                (false, false) => Duration::ZERO,
            };
            turn.due = Instant::now() + wait;
            if !wait.is_zero() {
                turn.began = None;
            }
        }
    }

    /// Also forgets the writes whose requests gave up.
    fn take_in(&mut self) {
        while let Ok(write) = self.arriving.try_recv() {
            self.waiting.push(write);
        }
        self.waiting.retain(|write| !write.reply.is_closed());
    }

    /// The first write to `namespace`, by its place.
    fn first(&self, namespace: &str) -> Option<usize> {
        self.waiting.iter().position(|w| w.namespace == namespace)
    }
}

fn answer(begun: &mut Vec<Write>, rejected: &[String]) {
    for write in begun.drain(..) {
        let refused = rejected.contains(&write.envelope.envelope_id);
        write.answer(if refused {
            Err(ApiError(409, "rejected"))
        } else {
            Ok(())
        });
    }
}

/// Publishes the writes of `queue` to the namespace of `config` under one lease,
/// group by group, and answers them, with those that come meanwhile until the
/// turn of the process ends. When a publication fails, or another holds the
/// lease, what is not published stays in `queue` and is tried again until its
/// requests give up. The caller ends the turn.
pub(crate) async fn direct(config: &Config, queue: &mut Queue, stop: &AtomicBool) -> Result<Tick> {
    queue.take_in();
    if queue.first(&config.namespace.name).is_none() {
        return Ok(Tick {
            published: false,
            maintenance: None,
        });
    }
    let until = queue.begin(&config.namespace.name);
    let mut begun = Vec::new();
    let mut published = None;
    let result = LeaseGuard::with(config, |lease| {
        let (queue, begun, published) = (&mut *queue, &mut begun, &mut published);
        async move { publish_groups(config, &lease, queue, until, begun, published, stop).await }
    })
    .await;
    // Published is published, also when the lease could not be given back.
    if let Some(rejected) = published {
        answer(&mut begun, &rejected);
    } else if let Err(error) = result {
        // The head may have been written although its answer was lost: the next
        // try finds out. After any other failure nothing was published.
        if error != WriterError::HeadCasFailed {
            for write in &begun {
                write.taken.store(false, Ordering::Release);
            }
        }
        queue.waiting.splice(..0, begun);
        if error == WriterError::StorageUnavailable
            && let Ok(None) = fyrr_reader::storage::optional_head(config).await
        {
            while let Some(at) = queue.first(&config.namespace.name) {
                let write = queue.waiting.remove(at);
                write.answer(Err(WriterError::NamespaceChanged.into()));
            }
        }
    }
    result
}

/// `begun` are the writes of the group in hand, and `published` what it refused
/// once it is published: the caller answers the last group, which is the first
/// one that ends after `until`.
async fn publish_groups(
    config: &Config,
    lease: &LeaseGuard,
    queue: &mut Queue,
    until: Instant,
    begun: &mut Vec<Write>,
    published: &mut Option<Vec<String>>,
    stop: &AtomicBool,
) -> Result<Tick> {
    let (store, root) = namespace_store(config)?;
    let head = lease.head().await?;
    // The namespace as it is now, which decides whatever the requests saw.
    let policy: PolicyArtifact =
        fyrr_reader::storage::artifact(store.as_ref(), &root, &head.policy).await?;
    let config = &config
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)?;
    if !config.sources.is_empty() {
        return Err(WriterError::ApiNamespaceHasSources);
    }
    let mut tick = Tick {
        published: false,
        maintenance: None,
    };
    let mut markers = Markers::new();
    while queue.first(&config.namespace.name).is_some() && !stop.load(Ordering::Acquire) {
        let head = lease.head().await?;
        // The group before this one is served, and the lease kept.
        if let Some(rejected) = published.take() {
            answer(begun, &rejected);
        }
        let group = group(config, &head, policy.read_only, queue, begun).await?;
        if !group.is_empty() {
            let (_, rejected) =
                Box::pin(commit_one(config, false, lease, group, &mut markers)).await?;
            *published = Some(rejected);
            tick.published = true;
        }
        if Instant::now() >= until {
            break;
        }
        queue.take_in();
    }
    if tick.published {
        let (_, due) = served_receipt(config, &lease.head().await?).await?;
        tick.maintenance = due.then(|| config.clone());
    }
    Ok(tick)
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
    let resolved = resolved(config, head).await?;
    let base_head = head.content.as_ref().map(|content| BaseHead {
        content_publication_id: content.publication_id.clone(),
        content_sequence: content.sequence,
        lance_version: content.lance_version,
    });
    let sequence = base_head.as_ref().map_or(0, |base| base.content_sequence);
    let sequence = sequence
        .checked_add(1)
        .ok_or(WriterError::PublicationSequenceOverflow)?;
    let mut envelopes: Vec<PreparedEnvelope> = Vec::new();
    let (mut rows, mut bytes) = (0u64, 0u64);
    while let Some(at) = queue.first(&config.namespace.name) {
        let (more_rows, more_bytes) = envelope_work(config, &queue.waiting[at].envelope)?;
        rows = rows.saturating_add(more_rows);
        bytes = bytes.saturating_add(more_bytes);
        if !envelopes.is_empty()
            && (rows > config.writer.commit.group_max_rows
                || bytes > config.writer.commit.group_max_bytes.as_u64())
        {
            break;
        }
        let write = queue.waiting.remove(at);
        // A request gives up the other way round: one of the two sees the other.
        write.taken.swap(true, Ordering::AcqRel);
        if write.reply.is_closed() {
            continue;
        }
        // Published by a try before this one, whose answer was lost.
        let id = &write.envelope.envelope_id;
        if resolved.applied(id) {
            write.answer(Ok(()));
        } else if resolved.rejected(id) {
            write.answer(Err(ApiError(409, "rejected")));
        } else if write.incarnation != head.incarnation {
            write.answer(Err(WriterError::NamespaceChanged.into()));
        } else if read_only {
            write.answer(Err(WriterError::NamespaceReadOnly.into()));
        } else {
            let mut envelope = write.envelope.clone();
            in_order(&mut envelope, sequence, envelopes.len())?;
            envelope.base_head.clone_from(&base_head);
            envelopes.push(envelope);
            begun.push(write);
        }
    }
    Ok(envelopes)
}

/// The place of a write: `at` in the group that publication `sequence` takes. A
/// document is written only by a later one than what it holds, and publication
/// sequences only grow, whichever process holds the lease.
fn in_order(envelope: &mut PreparedEnvelope, sequence: u64, at: usize) -> Result<()> {
    let order = u32::try_from(sequence)
        .ok()
        .and_then(|sequence| i64::try_from((u64::from(sequence) << 32) | at as u64).ok())
        .ok_or(WriterError::PublicationSequenceOverflow)?;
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
                embedding: identity(&config.embedding),
                chunk_profile: chunk_identity(),
                table_schema_version: TABLE_SCHEMA_VERSION,
                documents: vec![EnvelopeDocument {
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
            }),
        }
    }

    type Answer = oneshot::Receiver<std::result::Result<(), ApiError>>;

    fn write(config: &Config, incarnation: &str) -> (Write, Answer) {
        let (reply, answer) = oneshot::channel();
        let write = Write {
            namespace: config.namespace.name.clone(),
            incarnation: incarnation.into(),
            envelope: envelope(config),
            taken: Arc::default(),
            reply,
        };
        (write, answer)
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
            read_only: false,
            schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
            namespace: "direct".into(),
            generation: 1,
            settings: namespace_settings(config),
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
            direct(config, &mut queue, &stop).await.err(),
            Some(WriterError::CommitterBusy)
        );
        assert_eq!(lease.head().await.unwrap().content, None);
        lease.release().await.unwrap();
        assert!(answer.try_recv().is_err() && !queue.waiting[0].taken.load(Ordering::Acquire));
        // Its request gives up, and the lease is free.
        drop(answer);
        let tick = direct(config, &mut queue, &stop).await.unwrap();
        assert!(!tick.published && queue.waiting.is_empty());

        // A publication that fails leaves the write as it was: this namespace has
        // no identity.
        let (failing, mut answer) = write(config, &head.incarnation);
        assert!(writes.send(failing).is_ok());
        assert!(direct(config, &mut queue, &stop).await.is_err());
        assert!(answer.try_recv().is_err() && !queue.waiting[0].taken.load(Ordering::Acquire));

        let refusal = async |incarnation: &str| {
            let (writes, mut queue) = Queue::new();
            let (write, answer) = write(config, incarnation);
            assert!(writes.send(write).is_ok());
            let tick = direct(config, &mut queue, &stop).await;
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
        let name = config.namespace.name.as_str();
        let due = |queue: &mut Queue| queue.namespaces().contains(name);
        let start = Instant::now();
        queue.ready().await;
        assert!(due(&mut queue));
        // Short pauses are of the turn.
        for _ in 0..4 {
            assert_eq!(queue.begin(name), start + TURN);
            tokio::time::advance(TURN / 5).await;
            queue.end(name, false);
            assert!(due(&mut queue));
            tokio::time::advance(GAP / 2).await;
            assert!(due(&mut queue));
        }
        assert_eq!(queue.begin(name), start + TURN);
        tokio::time::advance(TURN).await;
        queue.end(name, false);
        let ended = Instant::now();
        assert!(!due(&mut queue));
        queue.ready().await;
        assert!(ended.elapsed() >= GAP && due(&mut queue));
        assert_eq!(queue.begin(name), Instant::now() + TURN);
        // A pause as long as the gap is one, and so is a failure's.
        queue.end(name, false);
        tokio::time::advance(GAP).await;
        assert!(due(&mut queue));
        assert_eq!(queue.begin(name), Instant::now() + TURN);
        queue.end(name, true);
        let failed = Instant::now();
        assert!(!due(&mut queue));
        queue.ready().await;
        assert!(failed.elapsed() >= RETRY && due(&mut queue));
        assert_eq!(queue.begin(name), Instant::now() + TURN);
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
}

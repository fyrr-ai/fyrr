//! Short schedules of reads, faults, cleanup and copy over the real worker,
//! committer and reader, checked against an oracle of the rights (#325).
use super::*;

/// The cursor of the permissions of `incremental`, or a blank one before any worker took it.
async fn cursor_or_blank(config: &Path) -> fyrr_core::connector::CursorState {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    match fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.join("cursors").join("incremental-permissions.json"),
    )
    .await
    {
        Ok(state) => state,
        Err(_) => fyrr_writer::prepare::initial_cursor(
            &loaded.config,
            "incremental",
            SyncKind::Permissions,
        ),
    }
}

// ---- The schedule test of the permissions pipeline (#325) ----------------------
//
// Short schedules, drawn from a seed, run the real worker, committer, reader and
// cleanup on local storage. A small oracle, independent of the writer, knows what
// each completed read states; after every publication the rights a reader sees are
// checked against it, and what the committer needs of the log must be there.

/// The readers that the `i`th change of the source states: odd changes are of
/// `a`, even ones of `b`, and no two prefixes of the log state the same rights.
const COUNTS: [usize; 16] = [0, 0, 1, 1, 0, 2, 1, 3, 0, 4, 2, 0, 3, 1, 2, 2];

/// The rights after the first `length` changes of the source: the readers of
/// `a` and of `b`, which the content of the documents states, five each, until a
/// change does.
fn states_of(length: usize) -> (usize, usize) {
    let (mut a, mut b) = (5, 5);
    for (index, count) in COUNTS.iter().enumerate().take(length) {
        if index % 2 == 0 {
            a = *count;
        } else {
            b = *count;
        }
    }
    (a, b)
}

/// The reader tokens a reader sees of `a` and of `b`, sorted.
type Rights = (Vec<String>, Vec<String>);

#[derive(Clone, Copy, Debug)]
enum Step {
    ReadOk,
    ReadFails,
    ReadCrashAfterCursor,
    CrashAfterPut,
    CrashAfterRejection,
    Debris,
    Takeover,
    LatePut,
    Oversize,
    AgeAndClean,
    Copy,
    OtherContent,
    Publish,
    /// A content read of the source, published.
    ContentRead,
    /// A content read whose worker dies before the cursor write that confirms
    /// its envelope: it never publishes, and the next read, of the same
    /// revisions, publishes them.
    ContentCrashAfterPut,
    /// A listing of both documents, in two parts, published.
    ListingRead,
    /// A listing without a document, whose worker dies before the cursor write
    /// that confirms it: it deletes nothing.
    ListingCrashAfterPut,
    /// The same put late, by a worker whose lease another took over.
    ListingLatePut,
    /// A members read, in two parts, published.
    MembersRead,
    /// A members read whose worker dies before the cursor write that confirms
    /// it: it changes no rights.
    MembersCrashAfterPut,
    /// The first part of one, put late by a worker whose lease another took over,
    /// as a whole snapshot.
    MembersLatePut,
}

const STEPS: [(Step, u64); 13] = [
    (Step::ReadOk, 4),
    (Step::ReadFails, 1),
    (Step::ReadCrashAfterCursor, 1),
    (Step::CrashAfterPut, 1),
    (Step::CrashAfterRejection, 1),
    (Step::Debris, 1),
    (Step::Takeover, 1),
    (Step::LatePut, 1),
    (Step::Oversize, 2),
    (Step::AgeAndClean, 1),
    (Step::Copy, 1),
    (Step::OtherContent, 1),
    (Step::Publish, 3),
];

struct Run {
    seed: u64,
    genesis: bool,
    trace: Vec<String>,
    worker: PathBuf,
    commit: PathBuf,
    root: FixtureRoot,
    epoch: u64,
    content: u32,
    other: u32,
    /// The changes of the source so far, as the readers each states.
    log: Vec<usize>,
    /// How much of the log the newest read that completed covers, and the oldest
    /// prefix that may still be visible: rights never go back.
    completed: usize,
    seen: usize,
    /// The prefixes of the log that a read ended at, when it completed: a read
    /// is published whole, so no other prefix is ever visible.
    ends: Vec<usize>,
    /// The sequence of the newest publication checked.
    checked: u64,
    /// Which of `a` and `b` a checked publication had.
    shown: std::cell::Cell<[bool; 2]>,
    /// Whether the cursor holds a read last, that nothing has resolved.
    last_valid: bool,
    /// Where that read ends, when it is one of `ends`.
    last_end: Option<usize>,
    /// The documents maintenance purged, until their content is fetched again.
    purged: [bool; 2],
    held: Option<fyrr_core::connector::CursorState>,
    /// The content, listing and members envelopes that no cursor confirmed: no
    /// publication names them.
    lost: Vec<String>,
    /// The snapshot ID of the newest members read that was confirmed.
    members: Option<String>,
    /// The parts of the listing the source gives.
    listing: Value,
    /// Whether the next content read repeats the revisions of a lost one.
    redo: bool,
}

impl Drop for Run {
    #[allow(clippy::print_stderr)]
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "schedule seed {} (genesis: {}) failed; trace:\n  {}",
                self.seed,
                self.genesis,
                self.trace.join("\n  ")
            );
        }
    }
}

impl Run {
    fn append(&mut self) {
        let index = self.log.len();
        self.log.push(COUNTS[index]);
    }

    /// Writes the source: its log of changes, and its documents. `oversize` is a
    /// change whose readers, this once, make a row over the bytes of a group.
    fn input(&mut self, oversize: Option<usize>, fail_at: Option<u64>) {
        self.epoch += 1;
        let revision = format!("r{}", self.content);
        let log: Vec<Value> = self
            .log
            .iter()
            .enumerate()
            .map(|(index, count)| {
                let (id, tag) = if index % 2 == 0 { ("a", "ra") } else { ("b", "rb") };
                let big = oversize == Some(index);
                json!({"id":id,
                    "revision":format!("p{index}-{}", if big { "big".to_owned() } else { count.to_string() }),
                    "readers": if big { many_readers() } else { (0..*count).map(|n| format!("grp:{tag}{n}")).collect() }})
            })
            .collect();
        let mut value = json!({"epoch":self.epoch,
            "content":[[
                {"id":"a","revision":&revision,"texts":["fixture document 0"],"readers":(0..5).map(|n| format!("grp:ra{n}")).collect::<Vec<_>>()},
                {"id":"b","revision":&revision,"texts":["fixture document 1"],"readers":(0..5).map(|n| format!("grp:rb{n}")).collect::<Vec<_>>()}]],
            "permission_log":log,
            "members":[
                {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]},
                {"last":true,"groups":[{"id":format!("g{}", self.epoch),"members":["usr:u"]}]}],
            "listing":self.listing});
        if let Some(at) = fail_at {
            value["fail_permissions_at"] = json!(at);
        }
        input(&self.root, value);
    }

    fn read(&mut self, label: &str) {
        self.append();
        self.trace
            .push(format!("{label} change {}", self.log.len()));
        self.input(None, None);
        worker_sync(&self.worker, &["incremental", "--kind", "permissions"]);
        self.completed = self.log.len();
        self.ends.push(self.completed);
        self.last_valid = true;
        self.last_end = Some(self.completed);
    }

    /// One round of the committer, and the invariants after it.
    async fn publish(&mut self) {
        publish(&self.commit);
        self.check().await;
    }

    async fn published(&self) -> bool {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .is_some_and(|head| head.content.is_some())
    }

    async fn step(&mut self, step: Step) {
        let published = self.published().await;
        match step {
            Step::ReadOk => self.read("read_ok"),
            Step::ReadCrashAfterCursor => {
                self.read("read_ok_then_crash_after_the_cursor");
                // The worker dies before the write that stamps the read.
                change_cursor(&self.worker, SyncKind::Permissions, |state| {
                    state.updated_at = chrono::DateTime::UNIX_EPOCH;
                })
                .await;
            }
            Step::ReadFails => {
                self.trace.push("read_fails_midway".into());
                if self.log.len() + 2 <= COUNTS.len() {
                    self.append();
                    self.append();
                }
                self.input(None, Some(1));
                let output = worker_command(&self.worker)
                    .args(["writer", "sync", "incremental", "--kind", "permissions"])
                    .output()
                    .unwrap();
                assert!(!output.status.success(), "the read was to fail");
            }
            Step::Oversize => {
                self.trace.push("read_with_a_row_over_the_group".into());
                self.append();
                self.input(Some(self.log.len() - 1), None);
                worker_sync(&self.worker, &["incremental", "--kind", "permissions"]);
                // The cursor holds it, and nothing has resolved it yet.
                self.last_valid = true;
                self.last_end = None;
            }
            Step::CrashAfterRejection => {
                // A commit rejected the newest read, as too old, wrote its marker
                // and died before it published: a retry rejects it again and
                // reuses the marker.
                let cursor = cursor_or_blank(&self.worker).await;
                let (true, Some(last)) = (self.last_valid, cursor.last) else {
                    self.trace
                        .push("crash_after_rejection (nothing to reject)".into());
                    return;
                };
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let head = fyrr_reader::storage::optional_head(&loaded.config)
                    .await
                    .unwrap()
                    .unwrap();
                let taken = fyrr_writer::commit::taken(&loaded.config, &head)
                    .await
                    .unwrap();
                if taken.contains(&last.id) {
                    self.trace
                        .push("crash_after_rejection (already resolved)".into());
                    return;
                }
                self.trace.push("crash_after_rejection".into());
                let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
                let path = ns.join("envelopes").join(format!("{}.json", last.id));
                let mut envelope: PreparedEnvelope =
                    fyrr_reader::storage::read_contract(store.as_ref(), &path)
                        .await
                        .unwrap();
                envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
                store
                    .put(&path, write_contract(&envelope).into())
                    .await
                    .unwrap();
                put_marker(&self.worker, &envelope).await;
                self.last_valid = false;
                // A rejected read is never visible.
                if let Some(end) = self.last_end.take() {
                    self.ends.retain(|e| *e != end);
                }
            }
            Step::Debris => {
                self.trace
                    .push("envelope_of_0.1_without_its_lease_generation".into());
                let cursor = cursor_or_blank(&self.worker).await;
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let readers = (0..9)
                    .map(|n| {
                        fyrr_writer::apply::reader_token(
                            &loaded.config,
                            "incremental",
                            &format!("grp:debris{n}"),
                        )
                        .unwrap()
                    })
                    .collect();
                put_envelope_of(
                    &self.worker,
                    cursor.sequence + 1,
                    None,
                    0,
                    vec![fyrr_core::connector::DocumentPermission {
                        root_id: "a".into(),
                        permission_revision: "debris".into(),
                        readers,
                        containers: Vec::new(),
                    }],
                )
                .await;
            }
            Step::CrashAfterPut => {
                self.trace.push("crash_after_put_before_cursor".into());
                let cursor = cursor_or_blank(&self.worker).await;
                self.unconfirmed(
                    cursor.sequence + 1,
                    cursor.last.map(|last| last.id),
                    cursor.lease.map_or(1, |lease| lease.epoch),
                )
                .await;
            }
            Step::Takeover => {
                self.trace.push("lease_takeover".into());
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let old = fyrr_writer::sync_lease::CursorLease::acquire(
                    &loaded.config,
                    "incremental",
                    SyncKind::Permissions,
                )
                .await
                .unwrap();
                self.held = Some(old.state().await.unwrap());
                old.release().await.unwrap();
            }
            Step::LatePut => {
                self.trace.push("late_put_of_the_old_worker".into());
                if let Some(held) = self.held.take() {
                    self.unconfirmed(
                        held.sequence + 1,
                        held.last.map(|last| last.id),
                        held.lease.map_or(1, |lease| lease.epoch),
                    )
                    .await;
                }
            }
            Step::AgeAndClean if published => {
                self.trace
                    .push("clock_passes_max_envelope_age_then_cleanup".into());
                // The rights before maintenance are those the oracle accepts.
                self.check().await;
                let before = self.visible().await;
                fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
                command(&self.commit, &["writer", "maintain"]);
                // Reads nothing published by now are expired and rejected, and
                // maintenance purges a document nobody may read, by design: a
                // later grant needs its content fetched again. A document the
                // oracle says somebody may read is never purged.
                let present = roots(&rows(&self.worker).await);
                for (index, root) in ["a", "b"].iter().enumerate() {
                    if !present.iter().any(|id| id == root) {
                        let readers = if index == 0 { &before.0 } else { &before.1 };
                        assert!(
                            readers.is_empty(),
                            "maintenance purged the document {root} that {} readers may read",
                            readers.len()
                        );
                        self.purged[index] = true;
                    }
                }
                self.last_valid = false;
                self.last_end = None;
                self.check().await;
            }
            Step::Copy if published => {
                self.trace.push("copy".into());
                self.check().await;
                self.epoch += 1;
                let to = super::namespaces::elsewhere(
                    &self.worker,
                    &format!("schedule-{}-{}", self.seed, self.epoch),
                    None,
                );
                super::namespaces::copied(&self.worker, &to);
                let here = self.visible().await;
                let batch = rows(&to).await;
                let readers = |root: &str| {
                    if roots(&batch).iter().any(|id| id == root) {
                        let mut readers = row_readers(&batch, root);
                        readers.sort();
                        readers
                    } else {
                        Vec::new()
                    }
                };
                assert_eq!(
                    (readers("a"), readers("b")),
                    here,
                    "the copy holds the rights that were published"
                );
                let copied = cursor_of(&to, SyncKind::Permissions).await;
                assert!(copied.last.is_none(), "a copy has no chain");
                std::fs::remove_dir_all(super::namespaces::storage_of(&to)).unwrap();
                std::fs::remove_file(&to).unwrap();
            }
            Step::OtherContent if published && !self.genesis => {
                self.trace.push("other_source_content".into());
                self.other += 1;
                std::fs::write(
                    self.root.join("sources/0.txt"),
                    format!("fixture document other {}", self.other),
                )
                .unwrap();
                worker_sync(&self.worker, &["allowed", "--kind", "content"]);
                self.publish().await;
                let control = source_rows(&self.worker, "allowed").await;
                let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
                assert_eq!(
                    fyrr_writer::apply::strings(&control, "searchable_text")
                        .unwrap()
                        .value(row),
                    format!("fixture document other {}", self.other),
                    "another source publishes whatever the permissions of this one are"
                );
                self.check().await;
            }
            Step::ContentRead => {
                if !std::mem::take(&mut self.redo) {
                    self.content += 1;
                }
                self.trace.push(format!("content_read r{}", self.content));
                self.input(None, None);
                worker_sync(&self.worker, &["incremental", "--kind", "content"]);
                self.publish().await;
                if self.published().await {
                    let batch = rows(&self.worker).await;
                    let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
                    for row in 0..batch.num_rows() {
                        assert_eq!(
                            revisions.value(row),
                            format!("r{}", self.content),
                            "the content read publishes"
                        );
                    }
                }
            }
            Step::ContentCrashAfterPut => {
                self.content += 1;
                self.trace.push(format!(
                    "content_crash_after_put_before_cursor r{}",
                    self.content
                ));
                self.input(None, None);
                let before = cursor_of(&self.worker, SyncKind::Content).await;
                let known = envelope_ids(&self.worker).await;
                worker_sync(&self.worker, &["incremental", "--kind", "content"]);
                let mut after = cursor_of(&self.worker, SyncKind::Content).await;
                let written: Vec<_> = envelope_ids(&self.worker)
                    .await
                    .into_iter()
                    .filter(|id| !known.contains(id))
                    .collect();
                assert!(!written.is_empty(), "the read wrote its content");
                self.lost.extend(written);
                after.sequence = before.sequence;
                after.cursor = before.cursor;
                after.last = before.last;
                after.updated_at = before.updated_at;
                put_cursor(&self.worker, &after).await;
                self.redo = true;
                self.publish().await;
            }
            Step::ListingRead => {
                self.trace.push("listing_read".into());
                self.input(None, None);
                worker_sync(&self.worker, &["incremental", "--kind", "reconcile"]);
                let cursor = cursor_of(&self.worker, SyncKind::Reconcile).await;
                self.publish().await;
                if self.published().await {
                    assert!(
                        resolved(&self.commit, &cursor.last.unwrap().id).await.0,
                        "the listing is applied"
                    );
                }
            }
            Step::ListingCrashAfterPut => {
                self.trace
                    .push("listing_crash_after_put_before_cursor".into());
                self.listing = json!([{"last":true,"complete":true,"roots":[]}]);
                self.input(None, None);
                self.listing = both_listed();
                // The worker takes its lease before it puts the listing.
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                fyrr_writer::sync_lease::CursorLease::acquire(
                    &loaded.config,
                    "incremental",
                    SyncKind::Reconcile,
                )
                .await
                .unwrap()
                .release()
                .await
                .unwrap();
                let before = cursor_of(&self.worker, SyncKind::Reconcile).await;
                let known = envelope_ids(&self.worker).await;
                worker_sync(&self.worker, &["incremental", "--kind", "reconcile"]);
                let mut after = cursor_of(&self.worker, SyncKind::Reconcile).await;
                let written: Vec<_> = envelope_ids(&self.worker)
                    .await
                    .into_iter()
                    .filter(|id| !known.contains(id))
                    .collect();
                assert!(!written.is_empty(), "the read wrote its listing");
                self.lost.extend(written);
                after.sequence = before.sequence;
                after.cursor = before.cursor;
                after.last = before.last;
                after.updated_at = before.updated_at;
                put_cursor(&self.worker, &after).await;
                self.publish().await;
            }
            Step::ListingLatePut => {
                self.trace.push("late_listing_of_the_old_worker".into());
                let cursor = cursor_of(&self.worker, SyncKind::Reconcile).await;
                self.lost.push(
                    listings::put_listing(
                        &self.worker,
                        cursor.sequence + 1,
                        cursor.last.map(|last| last.id),
                        cursor.lease.unwrap().epoch - 1,
                        &[],
                    )
                    .await,
                );
                self.publish().await;
            }
            Step::MembersRead => {
                self.trace.push("members_read".into());
                self.input(None, None);
                worker_sync(&self.worker, &["incremental", "--kind", "members"]);
                self.members = Some(self.epoch.to_string());
                self.publish().await;
                assert_eq!(self.served_members().await, self.members);
            }
            Step::MembersCrashAfterPut => {
                self.trace
                    .push("members_crash_after_put_before_cursor".into());
                self.input(None, None);
                // The worker takes its lease before it puts the snapshot.
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                fyrr_writer::sync_lease::CursorLease::acquire(
                    &loaded.config,
                    "incremental",
                    SyncKind::Members,
                )
                .await
                .unwrap()
                .release()
                .await
                .unwrap();
                let before = cursor_of(&self.worker, SyncKind::Members).await;
                let known = envelope_ids(&self.worker).await;
                worker_sync(&self.worker, &["incremental", "--kind", "members"]);
                let after = cursor_of(&self.worker, SyncKind::Members).await;
                let written: Vec<_> = envelope_ids(&self.worker)
                    .await
                    .into_iter()
                    .filter(|id| !known.contains(id))
                    .collect();
                assert_eq!(written.len(), 2, "the read wrote its snapshot");
                self.lost.extend(written);
                put_cursor(
                    &self.worker,
                    &fyrr_core::connector::CursorState {
                        lease: after.lease,
                        ..before
                    },
                )
                .await;
                self.publish().await;
            }
            Step::MembersLatePut => {
                self.trace.push("late_members_of_the_old_worker".into());
                let cursor = cursor_of(&self.worker, SyncKind::Members).await;
                let mut late = envelopes(&self.worker)
                    .await
                    .into_iter()
                    .map(|(_, e)| e)
                    .find(|e| {
                        matches!(&e.payload, EnvelopePayload::Members(p) if p.part == 0)
                            && e.source_id == "incremental"
                    })
                    .unwrap();
                let EnvelopePayload::Members(payload) = &mut late.payload else {
                    unreachable!()
                };
                payload.last = true;
                late.sequence = cursor.sequence + 1;
                late.previous = cursor.last.map(|last| last.id);
                late.lease_generation = cursor.lease.unwrap().epoch - 1;
                late.created_at = fyrr_core::clock::now();
                self.lost
                    .push(listings::put_unconfirmed(&self.worker, late).await);
                self.publish().await;
            }
            Step::Publish | Step::AgeAndClean | Step::Copy | Step::OtherContent => {
                self.trace.push("publish".into());
                self.publish().await;
            }
        }
    }

    /// The ID of the members snapshot that the served identity holds of the source.
    async fn served_members(&self) -> Option<String> {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
            fyrr_reader::storage::artifact(
                &loaded.config,
                store.as_ref(),
                &ns,
                &head.incarnation,
                &head.identity,
            )
            .await
            .unwrap();
        let input = identity
            .inputs
            .iter()
            .flatten()
            .find(|i| i.id == "incremental")?;
        let batch: fyrr_core::connector::ConnectorBatch = fyrr_writer::secrets::read(
            &loaded.config,
            store.as_ref(),
            &object_store::path::Path::from(format!("{ns}/{}", input.object)),
            fyrr_writer::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let fyrr_core::connector::BatchBody::PrincipalSnapshot(snapshot) = batch.body else {
            panic!("a members snapshot")
        };
        assert_eq!(
            (snapshot.users.len(), snapshot.groups.len()),
            (1, 1),
            "the snapshot is whole"
        );
        Some(snapshot.snapshot_id)
    }

    /// An envelope no cursor confirmed, that grants `a` nine readers.
    async fn unconfirmed(&mut self, sequence: u64, previous: Option<String>, generation: u64) {
        let loaded = fyrr_core::config::load(&self.worker).unwrap();
        let readers = (0..9)
            .map(|n| {
                fyrr_writer::apply::reader_token(
                    &loaded.config,
                    "incremental",
                    &format!("grp:unconfirmed{n}"),
                )
                .unwrap()
            })
            .collect();
        put_envelope_of(
            &self.worker,
            sequence,
            previous,
            generation,
            vec![fyrr_core::connector::DocumentPermission {
                root_id: "a".into(),
                permission_revision: format!("unconfirmed-{sequence}"),
                readers,
                containers: Vec::new(),
            }],
        )
        .await;
    }

    /// The reader tokens of `count` readers `grp:{tag}0`.., sorted: what the
    /// oracle expects a reader to see, whatever the writer wrote.
    fn tokens(&self, tag: &str, count: usize) -> Vec<String> {
        let loaded = fyrr_core::config::load(&self.worker).unwrap();
        let mut tokens: Vec<String> = (0..count)
            .map(|n| {
                fyrr_writer::apply::reader_token(
                    &loaded.config,
                    "incremental",
                    &format!("grp:{tag}{n}"),
                )
                .unwrap()
            })
            .collect();
        tokens.sort();
        tokens
    }

    /// The readers of `a` and of `b` that a state of `counts` readers each states.
    fn principals(&self, counts: (usize, usize)) -> Rights {
        (self.tokens("ra", counts.0), self.tokens("rb", counts.1))
    }

    async fn visible(&self) -> Rights {
        let (head, _) = publication(&self.worker).await;
        let (rights, unpublished) = self.visible_at(head.content.unwrap().lance_version).await;
        assert_eq!(unpublished, [false, false], "the documents are published");
        rights
    }

    /// The rights a reader of the Lance version `version` sees, and which of
    /// `a` and `b` no publication had yet, which nobody reads: a publication
    /// before the content of the source can hold its rights alone.
    async fn visible_at(&self, version: u64) -> (Rights, [bool; 2]) {
        let batch = source_rows_at(&self.worker, "incremental", version).await;
        let mut unpublished = [false; 2];
        let mut readers = |index: usize, root: &str| {
            let mut shown = self.shown.get();
            if roots(&batch).iter().any(|id| id == root) {
                assert!(!self.purged[index], "the purged document {root} is back");
                shown[index] = true;
                self.shown.set(shown);
                let mut readers = row_readers(&batch, root);
                readers.sort();
                readers
            } else {
                assert!(
                    self.purged[index] || !shown[index],
                    "the document {root} is not published: {:?}",
                    roots(&batch)
                );
                unpublished[index] = !self.purged[index];
                Vec::new()
            }
        };
        let rights = (readers(0, "a"), readers(1, "b"));
        (rights, unpublished)
    }

    /// Whether the rights seen are `wanted`, a purged document aside: it has no
    /// rights until its content is fetched again.
    fn same(&self, seen: &Rights, wanted: &Rights) -> bool {
        (self.purged[0] || seen.0 == wanted.0) && (self.purged[1] || seen.1 == wanted.1)
    }

    /// The invariants after a publication.
    async fn check(&mut self) {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        // 1. The rights are the state after some read that completed, never one
        // older than what was seen, never a partial, unconfirmed or refused one.
        // Every publication since the last check is checked, not only the
        // last: one commit can publish several, and none may show a wrong state.
        if let Some(content) = &head.content {
            let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
            let mut chain =
                fyrr_reader::storage::manifest_chain(store, ns, Some(content.manifest.clone()));
            let mut published = Vec::new();
            while let Some(manifest) = futures::TryStreamExt::try_next(&mut chain).await.unwrap() {
                if manifest.sequence <= self.checked {
                    break;
                }
                for id in &self.lost {
                    assert!(
                        !manifest.envelope_ids.contains(id),
                        "publication {} names {id}, which no cursor confirmed",
                        manifest.sequence
                    );
                }
                // A publication of maintenance, with no envelope, changes no right.
                if !manifest.envelope_ids.is_empty() || manifest.sequence == content.sequence {
                    published.push((manifest.sequence, manifest.lance_version));
                }
            }
            for (sequence, lance_version) in published.into_iter().rev() {
                let (seen, unpublished) = self.visible_at(lance_version).await;
                let version = self
                    .ends
                    .iter()
                    .copied()
                    .filter(|v| *v >= self.seen)
                    .find(|v| {
                        let wanted = self.principals(states_of(*v));
                        (self.purged[0] || unpublished[0] || seen.0 == wanted.0)
                            && (self.purged[1] || unpublished[1] || seen.1 == wanted.1)
                    });
                let version = version.unwrap_or_else(|| {
                    panic!(
                        "publication {sequence}: the rights {seen:?} are not those after a completed read of {:?}, from {} changes",
                        self.ends, self.seen
                    )
                });
                self.seen = version;
            }
            self.checked = content.sequence;
        }
        // 2. What the committer needs of the log is there: every link of the chain
        // from the cursor back to the envelope that was applied.
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let cursor = cursor_or_blank(&self.worker).await;
        let applied = match &head.content {
            Some(_) => publication(&self.commit)
                .await
                .1
                .chains
                .get("incremental")
                .and_then(|kinds| kinds.get(&SyncKind::Permissions))
                .map(|end| end.id.clone()),
            None => None,
        };
        let mut next = cursor.last.map(|last| last.id);
        while let Some(id) = next.take() {
            if applied.as_ref() == Some(&id) {
                break;
            }
            let link: PreparedEnvelope = fyrr_reader::storage::read_contract(
                store.as_ref(),
                &ns.clone().join("envelopes").join(format!("{id}.json")),
            )
            .await
            .unwrap_or_else(|_| panic!("the link {id} of the chain is not in the log"));
            next = link.previous;
        }
        // The members served are those of the newest read that was confirmed.
        assert_eq!(self.served_members().await, self.members);
        // So is every link of the content chain, of the members and of the listings.
        for kind in [SyncKind::Content, SyncKind::Members, SyncKind::Reconcile] {
            let applied = match &head.content {
                Some(_) => publication(&self.commit)
                    .await
                    .1
                    .chains
                    .get("incremental")
                    .and_then(|kinds| kinds.get(&kind))
                    .map(|end| end.id.clone()),
                None => None,
            };
            let cursor: Option<fyrr_core::connector::CursorState> =
                fyrr_reader::storage::read_contract(
                    store.as_ref(),
                    &ns.clone()
                        .join("cursors")
                        .join(format!("incremental-{}.json", kind.as_str())),
                )
                .await
                .ok();
            let mut next = cursor.and_then(|state| state.last).map(|last| last.id);
            while let Some(id) = next.take() {
                if applied.as_ref() == Some(&id) {
                    break;
                }
                let link: PreparedEnvelope = fyrr_reader::storage::read_contract(
                    store.as_ref(),
                    &ns.clone().join("envelopes").join(format!("{id}.json")),
                )
                .await
                .unwrap_or_else(|_| panic!("the {} link {id} is not in the log", kind.as_str()));
                next = link.previous;
            }
        }
        // No link of any chain was resolved before an older one.
        assert_prefixes(&self.commit).await;
        // 4. `writer status` counts what the committer has pending.
        let status = command(&self.commit, &["writer", "status"]);
        let pending = fyrr_writer::commit::pending(&loaded.config, &head)
            .await
            .unwrap()
            .len();
        assert_eq!(
            status["pending_envelopes"].as_u64().unwrap() as usize,
            pending,
            "writer status and the committer disagree on what is pending"
        );
    }

    /// 3. Once the faults stop, a valid read unblocks the source.
    async fn recover(&mut self) {
        // A rejection the commit made is seen by the worker only at its next
        // read: a valid read, repeated, always ends in the rights it states.
        let mut rounds = 0;
        loop {
            self.read("final_valid_read");
            for _ in 0..3 {
                self.publish().await;
            }
            rounds += 1;
            if self.published().await
                && self.same(
                    &self.visible().await,
                    &self.principals(states_of(self.completed)),
                )
            {
                break;
            }
            assert!(rounds < 3, "a valid re-read did not unblock the source");
        }
        self.check().await;
        // A document nobody may read stays purged: its content brings nothing back.
        let wanted = states_of(self.completed);
        self.purged = [
            self.purged[0] && wanted.0 == 0,
            self.purged[1] && wanted.1 == 0,
        ];
        self.content += 1;
        let revision = format!("r{}", self.content);
        self.input(None, None);
        worker_sync(&self.worker, &["incremental", "--kind", "content"]);
        for _ in 0..3 {
            self.publish().await;
        }
        let batch = rows(&self.worker).await;
        let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
        for row in 0..batch.num_rows() {
            assert_eq!(
                revisions.value(row),
                revision,
                "the content of the source publishes"
            );
        }
        assert_eq!(
            self.visible().await,
            self.principals(wanted),
            "a document purged comes back with the rights of the source"
        );
        self.check().await;
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        assert!(
            fyrr_writer::commit::pending(&loaded.config, &head)
                .await
                .unwrap()
                .is_empty(),
            "nothing is left pending"
        );
    }
}

/// The steps the dice of `seed` pick.
fn dealt(seed: u64, length: usize) -> Vec<Step> {
    let mut dice = Dice(seed);
    let total: u64 = STEPS.iter().map(|(_, weight)| weight).sum();
    (0..length)
        .map(|_| {
            let mut pick = dice.below(total);
            STEPS
                .iter()
                .find(|(_, weight)| {
                    let hit = pick < *weight;
                    pick = pick.saturating_sub(*weight);
                    hit
                })
                .map(|(step, _)| *step)
                .unwrap()
        })
        .collect()
}

/// The listing of a source that holds both documents.
fn both_listed() -> Value {
    json!([
        {"last":false,"complete":false,"roots":["a"]},
        {"last":true,"complete":true,"roots":["b"]},
    ])
}

async fn schedule(seed: u64, genesis: bool, steps: &[Step], purge: bool) {
    let (worker, commit, root) = if genesis {
        fixture_host(768, false)
    } else {
        fixture()
    };
    if genesis {
        drop_other_sources(&worker).await;
    }
    let mut run = Run {
        seed,
        genesis,
        trace: Vec::new(),
        worker,
        commit,
        root,
        epoch: 0,
        content: 0,
        other: 0,
        completed: 0,
        seen: 0,
        ends: vec![0],
        checked: 0,
        shown: Default::default(),
        log: Vec::new(),
        last_valid: false,
        last_end: None,
        purged: [false; 2],
        held: None,
        lost: Vec::new(),
        members: None,
        listing: both_listed(),
        redo: false,
    };
    small_groups(&[&run.commit.clone()]);
    // The publications before the schedule are of the fixture.
    if run.published().await {
        run.checked = publication(&run.commit).await.1.sequence;
    }
    // A namespace that is published has had a read: the first change of the source.
    if genesis {
        run.input(None, None);
        worker_sync(&run.worker, &["incremental", "--kind", "content"]);
    } else {
        run.append();
        run.input(None, None);
        worker_sync(
            &run.worker,
            &["incremental", "--kind", "content", "--kind", "permissions"],
        );
        run.completed = 1;
        run.seen = 1;
        run.ends.push(1);
        run.publish().await;
    }
    for step in steps {
        run.step(*step).await;
    }
    if purge {
        run.trace.push("purge".into());
        publish(&run.commit);
        if run.published().await {
            run.check().await;
        }
        command(
            &run.commit,
            &["writer", "source", "purge", "incremental", "--confirm"],
        );
        assert!(source_roots(&run.worker, "incremental").await.is_empty());
        if !genesis {
            assert!(!source_roots(&run.worker, "allowed").await.is_empty());
        }
    } else {
        run.recover().await;
    }
    // The storage of the fixture lives beside its root.
    let storage = super::namespaces::storage_of(&run.worker);
    std::fs::remove_dir_all(storage).unwrap();
    std::fs::remove_dir_all(&*run.root).unwrap();
}

/// Bounded schedules of reads that succeed, fail, crash or are refused, of lease
/// takeovers with late puts, of cleanup after the clock passes the age of an
/// envelope, of copy and of purge, drawn from a seed, over the real worker,
/// committer and reader (#325). A failure prints its seed and trace.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_drawn_schedules_keep_the_rights_exact_on_storage() {
    for (seed, purge) in SCHEDULES {
        schedule(seed, seed % 2 == 1, &dealt(seed, 6), purge).await;
    }
}

const SCHEDULES: [(u64, bool); 4] = [(2, false), (3, false), (4, false), (5, true)];

/// The sequence a fault of the log needs, as one short schedule: its seed,
/// whether the namespace has no publication yet, its steps and whether it ends
/// with a purge.
type Script = (u64, bool, &'static [Step], bool);

async fn scripted(scripts: &[Script]) {
    for &(seed, genesis, steps, purge) in scripts {
        schedule(seed, genesis, steps, purge).await;
    }
}

/// A revoke waits when a read after it is refused for a row over the group.
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_revoke_waits_when_a_read_after_it_is_refused_for_an_oversized_row_on_storage() {
    scripted(&[
        (101, false, &[Step::ReadOk, Step::Oversize, Step::Publish], false),
        (102, true, &[Step::ReadOk, Step::Oversize, Step::Publish], false),
    ]).await;
}

/// A commit wrote the marker of the read that was refused and died: the older
/// read, accepted, is dropped with it, though it is held back with the content.
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_accepted_read_is_dropped_with_a_refused_one_whose_commit_died_on_storage() {
    scripted(&[
        (108, true, &[Step::ReadOk, Step::Oversize, Step::CrashAfterRejection, Step::Publish], false),
        (109, false, &[Step::ReadOk, Step::Oversize, Step::CrashAfterRejection, Step::Publish], false),
    ]).await;
}

/// A marker a commit wrote and died before it published.
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_marker_of_a_commit_that_died_before_it_published_stands_on_storage() {
    scripted(&[
        (103, false, &[Step::ReadOk, Step::CrashAfterRejection, Step::Publish, Step::ReadOk, Step::Publish], false),
    ]).await;
}

/// An envelope of 0.1, that no chain confirms.
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_that_no_chain_confirms_changes_no_rights_on_storage() {
    scripted(&[
        (104, false, &[Step::Debris, Step::Publish, Step::ReadOk, Step::Publish], false),
    ]).await;
}

/// Reads nobody published when the clock passes their age, and a purge.
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_reads_nobody_published_past_their_age_keep_the_rights_exact_on_storage() {
    scripted(&[
        (105, false, &[Step::ReadOk, Step::ReadOk, Step::ReadFails, Step::AgeAndClean, Step::LatePut], false),
        (106, false, &[Step::ReadOk, Step::Takeover, Step::LatePut, Step::CrashAfterPut, Step::Publish, Step::ReadCrashAfterCursor, Step::Publish, Step::Copy], false),
    ]).await;
}

/// Content that no cursor confirmed, then a read of the same revisions (#331).
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_unconfirmed_content_then_a_read_of_its_revisions_keep_the_rights_exact_on_storage() {
    scripted(&[
        (110, false, &[Step::ContentCrashAfterPut, Step::Publish, Step::ContentRead, Step::ReadOk, Step::Publish], false),
        (111, true, &[Step::ContentCrashAfterPut, Step::ContentCrashAfterPut, Step::ContentRead, Step::Publish], false),
        (112, false, &[Step::ReadOk, Step::ContentCrashAfterPut, Step::CrashAfterPut, Step::ContentRead, Step::AgeAndClean, Step::ContentRead], false),
    ]).await;
}

/// Listings that no cursor confirmed, then one of the same sequence (#331).
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_unconfirmed_listings_then_one_of_their_sequence_keep_the_rights_exact_on_storage() {
    scripted(&[
        (113, false, &[Step::ListingCrashAfterPut, Step::ListingRead, Step::ListingLatePut, Step::ListingCrashAfterPut, Step::ReadOk, Step::ListingRead], false),
        (114, true, &[Step::ListingCrashAfterPut, Step::ListingRead, Step::ReadOk, Step::Publish, Step::ListingLatePut, Step::ListingRead], false),
        (115, false, &[Step::ListingRead, Step::ListingCrashAfterPut, Step::ListingLatePut, Step::AgeAndClean, Step::ListingRead, Step::ContentRead], true),
    ]).await;
}

/// Members that no cursor confirmed, then a read of the same sequence (#331).
#[rustfmt::skip]
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_unconfirmed_members_reads_then_one_of_their_sequence_keep_the_rights_exact_on_storage() {
    scripted(&[
        (116, false, &[Step::MembersCrashAfterPut, Step::MembersRead, Step::MembersLatePut, Step::MembersCrashAfterPut, Step::ReadOk, Step::MembersRead], false),
        (117, true, &[Step::MembersCrashAfterPut, Step::MembersRead, Step::ReadOk, Step::Publish, Step::MembersLatePut, Step::MembersRead], false),
        (118, false, &[Step::MembersRead, Step::MembersCrashAfterPut, Step::MembersLatePut, Step::AgeAndClean, Step::MembersRead, Step::ContentRead, Step::ListingRead], true),
    ]).await;
}

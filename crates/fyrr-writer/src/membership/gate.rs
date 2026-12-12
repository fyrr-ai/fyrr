//! The rules of a recovery gate: which reads it waits for, which of them clear
//! it, and the identity published while it is closed.

use super::api_keys::api_key_bindings;
use super::grants::{UserTokens, set_principals};
use super::input::retired;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, Recovery};
use fyrr_core::publication::PolicyArtifact;
use fyrr_reader::storage::hash_principal;
use std::collections::{BTreeMap, BTreeSet};

/// The reads that the configuration runs and a recovery therefore requires:
/// the permissions, the listing and, when it has an interval, the members of
/// each source whose permissions are synchronized.
pub(crate) fn running(config: &Config) -> BTreeSet<String> {
    let mut running = BTreeSet::new();
    for source in config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Sync)
    {
        running.insert(format!("{}:permissions", source.id));
        running.insert(format!("{}:reconcile", source.id));
        if source.intervals.members.is_some() {
            running.insert(format!("{}:members", source.id));
        }
    }
    running
}

/// The required reads that have not followed the copy, a retired source's
/// aside: its rows are gone, and no read of it will come.
pub(crate) fn pending<'a>(recovery: &'a Recovery, policy: &PolicyArtifact) -> BTreeSet<&'a str> {
    recovery
        .required
        .iter()
        .filter(|entry| !recovery.cleared.contains(*entry))
        .filter(|entry| {
            entry
                .split_once(':')
                .is_none_or(|(source, _)| !policy.retired_sources.contains_key(source))
        })
        .map(String::as_str)
        .collect()
}

/// The permission reads of `envelopes` that clear an entry a recovery gate
/// `awaits`, by the index of the read's first envelope, with the entry each
/// clears: of each source, its last read that started at no cursor and ends
/// here whole, its parts linked one to the next up to its end. Such a read
/// names every document and container of the source, as a first read does;
/// the commit takes a read whole, so its parts are here with its end.
pub(super) fn clearing(
    envelopes: &[PreparedEnvelope],
    awaits: &dyn Fn(&str) -> bool,
) -> BTreeMap<usize, String> {
    let mut reads = BTreeMap::new();
    // The envelopes of each source's read so far, by source.
    let mut open: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (at, envelope) in envelopes.iter().enumerate() {
        let EnvelopePayload::Permissions(payload) = &envelope.payload else {
            continue;
        };
        let read = open.entry(envelope.source_id.as_str()).or_default();
        if envelope.cursor.start.is_none()
            && read.last().is_some_and(|&prev| {
                envelope.previous.is_none()
                    || ((envelopes[prev].cursor.start.is_some()
                        || envelopes[prev].rejection_generation != envelope.rejection_generation)
                        && envelope.previous.as_ref() == Some(&envelopes[prev].envelope_id))
            })
        {
            read.clear();
        }
        read.push(at);
        if !payload.complete_read {
            continue;
        }
        let read = std::mem::take(read);
        let entry = format!("{}:permissions", envelope.source_id);
        let whole = read.iter().all(|&i| {
            let link = &envelopes[i];
            link.cursor.start.is_none()
                && link.rejection_generation == envelope.rejection_generation
        }) && read.windows(2).all(|pair| {
            envelopes[pair[1]].previous.as_ref() == Some(&envelopes[pair[0]].envelope_id)
        });
        if whole && awaits(&entry) {
            reads.retain(|_, cleared: &mut String| *cleared != entry);
            reads.insert(read[0], entry);
        }
    }
    reads
}

/// Whether a reader that an operator names literally would hash to a token of
/// the rows of one of `sources`: a source-scoped reader (`<source>:<token>`)
/// or a container (`container:<source>:<id>`).
fn scoped_to(reader: &str, sources: &BTreeSet<&str>) -> bool {
    let scoped = |rest: &str| {
        rest.split_once(':')
            .is_some_and(|(source, _)| sources.contains(source))
    };
    scoped(reader) || reader.strip_prefix("container:").is_some_and(scoped)
}

/// The closed `gate` after a build whose reads cleared the entries of
/// `cleared`, `running` being [`running`] now: `None` when every required read
/// followed the copy, so the gate opens.
pub(super) fn advance(
    gate: &Recovery,
    running: BTreeSet<String>,
    mut cleared: BTreeSet<String>,
    policy: &PolicyArtifact,
) -> Option<Recovery> {
    let mut recovery = gate.clone();
    // A source the configuration runs stays required once it was seen.
    recovery.required.extend(running);
    if let Some(carried) = &mut recovery.carried {
        carried.retain(|input| !retired(input, policy));
    }
    cleared.retain(|entry| recovery.required.contains(entry));
    recovery.cleared.extend(cleared);
    (!pending(&recovery, policy).is_empty()).then_some(recovery)
}

/// The identity while a recovery gate is closed: the stdio subject and the API
/// keys with the tokens they name literally, and no principal of a source or a
/// directory. A reader that is scoped to a source whose rows the copy carried,
/// or that the gate waits for, is left out: its token could be one of those
/// rows' readers. The fresh `inputs` are kept for the build that opens the gate.
pub(super) fn closed(
    config: &Config,
    mut configured: IdentityArtifact,
    inputs: Vec<IdentityInput>,
    recovery: Recovery,
) -> Result<IdentityArtifact> {
    let scoped: BTreeSet<&str> = recovery
        .drop
        .iter()
        .map(String::as_str)
        .chain(
            recovery
                .required
                .iter()
                .filter_map(|entry| entry.split_once(':').map(|(source, _)| source)),
        )
        .collect();
    let literal = |readers: &[String]| -> Result<BTreeSet<String>> {
        readers
            .iter()
            .filter(|reader| !scoped_to(reader, &scoped))
            .map(|reader| hash_principal(config, "tok", reader).map_err(WriterError::from))
            .collect()
    };
    let mut grants: UserTokens = BTreeMap::new();
    // A subject is a principal only with readers of its own: one left with no
    // token then had every reader withheld, and reads nothing until the gate
    // opens, while one that names none is refused as an open identity
    // refuses it. A read key always names readers.
    if !config.identity.stdio_readers.is_empty()
        && let Some(key) = fyrr_reader::storage::stdio_principal(config)?
    {
        grants
            .entry(key)
            .or_default()
            .extend(literal(&config.identity.stdio_readers)?);
    }
    configured.subjects = api_key_bindings(config, &mut grants, &literal)?;
    set_principals(&mut configured, grants, &BTreeMap::new());
    // A reader configured with a directory serves only an identity that says
    // it has one; this one binds no directory user.
    configured.directory =
        config.identity.directory.provider != fyrr_core::config::DirectoryProvider::None;
    configured.inputs = Some(inputs);
    configured.recovery = Some(recovery);
    Ok(configured)
}

/// Whether the closed recovery gate of `identity` waits for `entry`: one the
/// worker reads whole and writes, whatever it repeats.
pub(crate) fn awaited(identity: &IdentityArtifact, entry: &str) -> bool {
    identity
        .closed()
        .is_some_and(|gate| gate.required.contains(entry) && !gate.cleared.contains(entry))
}

/// The instant after which a pull's directory must have been read, where it
/// comes from, to clear the gate's `directory` entry: the copy, the copy's
/// rights and the directory it carried. A Keycloak read is made by a writer,
/// now. A snapshot file was built when its `built_at` says, by another
/// machine's clock, so it must be later by more than
/// `identity.directory.max_clock_skew`: a file built before the backup, which
/// a restore may bring back, states memberships older than the copy's. A SCIM
/// directory is never whole in one change: none.
pub(crate) fn directory_bound(
    config: &Config,
    recovery: &Recovery,
) -> Option<chrono::DateTime<chrono::Utc>> {
    use fyrr_core::config::DirectoryProvider;
    let skew = match config.identity.directory.provider {
        DirectoryProvider::Keycloak => std::time::Duration::ZERO,
        DirectoryProvider::Snapshot => config.identity.directory.max_clock_skew.as_duration(),
        DirectoryProvider::Scim | DirectoryProvider::None => return None,
    };
    recovery
        .carried
        .iter()
        .flatten()
        .filter(|input| input.kind == IdentityInputKind::Directory)
        .map(|input| input.read_at)
        .chain([recovery.rights_as_of, recovery.copied_at])
        .max()
        .map(|latest| crate::directory::add_skew(latest, skew))
}

/// Whether a pull whose directory was read at `made_at` clears the gate's
/// `directory` entry: read after its [`directory_bound`].
pub(crate) fn clears_directory(
    config: &Config,
    recovery: &Recovery,
    made_at: chrono::DateTime<chrono::Utc>,
) -> bool {
    directory_bound(config, recovery).is_some_and(|bound| made_at > bound)
}

#[cfg(test)]
mod tests {
    use super::{clearing, clears_directory, directory_bound, scoped_to};
    use crate::membership::tests::{
        hashed_config, members_envelope, permissions_envelope, policy, stored_members,
    };
    use crate::membership::{build, container_grants_of};
    use fyrr_core::config::Config;
    use fyrr_core::envelope::{EnvelopePayload, PermissionsPayload, PreparedEnvelope};
    use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, Recovery};
    use fyrr_core::publication::PolicyArtifact;
    use fyrr_reader::storage::{hash_principal, namespace_store};
    use std::collections::{BTreeMap, BTreeSet};

    /// While a recovery gate is closed, a build keeps its fresh inputs and
    /// publishes the stdio subject with the readers it names literally, less
    /// those scoped to a carried or required source, and no principal of a
    /// source. It requires each read the configuration runs, and it opens only
    /// when every required read cleared or its source retired.
    #[tokio::test]
    async fn a_closed_gate_publishes_only_literal_readers_until_every_read_cleared() {
        let (mut config, directory) = hashed_config("closed-gate", "PATH");
        config.identity.stdio_user = Some("op@example.test".into());
        config.identity.stdio_readers = [
            "staff",
            "usr:carol",
            "chat:usr:alice",
            "container:chat:f1",
            "old:usr:bob",
            "container:old:f2",
            "chatter:usr:dan",
            // Scoped to a source named `usr`, which the copy carried: the row
            // token of its `usr:alice`.
            "usr:usr:alice",
        ]
        .map(String::from)
        .to_vec();
        let input = stored_members(&config, 2, 1).await;
        let mut policy: PolicyArtifact = policy();
        policy.retired_sources.clear();
        let recovery = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: BTreeSet::from(["directory".to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["old".to_owned(), "usr".to_owned()]),
            accepted_at: None,
        };
        let built = async |recovery: Option<&Recovery>, policy: &PolicyArtifact| {
            let configured = crate::commit::configured_identity(&config, 2).unwrap();
            build(
                &config,
                std::slice::from_ref(&input),
                recovery,
                policy,
                &[],
                configured,
                1,
                None,
            )
            .await
            .unwrap()
        };
        let hash = |text: &str| hash_principal(&config, "tok", text).unwrap();

        let closed = built(Some(&recovery), &policy).await;
        let gate = closed.closed().expect("the gate stays closed");
        assert_eq!(
            gate.required,
            BTreeSet::from(
                [
                    "chat:members",
                    "chat:permissions",
                    "chat:reconcile",
                    "directory"
                ]
                .map(String::from)
            ),
            "the running source is required"
        );
        assert_eq!(gate.drop, recovery.drop);
        assert_eq!(closed.inputs.as_deref(), Some(std::slice::from_ref(&input)));
        assert_eq!(closed.principals.len(), 1, "the stdio subject alone");
        assert_eq!(
            closed.principals[0].key,
            hash_principal(&config, "key", "op@example.test").unwrap()
        );
        // `usr:carol` is left out too: it could be a row token of the
        // carried source `usr`.
        let literal: BTreeSet<String> = ["staff", "chatter:usr:dan"].map(&hash).into();
        assert_eq!(
            closed.tokens.iter().cloned().collect::<BTreeSet<_>>(),
            literal
        );
        assert!(closed.subjects.is_empty() && !closed.directory);
        let open = built(None, &policy).await;
        assert!(open.principals.len() > 1, "the source's users, open");
        assert!(open.tokens.contains(&hash("chat:usr:alice")));

        // The same closed identity again: nothing changes, so a commit
        // publishes no generation for it.
        let again = built(Some(gate), &policy).await;
        assert_eq!(again.recovery, closed.recovery);
        assert_eq!(again.tokens, closed.tokens);

        // One read pending keeps it closed.
        let mut most = gate.clone();
        most.cleared = most.required.clone();
        most.cleared.remove("chat:reconcile");
        assert!(built(Some(&most), &policy).await.closed().is_some());
        // Every read cleared: open, with the fresh inputs' rights alone.
        most.cleared.insert("chat:reconcile".into());
        let opened = built(Some(&most), &policy).await;
        assert!(opened.recovery.is_none());
        assert_eq!(opened.principals, open.principals);
        assert_eq!(opened.tokens, open.tokens);
        // A required source that retired waits for nothing.
        let mut retired = gate.clone();
        retired.required.insert("old:permissions".into());
        retired.cleared = gate.required.clone();
        assert!(built(Some(&retired), &policy).await.closed().is_some());
        let mut retiring = policy.clone();
        retiring.retired_sources.insert(
            "old".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: chrono::DateTime::UNIX_EPOCH,
                purged_at: None,
            },
        );
        assert!(built(Some(&retired), &retiring).await.recovery.is_none());
        // An accepted gate builds as an open one and keeps what it says.
        let accepted = Recovery {
            accepted_at: Some(chrono::DateTime::UNIX_EPOCH),
            ..recovery.clone()
        };
        let kept = built(Some(&accepted), &policy).await;
        assert_eq!(kept.recovery, Some(accepted));
        assert_eq!(kept.principals, open.principals);
        std::fs::remove_dir_all(&directory).ok();
    }

    /// A reader is scoped to a source by `<source>:` or `container:<source>:`,
    /// and only to a whole source ID.
    #[test]
    fn a_reader_is_scoped_by_a_whole_source_id() {
        let sources = BTreeSet::from(["usr", "chat"]);
        for (reader, scoped) in [
            ("usr:usr:alice", true),
            ("usr:alice", true),
            ("chat:grp:eng", true),
            ("container:chat:f1", true),
            ("container:usr:x", true),
            ("chatter:usr:dan", false),
            ("container:chatter:f", false),
            ("grp:eng", false),
            ("staff", false),
            ("container:", false),
            ("chat", false),
        ] {
            assert_eq!(scoped_to(reader, &sources), scoped, "{reader}");
        }
    }

    /// A permissions read clears the gate's entry of its source when it
    /// started at no cursor and ends here, its parts linked one to the next; a
    /// read from a cursor, a broken chain, a read without its end, or an entry
    /// cleared before, does not.
    #[test]
    fn only_a_whole_read_from_the_start_clears_permissions() {
        let reads = |reads: &[Vec<PreparedEnvelope>]| reads.concat();
        let awaits = |entry: &str| entry == "chat:permissions";
        let whole = permission_read("chat", None, &[&[("f", "1")], &[]], 0);
        assert_eq!(
            clearing(&whole, &awaits),
            BTreeMap::from([(0, "chat:permissions".to_owned())])
        );
        // Of two reads from the start, the last clears.
        let two = reads(&[whole.clone(), permission_read("chat", None, &[&[]], 10)]);
        assert_eq!(
            clearing(&two, &awaits),
            BTreeMap::from([(3, "chat:permissions".to_owned())])
        );
        let from_cursor = permission_read("chat", Some("c"), &[&[("f", "1")]], 0);
        assert!(clearing(&from_cursor, &awaits).is_empty());
        let mut broken = whole.clone();
        broken[1].previous = Some("elsewhere".into());
        assert!(clearing(&broken, &awaits).is_empty());
        assert!(clearing(&whole[..2], &awaits).is_empty(), "no end");
        assert!(clearing(&whole, &|_: &str| false).is_empty(), "not awaited");

        // An earlier incomplete cursor-based envelope followed by a complete
        // from-start read clears cleanly at the start of the from-start read,
        // both when chained via `previous` and when unchained.
        let incomplete_cursor =
            permission_read("chat", Some("c"), &[&[("old", "1")]], 0)[0].clone();
        let unchained = reads(&[vec![incomplete_cursor.clone()], whole.clone()]);
        assert_eq!(
            clearing(&unchained, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );
        let mut chained = unchained;
        chained[1].previous = Some(chained[0].envelope_id.clone());
        assert_eq!(
            clearing(&chained, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );
        // Missing part 0 of the from-start read after an incomplete cursor
        // envelope still fails: `previous` points elsewhere.
        let mut truncated = vec![incomplete_cursor, whole[1].clone(), whole[2].clone()];
        truncated[1].previous = Some("missing-part-0".into());
        assert!(clearing(&truncated, &awaits).is_empty());

        // An incomplete from-start envelope from an older rejection generation
        // followed by a complete from-start read from a newer generation clears.
        let mut older_gen = whole[0].clone();
        older_gen.rejection_generation = 0;
        let mut newer_gen = permission_read("chat", None, &[&[("f", "2")]], 20);
        for env in &mut newer_gen {
            env.rejection_generation = 1;
        }
        newer_gen[0].previous = Some(older_gen.envelope_id.clone());
        let crossed = reads(&[vec![older_gen], newer_gen]);
        assert_eq!(
            clearing(&crossed, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );

        // An unfinished from-start read followed by a new from-start read
        // (`previous = None`) in the same `rejection_generation` resets the
        // open chain and clears the gate.
        let unfinished = permission_read("chat", None, &[&[("f", "1")]], 30);
        let restarted = permission_read("chat", None, &[&[("f", "2")]], 40);
        let restarted_group = reads(&[vec![unfinished[0].clone()], restarted]);
        assert_eq!(
            clearing(&restarted_group, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );
    }

    /// The parts of a permissions read of `source` from `start`, one per item
    /// of `parts` with its container grants, then the envelope that ends it,
    /// each linked to the one before, created `second` seconds and on after
    /// the fixture's.
    fn permission_read(
        source: &str,
        start: Option<&str>,
        parts: &[&[(&str, &str)]],
        second: i64,
    ) -> Vec<PreparedEnvelope> {
        let fixture: PreparedEnvelope = permissions_envelope();
        let EnvelopePayload::Permissions(template) = &fixture.payload else {
            unreachable!()
        };
        let grant = template.container_grants[0].clone();
        let mut read: Vec<PreparedEnvelope> = Vec::new();
        for (at, grants) in parts.iter().map(|g| Some(*g)).chain([None]).enumerate() {
            let mut envelope = fixture.clone();
            envelope.source_id = source.into();
            envelope.sequence = (second + at as i64) as u64;
            envelope.created_at += chrono::Duration::seconds(second + at as i64);
            envelope.cursor.start = start.map(str::to_owned);
            envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &envelope.namespace,
                source,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                start,
                envelope.lease_generation,
            );
            envelope.previous = read.last().map(|e| e.envelope_id.clone());
            envelope.payload = EnvelopePayload::Permissions(PermissionsPayload {
                complete_read: grants.is_none(),
                documents: Vec::new(),
                container_grants: grants
                    .unwrap_or_default()
                    .iter()
                    .map(
                        |(container, revision)| fyrr_core::connector::ContainerGrant {
                            container_id: (*container).into(),
                            permission_revision: (*revision).into(),
                            ..grant.clone()
                        },
                    )
                    .collect(),
            });
            read.push(envelope);
        }
        read
    }

    /// While the gate is closed, a read that clears replaces the source's
    /// container grants with its own, and one that names none removes them; a
    /// read from a cursor, or one after the entry cleared, merges over them as
    /// always. A whole members snapshot clears its entry too, and when every
    /// required read cleared the gate opens.
    #[tokio::test]
    async fn a_read_that_follows_the_copy_clears_its_entry_and_its_grants_are_its_own() {
        let (config, directory) = hashed_config("clearing", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let mut policy: PolicyArtifact = policy();
        policy.retired_sources.clear();
        let gate = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: ["chat:permissions", "chat:members", "chat:reconcile"]
                .map(String::from)
                .into(),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["chat".to_owned()]),
            accepted_at: None,
        };
        let build = async |inputs: &[IdentityInput],
                           recovery: Option<&Recovery>,
                           envelopes: &[PreparedEnvelope]| {
            let configured = crate::commit::configured_identity(&config, 2).unwrap();
            build(
                &config, inputs, recovery, &policy, envelopes, configured, 1, None,
            )
            .await
            .unwrap()
        };
        let held = async |identity: &IdentityArtifact| -> Vec<String> {
            container_grants_of(store.as_ref(), &root, identity, "chat")
                .await
                .unwrap()
                .into_keys()
                .collect()
        };
        // Grants read before, as a copy's first reads would have published them.
        let before = build(
            &[],
            None,
            &permission_read("chat", Some("c"), &[&[("old", "1")]], 0),
        )
        .await;
        let stored = before.inputs.clone().unwrap();
        assert_eq!(held(&before).await, ["old"]);

        // A read from a cursor merges and clears nothing.
        let merged = build(
            &stored,
            Some(&gate),
            &permission_read("chat", Some("c"), &[&[("new", "1")]], 10),
        )
        .await;
        assert_eq!(held(&merged).await, ["new", "old"]);
        assert!(merged.closed().unwrap().cleared.is_empty());

        // The read from the start: its grants alone.
        let replaced = build(
            &stored,
            Some(&gate),
            &permission_read("chat", None, &[&[("new", "1")]], 10),
        )
        .await;
        assert_eq!(held(&replaced).await, ["new"]);
        let cleared = replaced.closed().unwrap().clone();
        assert_eq!(
            cleared.cleared,
            BTreeSet::from(["chat:permissions".to_owned()])
        );
        // One that names no container leaves none.
        let emptied = build(
            &stored,
            Some(&gate),
            &permission_read("chat", None, &[&[]], 10),
        )
        .await;
        assert!(held(&emptied).await.is_empty());
        assert!(
            !emptied
                .inputs
                .unwrap()
                .iter()
                .any(|i| i.id == "permissions:chat")
        );
        // Once cleared, a read from the start merges as always.
        let after = build(
            replaced.inputs.as_deref().unwrap(),
            Some(&cleared),
            &permission_read("chat", None, &[&[("more", "1")]], 20),
        )
        .await;
        assert_eq!(held(&after).await, ["more", "new"]);

        // A whole members snapshot clears its entry; with every entry cleared
        // the gate opens.
        let members: PreparedEnvelope = members_envelope();
        let mut members = members;
        members.source_id = "chat".into();
        let input = stored_members(&config, 1, 1).await;
        let EnvelopePayload::Members(payload) = &mut members.payload else {
            unreachable!()
        };
        payload.part = 0;
        payload.last = true;
        payload.snapshot_object = input.object.clone();
        payload.snapshot_digest = input.digest.clone();
        let mut most = cleared.clone();
        most.cleared.insert("chat:reconcile".into());
        let opened = build(
            replaced.inputs.as_deref().unwrap(),
            Some(&most),
            std::slice::from_ref(&members),
        )
        .await;
        assert!(opened.recovery.is_none(), "{:?}", opened.recovery);
        assert!(!opened.principals.is_empty());
        // Without the listing it stays closed, the members entry cleared.
        let closed = build(
            replaced.inputs.as_deref().unwrap(),
            Some(&cleared),
            std::slice::from_ref(&members),
        )
        .await;
        assert!(closed.closed().unwrap().cleared.contains("chat:members"));
        std::fs::remove_dir_all(&directory).ok();
    }

    /// The bound a directory read must pass is the latest of the copy, its
    /// rights and the directory it carried, later by the clock skew a
    /// snapshot file's builder may have. The pull itself is in
    /// `namespace_copy::a_snapshot_file_built_before_the_copy_clears_no_directory_on_local_storage`.
    #[test]
    fn a_directory_is_bound_by_the_copy_and_what_it_carried() {
        use fyrr_core::config::DirectoryProvider::{Keycloak, Scim, Snapshot};
        let at = |seconds| chrono::DateTime::from_timestamp(seconds, 0).unwrap();
        let (mut config, _) = crate::lease::tests::local_config("directory-bound");
        let carried = |read_at| IdentityInput {
            kind: IdentityInputKind::Directory,
            id: "snapshot".into(),
            object: "directory/state-3-00.json".into(),
            digest: "00".into(),
            read_at,
        };
        let mut gate = Recovery {
            rights_as_of: at(100),
            copied_at: at(300),
            carried: Some(vec![carried(at(200))]),
            required: BTreeSet::from([fyrr_core::identity::RECOVERY_DIRECTORY.to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: None,
        };
        config.identity.directory.provider = Snapshot;
        assert_eq!(
            directory_bound(&config, &gate),
            Some(at(900)),
            "10 minutes after the copy"
        );
        assert!(!clears_directory(&config, &gate, at(900)));
        assert!(clears_directory(&config, &gate, at(901)));
        // A directory carried from a clock ahead of the copy's bounds it.
        gate.carried = Some(vec![carried(at(400))]);
        assert_eq!(directory_bound(&config, &gate), Some(at(1_000)));
        config.identity.directory.max_clock_skew = fyrr_core::units::ConfigDuration::from_secs(0);
        assert_eq!(directory_bound(&config, &gate), Some(at(400)));
        // A skew past the end of time leaves every file stale.
        config.identity.directory.max_clock_skew =
            fyrr_core::units::ConfigDuration::from_millis(u64::MAX);
        assert_eq!(
            directory_bound(&config, &gate),
            Some(chrono::DateTime::<chrono::Utc>::MAX_UTC)
        );
        assert!(!clears_directory(&config, &gate, at(10_000)));
        config.identity.directory.provider = Keycloak;
        config.identity.directory.max_clock_skew = fyrr_core::units::ConfigDuration::from_secs(600);
        assert_eq!(
            directory_bound(&config, &gate),
            Some(at(400)),
            "a writer's own read"
        );
        config.identity.directory.provider = Scim;
        assert_eq!(directory_bound(&config, &gate), None);
        assert!(!clears_directory(&config, &gate, at(10_000)));
    }

    /// While a gate is closed, a subject is a principal only with readers of
    /// its own: one whose every reader the gate withholds holds no token, and
    /// one that names none is no principal, as an open identity refuses it.
    #[tokio::test]
    async fn a_closed_gate_keeps_a_subject_only_with_readers_of_its_own() {
        let (mut config, directory) = hashed_config("withheld-subject", "PATH");
        config.identity.stdio_user = Some("op@example.test".into());
        let mut policy: PolicyArtifact = policy();
        policy.retired_sources.clear();
        let recovery = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: BTreeSet::from(["directory".to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["usr".to_owned()]),
            accepted_at: None,
        };
        let built = async |config: &Config| {
            let configured = crate::commit::configured_identity(config, 2).unwrap();
            build(
                config,
                &[],
                Some(&recovery),
                &policy,
                &[],
                configured,
                1,
                None,
            )
            .await
            .unwrap()
        };
        let key = hash_principal(&config, "key", "op@example.test").unwrap();
        config.identity.stdio_readers = vec!["usr:usr:alice".into()];
        let withheld = built(&config).await;
        assert!(withheld.closed().is_some());
        assert_eq!(withheld.principals.len(), 1);
        assert_eq!(withheld.principals[0].key, key);
        assert!(withheld.principals[0].tokens.is_empty());
        config.identity.stdio_readers.clear();
        let none = built(&config).await;
        assert!(none.closed().is_some());
        assert!(none.principals.is_empty(), "{:?}", none.principals);
        std::fs::remove_dir_all(&directory).ok();
    }
}

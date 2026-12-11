//! What a copy carries of a namespace's synchronized rights, and the recovery
//! gate it opens the copy with: the rights it carried serve no one until the
//! reads they came from have been made again after the copy.
use super::*;
use crate::membership::entry;
use fyrr_core::config::{PermissionsMode, SourceConfig};
use fyrr_core::connector::{ConnectorBatch, STATE_SOURCE_PREFIX};
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::limits::{Json, digest_json};

/// The source of a required read; none for the directory's.
fn source_of(entry: &str) -> Option<&str> {
    entry.split_once(':').map(|(source, _)| source)
}

/// The inputs a copy carries: the source's own, or, while its gate is closed,
/// the ones it carried, a read made again since in place of what it replaced.
/// A read that found nothing replaces with nothing.
pub(super) fn carried(identity: &IdentityArtifact) -> Result<Vec<IdentityInput>> {
    let inputs = crate::membership::inputs(identity)?;
    let Some(recovery) = identity.closed() else {
        return Ok(inputs.to_vec());
    };
    let carried = recovery
        .carried
        .as_deref()
        .ok_or(WriterError::NewerReleaseRequired)?;
    let read_again = |input: &&IdentityInput| recovery.cleared.contains(&entry(input));
    Ok(carried
        .iter()
        .filter(|input| !read_again(input))
        .chain(inputs.iter().filter(read_again))
        .cloned()
        .collect())
}

/// How a carried object is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    /// A connector's principal snapshot, sealed.
    Members,
    /// A source's container grants, a plain contract.
    Grants,
    /// A directory snapshot, sealed.
    Directory,
    /// The SCIM state a directory snapshot names, sealed.
    State,
}

impl Form {
    fn of(input: &IdentityInput) -> Self {
        match input.kind {
            IdentityInputKind::Directory => Self::Directory,
            IdentityInputKind::Source if input.id.starts_with("permissions:") => Self::Grants,
            IdentityInputKind::Source => Self::Members,
        }
    }

    /// The most plaintext bytes a sealed one holds.
    fn max(self) -> u64 {
        match self {
            Self::Members => crate::secrets::SEAL_MAX,
            Self::Grants | Self::Directory | Self::State => crate::secrets::DIRECTORY_READ_MAX,
        }
    }

    fn invalid(self) -> WriterError {
        match self {
            Self::Members => WriterError::MembershipSnapshotInvalid,
            Self::Grants => WriterError::PermissionSnapshotInvalid,
            Self::Directory | Self::State => WriterError::DirectorySnapshotInvalid,
        }
    }
}

/// The carried inputs, with every object they name, each read and checked.
pub(super) struct Carried {
    pub(super) inputs: Vec<IdentityInput>,
    objects: Vec<(Form, String, String)>,
}

impl Carried {
    /// Reads every object of `inputs` from the source, the sealed ones opened
    /// with `from`'s key, and the SCIM state a directory snapshot names, and
    /// checks each against its digest, before the copy writes anything.
    pub(super) async fn checked(
        from: &Config,
        store: &dyn ObjectStore,
        root: &Path,
        inputs: Vec<IdentityInput>,
    ) -> Result<Self> {
        let mut objects = Vec::new();
        for input in &inputs {
            let form = Form::of(input);
            let plain = read(from, store, root, form, &input.object, &input.digest).await?;
            if form == Form::Directory {
                let snapshot: DirectorySnapshot =
                    fyrr_core::parse_contract(&plain).map_err(|_| form.invalid())?;
                if let Some(state) = snapshot.state {
                    read(from, store, root, Form::State, &state.object, &state.digest).await?;
                    objects.push((Form::State, state.object, state.digest));
                }
            }
            objects.push((form, input.object.clone(), input.digest.clone()));
        }
        Ok(Self { inputs, objects })
    }

    /// Whether an object is sealed: the copy then needs both keys.
    pub(super) fn sealed(&self) -> bool {
        self.objects.iter().any(|(form, ..)| *form != Form::Grants)
    }

    /// The largest lease epoch in the names of the carried objects, read as
    /// maintenance reads them: the copy's first holder takes one above it, so
    /// that maintenance, which removes only what an older holder wrote, sees
    /// each as older.
    pub(super) fn epoch(&self) -> u64 {
        epoch_of(self.objects.iter().map(|(_, object, _)| object.as_str()))
    }

    /// Writes each object into the copy at its path, sealed again with `to`'s
    /// key, and reads it back as the copy will read it.
    pub(super) async fn write(
        &self,
        from: (&Config, &dyn ObjectStore, &Path),
        to: (&Config, &dyn ObjectStore, &Path),
    ) -> Result<()> {
        let (from, source_store, source_root) = from;
        let (to, store, root) = to;
        for (form, object, digest) in &self.objects {
            let bytes = read(from, source_store, source_root, *form, object, digest).await?;
            let path = Path::from(format!("{root}/{object}"));
            if *form == Form::Grants {
                match store
                    .put_opts(
                        &path,
                        bytes.clone().into(),
                        object_store::PutMode::Create.into(),
                    )
                    .await
                {
                    Ok(_)
                    | Err(
                        object_store::Error::AlreadyExists { .. }
                        | object_store::Error::Precondition { .. },
                    ) => {}
                    Err(error) => return Err(error.into()),
                }
            } else {
                crate::secrets::put_plaintext(to, store, &path, &bytes, form.max()).await?;
            }
            if read(to, store, root, *form, object, digest).await? != bytes {
                return Err(WriterError::CopyIncomplete);
            }
        }
        Ok(())
    }
}

/// The bytes of a carried object as its reader takes them, the plaintext of a
/// sealed one, once they match `digest`. One that is gone was collected after
/// the source changed.
async fn read(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    form: Form,
    object: &str,
    digest: &str,
) -> Result<Vec<u8>> {
    let path = Path::from(format!("{root}/{object}"));
    let gone = |error: &object_store::Error| matches!(error, object_store::Error::NotFound { .. });
    let bytes = if form == Form::Grants {
        match store.get(&path).await {
            Ok(object) => object.bytes().await?.to_vec(),
            Err(error) if gone(&error) => return Err(WriterError::CopySourceChanged),
            Err(error) => return Err(error.into()),
        }
    } else {
        match store.head(&path).await {
            Err(error) if gone(&error) => return Err(WriterError::CopySourceChanged),
            Err(error) => return Err(error.into()),
            Ok(_) => crate::secrets::read_bytes(config, store, &path, form.max()).await?,
        }
    };
    let valid = match form {
        Form::Members => fyrr_core::parse_contract::<ConnectorBatch>(&bytes)
            .is_ok_and(|batch| digest_json(&batch, Json::Contract) == digest),
        Form::Grants => {
            let envelope: PreparedEnvelope =
                fyrr_core::parse_contract(&bytes).map_err(|_| form.invalid())?;
            rewritten::<PreparedEnvelope>(envelope.schema_version)?;
            digest_json(&envelope, Json::Contract) == digest
        }
        Form::Directory => {
            let snapshot: DirectorySnapshot =
                fyrr_core::parse_contract(&bytes).map_err(|_| form.invalid())?;
            rewritten::<DirectorySnapshot>(snapshot.schema_version)?;
            digest_json(&snapshot, Json::Contract) == digest
        }
        Form::State => fyrr_reader::embedding::digest(&bytes) == digest,
    };
    if !valid {
        return Err(form.invalid());
    }
    Ok(bytes)
}

/// The sources of the rows of `dataset`'s version, the writer's state rows
/// aside: they hold no reader.
pub(super) async fn row_sources(dataset: &Dataset) -> Result<BTreeSet<String>> {
    let mut scan = dataset.scan();
    scan.project(&["source_id"])
        .map_err(|_| WriterError::StorageUnavailable)?;
    let mut stream = scan
        .try_into_stream()
        .await
        .map_err(|_| WriterError::StorageUnavailable)?;
    let mut sources = BTreeSet::new();
    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::StorageUnavailable)?
    {
        for source in crate::apply::strings(&batch, "source_id")?.iter().flatten() {
            if !sources.contains(source) && !source.starts_with(STATE_SOURCE_PREFIX) {
                sources.insert(source.to_owned());
            }
        }
    }
    Ok(sources)
}

/// Refuses a configuration that synchronizes a source's permissions through a
/// provider that cannot read them all again after a copy: one without a
/// permissions read or a listing. Discovers the providers of those sources.
#[allow(clippy::print_stderr)]
pub(super) fn supported(to: &Config) -> Result<()> {
    let mut synced = to.clone();
    synced
        .sources
        .retain(|source| source.permissions == PermissionsMode::Sync);
    if synced.sources.is_empty() {
        return Ok(());
    }
    let discovery = crate::sync::discover_configured(&synced, crate::sync::DISCOVERY_JOBS)
        .map_err(|error| {
            eprintln!("error: {error}");
            WriterError::ProviderInvalid
        })?;
    for source in &synced.sources {
        let info = discovery
            .find(&source.provider)
            .filter(|provider| provider.is_compatible())
            .and_then(|provider| provider.info.as_ref());
        let Some(info) = info else {
            eprintln!(
                "error: sources[{}]: provider {} is not installed or not compatible",
                source.id, source.provider
            );
            return Err(WriterError::ProviderInvalid);
        };
        for kind in [SyncKind::Permissions, SyncKind::Reconcile] {
            if !info.sync_kinds.contains(&kind) {
                eprintln!(
                    "error: source {} syncs its permissions, but its provider {} has no {kind:?} read; a copy of it could not read them all again",
                    source.id, source.provider
                );
                return Err(WriterError::CopySourceUnsupported);
            }
        }
    }
    Ok(())
}

/// What the source held of its rights: the rows of its version, the inputs it
/// carries, its cursors and its watermarks, and its own gate.
pub(super) struct Held<'a> {
    pub(super) identity: &'a IdentityArtifact,
    pub(super) carried: &'a [IdentityInput],
    /// The cursors, by their path.
    pub(super) cursors: &'a [(String, CursorState)],
    pub(super) rows: BTreeSet<String>,
    pub(super) chains: &'a Chains,
    /// The sources it served by a fixed grant.
    pub(super) fixed: &'a BTreeMap<String, Vec<String>>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// The gate of the copy into `to`, or none when it carries no right and `to`
/// requires no read: the copy is then served as the source is.
///
/// Required are the reads `to` runs and its directory; for a source of the
/// copy that `to` does not configure, its permissions and its listing, and its
/// members when they were carried; and what the source's own gate still waits
/// for. A source `to` makes `fixed` is served by its grant and requires
/// nothing, unless the copy carries its synchronized rights: such a copy is
/// refused. Every source whose rows, rights, cursors or watermarks the copy
/// carries, the write API's aside, is dropped from the operators' literal
/// readers while the gate is closed.
#[allow(clippy::print_stderr)]
pub(super) fn recovery(to: &Config, held: Held<'_>) -> Result<Option<Recovery>> {
    let configured = |source: &str| -> Option<&SourceConfig> {
        to.sources.iter().find(|configured| configured.id == source)
    };
    let mut required = crate::membership::running(to);
    if to.identity.directory.provider != fyrr_core::config::DirectoryProvider::None {
        required.insert(RECOVERY_DIRECTORY.to_owned());
    }
    // The synchronized rights carried of each source, and whether they hold
    // its members.
    let mut rights: BTreeMap<String, bool> = BTreeMap::new();
    for input in held.carried {
        let entry = entry(input);
        match source_of(&entry) {
            Some(source) => {
                *rights.entry(source.to_owned()).or_default() |= entry.ends_with(":members");
            }
            None => {
                required.insert(entry);
            }
        }
    }
    // A cursor of a read of rights is a right it holds; so is the listing of
    // a source it did not serve by a fixed grant, which removes its rows' readers.
    let cursors = || held.cursors.iter().map(|(_, cursor)| cursor);
    for cursor in cursors() {
        let rights_read = match cursor.kind {
            SyncKind::Permissions | SyncKind::Members => true,
            SyncKind::Reconcile => !held.fixed.contains_key(&cursor.source_id),
            SyncKind::Content => false,
        };
        if rights_read {
            *rights.entry(cursor.source_id.clone()).or_default() |=
                cursor.kind == SyncKind::Members;
        }
    }
    let gate = held.identity.closed();
    let waited: Vec<&String> = gate
        .iter()
        .flat_map(|gate| gate.required.difference(&gate.cleared))
        .collect();
    let mut origins: BTreeSet<String> = held.rows;
    origins.extend(held.chains.keys().cloned());
    origins.extend(cursors().map(|c| c.source_id.clone()));
    origins.extend(rights.keys().cloned());
    origins.extend(
        waited
            .iter()
            .filter_map(|e| source_of(e))
            .map(str::to_owned),
    );
    origins.extend(gate.iter().flat_map(|gate| gate.drop.iter().cloned()));
    origins.remove(fyrr_core::connector::API_SOURCE_ID);
    origins.retain(|source| !source.starts_with(STATE_SOURCE_PREFIX));

    for (source, members) in &rights {
        match configured(source) {
            Some(config) if config.permissions == PermissionsMode::Fixed => {
                eprintln!(
                    "error: the copy holds synchronized rights of source {source}, which the destination makes fixed; a fixed source never reads them again"
                );
                return Err(WriterError::CopySourceUnsupported);
            }
            Some(_) => {}
            None => {
                if *members {
                    required.insert(format!("{source}:members"));
                }
            }
        }
    }
    for source in &origins {
        if configured(source).is_none() {
            required.insert(format!("{source}:permissions"));
            required.insert(format!("{source}:reconcile"));
        }
    }
    for entry in waited {
        match source_of(entry) {
            None => {
                required.insert(entry.clone());
            }
            Some(source) if configured(source).is_none() => {
                required.insert(entry.clone());
            }
            Some(_) => {}
        }
    }
    if required.is_empty() && held.carried.is_empty() {
        return Ok(None);
    }
    // The oldest read of what it carries and the date of the gate it copies:
    // a read made again since replaces only what it read, and the rest the
    // copy holds is as old as that gate's rights; with neither, the source's
    // own date.
    let rights_as_of = held
        .carried
        .iter()
        .map(|input| input.read_at)
        .chain(held.identity.recovery.as_ref().map(|r| r.rights_as_of))
        .min()
        .unwrap_or(held.updated_at);
    Ok(Some(Recovery {
        rights_as_of,
        copied_at: fyrr_core::clock::now(),
        carried: Some(held.carried.to_vec()),
        required,
        cleared: BTreeSet::new(),
        drop: origins,
        accepted_at: None,
    }))
}

/// The largest epoch that maintenance reads in the names of `objects`:
/// `grants/<epoch>-…`, `directory/<epoch>-…`, `directory/state-<epoch>-…` and
/// `members/<source>-<epoch>-…`.
fn epoch_of<'a>(objects: impl Iterator<Item = &'a str>) -> u64 {
    objects
        .filter_map(|object| {
            let (prefix, _) = object.split_once('/')?;
            crate::maintenance::generation_of(object, prefix).map(|(_, epoch)| epoch)
        })
        .max()
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, TimeZone, Utc};

    /// The epoch of a members part follows its source's name, which may hold
    /// dashes; a name maintenance does not read has none.
    #[test]
    fn the_carried_epoch_is_the_one_maintenance_reads() {
        let hex = "a".repeat(64);
        let epoch = |names: &[String]| epoch_of(names.iter().map(String::as_str));
        assert_eq!(epoch(&[format!("members/incremental-13-{hex}.json")]), 13);
        assert_eq!(epoch(&[format!("members/my-chat-7-{hex}.json")]), 7);
        assert_eq!(epoch(&[format!("directory/state-21-{hex}.json")]), 21);
        assert_eq!(
            epoch(&[
                format!("grants/4-{hex}.json"),
                format!("directory/9-{hex}.json"),
                format!("members/chat-2-{hex}.json"),
            ]),
            9
        );
        assert_eq!(
            epoch(&[format!("members/chat-2-{}.json", "a".repeat(8))]),
            0
        );
        assert_eq!(epoch(&[]), 0);
    }

    /// A destination that synchronizes `chat` and makes `wiki` fixed.
    fn destination() -> Config {
        fyrr_core::config::parse(
            "[namespace]\nname='copied'\n[storage]\nuri='file:///copied'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={env='PATH'}\n\
             [[sources]]\nid='chat'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\nmembers='5m'\n\
             [[sources]]\nid='wiki'\ntype='test'\npermissions='fixed'\nreaders=['staff']\n",
        )
        .unwrap()
        .config
    }

    fn members(source: &str, read_at: DateTime<Utc>) -> IdentityInput {
        IdentityInput {
            kind: IdentityInputKind::Source,
            id: source.into(),
            object: format!("members/{source}-1-{}.json", read_at.timestamp()),
            digest: format!("sha256:{:064x}", read_at.timestamp()),
            read_at,
        }
    }

    fn cursor(source: &str, kind: SyncKind) -> (String, CursorState) {
        let state = CursorState {
            schema_version: fyrr_core::connector::CURSOR_CONTRACT_VERSION,
            namespace: "copied".into(),
            source_id: source.into(),
            kind,
            cursor: None,
            sequence: 1,
            rejection_generation: 0,
            updated_at: DateTime::UNIX_EPOCH,
            lease: None,
            last: None,
            completed_generation: 0,
        };
        (format!("cursors/{source}-{}.json", kind.as_str()), state)
    }

    fn identity() -> IdentityArtifact {
        fyrr_core::parse_contract(include_bytes!(
            "../../../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap()
    }

    fn held<'a>(
        identity: &'a IdentityArtifact,
        carried: &'a [IdentityInput],
        cursors: &'a [(String, CursorState)],
        chains: &'a Chains,
        fixed: &'a BTreeMap<String, Vec<String>>,
    ) -> Held<'a> {
        Held {
            identity,
            carried,
            cursors,
            rows: BTreeSet::new(),
            chains,
            fixed,
            updated_at: Utc.timestamp_opt(9_000, 0).unwrap(),
        }
    }

    /// A copy of a copy dates its rights by the oldest read it carries and
    /// the date of the gate it copies: a read made again since does not make
    /// what it did not read any newer.
    #[test]
    fn a_copy_of_a_copy_dates_its_rights_by_what_it_carries() {
        let at = |seconds| Utc.timestamp_opt(seconds, 0).unwrap();
        let mut copied = identity();
        copied.inputs = Some(vec![members("chat", at(3_000))]);
        copied.recovery = Some(Recovery {
            rights_as_of: at(1_000),
            copied_at: at(3_500),
            carried: Some(vec![
                members("chat", at(1_000)),
                members("other", at(2_000)),
            ]),
            required: BTreeSet::from(["chat:members".to_owned(), "other:members".to_owned()]),
            cleared: BTreeSet::from(["chat:members".to_owned()]),
            drop: BTreeSet::from(["chat".to_owned(), "other".to_owned()]),
            accepted_at: None,
        });
        let carried = carried(&copied).unwrap();
        assert_eq!(
            carried,
            [members("other", at(2_000)), members("chat", at(3_000))]
        );
        let (chains, fixed) = (Chains::new(), BTreeMap::new());
        let gate = recovery(
            &destination(),
            held(&copied, &carried, &[], &chains, &fixed),
        )
        .unwrap()
        .unwrap();
        assert_eq!(gate.rights_as_of, at(1_000));
        assert!(gate.required.contains("other:members"), "{gate:?}");

        // With nothing carried, the gate it copies keeps its date.
        copied.recovery.as_mut().unwrap().carried = Some(Vec::new());
        copied.inputs = Some(Vec::new());
        let gate = recovery(&destination(), held(&copied, &[], &[], &chains, &fixed))
            .unwrap()
            .unwrap();
        assert_eq!(gate.rights_as_of, at(1_000));

        // An accepted gate's inputs hold a read made again since: they are
        // carried, and the copy keeps the date of the rights it accepted.
        copied.inputs = Some(vec![members("chat", at(3_000))]);
        copied.recovery = Some(Recovery {
            rights_as_of: at(1_000),
            copied_at: at(3_500),
            carried: None,
            required: BTreeSet::new(),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: Some(at(4_000)),
        });
        let carried = super::carried(&copied).unwrap();
        assert_eq!(carried, [members("chat", at(3_000))]);
        let gate = recovery(
            &destination(),
            held(&copied, &carried, &[], &chains, &fixed),
        )
        .unwrap()
        .unwrap();
        assert_eq!(gate.rights_as_of, at(1_000));
    }

    /// A source the destination makes fixed is refused when the copy holds
    /// any read of its rights: a permissions or members cursor, or the
    /// listing of a source the source namespace did not serve by a fixed
    /// grant. A listing of a source it served by a fixed grant holds none.
    #[test]
    fn a_source_made_fixed_is_refused_by_any_read_of_its_rights() {
        let source = identity();
        let chains = Chains::new();
        let served_fixed = BTreeMap::from([("wiki".to_owned(), vec!["tok".to_owned()])]);
        let synced = BTreeMap::new();
        for (kind, fixed, refused) in [
            (SyncKind::Permissions, &synced, true),
            (SyncKind::Members, &synced, true),
            (SyncKind::Reconcile, &synced, true),
            (SyncKind::Reconcile, &served_fixed, false),
            (SyncKind::Content, &synced, false),
        ] {
            let cursors = [cursor("wiki", kind)];
            let gate = recovery(&destination(), held(&source, &[], &cursors, &chains, fixed));
            assert_eq!(
                matches!(gate, Err(WriterError::CopySourceUnsupported)),
                refused,
                "{kind:?} {fixed:?}: {gate:?}"
            );
        }
    }

    /// S3 stores may answer `PutMode::Create` on an existing object with HTTP 412
    /// (`Precondition`) instead of `AlreadyExists`; carrying grants accepts both
    /// and verifies the stored bytes on readback.
    #[tokio::test]
    async fn carried_grants_write_accepts_precondition_on_existing_object() {
        let config = destination();
        let envelope: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        let bytes = write_contract(&envelope);
        let digest = digest_json(&envelope, Json::Contract);
        let object = format!("grants/1-{}.json", &digest[7..]);
        let input = IdentityInput {
            kind: IdentityInputKind::Source,
            id: "permissions:chat".into(),
            object: object.clone(),
            digest,
            read_at: Utc.timestamp_opt(1_000, 0).unwrap(),
        };
        let root = Path::from("namespaces/copied");
        let path = Path::from(format!("{root}/{object}"));
        let source = object_store::memory::InMemory::new();
        source.put(&path, bytes.clone().into()).await.unwrap();
        let dest_inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        dest_inner.put(&path, bytes.into()).await.unwrap();
        let dest = fyrr_reader::storage::hooked::Hooked::new(dest_inner).on_put(
            |_inner, location, _payload, _options| async move {
                Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: "HTTP 412".into(),
                })
            },
        );
        let carried = Carried::checked(&config, &source, &root, vec![input])
            .await
            .unwrap();
        carried
            .write((&config, &source, &root), (&config, &dest, &root))
            .await
            .unwrap();
    }
}

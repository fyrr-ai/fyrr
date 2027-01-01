//! HTTP principal admission shares the reader's control store.
use super::*;
use fyrr_core::config::ApiKeyRole;
use fyrr_core::identity::{ApiKeysArtifact, IndexedIdentity};
use fyrr_core::publication::{GenerationPointer, ServingHead};
use object_store::{ObjectStore, path::Path};

#[derive(Debug)]
pub(super) struct Admission {
    store: Arc<dyn ObjectStore>,
    root: Path,
    cached_identity: crate::head_cache::ArtifactCache<IndexedIdentity>,
    heads: crate::head_cache::HeadCache,
    /// The deployment's published API keys, held as the head is: read at each
    /// version check, by the loop that makes it, and by nothing else; a request
    /// with no copy younger than two intervals is refused without a read.
    api_keys: crate::head_cache::HeadCache<ApiKeysArtifact>,
    keys_root: Path,
    pub(super) listing: Option<(fyrr_storage::NamespaceListing, crate::mirror::MirrorStore)>,
}
impl Admission {
    pub(super) fn new(
        store: Arc<dyn ObjectStore>,
        root: Path,
        cached_identity: crate::head_cache::ArtifactCache<IndexedIdentity>,
        heads: crate::head_cache::HeadCache,
        api_keys: crate::head_cache::HeadCache<ApiKeysArtifact>,
    ) -> Self {
        let keys_root = fyrr_storage::deployment_root(&root);
        Self {
            store,
            root,
            cached_identity,
            heads,
            api_keys,
            keys_root,
            listing: None,
        }
    }
    /// Reads the published API keys now.
    pub(super) async fn refresh_api_keys(&self) -> Result<(), ReaderError> {
        self.api_keys
            .read_fresh(self.store.as_ref(), &self.keys_root)
            .await?;
        Ok(())
    }
    /// For a `consistency: "strong"` API-key request already admitted against
    /// the held copy and rate-limited: performs a coalesced single-flight fresh
    /// read of `api-keys.json` (preserving an otherwise-young held copy on
    /// storage error) and re-verifies `roles`, `also`, and `name` against that
    /// freshly read artifact.
    pub(super) async fn verify_strong_api_key(
        &self,
        subject: &crate::auth::AuthenticatedSubject,
        roles: &[ApiKeyRole],
        also: &[ApiKeyRole],
        name: &str,
        arrived: tokio::time::Instant,
    ) -> Result<(), ReaderError> {
        let Some(hash) = subject.api_key_hash() else {
            return Ok(());
        };
        let keys = if self.api_keys.reads_every_check() {
            // `grant()` already performed a fresh read after the request arrived.
            self.api_keys.held_in_memory().ok_or(StorageUnavailable)?
        } else {
            self.api_keys
                .read_strong(&self.store, &self.keys_root, arrived)
                .await
                .map_err(|_| StorageUnavailable)?
        };
        let grant = keys.grant(hash).ok_or(Unauthorized)?;
        if grant.allows(roles, Some(name)) && (also.is_empty() || grant.allows(also, Some(name))) {
            Ok(())
        } else {
            Err(Forbidden)
        }
    }
    /// Shared handle to the deployment's `api-keys.json` cache for pure
    /// in-memory in-flight grant re-checks.
    pub(super) fn api_keys(&self) -> crate::head_cache::HeadCache<ApiKeysArtifact> {
        self.api_keys.clone()
    }
    /// Whether this process holds a fresh in-memory copy of `api-keys.json`,
    /// with no storage read (notifies the background refresh loop if stale).
    pub(super) fn holds_api_keys(&self) -> bool {
        self.api_keys.held_in_memory().is_some()
    }
    /// Same as [`Self::holds_api_keys`] without notifying `stale_wake` (used
    /// inside the refresh loop itself to avoid self-rearming).
    pub(super) fn has_fresh_api_keys(&self) -> bool {
        self.api_keys.has_held_in_memory()
    }
    /// The identity `pointer` names if this process holds it, for readiness:
    /// never a read of storage, and never stalled behind an in-flight download.
    pub(super) async fn held_identity(
        &self,
        config: &Config,
        pointer: &GenerationPointer,
    ) -> Option<Arc<IndexedIdentity>> {
        let identity = self.cached_identity.held(pointer)?;
        (identity.namespace == config.namespace.name && identity.generation == pointer.generation)
            .then_some(identity)
    }
    /// The head cache revision, for [`Self::adopt`].
    pub(super) fn head_revision(&self) -> u64 {
        self.heads.revision()
    }
    /// Hands the head read that `heads` holds to the cache the checks use, which
    /// holds or refuses it by the rules of its own reads. `revision` is
    /// [`Self::head_revision`] from before that read, `0` for a new cache.
    pub(super) async fn adopt(
        &self,
        heads: &crate::head_cache::HeadCache,
        revision: u64,
    ) -> Result<(), ReaderError> {
        self.heads
            .adopt(self.store.as_ref(), &self.root, revision, heads)
            .await?;
        Ok(())
    }
    /// Whether it holds a head that a check may use, with no read of storage.
    pub(super) async fn holds_head(&self) -> bool {
        self.heads
            .held(self.store.as_ref(), &self.root)
            .await
            .is_ok()
    }
    /// The head the version checks hold while it is valid; readiness reads no
    /// storage for it.
    pub(super) async fn held_head(&self) -> Option<Arc<ServingHead>> {
        self.heads.held(self.store.as_ref(), &self.root).await.ok()
    }
    /// The identity `pointer` names; sets `read` when it read storage for it.
    pub(super) async fn identity(
        &self,
        config: &Config,
        incarnation: &str,
        pointer: &GenerationPointer,
        read: &mut bool,
    ) -> Result<Arc<IndexedIdentity>, ReaderError> {
        let expected_namespace = config.namespace.name.clone();
        let expected_generation = pointer.generation;
        let expected_incarnation = incarnation.to_owned();
        let heads = self.heads.clone();
        let identity = self
            .cached_identity
            .get_or_load_for(
                config,
                self.store.as_ref(),
                &self.root,
                incarnation,
                pointer,
                read,
                move |identity| {
                    identity.namespace == expected_namespace
                        && identity.generation == expected_generation
                        && heads
                            .latest_incarnation()
                            .is_none_or(|latest| latest == expected_incarnation)
                },
            )
            .await?;
        if identity.namespace != config.namespace.name || identity.generation != pointer.generation
        {
            return Err(AuthorizationUnavailable);
        }
        Ok(identity)
    }
    /// Whether `subject` may use a route that needs one of `roles` in the
    /// namespace `name`, from the published keys alone, before anything of the
    /// namespace is read. An API key holds the roles of its entry in the
    /// published keys, and is unknown without one, also while the keys cannot
    /// be read; any other subject holds `read`. A key that lacks every role, or
    /// may not act in the namespace, is `Forbidden`.
    pub(super) async fn grant(
        &self,
        subject: &crate::auth::AuthenticatedSubject,
        roles: &[ApiKeyRole],
        also: &[ApiKeyRole],
        name: &str,
    ) -> Result<(), ReaderError> {
        self.admit(subject, roles, also, Some(name)).await.map(drop)
    }
    /// The `namespace_prefix` that limits `subject` (none: no limit), when it
    /// holds one of `roles`; otherwise as [`Self::grant`].
    pub(super) async fn scope(
        &self,
        subject: &crate::auth::AuthenticatedSubject,
        roles: &[ApiKeyRole],
    ) -> Result<Option<String>, ReaderError> {
        self.admit(subject, roles, &[], None).await
    }
    /// [`Self::grant`] in `namespace`, or [`Self::scope`] without one.
    async fn admit(
        &self,
        subject: &crate::auth::AuthenticatedSubject,
        roles: &[ApiKeyRole],
        also: &[ApiKeyRole],
        namespace: Option<&str>,
    ) -> Result<Option<String>, ReaderError> {
        let Some(hash) = subject.api_key_hash() else {
            return if roles.contains(&ApiKeyRole::Read) && also.is_empty() {
                Ok(None)
            } else {
                Err(Forbidden)
            };
        };
        let keys = self
            .api_keys
            .held(self.store.as_ref(), &self.keys_root)
            .await?;
        // Check both roles against the same snapshot, even with a fresh read per check.
        let grant = crate::auth::check_api_key(&keys, hash, roles, namespace)?;
        if !also.is_empty() && !grant.allows(also, namespace) {
            return Err(Forbidden);
        }
        Ok(grant.namespace_prefix.clone())
    }
    /// Recheck the grant after every listing, even on an empty page or error.
    pub(super) async fn namespaces(
        &self,
        config: &Config,
        subject: &crate::auth::AuthenticatedSubject,
        prefix: Option<&str>,
        page_size: Option<u16>,
        cursor: Option<&str>,
    ) -> Result<fyrr_core::http_api::NamespaceList, ReaderError> {
        use fyrr_core::http_api::NamespaceList;
        let scope = self.scope(subject, LIST_ROLES).await?;
        let prefixes: Vec<&str> = prefix.into_iter().chain(scope.as_deref()).collect();
        let listed = if let Some(size) = page_size {
            let (listing, mirror) = self.listing.as_ref().ok_or(StorageUnavailable)?;
            fyrr_storage::NamespacePageRequest {
                size,
                cursor,
                prefix,
                key: Some(subject.api_key_hash().ok_or(Forbidden)?),
                scope: scope.as_deref(),
            }
            .read(config, listing, &self.keys_root, || mirror.record_listing())
            .await
        } else if let Some(prefix) = fyrr_storage::common_namespace_prefix(&prefixes) {
            let listing = self.listing.as_ref().map(|(listing, mirror)| {
                if listing.is_s3() {
                    mirror.record_listing();
                }
                listing
            });
            fyrr_storage::list_namespaces(self.store.as_ref(), &self.keys_root, prefix, listing)
                .await
                .map(|namespaces| NamespaceList {
                    namespaces,
                    next_cursor: None,
                })
        } else {
            Ok(NamespaceList {
                namespaces: Vec::new(),
                next_cursor: None,
            })
        };
        if let Some(hash) = subject.api_key_hash() {
            let keys = self
                .api_keys
                .held_in_memory()
                .ok_or(AuthorizationUnavailable)?;
            let grant = keys.grant(hash).ok_or(AuthorizationUnavailable)?;
            let scope_covered = grant
                .namespace_prefix
                .as_deref()
                .is_none_or(|required| prefixes.iter().any(|p| p.starts_with(required)));
            if !grant.allows(LIST_ROLES, None) || !scope_covered {
                return Err(AuthorizationUnavailable);
            }
            if let Ok(NamespaceList {
                namespaces: names, ..
            }) = &listed
                && names
                    .iter()
                    .any(|name| !grant.allows(LIST_ROLES, Some(name)))
            {
                return Err(AuthorizationUnavailable);
            }
        }
        Ok(listed?)
    }
    /// Admits `subject` to a route that needs one of `roles` in the namespace
    /// this admission serves (see [`Self::grant`]). The last values say whether
    /// that read storage, and the identity it took.
    pub(super) async fn authorize(
        &self,
        config: &Config,
        subject: &crate::auth::AuthenticatedSubject,
        roles: &[ApiKeyRole],
        also: &[ApiKeyRole],
    ) -> Result<
        (
            String,
            Vec<String>,
            fyrr_core::publication::GenerationPointer,
            bool,
            Arc<IndexedIdentity>,
        ),
        ReaderError,
    > {
        let mut read = false;
        let head = self
            .heads
            .read_for(&self.store, &self.root, &mut read)
            .await?;
        let now = fyrr_core::clock::now();
        self.grant(subject, roles, also, &config.namespace.name)
            .await?;
        let live = head.namespace == config.namespace.name
            && crate::auth::unexpired(subject.expires, now.timestamp());
        // An API-key secret proves nothing until the identity binds it, so its
        // lookup comes before the namespace and expiry checks: an unbound
        // key is `Unauthorized` whatever their state.
        if !live && subject.api_key.is_none() {
            return Err(AuthorizationUnavailable);
        }
        let identity = self
            .identity(config, &head.incarnation, &head.identity, &mut read)
            .await?;
        let live = live && fyrr_storage::directory_published(config, &identity);
        let principal =
            identity
                .principal_for_subject(&subject.key)
                .ok_or(if subject.api_key.is_some() {
                    Unauthorized
                } else {
                    AuthorizationUnavailable
                })?;
        if !live {
            return Err(AuthorizationUnavailable);
        }
        // A subject without tokens reads nothing in a namespace that checks
        // readers, which the row filter refuses; an open one admits it.
        if principal.tokens.len() > config.identity.max_tokens_per_user as usize {
            return Err(AuthorizationUnavailable);
        }
        let groups = principal
            .groups
            .iter()
            .map(|i| {
                identity
                    .tokens
                    .get(*i as usize)
                    .cloned()
                    .ok_or(AuthorizationUnavailable)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let principal = principal.key.clone();
        Ok((principal, groups, head.identity.clone(), read, identity))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::identity::{ApiKeyGrant, IdentityArtifact};
    use fyrr_core::{Contract, parse_contract, write_contract};
    use lance_io::object_store::WrappingObjectStore;
    use object_store::ObjectStoreExt;

    struct Fixture {
        config: Config,
        head: ServingHead,
        identity: IdentityArtifact,
        subject: crate::auth::AuthenticatedSubject,
        remote: Arc<object_store::memory::InMemory>,
        mirror: crate::mirror::MirrorStore,
        admission: Admission,
        directory: std::path::PathBuf,
    }
    fn fixture<T: Contract>(path: &str) -> T {
        parse_contract(&std::fs::read(crate::repo().join("fixtures/contracts").join(path)).unwrap())
            .unwrap()
    }
    impl Fixture {
        /// A fixture of its own storage location and namespace incarnation:
        /// nothing another fixture read is held for it.
        async fn new() -> Self {
            static FIXTURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let at = FIXTURES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let config = fyrr_core::config::parse(&format!(
                "[namespace]\nname='acme'\n[storage]\nuri='s3://admission-{}-{at}'\n\
                 [embedding]\nendpoint='https://embed.invalid'\n",
                std::process::id()
            ))
            .unwrap()
            .config;
            let mut head: ServingHead = fixture("serving-head/head.json");
            head.incarnation = format!("admission-{at}");
            let mut identity: IdentityArtifact = fixture("identity-artifact/artifact.json");
            let key = format!("key:{}", "9".repeat(64));
            identity.subjects = vec![fyrr_core::identity::SubjectBinding {
                subject: key.clone(),
                principal: identity.principals[0].key.clone(),
            }];
            identity.principals[0].groups = vec![1];
            let directory = crate::repo().join(format!(
                "target/http-admission-{}-{}",
                std::process::id(),
                fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
            ));
            let mirror = crate::mirror::MirrorStore::new(directory.clone(), 1024 * 1024).unwrap();
            let remote = Arc::new(object_store::memory::InMemory::new());
            let admission = Admission::new(
                mirror.wrap("control", remote.clone()),
                Path::from("namespace"),
                Default::default(),
                crate::head_cache::HeadCache::with_interval(std::time::Duration::ZERO),
                crate::head_cache::HeadCache::with_file(
                    std::time::Duration::from_secs(60),
                    fyrr_storage::API_KEYS_FILE,
                ),
            );
            let mut test = Self {
                config,
                head,
                identity,
                remote,
                mirror,
                admission,
                directory,
                subject: crate::auth::AuthenticatedSubject {
                    read_storage: false,
                    key,
                    identity: None,
                    admitted: None,
                    api_key: None,
                    expires: fyrr_core::clock::now().timestamp() + 600,
                },
            };
            test.publish_identity().await;
            test
        }
        async fn publish_head(&self) {
            self.remote
                .put(
                    &Path::from("namespace/head.json"),
                    write_contract(&self.head).into(),
                )
                .await
                .unwrap();
        }
        async fn publish_identity(&mut self) {
            let bytes = write_contract(&self.identity);
            self.head.identity = GenerationPointer {
                generation: self.identity.generation,
                object: format!("identity/generation-{}.json", self.identity.generation),
                digest: crate::embedding::digest(&bytes),
            };
            self.remote
                .put(
                    &Path::from(format!("namespace/{}", self.head.identity.object)),
                    bytes.into(),
                )
                .await
                .unwrap();
            self.publish_head().await;
        }
        async fn authorize_role(
            &self,
            role: ApiKeyRole,
        ) -> Result<(String, Vec<String>, GenerationPointer, bool), ReaderError> {
            self.admission
                .authorize(&self.config, &self.subject, &[role], &[])
                .await
                .map(|(principal, groups, identity, read, _)| (principal, groups, identity, read))
        }
        async fn authorize(
            &self,
        ) -> Result<(String, Vec<String>, GenerationPointer, bool), ReaderError> {
            self.authorize_role(ApiKeyRole::Read).await
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.directory).unwrap();
        }
    }

    /// A request that is admitted by what another read meanwhile stored has
    /// read nothing itself.
    #[tokio::test(start_paused = true)]
    async fn only_the_request_that_reads_counts_a_read_of_storage() {
        let mut test = Fixture::new().await;
        let slow = object_store::throttle::ThrottledStore::new(
            object_store::memory::InMemory::new(),
            object_store::throttle::ThrottleConfig {
                wait_get_per_call: std::time::Duration::from_secs(1),
                ..Default::default()
            },
        );
        for (path, bytes) in [
            ("namespace/head.json".to_owned(), write_contract(&test.head)),
            (
                format!("namespace/{}", test.head.identity.object),
                write_contract(&test.identity),
            ),
        ] {
            slow.put(&Path::from(path), bytes.into()).await.unwrap();
        }
        test.admission = Admission::new(
            Arc::new(slow),
            Path::from("namespace"),
            Default::default(),
            crate::head_cache::HeadCache::with_interval(std::time::Duration::from_secs(60)),
            test.admission.api_keys.clone(),
        );
        assert!(test.authorize().await.unwrap().3);
        assert!(!test.authorize().await.unwrap().3);
        // The held head is too old, and the identity is the one held.
        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        let (reads, joins) = tokio::join!(test.authorize(), test.authorize());
        assert_eq!([reads.unwrap().3, joins.unwrap().3], [true, false]);
        assert!(!test.authorize().await.unwrap().3);
    }

    #[tokio::test]
    async fn repeated_admission_reads_fresh_head_without_refetching_identity() {
        let test = Fixture::new().await;
        let first = test.authorize().await.unwrap();
        assert_eq!(first.1, [test.identity.tokens[1].clone()]);
        let reads = test.mirror.totals().requests;
        assert_eq!(test.authorize().await.unwrap(), first);
        assert_eq!(
            test.mirror.totals().requests - reads,
            1,
            "only the mutable head is read again"
        );
        // Another admission, with nothing of its own held, takes the identity
        // this process read: the same `Arc`, without a request.
        let shared = Admission::new(
            test.admission.store.clone(),
            test.admission.root.clone(),
            Default::default(),
            test.admission.heads.clone(),
            crate::head_cache::HeadCache::with_file(
                std::time::Duration::from_secs(60),
                fyrr_storage::API_KEYS_FILE,
            ),
        );
        let before = test.mirror.totals().requests;
        let identity = shared
            .identity(
                &test.config,
                &test.head.incarnation,
                &test.head.identity,
                &mut false,
            )
            .await
            .unwrap();
        let cached = test
            .admission
            .identity(
                &test.config,
                &test.head.incarnation,
                &test.head.identity,
                &mut false,
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&identity, &cached));
        assert_eq!(
            test.mirror.totals().requests,
            before,
            "an identity this process read adds no artifact GET"
        );
    }

    /// A reader with a directory serves an identity that is marked to hold a read of
    /// it, whatever the writer records of its inputs.
    #[tokio::test]
    async fn the_directory_marker_admits_and_the_inputs_do_not() {
        let mut test = Fixture::new().await;
        test.config.identity.directory.provider = fyrr_core::config::DirectoryProvider::Scim;
        for (directory, inputs) in [
            (true, test.identity.inputs.clone()),
            (true, None),
            (false, test.identity.inputs.clone()),
            (false, None),
        ] {
            test.identity.directory = directory;
            test.identity.inputs = inputs;
            test.identity.generation += 1;
            test.publish_identity().await;
            let refused = test.authorize().await.err();
            let expected = (!directory).then_some(ReaderError::AuthorizationUnavailable);
            assert_eq!(refused, expected);
        }
    }

    #[tokio::test]
    async fn published_api_keys_decide_roles_namespaces_and_age() {
        let mut test = Fixture::new().await;
        let hash = format!("key:{}", "8".repeat(64));
        test.subject.api_key = Some(crate::auth::ApiKeyAuth::new(hash.clone()));
        let publish = |keys: Vec<ApiKeyGrant>| {
            let bytes = write_contract(&ApiKeysArtifact {
                limited_keys: Vec::new(),
                schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
                keys,
            });
            let remote = test.remote.clone();
            async move {
                remote
                    .put(&Path::from("api-keys.json"), bytes.into())
                    .await
                    .unwrap();
            }
        };
        let grant = |roles: &[ApiKeyRole], prefix: Option<&str>| ApiKeyGrant {
            subject: hash.clone(),
            roles: roles.to_vec(),
            namespace_prefix: prefix.map(str::to_owned),
        };

        // No published keys, no key: the identity's binding decides nothing.
        assert_eq!(
            test.authorize_role(ApiKeyRole::Read).await.unwrap_err(),
            StorageUnavailable
        );
        // Published: the entry decides, and a request costs no read of the keys.
        publish(vec![grant(
            &[ApiKeyRole::Read, ApiKeyRole::Write],
            Some("ac"),
        )])
        .await;
        let before = test.mirror.totals().requests;
        test.admission.refresh_api_keys().await.unwrap();
        assert_eq!(
            test.mirror.totals().requests - before,
            1,
            "one read per refresh"
        );
        // The first request reads the identity too; later ones read the head.
        test.authorize_role(ApiKeyRole::Read).await.unwrap();
        let before = test.mirror.totals().requests;
        test.authorize_role(ApiKeyRole::Read).await.unwrap();
        test.authorize_role(ApiKeyRole::Write).await.unwrap();
        assert_eq!(test.mirror.totals().requests - before, 2, "the head only");
        assert_eq!(
            test.authorize_role(ApiKeyRole::Admin).await.unwrap_err(),
            Forbidden
        );
        publish(vec![grant(&[ApiKeyRole::Read], Some("other"))]).await;
        test.admission.refresh_api_keys().await.unwrap();
        assert_eq!(
            test.authorize_role(ApiKeyRole::Read).await.unwrap_err(),
            Forbidden
        );
        // A key the published set lacks is unknown, however the identity binds it.
        publish(Vec::new()).await;
        test.admission.refresh_api_keys().await.unwrap();
        assert_eq!(
            test.authorize_role(ApiKeyRole::Read).await.unwrap_err(),
            Unauthorized
        );

        // A subject that is no API key holds `read` only.
        test.subject.api_key = None;
        test.authorize_role(ApiKeyRole::Read).await.unwrap();
        assert_eq!(
            test.authorize_role(ApiKeyRole::Write).await.unwrap_err(),
            Forbidden
        );

        // A copy older than two intervals is never read for a request: it is
        // refused without a read of storage until the loop reads again.
        test.subject.api_key = Some(crate::auth::ApiKeyAuth::new(hash.clone()));
        test.admission.api_keys = crate::head_cache::HeadCache::with_file(
            std::time::Duration::from_millis(10),
            fyrr_storage::API_KEYS_FILE,
        );
        publish(vec![grant(&[ApiKeyRole::Read], None)]).await;
        test.admission.refresh_api_keys().await.unwrap();
        test.authorize_role(ApiKeyRole::Read).await.unwrap();
        publish(vec![grant(&[ApiKeyRole::Write], None)]).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let before = test.mirror.totals().requests;
        assert_eq!(
            test.admission
                .grant(&test.subject, &[ApiKeyRole::Read], &[], "acme")
                .await
                .unwrap_err(),
            StorageUnavailable
        );
        assert_eq!(test.mirror.totals().requests, before, "no read of storage");
        test.admission.refresh_api_keys().await.unwrap();
        assert_eq!(
            test.authorize_role(ApiKeyRole::Read).await.unwrap_err(),
            Forbidden
        );
        test.remote
            .delete(&Path::from("api-keys.json"))
            .await
            .unwrap();
        assert!(test.admission.refresh_api_keys().await.is_err());
        assert_eq!(
            test.authorize_role(ApiKeyRole::Read).await.unwrap_err(),
            StorageUnavailable
        );
    }

    /// In-flight API-key grant checks (`RequestGrant::verify`)
    /// reject revoked, narrowed, expired, or missing held keys with zero
    /// storage reads.
    #[tokio::test]
    async fn in_flight_api_key_grant_recheck_uses_no_storage_reads() {
        let mut test = Fixture::new().await;
        let hash = format!("key:{}", "7".repeat(64));
        let publish = |keys: Vec<ApiKeyGrant>| {
            let bytes = write_contract(&ApiKeysArtifact {
                limited_keys: Vec::new(),
                schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
                keys,
            });
            let remote = test.remote.clone();
            async move {
                remote
                    .put(&Path::from("api-keys.json"), bytes.into())
                    .await
                    .unwrap();
            }
        };
        let grant = |roles: &[ApiKeyRole], prefix: Option<&str>| ApiKeyGrant {
            subject: hash.clone(),
            roles: roles.to_vec(),
            namespace_prefix: prefix.map(str::to_owned),
        };
        publish(vec![grant(
            &[ApiKeyRole::Admin, ApiKeyRole::Read],
            Some("ac"),
        )])
        .await;
        test.admission.refresh_api_keys().await.unwrap();
        let check = crate::auth::ApiKeyGrantCheck::new(
            test.admission.api_keys(),
            hash.clone(),
            &[ApiKeyRole::Admin],
            &[ApiKeyRole::Read],
            "acme".into(),
        )
        .unwrap();
        test.subject.api_key = Some(crate::auth::ApiKeyAuth {
            hash: hash.clone(),
            grant: Some(check.clone()),
        });
        let live = test.subject.clone().into_grant();
        let before = test.mirror.totals().requests;
        live.verify().unwrap();
        assert_eq!(test.mirror.totals().requests, before, "zero storage reads");

        // Narrow roles (remove `admin`), reload: in-flight check fails closed with 0 reads.
        publish(vec![grant(&[ApiKeyRole::Read], Some("ac"))]).await;
        test.admission.refresh_api_keys().await.unwrap();
        let before = test.mirror.totals().requests;
        assert_eq!(live.verify(), Err(AuthorizationUnavailable));
        assert_eq!(check.verify(), Err(AuthorizationUnavailable));
        assert_eq!(test.mirror.totals().requests, before, "zero storage reads");

        // Narrow `namespace_prefix`, reload: fails closed with 0 reads.
        publish(vec![grant(
            &[ApiKeyRole::Admin, ApiKeyRole::Read],
            Some("other"),
        )])
        .await;
        test.admission.refresh_api_keys().await.unwrap();
        let before = test.mirror.totals().requests;
        assert_eq!(live.verify(), Err(AuthorizationUnavailable));
        assert_eq!(test.mirror.totals().requests, before, "zero storage reads");

        // Restore grant, then simulate wall-clock expiry past max_age: fails closed with 0 reads.
        publish(vec![grant(
            &[ApiKeyRole::Admin, ApiKeyRole::Read],
            Some("ac"),
        )])
        .await;
        test.admission.refresh_api_keys().await.unwrap();
        live.verify().unwrap();
        test.admission
            .api_keys
            .age_wall_clock(chrono::TimeDelta::seconds(65));
        let before = test.mirror.totals().requests;
        assert_eq!(live.verify(), Err(AuthorizationUnavailable));
        assert_eq!(test.mirror.totals().requests, before, "zero storage reads");

        // Removed key after reload: fails closed with 0 reads.
        publish(Vec::new()).await;
        test.admission.refresh_api_keys().await.unwrap();
        let before = test.mirror.totals().requests;
        assert_eq!(live.verify(), Err(AuthorizationUnavailable));
        assert_eq!(test.mirror.totals().requests, before, "zero storage reads");
    }

    /// Wall-clock thaw wakes `run_api_keys_refresh` immediately (without
    /// waiting for the 30 s monotonic tick), failed refreshes are coalesced
    /// behind `wake_cooldown`, and aborting the task stops it cleanly.
    #[tokio::test]
    async fn api_keys_refresh_recovers_on_wall_clock_thaw_and_coalesces_failures() {
        let mut test = Fixture::new().await;
        let hash = format!("key:{}", "5".repeat(64));
        test.subject.api_key = Some(crate::auth::ApiKeyAuth::new(hash.clone()));
        let wake = Arc::new(tokio::sync::Notify::new());
        let api_keys = crate::head_cache::HeadCache::with_file(
            std::time::Duration::from_secs(60),
            fyrr_storage::API_KEYS_FILE,
        )
        .with_stale_wake(wake.clone());
        let admission = Arc::new(Admission::new(
            test.admission.store.clone(),
            test.admission.root.clone(),
            test.admission.cached_identity.clone(),
            test.admission.heads.clone(),
            api_keys.clone(),
        ));
        let bytes = write_contract(&ApiKeysArtifact {
            limited_keys: Vec::new(),
            schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
            keys: vec![ApiKeyGrant {
                subject: hash.clone(),
                roles: vec![ApiKeyRole::Read],
                namespace_prefix: None,
            }],
        });
        test.remote
            .put(&Path::from("api-keys.json"), bytes.into())
            .await
            .unwrap();
        admission.refresh_api_keys().await.unwrap();
        assert!(admission.holds_api_keys());
        let started = tokio::time::Instant::now();
        let hangup =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).unwrap();
        // Simulate a 65 s wall-clock jump (host freeze/suspend) where the
        // monotonic clock barely moved and the 30 s tick is still ~30 s away.
        let before_freeze = (
            started,
            fyrr_core::clock::now() - chrono::TimeDelta::seconds(65),
        );
        let task = tokio::spawn(crate::http::run_api_keys_refresh(
            admission.clone(),
            std::time::Duration::from_secs(30),
            started,
            before_freeze,
            wake,
            hangup,
            std::time::Duration::from_secs(5),
        ));
        api_keys.age_wall_clock(chrono::TimeDelta::seconds(65));
        assert_eq!(
            admission
                .grant(&test.subject, &[ApiKeyRole::Read], &[], "acme")
                .await,
            Err(StorageUnavailable)
        );
        // The wakeup must recover immediately without waiting 30 s.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !admission.has_fresh_api_keys() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("wall-clock thaw refreshes api-keys.json immediately");
        admission
            .grant(&test.subject, &[ApiKeyRole::Read], &[], "acme")
            .await
            .unwrap();

        // When storage fails, repeated stale requests within `wake_cooldown`
        // must not trigger a storage GET storm.
        test.remote
            .delete(&Path::from("api-keys.json"))
            .await
            .unwrap();
        assert!(admission.refresh_api_keys().await.is_err());
        assert!(!admission.holds_api_keys());
        let before = test.mirror.totals().requests;
        for _ in 0..20 {
            assert_eq!(
                admission
                    .grant(&test.subject, &[ApiKeyRole::Read], &[], "acme")
                    .await,
                Err(StorageUnavailable)
            );
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            test.mirror.totals().requests - before <= 1,
            "coalesced wakeups read storage at most once inside cooldown (saw {})",
            test.mirror.totals().requests - before
        );

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    /// Revoking or narrowing an API key's `namespace_prefix` while
    /// `GET /v1/namespaces` is listing rejects with `AuthorizationUnavailable`
    /// BEFORE returning `TooManyNamespaces` (so count overflow is never leaked).
    #[tokio::test]
    async fn namespaces_rechecks_grant_and_prefix_before_returning_too_many() {
        let mut test = Fixture::new().await;
        let hash = format!("key:{}", "4".repeat(64));
        test.subject.api_key = Some(crate::auth::ApiKeyAuth::new(hash.clone()));

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let gated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hooked =
            fyrr_storage::hooked::Hooked::new(test.remote.clone()).on_list_with_delimiter({
                let (entered, release, gated) = (entered.clone(), release.clone(), gated.clone());
                move |inner, prefix| {
                    let (entered, release, gated) =
                        (entered.clone(), release.clone(), gated.clone());
                    async move {
                        if gated.load(std::sync::atomic::Ordering::SeqCst) {
                            entered.notify_one();
                            release.notified().await;
                        }
                        let mut result = inner.list_with_delimiter(prefix.as_ref()).await?;
                        // Exceed `MAX_NAMESPACES` under `"a-"` so `list_namespaces`
                        // returns `Err(TooManyNamespaces)`.
                        result.common_prefixes = (0..=fyrr_core::limits::listing::MAX_NAMESPACES)
                            .map(|i| Path::from(format!("namespaces/a-{i:04}")))
                            .collect();
                        Ok(result)
                    }
                }
            });
        let admission = Admission::new(
            Arc::new(hooked),
            Path::from("namespaces/acme"),
            Default::default(),
            crate::head_cache::HeadCache::with_interval(std::time::Duration::from_secs(60)),
            crate::head_cache::HeadCache::with_file(
                std::time::Duration::from_secs(60),
                fyrr_storage::API_KEYS_FILE,
            ),
        );
        let publish = |keys: Vec<ApiKeyGrant>| {
            let bytes = write_contract(&ApiKeysArtifact {
                limited_keys: Vec::new(),
                schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
                keys,
            });
            let remote = test.remote.clone();
            async move {
                remote
                    .put(&Path::from("api-keys.json"), bytes.into())
                    .await
                    .unwrap();
            }
        };
        let list_grant = |prefix: Option<&str>| ApiKeyGrant {
            subject: hash.clone(),
            roles: vec![ApiKeyRole::List],
            namespace_prefix: prefix.map(str::to_owned),
        };

        // Control: key remains valid and covers the scope -> `TooManyNamespaces`.
        publish(vec![list_grant(None)]).await;
        admission.refresh_api_keys().await.unwrap();
        assert_eq!(
            admission
                .namespaces(&test.config, &test.subject, None, None, None)
                .await,
            Err(TooManyNamespaces)
        );

        // Case 1: key is revoked while listing -> `AuthorizationUnavailable`.
        gated.store(true, std::sync::atomic::Ordering::SeqCst);
        let (result, ()) = tokio::join!(
            admission.namespaces(&test.config, &test.subject, None, None, None),
            async {
                entered.notified().await;
                publish(Vec::new()).await;
                admission.refresh_api_keys().await.unwrap();
                release.notify_one();
            }
        );
        assert_eq!(result, Err(AuthorizationUnavailable));

        // Case 2: key's `namespace_prefix` is narrowed from `"a"` to `"acme"`
        // while listing with query prefix `"a"` -> `AuthorizationUnavailable`.
        publish(vec![list_grant(Some("a"))]).await;
        admission.refresh_api_keys().await.unwrap();
        let (result, ()) = tokio::join!(
            admission.namespaces(&test.config, &test.subject, Some("a"), None, None),
            async {
                entered.notified().await;
                publish(vec![list_grant(Some("acme"))]).await;
                admission.refresh_api_keys().await.unwrap();
                release.notify_one();
            }
        );
        assert_eq!(result, Err(AuthorizationUnavailable));
    }

    #[tokio::test]
    async fn changed_identity_binding_is_observed_on_next_request() {
        let mut test = Fixture::new().await;
        test.authorize().await.unwrap();
        test.identity.subjects.clear();
        test.identity.generation += 1;
        test.publish_identity().await;
        assert_eq!(test.authorize().await, Err(AuthorizationUnavailable));
    }

    #[tokio::test]
    async fn cached_identity_never_skips_token_expiry() {
        let mut test = Fixture::new().await;
        test.authorize().await.unwrap();
        test.subject.expires = 0;
        assert_eq!(test.authorize().await, Err(AuthorizationUnavailable));
        test.subject.expires = fyrr_core::clock::now().timestamp() + 600;
        test.authorize().await.unwrap();
    }

    #[tokio::test]
    async fn invalid_identity_digest_never_reuses_cached_grants() {
        let mut test = Fixture::new().await;
        test.authorize().await.unwrap();
        test.head.identity.digest = format!("sha256:{}", "0".repeat(64));
        test.publish_head().await;
        assert!(test.authorize().await.is_err());
    }

    #[tokio::test]
    async fn identity_namespace_and_generation_must_match_the_fresh_head() {
        for namespace in [false, true] {
            let mut test = Fixture::new().await;
            test.authorize().await.unwrap();
            if namespace {
                test.identity.namespace = "other".into();
            }
            test.identity.generation += 1;
            test.publish_identity().await;
            if !namespace {
                test.head.identity.generation += 1;
                test.publish_head().await;
            }
            assert_eq!(test.authorize().await, Err(AuthorizationUnavailable));
        }
    }

    /// A fresh fixture reads its own identity, and never takes one held of
    /// another storage location with the same names.
    #[tokio::test]
    async fn a_fresh_admission_reads_the_identity_of_its_own_store() {
        let first = Fixture::new().await;
        let second = Fixture::new().await;
        for test in [&first, &second] {
            let before = test.mirror.totals().requests;
            test.admission
                .identity(
                    &test.config,
                    &test.head.incarnation,
                    &test.head.identity,
                    &mut false,
                )
                .await
                .unwrap();
            assert_eq!(test.mirror.totals().requests - before, 1, "its own GET");
        }
        // The first one's names, in a store that does not have the object.
        let cold = Fixture::new().await;
        cold.remote
            .delete(&Path::from(format!(
                "namespace/{}",
                first.head.identity.object
            )))
            .await
            .unwrap();
        assert!(
            cold.admission
                .identity(
                    &cold.config,
                    &first.head.incarnation,
                    &first.head.identity,
                    &mut false,
                )
                .await
                .is_err()
        );
    }

    /// Readiness (`held_identity`) returns immediately without waiting for an
    /// in-flight identity download and stays fail-closed when the held pointer
    /// does not match the new head.
    #[tokio::test]
    async fn held_identity_does_not_block_on_in_flight_download() {
        use futures::FutureExt;
        let mut test = Fixture::new().await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let gated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hooked = fyrr_storage::hooked::Hooked::new(test.remote.clone()).on_get({
            let (entered, release, gated) = (entered.clone(), release.clone(), gated.clone());
            move |inner, location, options| {
                let (entered, release, gated) = (entered.clone(), release.clone(), gated.clone());
                async move {
                    if gated.load(std::sync::atomic::Ordering::SeqCst)
                        && location.as_ref().contains("/identity/")
                    {
                        entered.notify_one();
                        release.notified().await;
                    }
                    inner.get_opts(&location, options).await
                }
            }
        });
        test.admission = Admission::new(
            Arc::new(hooked),
            Path::from("namespace"),
            Default::default(),
            crate::head_cache::HeadCache::with_interval(std::time::Duration::ZERO),
            test.admission.api_keys.clone(),
        );

        let gen1 = test.head.identity.clone();
        test.admission
            .identity(&test.config, &test.head.incarnation, &gen1, &mut false)
            .await
            .unwrap();
        assert!(
            test.admission
                .held_identity(&test.config, &gen1)
                .await
                .is_some()
        );

        test.identity.generation += 1;
        test.publish_identity().await;
        let gen2 = test.head.identity.clone();
        gated.store(true, std::sync::atomic::Ordering::SeqCst);

        let mut read = false;
        let (loaded, ()) = tokio::join!(
            test.admission
                .identity(&test.config, &test.head.incarnation, &gen2, &mut read),
            async {
                entered.notified().await;
                // Must resolve on the first poll (no lock held across the download),
                // returning None (fail-closed) for gen2 while still holding gen1.
                assert!(
                    test.admission
                        .held_identity(&test.config, &gen2)
                        .now_or_never()
                        .expect("held_identity must not block behind in-flight download")
                        .is_none()
                );
                assert!(
                    test.admission
                        .held_identity(&test.config, &gen1)
                        .now_or_never()
                        .expect("held_identity must not block behind in-flight download")
                        .is_some()
                );
                release.notify_waiters();
            }
        );
        loaded.unwrap();
        assert!(
            test.admission
                .held_identity(&test.config, &gen2)
                .now_or_never()
                .unwrap()
                .is_some()
        );

        // Stale-write race: a slow load of `gen1` that completes after `gen2`
        // is already held must not overwrite `gen2` or send `/readyz` back to 503.
        let gate_object = Arc::new(std::sync::Mutex::new(Some(gen1.object.clone())));
        let stale_entered = Arc::new(tokio::sync::Notify::new());
        let stale_release = Arc::new(tokio::sync::Notify::new());
        let race_hooked = fyrr_storage::hooked::Hooked::new(test.remote.clone()).on_get({
            let (gate_object, stale_entered, stale_release) = (
                gate_object.clone(),
                stale_entered.clone(),
                stale_release.clone(),
            );
            move |inner, location, options| {
                let (gate_object, stale_entered, stale_release) = (
                    gate_object.clone(),
                    stale_entered.clone(),
                    stale_release.clone(),
                );
                async move {
                    let wait = crate::sync::lock(&gate_object)
                        .as_deref()
                        .is_some_and(|obj| location.as_ref().ends_with(obj));
                    if wait {
                        stale_entered.notify_one();
                        stale_release.notified().await;
                    }
                    inner.get_opts(&location, options).await
                }
            }
        });
        let fresh_admission = Admission::new(
            Arc::new(race_hooked),
            Path::from("namespace"),
            Default::default(),
            crate::head_cache::HeadCache::with_interval(std::time::Duration::from_secs(60)),
            test.admission.api_keys.clone(),
        );
        // Use a fresh incarnation name so `gen1` misses process-wide ARTIFACTS
        // and hits the gated GET while `gen2` loads unobstructed.
        let inc1 = format!("{}-race-1", test.head.incarnation);
        let mut slow_read = false;
        let (slow_old, ()) = tokio::join!(
            fresh_admission.identity(&test.config, &inc1, &gen1, &mut slow_read),
            async {
                stale_entered.notified().await;
                fresh_admission
                    .identity(&test.config, &inc1, &gen2, &mut false)
                    .await
                    .unwrap();
                assert!(
                    fresh_admission
                        .held_identity(&test.config, &gen2)
                        .now_or_never()
                        .unwrap()
                        .is_some()
                );
                stale_release.notify_waiters();
            }
        );
        slow_old.unwrap();
        assert!(
            fresh_admission
                .held_identity(&test.config, &gen2)
                .now_or_never()
                .unwrap()
                .is_some(),
            "stale gen1 load must not overwrite newer gen2"
        );

        // Recreated namespace incarnation restarting at generation 1 replaces
        // the older incarnation cleanly, and a delayed request that held the
        // older head (starting identity load AFTER the new head is in HeadCache)
        // must not overwrite the new incarnation's identity slot.
        let inc2 = format!("{}-race-2", test.head.incarnation);
        *crate::sync::lock(&gate_object) = None;
        let mut head2 = test.head.clone();
        head2.incarnation = inc2.clone();
        head2.identity = gen1.clone();
        test.remote
            .put(
                &Path::from("namespace/head.json"),
                fyrr_core::write_contract(&head2).into(),
            )
            .await
            .unwrap();
        fresh_admission
            .heads
            .read_fresh(fresh_admission.store.as_ref(), &fresh_admission.root)
            .await
            .unwrap();
        fresh_admission
            .identity(&test.config, &inc2, &gen1, &mut false)
            .await
            .unwrap();
        assert!(
            fresh_admission
                .held_identity(&test.config, &gen1)
                .now_or_never()
                .unwrap()
                .is_some(),
            "new incarnation gen1 must replace old incarnation gen2"
        );
        fresh_admission
            .identity(&test.config, &inc1, &gen2, &mut false)
            .await
            .unwrap();
        assert!(
            fresh_admission
                .held_identity(&test.config, &gen1)
                .now_or_never()
                .unwrap()
                .is_some(),
            "late request carrying stale incarnation head must not overwrite current incarnation"
        );
        // Even after a failed refresh clears `HeadState.held`, the latest known
        // incarnation still blocks an older incarnation from overwriting `inc2`.
        test.remote
            .delete(&Path::from("namespace/head.json"))
            .await
            .unwrap();
        assert!(
            fresh_admission
                .heads
                .read_fresh(fresh_admission.store.as_ref(), &fresh_admission.root)
                .await
                .is_err()
        );
        fresh_admission
            .identity(&test.config, &inc1, &gen2, &mut false)
            .await
            .unwrap();
        assert!(
            fresh_admission
                .held_identity(&test.config, &gen1)
                .now_or_never()
                .unwrap()
                .is_some(),
            "failed head refresh must not let a stale incarnation overwrite current incarnation"
        );
    }
}

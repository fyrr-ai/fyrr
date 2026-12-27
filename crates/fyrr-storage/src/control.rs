//! Reads of fyrr's control objects: stored contracts, the serving head, the
//! namespace listing, and the content manifests of a publication history.

use super::StorageError;
use super::stores::{namespace_store, unopened_store};
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::{Contract, parse_contract};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
#[cfg(feature = "writer-support")]
use std::sync::Arc;

/// The cursor a worker updates after reading a source.
pub fn cursor_path(root: &Path, source: &str, kind: SyncKind) -> Path {
    root.clone()
        .join("cursors")
        .join(format!("{source}-{}.json", kind.as_str()))
}

pub async fn read_contract<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<T, StorageError> {
    Ok(Held::read(store, path).await?.value)
}

/// The outcome of one conditional contract GET.
#[derive(Debug)]
pub enum ContractRead<T> {
    Found(Held<T>),
    NotModified,
    NotFound,
}

pub async fn read_conditional_contract<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
    e_tag: Option<&str>,
) -> Result<ContractRead<T>, StorageError> {
    let conditional = e_tag.is_some();
    let options = object_store::GetOptions {
        if_none_match: e_tag.map(str::to_owned),
        ..Default::default()
    };
    match store.get_opts(path, options).await {
        Ok(result) => Held::of(result).await.map(ContractRead::Found),
        Err(object_store::Error::NotModified { .. }) if conditional => {
            Ok(ContractRead::NotModified)
        }
        Err(object_store::Error::NotFound { .. }) => Ok(ContractRead::NotFound),
        Err(_) => Err(StorageError::StorageUnavailable),
    }
}

/// A stored object as one GET returned it: its body, and the e-tag of the
/// response that carried it. That e-tag, not a listing's, says whether storage
/// still holds the bytes the body was read from.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Held<T> {
    pub value: T,
    pub e_tag: Option<String>,
}

/// Keep the ETag with the exact bytes from that GET. A caller reading a run of
/// objects can then parse and release each one before decoding the next.
#[cfg(feature = "writer-support")]
pub async fn read_held_bytes(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<Held<impl AsRef<[u8]>>, StorageError> {
    let result = store
        .get(path)
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    held_bytes(result).await
}

async fn held_bytes(
    mut result: object_store::GetResult,
) -> Result<Held<impl AsRef<[u8]>>, StorageError> {
    let e_tag = result.meta.e_tag.take();
    let value = result
        .bytes()
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    Ok(Held { value, e_tag })
}

impl<T: Contract> Held<T> {
    /// The object at `path`, in one GET, as [`read_contract`] reads it.
    pub async fn read(store: &dyn ObjectStore, path: &Path) -> Result<Self, StorageError> {
        let result = store
            .get(path)
            .await
            .map_err(|_| StorageError::StorageUnavailable)?;
        Self::of(result).await
    }

    async fn of(result: object_store::GetResult) -> Result<Self, StorageError> {
        Self::parse(held_bytes(result).await?)
    }

    fn parse(raw: Held<impl AsRef<[u8]>>) -> Result<Self, StorageError> {
        Ok(Self {
            value: parse_stored(raw.value.as_ref(), StorageError::PublicationInvalid)?,
            e_tag: raw.e_tag,
        })
    }

    /// The object at `path` now, in one GET, at the moment a plain read would
    /// make it. With an e-tag, the GET asks for the object only if its e-tag is
    /// no longer this one (`If-None-Match`): `304` keeps this body, and an
    /// answer with the object replaces the body and the e-tag. Any other answer
    /// fails as a plain GET does. Without an e-tag, it is a plain GET. A store
    /// that ignores the condition answers with the object, read as a plain GET
    /// reads it. Never a HEAD, nor a time or version.
    #[cfg(feature = "writer-support")]
    pub async fn again(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
    ) -> Result<(), StorageError> {
        match read_conditional_contract(store, path, self.e_tag.as_deref()).await? {
            ContractRead::Found(next) => *self = next,
            ContractRead::NotModified => {}
            ContractRead::NotFound => return Err(StorageError::StorageUnavailable),
        }
        Ok(())
    }
}

#[cfg(feature = "writer-support")]
impl<T> Held<T> {
    /// Whether a listing shows the object this body was read from: the listing
    /// gives the e-tag of the read. One without an e-tag is not known to be.
    pub fn listed_as(&self, object: &object_store::ObjectMeta) -> bool {
        listed_as(self.e_tag.as_deref(), object)
    }
}

/// [`Held::listed_as`] for a read whose body is not kept, by its e-tag.
#[cfg(feature = "writer-support")]
pub fn listed_as(e_tag: Option<&str>, object: &object_store::ObjectMeta) -> bool {
    e_tag.is_some() && e_tag == object.e_tag.as_deref()
}

/// The object that holds a deployment's API keys, under [`deployment_root`].
pub const API_KEYS_FILE: &str = "api-keys.json";

/// The longest prefix covers the intersection unless the prefixes conflict.
pub fn common_namespace_prefix<'a>(prefixes: &[&'a str]) -> Option<&'a str> {
    let longest = prefixes
        .iter()
        .copied()
        .max_by_key(|p| p.len())
        .unwrap_or("");
    prefixes
        .iter()
        .all(|p| longest.starts_with(p))
        .then_some(longest)
}

/// List matching names in name order. A namespace whose deletion has not
/// finished is listed while any object remains under it. More matches than
/// [`MAX_NAMESPACES`](fyrr_core::limits::listing::MAX_NAMESPACES) fail.
pub async fn list_namespaces(
    store: &dyn ObjectStore,
    root: &Path,
    prefix: &str,
    listing: Option<&super::NamespaceListing>,
) -> Result<Vec<String>, StorageError> {
    let path = root.clone().join("namespaces");
    let names: Vec<_> = if let Some(s3) = listing.and_then(super::NamespaceListing::s3) {
        let listing = s3_names(s3, &path, prefix);
        super::diagnostics::observe("LIST_DELIMITER", &path, false, listing)
            .await
            .map_err(|_| StorageError::StorageUnavailable)?
            .into_iter()
            .collect()
    } else {
        store
            .list_with_delimiter(Some(&path))
            .await
            .map_err(|_| StorageError::StorageUnavailable)?
            .common_prefixes
            .iter()
            .filter_map(Path::filename)
            .filter(|name| name.starts_with(prefix))
            .map(str::to_owned)
            .collect()
    };
    if names.len() > fyrr_core::limits::listing::MAX_NAMESPACES {
        return Err(StorageError::TooManyNamespaces);
    }
    Ok(names)
}

/// One page of an S3 listing. The client asks again for the rest of an object
/// whose body stalls, but not for a listing, so a page whose body timed out is
/// asked for once more. Behind a `RetryError` the client has already repeated it.
pub(super) async fn list_page(
    store: &dyn object_store::list::PaginatedListStore,
    prefix: &str,
    options: object_store::list::PaginatedListOptions,
) -> object_store::Result<object_store::list::PaginatedListResult> {
    use object_store::{RetryError, client::HttpError, client::HttpErrorKind};
    use std::error::Error;
    let page = store.list_paginated(Some(prefix), options.clone()).await;
    let stalled = page.as_ref().is_err_and(|error| {
        std::iter::successors(Some(error as &(dyn Error + 'static)), |&e| e.source())
            .take_while(|e| !e.is::<RetryError>())
            .filter_map(|e| e.downcast_ref::<HttpError>())
            .any(|e| e.kind() == HttpErrorKind::Timeout)
    });
    if !stalled {
        return page;
    }
    store.list_paginated(Some(prefix), options).await
}

/// Unlike list_with_delimiter, list_paginated does not append '/' after
/// the partial name. Keep the same sorting and deduplication across pages.
async fn s3_names(
    store: &dyn object_store::list::PaginatedListStore,
    path: &Path,
    prefix: &str,
) -> object_store::Result<std::collections::BTreeSet<String>> {
    let directory = format!("{path}/");
    let literal = format!("{directory}{prefix}");
    let mut names = std::collections::BTreeSet::new();
    let mut page_token = None;
    loop {
        let options = object_store::list::PaginatedListOptions {
            delimiter: Some("/".into()),
            page_token,
            ..Default::default()
        };
        let page = list_page(store, &literal, options).await?;
        for child in page.result.common_prefixes {
            if let Some(name) = child.as_ref().strip_prefix(&directory)
                && !name.is_empty()
                && !name.contains('/')
                && name.starts_with(prefix)
            {
                names.insert(name.to_owned());
                if names.len() > fyrr_core::limits::listing::MAX_NAMESPACES {
                    return Ok(names);
                }
            }
        }
        // A short page (even one with only loose objects) need not be last.
        page_token = page.page_token;
        if page_token.is_none() {
            return Ok(names);
        }
    }
}

/// One backend listing. Only the last page lets the writer reclaim cache
/// entries for names it has not seen, even when that page is full.
#[cfg(feature = "writer-support")]
#[derive(Debug)]
pub struct NamespacePage {
    pub names: Vec<String>,
    pub last: bool,
}

/// Immediate namespace candidates for idle maintenance. Each poll for a new
/// page uses the backend cursor, never a recursive listing or a name offset.
/// The caller checks the current head even if the directory has disappeared.
#[cfg(feature = "writer-support")]
pub fn sweep_namespace_pages(
    config: &Config,
) -> Result<futures::stream::BoxStream<'static, Result<NamespacePage, StorageError>>, StorageError>
{
    use super::{diagnostics, stores};
    use futures::{StreamExt, stream};
    use fyrr_core::config::{StorageBackend, is_namespace_name};
    use object_store::list::{PaginatedListOptions, PaginatedListStore};

    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store = stores::open_local(&root)?;
            Ok(stream::try_unfold(Some((store, None)), |state| async move {
                let Some((store, cursor)) = state else {
                    return Ok(None);
                };
                let path = store.root().clone().join("namespaces");
                let listing = store.namespace_page(cursor);
                #[cfg(feature = "test-store")]
                let listing = super::test_store::boundary::list_directory(&path, listing);
                let (names, next) = diagnostics::observe("LIST_DELIMITER", &path, true, listing)
                    .await
                    .map_err(|_| StorageError::StorageUnavailable)?;
                let page = NamespacePage {
                    names,
                    last: next.is_none(),
                };
                Ok(Some((page, next.map(|cursor| (store, Some(cursor))))))
            })
            .boxed())
        }
        Some(StorageBackend::S3 { .. }) => {
            let (store, root, _) = stores::s3_namespace_store(config)?;
            let path = deployment_root(&root).join("namespaces");
            // list_paginated takes a literal prefix, including the final slash.
            let prefix = format!("{path}/");
            let first = Some((store, path, prefix, None));
            Ok(stream::try_unfold(first, |state| async move {
                let Some((store, path, prefix, page_token)) = state else {
                    return Ok(None);
                };
                let options = PaginatedListOptions {
                    delimiter: Some("/".into()),
                    max_keys: Some(1000),
                    page_token,
                    ..Default::default()
                };
                let listing = store.list_paginated(Some(&prefix), options);
                let page = diagnostics::observe("LIST_DELIMITER", &path, false, listing)
                    .await
                    .map_err(|_| StorageError::StorageUnavailable)?;
                let names = page
                    .result
                    .common_prefixes
                    .iter()
                    .filter_map(|child| child.as_ref().strip_prefix(prefix.as_str()))
                    .filter(|name| is_namespace_name(name))
                    .map(str::to_owned)
                    .collect();
                // Even a page containing only loose objects can have a successor.
                let next = page
                    .page_token
                    .map(|token| (store, path, prefix, Some(token)));
                Ok(Some((
                    NamespacePage {
                        names,
                        last: next.is_none(),
                    },
                    next,
                )))
            })
            .boxed())
        }
        None => Err(StorageError::StorageConfigurationInvalid),
    }
}

/// The storage root above `namespaces/`: what the namespaces of a deployment
/// share, so every reader and writer of it finds the same keys.
pub fn deployment_root(namespace_root: &Path) -> Path {
    let parts: Vec<_> = namespace_root.parts().collect();
    Path::from_iter(parts[..parts.len().saturating_sub(2)].iter().cloned())
}

pub async fn optional_head(
    config: &Config,
) -> Result<Option<fyrr_core::publication::ServingHead>, StorageError> {
    let (store, root) = namespace_store(config)?;
    head_in(store.as_ref(), &root).await
}

/// [`optional_head`] read through [`unopened_store`].
pub async fn unopened_head(
    config: &Config,
) -> Result<Option<fyrr_core::publication::ServingHead>, StorageError> {
    let (store, root) = unopened_store(config)?;
    head_in(store.as_ref(), &root).await
}

/// The head under `root`; `None` when there is none.
pub async fn head_in(
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<fyrr_core::publication::ServingHead>, StorageError> {
    read_optional_contract(store, &root.clone().join("head.json")).await
}

/// [`read_contract`], with `None` when the store answers that there is no
/// object at `path`.
pub async fn read_optional_contract<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<Option<T>, StorageError> {
    match read_conditional_contract(store, path, None).await? {
        ContractRead::Found(held) => Ok(Some(held.value)),
        ContractRead::NotFound => Ok(None),
        ContractRead::NotModified => Err(StorageError::StorageUnavailable),
    }
}

/// Parses a stored contract. One written by an earlier fyrr is refused with
/// `NamespaceLayoutOld`: a major below the one this build writes (v0.1.x wrote
/// serving heads 3.0 and policies 2.2). Anything else invalid is `other`.
pub fn parse_stored<T: Contract>(bytes: &[u8], other: StorageError) -> Result<T, StorageError> {
    use fyrr_core::ContractError::UnsupportedMajor;
    parse_contract(bytes).map_err(|error| match error {
        UnsupportedMajor { found, .. } if found.major < T::VERSION.major => {
            StorageError::NamespaceLayoutOld
        }
        _ => other,
    })
}

/// A reader configured with a directory provider serves only an identity that
/// holds a published directory read; none is served before the first one.
pub fn directory_published(
    config: &Config,
    identity: &fyrr_core::identity::IdentityArtifact,
) -> bool {
    config.identity.directory.provider == fyrr_core::config::DirectoryProvider::None
        || identity.directory
}

#[cfg(feature = "writer-support")]
pub async fn read_manifest(
    store: &dyn ObjectStore,
    root: &Path,
    relative: &str,
) -> Result<fyrr_core::publication::ContentManifest, StorageError> {
    read_contract(store, &crate::object_path(root, relative)).await
}
/// An older publication of a walk that read `cut`. A manifest that is gone is
/// `PublicationInvalid`, unless the cut has moved since: a concurrent
/// maintenance deleted it, and the walk ends here (`None`).
#[cfg(feature = "writer-support")]
pub async fn read_older_manifest(
    store: &dyn ObjectStore,
    root: &Path,
    relative: &str,
    cut: Option<&String>,
) -> Result<Option<fyrr_core::publication::ContentManifest>, StorageError> {
    let bytes = match store.get(&crate::object_path(root, relative)).await {
        Ok(object) => object
            .bytes()
            .await
            .map_err(|_| StorageError::StorageUnavailable)?,
        Err(object_store::Error::NotFound { .. }) => {
            return if history_cut(store, root).await?.as_ref() == cut {
                Err(StorageError::PublicationInvalid)
            } else {
                Ok(None)
            };
        }
        Err(_) => return Err(StorageError::StorageUnavailable),
    };
    parse_stored(&bytes, StorageError::PublicationInvalid).map(Some)
}

/// The oldest publication the namespace keeps, once maintenance cut the
/// history there; a walk of the chain ends at it.
#[cfg(feature = "writer-support")]
pub async fn history_cut(
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<String>, StorageError> {
    let path = root
        .clone()
        .join(fyrr_core::publication::HISTORY_CUT_OBJECT);
    match store.get(&path).await {
        Ok(object) => {
            let bytes = object
                .bytes()
                .await
                .map_err(|_| StorageError::StorageUnavailable)?;
            parse_stored::<fyrr_core::publication::HistoryCut>(
                &bytes,
                StorageError::PublicationInvalid,
            )
            .map(|cut| Some(cut.publication_id))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(_) => Err(StorageError::StorageUnavailable),
    }
}
#[cfg(feature = "writer-support")]
pub fn manifest_chain(
    store: Arc<dyn ObjectStore>,
    root: Path,
    first: Option<String>,
) -> futures::stream::BoxStream<
    'static,
    Result<fyrr_core::publication::ContentManifest, StorageError>,
> {
    use futures::StreamExt;
    // The state: the next path, the sequence of the manifest before it, and
    // the cut, read when the walk starts.
    futures::stream::try_unfold((first, None, None), move |(path, newer_sequence, cut)| {
        let store = store.clone();
        let root = root.clone();
        async move {
            let Some(path) = path else {
                return Ok(None);
            };
            let cut = match cut {
                Some(cut) => cut,
                None => history_cut(store.as_ref(), &root).await?,
            };
            let manifest = if newer_sequence.is_some() {
                let Some(manifest) =
                    read_older_manifest(store.as_ref(), &root, &path, cut.as_ref()).await?
                else {
                    return Ok(None);
                };
                manifest
            } else {
                read_manifest(store.as_ref(), &root, &path).await?
            };
            // Every publication advances sequence. A backward walk must decrease,
            // so corrupt cycles terminate without retaining paths or capping history.
            if newer_sequence.is_some_and(|sequence| manifest.sequence >= sequence) {
                return Err(StorageError::PublicationInvalid);
            }
            let sequence = manifest.sequence;
            let previous = if cut.as_ref() == Some(&manifest.publication_id) {
                None
            } else {
                manifest
                    .previous_publication_id
                    .as_ref()
                    .map(|id| format!("publications/{id}.json"))
            };
            Ok(Some((manifest, (previous, Some(sequence), Some(cut)))))
        }
    })
    .boxed()
}

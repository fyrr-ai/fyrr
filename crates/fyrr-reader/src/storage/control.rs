//! Reads of fyrr's control objects: stored contracts, the serving head, the
//! namespace listing, and the content manifests of a publication history.

use super::StorageError;
#[cfg(feature = "writer-support")]
use super::head_cache::artifact;
use super::stores::{namespace_store, unopened_store};
use fyrr_core::config::Config;
use fyrr_core::{Contract, parse_contract};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
#[cfg(feature = "writer-support")]
use std::sync::Arc;

pub async fn read_contract<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<T, StorageError> {
    let bytes = store
        .get(path)
        .await
        .map_err(|_| StorageError::StorageUnavailable)?
        .bytes()
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    parse_stored(&bytes, StorageError::PublicationInvalid)
}

/// A stored object as one GET returned it: its body, and the e-tag of the
/// response that carried it. That e-tag, not a listing's, says whether storage
/// still holds the bytes the body was read from.
#[cfg(feature = "writer-support")]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Held<T> {
    pub value: T,
    pub e_tag: Option<String>,
}

#[cfg(feature = "writer-support")]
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
        let e_tag = result.meta.e_tag.clone();
        let bytes = result
            .bytes()
            .await
            .map_err(|_| StorageError::StorageUnavailable)?;
        Ok(Self {
            value: parse_stored(&bytes, StorageError::PublicationInvalid)?,
            e_tag,
        })
    }

    /// The object at `path` now, in one GET, at the moment a plain read would
    /// make it. With an e-tag, the GET asks for the object only if its e-tag is
    /// no longer this one (`If-None-Match`): `304` keeps this body, and an
    /// answer with the object replaces the body and the e-tag. Any other answer
    /// fails as a plain GET does. Without an e-tag, it is a plain GET. A store
    /// that ignores the condition answers with the object, read as a plain GET
    /// reads it. Never a HEAD, nor a time or version.
    pub async fn again(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
    ) -> Result<(), StorageError> {
        let Some(e_tag) = &self.e_tag else {
            *self = Self::read(store, path).await?;
            return Ok(());
        };
        if let Some(read) = Self::read_unless(store, path, e_tag).await? {
            *self = read;
        }
        Ok(())
    }

    /// The object at `path` in one GET, as [`read_contract`] reads it, unless its
    /// e-tag is still `e_tag` (`If-None-Match`): `None` for `304`. Any other
    /// failure fails as a plain GET does.
    pub async fn read_unless(
        store: &dyn ObjectStore,
        path: &Path,
        e_tag: &str,
    ) -> Result<Option<Self>, StorageError> {
        let options = object_store::GetOptions {
            if_none_match: Some(e_tag.to_owned()),
            ..Default::default()
        };
        match store.get_opts(path, options).await {
            Ok(result) => Ok(Some(Self::of(result).await?)),
            Err(object_store::Error::NotModified { .. }) => Ok(None),
            Err(_) => Err(StorageError::StorageUnavailable),
        }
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

/// The namespaces of the deployment stored under `root`, in name order, whose
/// names start with every one of `prefixes`: one delimited listing of
/// `namespaces/`, which an object store pages at 1,000 names per request. A name
/// is listed while any object exists under it, so a namespace whose deletion
/// has not finished is listed. More names than
/// [`MAX_NAMESPACES`](fyrr_core::limits::listing::MAX_NAMESPACES) fail.
// shortcut: `ObjectStore` has no start-after or page size for a delimited
// listing and matches a prefix by whole path segment, so the names are all
// read and filtered here. object_store 0.14's `PaginatedListStore` has both,
// but only S3, Azure and GCS implement it, not `LocalFileSystem`, and a store
// held as `dyn ObjectStore` does not reach it. Upgrade when both hold.
pub async fn list_namespaces(
    store: &dyn ObjectStore,
    root: &Path,
    prefixes: &[&str],
) -> Result<Vec<String>, StorageError> {
    let listing = store
        .list_with_delimiter(Some(&root.clone().join("namespaces")))
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    let names: Vec<String> = listing
        .common_prefixes
        .iter()
        .filter_map(Path::filename)
        .filter(|name| prefixes.iter().all(|prefix| name.starts_with(prefix)))
        .map(str::to_owned)
        .collect();
    if names.len() > fyrr_core::limits::listing::MAX_NAMESPACES {
        return Err(StorageError::TooManyNamespaces);
    }
    Ok(names)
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
    let bytes = match store.get(&root.clone().join("head.json")).await {
        Ok(result) => result
            .bytes()
            .await
            .map_err(|_| StorageError::StorageUnavailable)?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(StorageError::StorageUnavailable),
    };
    parse_stored(&bytes, StorageError::PublicationInvalid).map(Some)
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

/// `config` with the settings its namespace was created with in place of the
/// defaults the file supplies, or the file itself while the namespace does not
/// exist. `None` when the namespace has a reranker the file cannot reach.
#[cfg(feature = "writer-support")]
pub async fn with_namespace_settings(config: &Config) -> Result<Option<Config>, StorageError> {
    let (store, root) = namespace_store(config)?;
    let Some(head) = head_in(store.as_ref(), &root).await? else {
        return Ok(Some(config.clone()));
    };
    let policy: Arc<fyrr_core::publication::PolicyArtifact> = artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    Ok(config.with_settings(&policy.settings))
}

/// A reader configured with a directory provider serves only an identity that
/// holds a published directory read; none is served before the first one.
pub(crate) fn directory_published(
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
    read_contract(store, &Path::from(format!("{root}/{relative}"))).await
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
    let bytes = match store.get(&Path::from(format!("{root}/{relative}"))).await {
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

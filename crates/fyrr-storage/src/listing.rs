//! Stateless public namespace pages. Only the authenticated position travels
//! in the cursor. The caller and both prefix constraints are MAC inputs.
use super::{NamespaceListing, StorageError, diagnostics, stores::ListingBackend};
use StorageError::{StaleCursor, StorageUnavailable};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as BASE64};
use fyrr_core::{config::Config, http_api::NamespaceList};
use hmac::Mac;
use object_store::path::Path;
use serde::{Deserialize, Serialize};

const DOMAIN: &str = "namespace-list-v1";
const MAX_CURSOR: usize = 4096;

#[derive(Serialize, Deserialize)]
pub(super) struct DirectoryPosition {
    pub stamp: (u64, u64, i64, i64),
    #[cfg(not(target_os = "macos"))]
    pub offset: i64,
    #[cfg(target_os = "macos")]
    pub offset: (u64, usize),
}

#[derive(Serialize, Deserialize)]
pub(super) enum Position {
    Local(DirectoryPosition),
    S3(String),
}

pub(super) type Page = (Vec<String>, Option<Position>);

pub struct NamespacePageRequest<'a> {
    pub size: u16,
    pub cursor: Option<&'a str>,
    pub prefix: Option<&'a str>,
    /// None is the CLI. HTTP always supplies the authenticated key hash.
    pub key: Option<&'a str>,
    pub scope: Option<&'a str>,
}

impl std::fmt::Debug for NamespacePageRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamespacePageRequest")
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl NamespacePageRequest<'_> {
    fn mac(
        &self,
        config: &Config,
        payload: &str,
    ) -> Result<hmac::Hmac<sha2::Sha256>, StorageError> {
        // Like API key lookup, a listing can reach any reader in the deployment.
        let binding = serde_json::to_string(&(
            &config.storage.uri,
            self.key,
            self.scope,
            self.prefix,
            self.size,
            payload,
        ))
        .map_err(|_| StorageUnavailable)?;
        super::Hasher::new(config).mac("", DOMAIN, &binding)
    }

    fn resume(&self, config: &Config) -> Result<(i64, Option<Position>), StorageError> {
        let now = fyrr_core::clock::now().timestamp();
        let Some(cursor) = self.cursor else {
            return Ok((now + 900, None));
        };
        if cursor.len() > MAX_CURSOR {
            return Err(StaleCursor);
        }
        let (payload, tag) = cursor.split_once('.').ok_or(StaleCursor)?;
        self.mac(config, payload)?
            .verify_slice(&BASE64.decode(tag).map_err(|_| StaleCursor)?)
            .map_err(|_| StaleCursor)?;
        let (expires, position): (i64, Position) =
            serde_json::from_slice(&BASE64.decode(payload).map_err(|_| StaleCursor)?)
                .map_err(|_| StaleCursor)?;
        if now >= expires {
            return Err(StaleCursor);
        }
        Ok((expires, Some(position)))
    }

    fn encode(
        &self,
        config: &Config,
        expires: i64,
        position: Position,
    ) -> Result<String, StorageError> {
        let payload = BASE64
            .encode(serde_json::to_vec(&(expires, position)).map_err(|_| StorageUnavailable)?);
        let tag = self.mac(config, &payload)?.finalize().into_bytes();
        let cursor = format!("{payload}.{}", BASE64.encode(tag));
        if cursor.len() > MAX_CURSOR {
            return Err(StorageUnavailable);
        }
        Ok(cursor)
    }

    pub async fn read(
        &self,
        config: &Config,
        listing: &NamespaceListing,
        root: &Path,
        record: impl FnOnce(),
    ) -> Result<NamespaceList, StorageError> {
        let size = usize::from(self.size);
        if !(1..=1000).contains(&size) {
            return Err(StaleCursor);
        }
        let (expires, position) = self.resume(config)?;
        let prefix = self.prefix.unwrap_or_default();
        let scope = self.scope.unwrap_or_default();
        let Some(prefix) = super::common_namespace_prefix(&[prefix, scope]) else {
            return Ok(NamespaceList {
                namespaces: vec![],
                next_cursor: None,
            });
        };
        let path = root.clone().join("namespaces");
        let (namespaces, next) = match &listing.0 {
            ListingBackend::Local(local) => {
                let cursor = match position {
                    Some(Position::Local(p)) => Some(p),
                    None => None,
                    _ => return Err(StaleCursor),
                };
                record();
                let page = local.public_page(prefix.to_owned(), size, cursor);
                #[cfg(feature = "test-store")]
                let page = super::test_store::boundary::list_directory(&path, page);
                diagnostics::observe("LIST_DELIMITER", &path, true, page)
                    .await
                    .map_err(|_| StorageUnavailable)?
                    .ok_or(if self.cursor.is_some() {
                        StaleCursor
                    } else {
                        StorageUnavailable
                    })?
            }
            ListingBackend::S3(_) => {
                use object_store::list::PaginatedListOptions;
                let store = listing.s3().ok_or(StorageUnavailable)?;
                let token = match position {
                    Some(Position::S3(p)) => Some(p),
                    None => None,
                    _ => return Err(StaleCursor),
                };
                let directory = format!("{path}/");
                let literal = format!("{directory}{prefix}");
                let options = PaginatedListOptions {
                    // A key equal to the prefix cannot be a namespace. RustFS
                    // otherwise ends a one-slot listing at that loose object.
                    offset: (size == 1 && token.is_none()).then(|| literal.clone()),
                    delimiter: Some("/".into()),
                    max_keys: Some(size),
                    page_token: token.clone(),
                    ..Default::default()
                };
                record();
                let page = diagnostics::observe(
                    "LIST_DELIMITER",
                    &path,
                    false,
                    super::control::list_page(store, &literal, options),
                )
                .await
                .map_err(|_| StorageUnavailable)?;
                if page.result.common_prefixes.len() > size
                    || page
                        .page_token
                        .as_ref()
                        .is_some_and(|p| p.is_empty() || Some(p) == token.as_ref())
                {
                    return Err(StorageUnavailable);
                }
                let names = page
                    .result
                    .common_prefixes
                    .iter()
                    .filter_map(|p| p.as_ref().strip_prefix(&directory))
                    .filter(|name| {
                        name.starts_with(prefix) && fyrr_core::config::is_namespace_name(name)
                    })
                    .map(str::to_owned)
                    .collect();
                (names, page.page_token.map(Position::S3))
            }
        };
        let next_cursor = next.map(|p| self.encode(config, expires, p)).transpose()?;
        Ok(NamespaceList {
            namespaces,
            next_cursor,
        })
    }
}

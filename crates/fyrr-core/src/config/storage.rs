//! The storage backend that `storage.uri` names.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, PathBuf};

use super::{Config, Environment, Issue, StorageConfig, is_s3_uri};

/// Where a namespace lives, parsed from `storage.uri`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageBackend<'a> {
    /// `s3://bucket[/prefix]`: S3 or an S3-compatible service.
    S3 { bucket: &'a str, prefix: &'a str },
    /// `file:///absolute/path`: a directory on this host, for single-host use.
    Local { root: PathBuf },
}

impl StorageConfig {
    /// The backend this URI names; `None` for a URI `config check` refuses.
    pub fn backend(&self) -> Option<StorageBackend<'_>> {
        if let Some(rest) = self.uri.strip_prefix("s3://") {
            if !is_s3_uri(&self.uri) {
                return None;
            }
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            return Some(StorageBackend::S3 { bucket, prefix });
        }
        local_root(&self.uri).map(|root| StorageBackend::Local { root })
    }
}

/// Only the canonical spelling of an absolute path below `/` is accepted: no
/// host, query, fragment, `.`/`..` or empty segment, and reserved characters
/// percent-encoded, so the URI names exactly one directory.
fn local_root(uri: &str) -> Option<PathBuf> {
    let url = url::Url::parse(uri).ok()?;
    if url.scheme() != "file"
        || url.as_str() != uri
        || url.host().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let segments: Vec<&str> = url.path_segments()?.collect();
    // A trailing slash names the same directory.
    let segments = segments.strip_suffix(&[""]).unwrap_or(&segments);
    let root = url.to_file_path().ok()?;
    let canonical = url::Url::from_file_path(&root).ok()?;
    if canonical.as_str().trim_end_matches('/') != uri.trim_end_matches('/')
        || root.as_os_str().as_encoded_bytes().contains(&0)
    {
        return None;
    }
    let mut normal = 0;
    for component in root.components() {
        match component {
            Component::RootDir => {}
            Component::Normal(_) => normal += 1,
            _ => return None,
        }
    }
    (normal > 0 && normal == segments.len() && segments.iter().all(|s| !s.is_empty()))
        .then_some(root)
}

/// The URI names a backend, and for a `file://` URI, `[storage]` holds only
/// `uri`: every other key configures S3 access.
pub(super) fn validate(config: &Config, raw: &toml::Table, error: &mut impl FnMut(&str, String)) {
    if config.storage.backend().is_none() {
        error(
            "storage.uri",
            "must be s3://bucket[/prefix] (a lowercase bucket name; a prefix without `.`, `..` or \
             empty segments, of ASCII letters, digits, spaces and !$&'()+,-.:;=@_) or a canonical \
             absolute file URI such as file:///var/lib/fyrr (no host, query, `.`, `..` or empty \
             segments; percent-encode spaces)"
                .into(),
        );
    }
    if !config.storage.uri.starts_with("file:") {
        return;
    }
    for key in raw
        .get("storage")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(|table| table.keys())
        .filter(|key| *key != "uri")
    {
        error(
            &format!("storage.{key}"),
            "applies only to s3:// storage; a file:// URI takes no other storage keys".into(),
        );
    }
}

/// Object-store options for Lance, with secrets resolved. `Debug` redacts every
/// value.
#[derive(Clone, PartialEq, Eq)]
pub struct StorageOptions(BTreeMap<String, String>);

impl StorageOptions {
    pub fn into_map(self) -> BTreeMap<String, String> {
        self.0
    }
}

impl fmt::Debug for StorageOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|key| (key, "<redacted>")))
            .finish()
    }
}

impl StorageConfig {
    /// Builds the object-store options (object_store `AmazonS3ConfigKey`
    /// names) Lance needs to reach this storage.
    /// A local directory needs none.
    pub fn object_store_options(&self, env: &dyn Environment) -> Result<StorageOptions, Issue> {
        let mut options = BTreeMap::new();
        if matches!(self.backend(), Some(StorageBackend::Local { .. })) {
            return Ok(StorageOptions(options));
        }
        options.insert("aws_region".to_owned(), self.region.clone());
        if let Some(endpoint) = &self.endpoint {
            options.insert("aws_endpoint".to_owned(), endpoint.clone());
        }
        options.insert("allow_http".to_owned(), self.allow_http.to_string());
        options.insert(
            "aws_virtual_hosted_style_request".to_owned(),
            self.virtual_hosted_style.to_string(),
        );
        if let Some(key) = &self.kms_key_id {
            options.insert(
                "aws_server_side_encryption".to_owned(),
                "aws:kms".to_owned(),
            );
            options.insert("aws_sse_kms_key_id".to_owned(), key.clone());
        }
        for (key, secret) in [
            ("aws_access_key_id", &self.access_key_id),
            ("aws_secret_access_key", &self.secret_access_key),
            ("aws_session_token", &self.session_token),
        ] {
            if let Some(secret) = secret {
                options.insert(key.to_owned(), secret.resolve(env)?.0);
            }
        }
        Ok(StorageOptions(options))
    }

    /// [`Self::object_store_options`] for a store that only the reader uses: a
    /// response that delivers nothing for 5 s ends, and the client asks for the
    /// missing bytes. A store that writes never gets it, as the time also runs
    /// while a request is sent and would cut off a slow upload. The value of an
    /// operator's `AWS_READ_TIMEOUT`, which the clients read themselves, stays.
    pub fn reader_options(&self, env: &dyn Environment) -> Result<StorageOptions, Issue> {
        let mut options = self.object_store_options(env)?;
        if matches!(self.backend(), Some(StorageBackend::S3 { .. }))
            && env.var("AWS_READ_TIMEOUT").is_none()
        {
            (options.0).insert("aws_read_timeout".to_owned(), "5s".to_owned());
        }
        Ok(options)
    }
}

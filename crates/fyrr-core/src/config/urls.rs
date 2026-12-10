//! The rules for the URLs an operator pins: embedding endpoints and
//! secure service URLs.

/// An HTTP or HTTPS service endpoint with a host, without credentials,
/// a query or a fragment.
pub(super) fn http_endpoint(endpoint: &str) -> Option<url::Url> {
    let url = url::Url::parse(endpoint).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

/// The URL of `path` below an embedding endpoint: the endpoint is parsed
/// first, so that its host is the one it names, and `path` is joined to its
/// path.
pub fn embedding_url(endpoint: &str, path: &str) -> Option<url::Url> {
    let mut url = http_endpoint(endpoint)?;
    let joined = format!("{}/{path}", url.path().trim_end_matches('/'));
    url.set_path(&joined);
    Some(url)
}

pub fn secure_url(value: &str) -> Option<url::Url> {
    let url = url::Url::parse(value).ok()?;
    let loopback = match url.host()? {
        url::Host::Ipv4(ip) => ip.is_loopback(),
        url::Host::Ipv6(ip) => ip.is_loopback(),
        url::Host::Domain(_) => false,
    };
    (url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || (url.scheme() == "http" && loopback)))
        .then_some(url)
}

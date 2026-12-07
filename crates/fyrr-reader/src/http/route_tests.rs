use super::*;
use ApiKeyRole::{Admin, List, Read};

fn request(method: Method, path: &str) -> Request {
    Request::builder()
        .method(method)
        .uri(path)
        .body(axum::body::Body::empty())
        .unwrap()
}

/// A route's label, the roles a key needs one of, the roles it needs as well,
/// whether the caller acts as a principal, and the namespace of its path.
type Needed<'a> = (
    &'a str,
    &'a [ApiKeyRole],
    &'a [ApiKeyRole],
    bool,
    Option<&'a str>,
);

/// Each JSON route by method and path: its label, the roles a key needs one of,
/// the roles it needs as well, whether the caller acts as a principal, and the
/// namespace the path names. Any other path or method is no JSON route.
#[test]
fn every_json_route_and_what_it_needs() {
    let ns = Some("acme");
    let cases: &[(Method, &str, Option<Needed<'_>>)] = &[
        (
            Method::GET,
            "/v1/namespaces",
            Some(("list", &[Admin, List], &[], false, None)),
        ),
        (
            Method::HEAD,
            "/v1/namespaces",
            Some(("list", &[Admin, List], &[], false, None)),
        ),
        (Method::POST, "/v1/namespaces", None),
        (
            Method::GET,
            "/v1/namespaces/acme",
            Some(("report", &[Admin, List], &[], false, ns)),
        ),
        (
            Method::HEAD,
            "/v1/namespaces/acme",
            Some(("report", &[Admin, List], &[], false, ns)),
        ),
        (Method::GET, "/v1/namespaces/acme/query", None),
        (
            Method::POST,
            "/v1/namespaces/acme/query",
            Some(("search", &[Read], &[], true, ns)),
        ),
        (
            Method::POST,
            "/v1/namespaces/acme/fetch",
            Some(("fetch", &[Read], &[], true, ns)),
        ),
        (
            Method::POST,
            "/v1/namespaces/acme/aggregate",
            Some(("aggregate", &[Read], &[], true, ns)),
        ),
        (
            Method::POST,
            "/v1/namespaces/acme/prewarm",
            Some(("prewarm", &[Read], &[], true, ns)),
        ),
        (
            Method::POST,
            "/v1/namespaces/acme/recall",
            Some(("recall", &[Admin], &[Read], true, ns)),
        ),
        (Method::POST, "/v1/namespaces/acme/search", None),
        (Method::POST, "/v1/namespaces/acme/query/x", None),
        (Method::PUT, "/v1/namespaces/acme/query", None),
        (Method::DELETE, "/v1/namespaces/acme", None),
        (Method::POST, "/mcp", None),
        (Method::GET, "/readyz", None),
    ];
    for (method, path, want) in cases {
        let got = JsonRoute::of(&request(method.clone(), path)).map(|(route, namespace)| {
            (
                route.label(),
                route.roles(),
                route.also(),
                route.principal(),
                namespace,
            )
        });
        let got = got
            .as_ref()
            .map(|(label, roles, also, principal, namespace)| {
                (*label, *roles, *also, *principal, namespace.as_deref())
            });
        assert_eq!(got, *want, "{method} {path}");
    }
}

/// The metrics label of every route: a JSON route's own, fixed words for the
/// others, never the namespace.
#[test]
fn every_route_has_a_fixed_label() {
    for (method, path, label) in [
        (Method::POST, "/mcp", "mcp"),
        (Method::GET, "/readyz", "readyz"),
        (Method::POST, "/admin/refresh", "refresh"),
        (
            Method::GET,
            "/.well-known/oauth-protected-resource",
            "metadata",
        ),
        (Method::POST, "/v1/namespaces/acme/query", "search"),
        (Method::GET, "/v1/namespaces/acme", "report"),
        (Method::POST, "/v1/namespaces/acme/other", "other"),
    ] {
        assert_eq!(route_label(&request(method, path)), label, "{path}");
    }
}

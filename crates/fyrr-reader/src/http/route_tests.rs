use super::*;
use ApiKeyRole::{Admin, List, Read};
use fyrr_core::config::McpFormat;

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

/// What each JSON route and an MCP tool call answer a body with: the call, or
/// the code it is refused with, and whether it asks for a strong read. A
/// failure shows the whole table (#1082).
#[test]
fn the_body_of_a_call_is_read_once_and_a_repeated_member_is_refused() {
    use std::fmt::Write as _;
    const OK: &str = "ok";
    const STRONG: &str = "ok strong";
    const REFUSED: &str = "invalid_argument";
    let mcp = |arguments: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"search","arguments":{arguments}}}}}"#
        )
    };
    let cases: Vec<(&str, String, &str)> = vec![
        ("query", r#"{"query":"a"}"#.to_owned(), OK),
        (
            "query",
            r#"{"query":"a","limit":10,"group_documents":false}"#.to_owned(),
            OK,
        ),
        (
            "query",
            r#"{"sub_queries":[{"query":"a","limit":1}]}"#.to_owned(),
            OK,
        ),
        ("query", r#"{"query":"a","unknown":1}"#.to_owned(), REFUSED),
        ("query", r#"{"query":"a","search":{}}"#.to_owned(), REFUSED),
        ("query", r#"{"query":1}"#.to_owned(), REFUSED),
        (
            "query",
            r#"{"query":"a","limit":null,"fields":null}"#.to_owned(),
            OK,
        ),
        (
            "query",
            r#"{"query":"a","consistency":null}"#.to_owned(),
            OK,
        ),
        (
            "query",
            r#"{"query":"a","consistency":"cached"}"#.to_owned(),
            OK,
        ),
        (
            "query",
            r#"{"query":"a","consistency":"strong"}"#.to_owned(),
            STRONG,
        ),
        (
            "query",
            r#"{"query":"a","consistency":"Strong"}"#.to_owned(),
            REFUSED,
        ),
        (
            "query",
            r#"{"query":"a","limit":4294967296}"#.to_owned(),
            REFUSED,
        ),
        ("query", r#"{"query":"a","limit":-1}"#.to_owned(), REFUSED),
        ("query", r#"{"query":"a","limit":1e1}"#.to_owned(), REFUSED),
        ("query", r#"{"query":"a","limit":10.0}"#.to_owned(), REFUSED),
        (
            "query",
            r#"{"query":"a","query_fuzziness":1.5}"#.to_owned(),
            REFUSED,
        ),
        ("query", "null".to_owned(), REFUSED),
        ("query", "[]".to_owned(), REFUSED),
        ("query", r#"[["a"]]"#.to_owned(), REFUSED),
        ("query", r#""a""#.to_owned(), REFUSED),
        ("query", "".to_owned(), REFUSED),
        ("query", "{".to_owned(), REFUSED),
        (
            "query",
            r#"{"query":"a","caps":[["author",1]]}"#.to_owned(),
            REFUSED,
        ),
        ("query", r#"{"query":"a","query":"b"}"#.to_owned(), REFUSED),
        (
            "query",
            r#"{"query":"a","limit":1,"limit":1000}"#.to_owned(),
            REFUSED,
        ),
        (
            "query",
            r#"{"query":"a","consistency":"cached","consistency":"strong"}"#.to_owned(),
            REFUSED,
        ),
        (
            "query",
            r#"{"query":"a","fields":{"include":["t"],"include":["u"]}}"#.to_owned(),
            REFUSED,
        ),
        (
            "query",
            r#"{"query":"a","filter":{"field":"f","field":"g","op":"eq","value":1}}"#.to_owned(),
            REFUSED,
        ),
        (
            "query",
            r#"{"sub_queries":[{"query":"a","limit":1,"limit":2}]}"#.to_owned(),
            REFUSED,
        ),
        ("fetch", r#"{"source_id":"s","root_id":"r"}"#.to_owned(), OK),
        (
            "fetch",
            r#"{"source_id":"s","root_id":"r","consistency":"strong"}"#.to_owned(),
            STRONG,
        ),
        ("fetch", r#"{"cursor":1}"#.to_owned(), REFUSED),
        (
            "fetch",
            r#"{"source_id":"s","root_id":"r","unknown":1}"#.to_owned(),
            REFUSED,
        ),
        (
            "fetch",
            r#"{"documents":[["s","r",null]]}"#.to_owned(),
            REFUSED,
        ),
        (
            "fetch",
            r#"{"source_id":"s","root_id":"r","root_id":"r"}"#.to_owned(),
            REFUSED,
        ),
        (
            "aggregate",
            r#"{"aggregations":[{"op":"count"}]}"#.to_owned(),
            OK,
        ),
        (
            "aggregate",
            r#"{"aggregations":[{"op":"count"}],"consistency":"strong"}"#.to_owned(),
            STRONG,
        ),
        (
            "aggregate",
            r#"{"aggregations":[{"op":"count"}],"unknown":1}"#.to_owned(),
            REFUSED,
        ),
        (
            "aggregate",
            r#"{"aggregations":[["count",null]]}"#.to_owned(),
            REFUSED,
        ),
        (
            "aggregate",
            r#"{"aggregations":[{"op":"count","op":"count"}]}"#.to_owned(),
            REFUSED,
        ),
        ("recall", r#"{"count":1}"#.to_owned(), OK),
        (
            "recall",
            r#"{"count":1,"consistency":"strong"}"#.to_owned(),
            STRONG,
        ),
        ("recall", r#"{"count":0}"#.to_owned(), REFUSED),
        ("recall", "[1,null,null]".to_owned(), REFUSED),
        ("recall", r#"{"count":1,"count":2}"#.to_owned(), REFUSED),
        ("mcp", mcp(r#"{"query":"a"}"#), OK),
        (
            "mcp",
            mcp(r#"{"query":"a","consistency":"strong"}"#),
            REFUSED,
        ),
        (
            "mcp",
            mcp(r#"{"query":"a","limit":1,"limit":1000}"#),
            REFUSED,
        ),
        (
            "mcp",
            mcp(r#"{"query":"a","filter":{"field":"f","field":"g","op":"eq","value":1}}"#),
            REFUSED,
        ),
        // `serde_json::Value` reads a member of this name as the text of a
        // JSON value, repeated members included.
        (
            "query",
            r#"{"$serde_json::private::RawValue":"{\"query\":\"a\"}"}"#.to_owned(),
            REFUSED,
        ),
        (
            "query",
            r#"{"query":"a","filter":{"field":"f","op":"eq","value":{"$serde_json::private::RawValue":"1"}}}"#.to_owned(),
            REFUSED,
        ),
        (
            "mcp",
            mcp(r#"{"query":"a","limit":{"$serde_json::private::RawValue":"1"}}"#),
            REFUSED,
        ),
        (
            "mcp",
            mcp(
                r#"{"query":"a","filter":{"$serde_json::private::RawValue":"{\"field\":\"f\",\"field\":\"g\",\"op\":\"eq\",\"value\":1}"}}"#,
            ),
            REFUSED,
        ),
        // rmcp reads a `tools/call` whose params name a member twice as a
        // request of another method, or as no message.
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","name":"fetch","arguments":{"query":"a"}}}"#.to_owned(),
            REFUSED,
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"a"},"arguments":{"query":"b"}}}"#.to_owned(),
            REFUSED,
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"a"},"_meta":{},"_meta":{}}}"#.to_owned(),
            REFUSED,
        ),
        // A member of the JSON-RPC message itself named twice, known or not,
        // makes the message invalid; a message with a result or an error, or
        // an id that is no string or integer, makes no call, whatever its
        // params repeat.
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"id":2,"method":"tools/call","params":{"name":"search","arguments":{"query":"a"}}}"#.to_owned(),
            "invalid",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"a"}},"x":1,"x":2}"#.to_owned(),
            "invalid",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","name":"fetch"},"result":{}}"#.to_owned(),
            "no call",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","name":"fetch"},"error":{"code":1,"message":"m"}}"#.to_owned(),
            "no call",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":{"$serde_json::private::RawValue":"7"},"method":"tools/call","params":{"name":"search","name":"fetch"}}"#.to_owned(),
            "no call",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":7.0,"method":"tools/call","params":{"name":"search","name":"fetch"}}"#.to_owned(),
            "no call",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":true,"method":"tools/call","params":{"name":"search","name":"fetch"}}"#.to_owned(),
            "no call",
        ),
        (
            "mcp",
            r#"{"jsonrpc":"2.0","id":[7],"method":"tools/call","params":{"name":"search","name":"fetch"}}"#.to_owned(),
            "no call",
        ),
    ];
    let mut table = String::new();
    let mut wrong = Vec::new();
    for (route, body, want) in &cases {
        let (mut parts, ()) = axum::http::Request::new(()).into_parts();
        let mut invalid = false;
        let parsed = match *route {
            "query" => JsonRoute::Search.call(body.as_bytes(), &mut parts),
            "fetch" => JsonRoute::Fetch.call(body.as_bytes(), &mut parts),
            "aggregate" => JsonRoute::Aggregate.call(body.as_bytes(), &mut parts),
            "recall" => JsonRoute::Recall.call(body.as_bytes(), &mut parts),
            _ => {
                let read = mcp_call(body.as_bytes(), McpFormat::Structured);
                invalid = read.invalid;
                read.parsed
            }
        };
        let got = match parsed {
            _ if invalid => "invalid",
            None => "no call",
            Some(Ok(_)) if parts.extensions.get::<StrongRead>().is_some() => STRONG,
            Some(Ok(_)) => OK,
            Some(Err(_)) => InvalidArgument.as_str(),
        };
        writeln!(table, "| {route} | `{body}` | {got} |").unwrap();
        if got != *want {
            wrong.push(format!("{route} {body}: {got}, not {want}"));
        }
    }
    assert!(wrong.is_empty(), "{table}{wrong:#?}");
}

/// `mcp_call` parses the bytes of a tool call once (#1082). Only a body that
/// tree refuses, for a repeated or reserved member or JSON it cannot read, is
/// parsed again: for the members of the message itself, and as main reads
/// it, for what comes before authentication. This counts the parses before
/// authentication: after it, the boundary forwards the bytes and rmcp parses
/// them once more.
#[test]
fn mcp_call_parses_a_tool_call_body_once() {
    let call = |arguments: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{{"name":"search","arguments":{arguments}}}}}"#
        )
    };
    for (body, parses, served) in [
        (
            call(r#"{"query":"a","limit":10,"projects":["ENG"]}"#),
            1,
            true,
        ),
        (call(r#"{"query":"a","limit":1,"limit":2}"#), 3, false),
        (
            r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"search","arguments":{"query":"a"},"_meta":{},"_meta":{}}}"#.to_owned(),
            3,
            false,
        ),
    ] {
        let before = PARSES.with(std::cell::Cell::get);
        let McpRead {
            message, parsed, ..
        } = mcp_call(body.as_bytes(), McpFormat::Structured);
        assert_eq!(PARSES.with(std::cell::Cell::get) - before, parses, "{body}");
        assert_eq!(message.is_some() && matches!(parsed, Some(Ok(_))), served, "{body}: {parsed:?}");
    }
}

/// Before authentication a body refused for a repeated member is read as on
/// main: its call asks for main's deadline, whatever rmcp makes of it
/// (#1082).
#[tokio::test(start_paused = true)]
async fn a_refused_body_asks_for_main_s_deadline() {
    use rmcp::model::{ClientJsonRpcMessage, ClientRequest};
    // The deadline main reads from a body.
    let main = |body: &str| {
        let message = serde_json::from_slice::<ClientJsonRpcMessage>(body.as_bytes()).ok();
        let parsed = match &message {
            Some(ClientJsonRpcMessage::Request(rpc)) => match &rpc.request {
                ClientRequest::CallToolRequest(call) => Some(crate::serve::ToolCall::parse(
                    &call.params.name,
                    serde_json::Value::Object(call.params.arguments.clone().unwrap_or_default()),
                )),
                _ => None,
            },
            _ => None,
        };
        parsed
            .as_ref()
            .and_then(|parsed| parsed.as_ref().ok())
            .map_or(
                fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS,
                crate::serve::ToolCall::deadline_ms,
            )
    };
    let call = |params: &str| {
        format!(r#"{{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{params}}}"#)
    };
    let bodies = [
        call(r#"{"name":"search","arguments":{"query":"a","deadline_ms":1}}"#),
        call(r#"{"name":"search","arguments":{"query":"a","limit":1,"limit":2,"deadline_ms":1}}"#),
        call(r#"{"name":"search","arguments":{"query":"a","deadline_ms":5000,"deadline_ms":1}}"#),
        call(r#"{"name":"fetch","name":"search","arguments":{"query":"a","deadline_ms":1}}"#),
        call(r#"{"name":"search","arguments":{"query":"b"},"arguments":{"query":"a","deadline_ms":1}}"#),
        call(r#"{"name":"search","arguments":{"query":"a","deadline_ms":1},"_meta":{},"_meta":{}}"#),
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"search","arguments":{"query":"a","deadline_ms":1}},"x":1,"x":2}"#.to_owned(),
    ];
    let mut wrong = Vec::new();
    for body in &bodies {
        let arrived = tokio::time::Instant::now();
        let mut request = axum::http::Request::new(axum::body::Body::from(body.clone()));
        request.extensions_mut().insert(arrived);
        let got = match read_call(
            request,
            None,
            McpFormat::Structured,
            &mut ToolMetric::new("mcp"),
        )
        .await
        {
            Ok(call) => (call.deadline - arrived).as_millis(),
            Err(response) => panic!("{body}: {}", response.status()),
        };
        if got != u128::from(main(body)) {
            wrong.push(format!("{body}: {got} ms, main {} ms", main(body)));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // Main reads the call of a repeated argument, and none of a repeated
    // `name`.
    assert_eq!(main(&bodies[2]), 1);
    assert_eq!(
        main(&bodies[3]),
        fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS
    );
}

/// A tool call refused for a member its params repeat is handed to rmcp
/// under its own id, of the same type and value (#1082).
#[test]
fn a_refused_call_is_forwarded_under_its_id() {
    for (id, want) in [
        (r#""7""#, serde_json::json!("7")),
        ("7", serde_json::json!(7)),
        (
            "-9007199254740993",
            serde_json::json!(-9_007_199_254_740_993_i64),
        ),
        (r#""\u0037""#, serde_json::json!("7")),
    ] {
        let body = format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{{"name":"search","name":"fetch"}}}}"#
        );
        let forwarded = mcp_call(body.as_bytes(), McpFormat::Structured)
            .forward
            .expect("the call is forwarded");
        let forwarded: serde_json::Value = serde_json::from_slice(&forwarded).unwrap();
        assert_eq!(forwarded["id"], want, "{body}");
        assert_eq!(forwarded["method"], "tools/call", "{body}");
    }
}

/// A message that names one of its own members twice is answered as no valid
/// request only after authentication; before it, the boundary reads it as
/// main did, as rmcp parses it: a cancellation so named takes a control slot
/// and its limits as any other (#1082).
#[test]
fn a_message_that_repeats_its_own_member_is_read_as_before_until_authenticated() {
    use rmcp::model::ClientJsonRpcMessage;
    let body = r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1},"x":1,"x":2}"#;
    let read = mcp_call(body.as_bytes(), McpFormat::Structured);
    assert!(read.invalid, "{body}");
    assert!(cancellation_of(&read.message).is_some(), "{body}");
    let main = serde_json::from_slice::<ClientJsonRpcMessage>(body.as_bytes()).ok();
    assert_eq!(
        serde_json::to_value(&read.message).unwrap(),
        serde_json::to_value(&main).unwrap(),
        "{body}"
    );
    // The deadline a call asks for is read before authentication as on main.
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"a","deadline_ms":1}},"x":1,"x":2}"#;
    let read = mcp_call(body.as_bytes(), McpFormat::Structured);
    assert!(read.invalid, "{body}");
    let deadline = read
        .parsed
        .as_ref()
        .and_then(|parsed| parsed.as_ref().ok())
        .map(crate::serve::ToolCall::deadline_ms);
    assert_eq!(deadline, Some(1), "{body}");
}

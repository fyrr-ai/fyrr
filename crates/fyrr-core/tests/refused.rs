//! A refused argument names the member that failed, as a path in the published
//! schema, and never a value or a member name of the request that the schema
//! lacks (#1085).

use crate::common;

use fyrr_core::http_api::{AggregateRequest, FetchRequest, QueryRequest, RecallRequest};
use fyrr_core::mcp::{
    AggregateInput, FetchInput, ListFiltersInput, Refused, SearchInput, decode, decode_bytes,
    tools_list,
};
use serde_json::{Value, json};

/// Planted in the keys and strings of a request.
const MARKER: &str = "QXZJWKVY";

/// How the reader refuses `arguments` of the tool or JSON route `name`; `None`
/// when it accepts them. A JSON route reads its body as bytes.
fn refusal(name: &str, arguments: &Value) -> Option<Refused> {
    let text = serde_json::to_vec(arguments).unwrap();
    let refused = match name {
        "search" => decode::<SearchInput>(arguments.clone())
            .and_then(|input| QueryRequest::from(input).validate()),
        "fetch" => decode::<FetchInput>(arguments.clone()).and_then(|input| input.validate()),
        "list_filters" => {
            decode::<ListFiltersInput>(arguments.clone()).and_then(|input| input.validate())
        }
        "aggregate" => {
            decode::<AggregateInput>(arguments.clone()).and_then(|input| input.validate())
        }
        "query" => decode_bytes::<QueryRequest>(&text).and_then(|request| request.validate()),
        "fetch body" => {
            decode_bytes::<FetchRequest>(&text).and_then(|request| request.fetch.validate())
        }
        "aggregate body" => {
            decode_bytes::<AggregateRequest>(&text).and_then(|request| request.aggregate.validate())
        }
        "recall body" => {
            decode_bytes::<RecallRequest>(&text).and_then(|request| request.recall.validate())
        }
        other => panic!("{other}: no reading of its arguments"),
    };
    refused.err()
}

/// The published schema of `name` and the document its `$ref`s point into.
fn published(name: &str) -> (Value, Value) {
    let body = |schema: &str| {
        let openapi = common::read_json("schemas/openapi.json");
        (openapi["components"]["schemas"][schema].clone(), openapi)
    };
    match name {
        "query" => body("QueryRequest"),
        "fetch body" => body("FetchRequest"),
        "aggregate body" => body("AggregateRequest"),
        "recall body" => body("RecallRequest"),
        tool => {
            let schema = tools_list()["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|each| each["name"] == tool)
                .unwrap_or_else(|| panic!("tool {tool}"))["inputSchema"]
                .clone();
            (schema.clone(), schema)
        }
    }
}

/// `schema`, the target of its `$ref` and its branches, at any depth.
fn alternatives<'a>(schema: &'a Value, root: &'a Value, depth: u8) -> Vec<&'a Value> {
    let mut all = vec![schema];
    if depth > 16 {
        return all;
    }
    if let Some(target) = schema["$ref"]
        .as_str()
        .and_then(|reference| root.pointer(reference.strip_prefix('#')?))
    {
        all.extend(alternatives(target, root, depth + 1));
    }
    for key in ["allOf", "anyOf", "oneOf"] {
        for branch in schema[key].as_array().into_iter().flatten() {
            all.extend(alternatives(branch, root, depth + 1));
        }
    }
    all
}

/// Whether the path `member`, such as `caps[1].max`, leads to a member that
/// `schema` declares.
fn declared(member: &str, schema: &Value, root: &Value) -> bool {
    let mut here = vec![schema];
    for part in member.split('.') {
        let (name, indexes) = part.split_once('[').unwrap_or((part, ""));
        let next: Vec<&Value> = here
            .iter()
            .flat_map(|schema| alternatives(schema, root, 0))
            .filter_map(|schema| schema["properties"].get(name))
            .collect();
        if next.is_empty() {
            return false;
        }
        here = next;
        for _ in indexes.split('[').filter(|index| !index.is_empty()) {
            here = here
                .iter()
                .flat_map(|schema| alternatives(schema, root, 0))
                .filter_map(|schema| schema.get("items"))
                .collect();
            if here.is_empty() {
                return false;
            }
        }
    }
    true
}

/// The member each refusal names, by `validate()` and by serde, for the tools
/// and the JSON routes, including inside the parts a body flattens.
#[test]
fn a_refused_argument_names_the_member_that_failed() {
    let deep = |limit: Value| json!({"sub_queries": [{"query": "a", "limit": 5}, {"query": "b", "limit": limit}]});
    let cases: Vec<(&str, Value, Option<&str>)> = vec![
        // validate()
        ("search", json!({"query": "a", "limit": 0}), Some("limit")),
        ("search", json!({"query": "a", "offset": 3}), Some("offset")),
        ("search", json!({"query": " "}), Some("query")),
        ("search", json!({"queries": ["a"]}), Some("queries")),
        ("search", json!({"queries": ["a", " "]}), Some("queries[1]")),
        (
            "search",
            json!({"query": "a", "queries": ["a", "b"]}),
            Some("queries"),
        ),
        (
            "search",
            json!({"order": "updated_at", "exact": true}),
            Some("exact"),
        ),
        (
            "search",
            json!({"query": "a", "updated_after": "2026-01-02T00:00:00Z", "updated_before": "2026-01-01T00:00:00Z"}),
            Some("updated_before"),
        ),
        (
            "search",
            json!({"query": "a", "attributes": [{"key": "a", "values": ["x"]}, {"key": "A", "values": ["x"]}]}),
            Some("attributes[1].key"),
        ),
        (
            "search",
            json!({"query": "a", "vectors": [[1.0]], "vector_attribute": "v", "vector": [1.0]}),
            Some("vectors"),
        ),
        (
            "search",
            json!({"query": "a", "deadline_ms": 0}),
            Some("deadline_ms"),
        ),
        (
            "query",
            json!({"query": "a", "caps": [{"attribute": "a", "max": 1}, {"attribute": "b", "max": 0}]}),
            Some("caps[1].max"),
        ),
        (
            "query",
            json!({"query": "a", "caps": [{"attribute": "a", "max": 1}, {"attribute": "a", "max": 1}]}),
            Some("caps[1].attribute"),
        ),
        (
            "query",
            json!({"query": "a", "retrieval": "lexical", "fusion": {"method": "rrf"}}),
            Some("fusion"),
        ),
        (
            "query",
            json!({"vector": [1.0], "fusion": {"method": "rrf"}}),
            Some("fusion"),
        ),
        (
            "query",
            json!({"query": "a", "fusion": {"method": "rrf", "weights": [1.0]}}),
            Some("fusion.weights"),
        ),
        (
            "query",
            json!({"query": "a", "fusion": {"method": "l2", "rank_constant": 60}}),
            Some("fusion.rank_constant"),
        ),
        (
            "query",
            json!({"query": "a", "fusion": {"method": "rrf", "rank_constant": 0}}),
            Some("fusion.rank_constant"),
        ),
        (
            "query",
            json!({"queries": ["a", "b"], "fusion": {"method": "l2"}}),
            Some("fusion.method"),
        ),
        (
            "query",
            json!({"sub_queries": [{"query": "a", "limit": 1}], "fusion": {"method": "l2"}}),
            Some("fusion.method"),
        ),
        (
            "query",
            json!({"queries": ["a", "b"], "fusion": {"method": "rrf", "weights": [1.0]}}),
            Some("fusion.weights"),
        ),
        (
            "query",
            json!({"queries": ["a", "b"], "fusion": {"method": "rrf", "weights": [1.0, -1.0]}}),
            Some("fusion.weights[1]"),
        ),
        ("query", deep(json!(0)), Some("sub_queries[1].limit")),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": "p", "weight": 1.0, "midpoint": 0.0}]}),
            Some("boosts[0].midpoint"),
        ),
        (
            "query",
            json!({"query": "a", "contains": [{"attribute": "t", "all": "x", "any": "y"}]}),
            Some("contains[0]"),
        ),
        (
            "query",
            json!({"query": "a", "phrase": {"text": " "}}),
            Some("phrase.text"),
        ),
        (
            "query",
            json!({"query": "a", "fields": {"include": []}}),
            Some("fields.include"),
        ),
        (
            "query",
            json!({"query": "a", "rerank": {"query": " "}}),
            Some("rerank.query"),
        ),
        (
            "query",
            json!({"query": "a", "query_attributes": [{"attribute": "t", "weight": 0.0}]}),
            Some("query_attributes[0].weight"),
        ),
        (
            "query",
            json!({"query": "a", "query_attributes": [{"attribute": "t"}, {"attribute": "t"}]}),
            Some("query_attributes[1].attribute"),
        ),
        (
            "query",
            json!({"query": "a", "query_attributes": []}),
            Some("query_attributes"),
        ),
        (
            "query",
            json!({"vector": [1.0, 2.0], "query_match": "all"}),
            Some("query_match"),
        ),
        (
            "query",
            json!({"queries": ["a", "b"], "group_documents": false}),
            Some("group_documents"),
        ),
        ("query", json!({"query": "a", "caps": []}), Some("caps")),
        ("query", json!({"query": "a", "boosts": []}), Some("boosts")),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": "p", "weight": -1.0, "midpoint": 1.0}]}),
            Some("boosts[0].weight"),
        ),
        (
            "query",
            json!({"order_by": [{"field": "root_id", "direction": "asc"}], "phrase": {"text": "a b"}}),
            Some("phrase"),
        ),
        (
            "query",
            json!({"query": "a", "phrase": {"text": "a b", "slop": 1}}),
            Some("phrase.slop"),
        ),
        (
            "query",
            json!({"query": "a", "contains": []}),
            Some("contains"),
        ),
        (
            "query",
            json!({"query": "a", "contains": [{"attribute": "t", "all": " "}]}),
            Some("contains[0].all"),
        ),
        (
            "query",
            json!({"query": "a", "query_fuzziness": 3}),
            Some("query_fuzziness"),
        ),
        (
            "query",
            json!({"queries": ["a", "b"], "fusion": {"method": "rrf", "rank_constant": 0}}),
            Some("fusion.rank_constant"),
        ),
        ("query", json!({"sub_queries": []}), Some("sub_queries")),
        (
            "query",
            json!({"sub_queries": [{"query": " ", "limit": 1}]}),
            Some("sub_queries[0].query"),
        ),
        ("fetch", json!({"source_id": "s"}), Some("root_id")),
        ("fetch", json!({"uri": "u", "cursor": "c"}), Some("cursor")),
        (
            "fetch",
            json!({"source_id": "s", "root_id": "r", "window": {"record_id": "r", "revision": "v", "start": 2, "end": 1}}),
            Some("window.end"),
        ),
        (
            "fetch",
            json!({"documents": [{"source_id": "s", "root_id": "r"}, {"source_id": "s", "root_id": "r"}]}),
            Some("documents[1]"),
        ),
        ("fetch", json!({}), None),
        (
            "aggregate",
            json!({"aggregations": [{"op": "count"}, {"op": "sum"}]}),
            Some("aggregations[1].field"),
        ),
        (
            "aggregate",
            json!({"aggregations": [{"op": "count"}], "group_by": []}),
            Some("group_by"),
        ),
        ("recall body", json!({"count": 0}), Some("count")),
        (
            "list_filters",
            json!({"deadline_ms": 0}),
            Some("deadline_ms"),
        ),
        // serde, in the tool's own type and in a part a body flattens
        ("search", json!({"query": "a", "limit": "x"}), Some("limit")),
        (
            "search",
            json!({"query": "a", "exclude": [{"source_id": "s", "root_id": 1}]}),
            Some("exclude[0].root_id"),
        ),
        (
            "search",
            json!({"query": "a", "exclude": [{"source_id": "s"}]}),
            Some("exclude[0].root_id"),
        ),
        ("query", json!({"query": "a", "limit": "x"}), Some("limit")),
        (
            "query",
            json!({"query": "a", "caps": [{"attribute": "a", "max": 1}, {"attribute": "b", "max": "x"}]}),
            Some("caps[1].max"),
        ),
        ("query", deep(json!("x")), Some("sub_queries[1].limit")),
        (
            "query",
            json!({"sub_queries": [{"query": "a"}]}),
            Some("sub_queries[0].limit"),
        ),
        (
            "query",
            json!({"query": "a", "consistency": "x"}),
            Some("consistency"),
        ),
        (
            "query",
            json!({"query": "a", "rerank": {"enabled": "yes"}}),
            Some("rerank.enabled"),
        ),
        (
            "query",
            json!({"queries": ["a", "b"], "fusion": {"method": "borda"}}),
            Some("fusion.method"),
        ),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "log", "attribute": "p", "weight": 1.0, "midpoint": 1.0}]}),
            Some("boosts[0].function"),
        ),
        (
            "fetch body",
            json!({"source_id": "s", "root_id": "r", "window": {"record_id": "r", "revision": "v", "start": "x", "end": 1}}),
            Some("window.start"),
        ),
        ("aggregate", json!({}), Some("aggregations")),
        (
            "aggregate body",
            json!({"aggregations": [{"op": "median"}]}),
            Some("aggregations[0].op"),
        ),
        ("recall body", json!({"count": "x"}), Some("count")),
        // a member the schema lacks is not repeated
        ("search", json!({"query": "a", "bogus": 1}), None),
        (
            "search",
            json!({"query": "a", "exclude": [{"source_id": "s", "root_id": "r", "bogus": 1}]}),
            None,
        ),
        ("query", json!({"query": "a", "bogus": 1}), None),
        ("search", json!(["a"]), None),
        // a member a body holds next to the parts it flattens
        (
            "query",
            json!({"query": "a", "consistency": "eventual"}),
            Some("consistency"),
        ),
        (
            "fetch body",
            json!({"cursor": "c", "consistency": 1}),
            Some("consistency"),
        ),
        // a name the schema lacks leaves every member unnamed, in any order
        ("search", json!({"bogus": 1, "limit": "x"}), None),
        ("search", json!({"limit": "x", "bogus": 1}), None),
        (
            "search",
            json!({"query": "a", "limit": 76, "bogus": 1}),
            None,
        ),
        (
            "query",
            json!({"caps": [{"attribute": "a", "max": "x"}], "bogus": 1}),
            None,
        ),
        // an object in an array where the schema takes none has no names
        // the schema declares, whatever else fails
        (
            "search",
            json!({"limit": [0, {"extra": 1}], "offset": {}}),
            None,
        ),
        (
            "search",
            json!({"offset": {}, "limit": [0, {"extra": 1}]}),
            None,
        ),
        (
            "query",
            json!({"query": "a", "limit": [0, {"extra": 1}]}),
            None,
        ),
        // an object where a string belongs has no names the schema declares
        (
            "search",
            json!({"limit": {}, "queries": [{"extra": 1}, "b"]}),
            None,
        ),
        (
            "search",
            json!({"queries": [{"extra": 1}, "b"], "limit": {}}),
            None,
        ),
        // a member only another function of a boost declares
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": "p", "weight": 1.0, "midpoint": 1.0, "origin": "2026-01-01T00:00:00Z"}]}),
            None,
        ),
        // an array or an object where the schema has none is named where it is
        ("search", json!({"query": "a", "limit": {}}), Some("limit")),
        ("search", json!({"query": "a", "limit": [5]}), Some("limit")),
        ("search", json!({"query": "a", "limit": [0]}), Some("limit")),
        // of several members that fail, the first in the request
        (
            "search",
            json!({"limit": "x", "offset": "x"}),
            Some("limit"),
        ),
        (
            "search",
            json!({"offset": "x", "limit": "x"}),
            Some("offset"),
        ),
        ("query", json!({"limit": "x", "offset": "x"}), Some("limit")),
        (
            "query",
            json!({"offset": "x", "limit": "x"}),
            Some("offset"),
        ),
        (
            "search",
            json!({"query": "a", "exclude": [["s", "r"]]}),
            Some("exclude[0]"),
        ),
        (
            "query",
            json!({"query": "a", "caps": [{"attribute": "a", "max": 1}, {"attribute": "b", "max": {}}]}),
            Some("caps[1].max"),
        ),
        // a boost is named by the member its function lacks, or as a whole
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": "p", "weight": "x", "midpoint": 1.0}]}),
            Some("boosts[0]"),
        ),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": 1, "weight": 1.0, "midpoint": 1.0}]}),
            Some("boosts[0]"),
        ),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": "p", "weight": 1.0, "midpoint": "1d"}]}),
            Some("boosts[0]"),
        ),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "attribute", "attribute": "p", "weight": 1.0}]}),
            Some("boosts[0].midpoint"),
        ),
        (
            "query",
            json!({"query": "a", "boosts": [{"function": "recency", "attribute": "p", "weight": 1.0, "midpoint": "1d"}]}),
            Some("boosts[0].origin"),
        ),
        (
            "search",
            json!({"query": "a", "filter": {"field": "p", "op": "eq", "value": {}}}),
            Some("filter"),
        ),
        // the member a condition of the filter lacks is named
        (
            "search",
            json!({"query": "a", "filter": {"field": "p", "op": "eq"}}),
            Some("filter.value"),
        ),
        // serde gives no path inside the filter tree: only `filter` is named
        (
            "search",
            json!({"query": "a", "filter": {"field": "p", "op": "bogus", "value": 1}}),
            Some("filter"),
        ),
        (
            "search",
            json!({"query": "a", "filter": {"and": [{"field": "p", "op": "eq", "value": 1}, {"field": "p", "op": "eq"}]}}),
            Some("filter"),
        ),
    ];
    let mut wrong = Vec::new();
    for (name, arguments, want) in &cases {
        let Some(refused) = refusal(name, arguments) else {
            wrong.push(format!("{name} {arguments}: accepted"));
            continue;
        };
        let got = refused.member.as_ref().map(|member| member.as_str());
        if got != *want {
            wrong.push(format!("{name} {arguments}: {got:?}, not {want:?}"));
        }
        if let Some(member) = got {
            let (schema, root) = published(name);
            if !declared(member, &schema, &root) {
                wrong.push(format!(
                    "{name}: {member} is no member of the published schema"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Each object of `value`, by its path, and each other value.
fn places(value: &Value, path: &mut Vec<Value>, out: &mut Vec<Vec<Value>>) {
    out.push(path.clone());
    match value {
        Value::Object(members) => {
            for (name, member) in members {
                path.push(json!(name));
                places(member, path, out);
                path.pop();
            }
        }
        Value::Array(items) => {
            for (at, item) in items.iter().enumerate() {
                path.push(json!(at));
                places(item, path, out);
                path.pop();
            }
        }
        _ => {}
    }
}

fn at<'a>(value: &'a mut Value, path: &[Value]) -> &'a mut Value {
    path.iter().fold(value, |value, step| match step {
        Value::String(name) => &mut value[name.as_str()],
        Value::Number(at) => &mut value[usize::try_from(at.as_u64().unwrap()).unwrap()],
        _ => unreachable!(),
    })
}

/// Requests of each tool and JSON route with the marker planted as a member
/// name the schema lacks, as a string, and with values of other types, at
/// every place: no refusal carries the marker, and each member it names is a
/// member of the published schema (#1085).
#[test]
fn a_refusal_carries_no_value_of_the_request() {
    let examples = [
        (
            "search",
            common::read_json("fixtures/mcp/examples/search-input.json"),
        ),
        (
            "search",
            common::read_json("fixtures/mcp/examples/search-input-filter-only.json"),
        ),
        (
            "fetch",
            common::read_json("fixtures/mcp/examples/fetch-input-window.json"),
        ),
        (
            "fetch",
            json!({"documents": [{"source_id": "s", "root_id": "r", "window": {"record_id": "r", "revision": "v", "start": 0, "context": 5}}]}),
        ),
        (
            "list_filters",
            common::read_json("fixtures/mcp/examples/list-filters-input.json"),
        ),
        (
            "aggregate",
            json!({"aggregations": [{"op": "count"}, {"op": "sum", "field": "p"}], "group_by": ["author"], "filter": {"field": "p", "op": "gt", "value": 1}}),
        ),
        (
            "query",
            json!({"query": "a", "limit": 10, "caps": [{"attribute": "author", "max": 2}], "boosts": [{"function": "attribute", "attribute": "p", "weight": 1.0, "midpoint": 2.0}], "contains": [{"attribute": "t", "all": "x"}], "query_attributes": [{"attribute": "t", "weight": 2.0}], "phrase": {"text": "a b"}, "fields": {"include": ["t"], "scores": true}, "rerank": {"enabled": false}, "consistency": "strong"}),
        ),
        (
            "query",
            json!({"sub_queries": [{"query": "a", "limit": 5, "filter": {"field": "p", "op": "eq", "value": 1}}, {"vector": [1.0, 2.0], "limit": 3}], "fusion": {"method": "rrf", "weights": [1.0, 2.0]}, "limit": 5}),
        ),
        (
            "fetch body",
            json!({"source_id": "s", "root_id": "r", "window": {"record_id": "r", "revision": "v", "start": 1, "end": 2}, "consistency": "cached"}),
        ),
        (
            "aggregate body",
            json!({"aggregations": [{"op": "max", "field": "p"}], "consistency": "cached"}),
        ),
        ("recall body", json!({"count": 5})),
    ];
    let marked = format!("{MARKER}-value");
    let others = [
        json!(null),
        json!(true),
        json!(-1),
        json!(1.5e300),
        json!(marked),
        json!([]),
        json!({}),
        json!([marked]),
        json!({MARKER: marked}),
    ];
    let (mut refused, mut named) = (0, 0);
    let mut wrong = Vec::new();
    for (name, example) in &examples {
        assert!(
            refusal(name, example).is_none(),
            "{name}: {example} is refused"
        );
        let (schema, root) = published(name);
        let mut paths = Vec::new();
        places(example, &mut Vec::new(), &mut paths);
        for path in &paths {
            let mut requests = Vec::new();
            if at(&mut example.clone(), path).is_object() {
                let mut request = example.clone();
                at(&mut request, path)[MARKER] = json!(marked);
                requests.push(request);
            }
            for other in &others {
                let mut request = example.clone();
                *at(&mut request, path) = other.clone();
                requests.push(request);
            }
            for request in requests {
                let Some(refusal) = refusal(name, &request) else {
                    continue;
                };
                refused += 1;
                let Some(member) = refusal.member else {
                    continue;
                };
                named += 1;
                let member = member.as_str();
                if member.contains(MARKER) || !declared(member, &schema, &root) {
                    wrong.push(format!("{name} {request}: {member}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(
        named > refused / 2,
        "{named} of {refused} refusals name a member"
    );
}

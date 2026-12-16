//! The `filter` of a search, as the reader reads and compiles it: the
//! streamed reading of a write takes the same tree, a parsed filter writes
//! back to JSON that parses to the same tree, and the SQL of every filter
//! `filter_sql` accepts plans as Lance plans a scan's filter.
//! A comparison of the string attribute `note` with a text is also evaluated
//! on a row that holds that text, so a quote the SQL does not escape shows.
#![no_main]

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray, new_null_array};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use fyrr_core::attributes::{AttributeSchema, AttributeType, ElementType};
use fyrr_core::mcp::{Comparison, Filter, Op};
use lance_datafusion::planner::Planner;
use libfuzzer_sys::fuzz_target;
use serde_json::Value;
use std::sync::{Arc, LazyLock};

/// One attribute of every type, and two whose names SQL reserves.
static ATTRIBUTES: LazyLock<AttributeSchema> = LazyLock::new(|| {
    let mut attributes = AttributeSchema::new();
    for (name, kind) in [
        ("note", AttributeType::String),
        ("rank", AttributeType::Int),
        ("ratio", AttributeType::Float),
        ("flag", AttributeType::Bool),
        ("seen", AttributeType::Datetime),
        ("count", AttributeType::Uint),
        ("ref", AttributeType::Uuid),
        ("blob", AttributeType::Bytes),
        ("true", AttributeType::Int),
        ("order", AttributeType::String),
    ] {
        attributes.insert(name.into(), kind);
    }
    for (name, element) in [
        ("tags", ElementType::String),
        ("nums", ElementType::Int),
        ("scores", ElementType::Float),
        ("checks", ElementType::Bool),
        ("days", ElementType::Datetime),
        ("counts", ElementType::Uint),
        ("refs", ElementType::Uuid),
    ] {
        attributes.insert(name.into(), AttributeType::Array(element));
    }
    attributes
});

/// The columns of a namespace with these attributes, as the reader's tests
/// build them, but all nullable: the row a comparison is evaluated on holds
/// only `note`.
static SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| {
    let list = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
    let mut fields = vec![
        Field::new("source_id", DataType::Utf8, true),
        Field::new("root_id", DataType::Utf8, true),
        Field::new("source_type", DataType::Utf8, true),
        Field::new("project", DataType::Utf8, true),
        Field::new("author", DataType::Utf8, true),
        Field::new(
            "updated_at",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("attributes", list, true),
    ];
    fields.extend(
        ATTRIBUTES
            .iter()
            .map(|(name, kind)| Field::new(name, kind.arrow_type(), true)),
    );
    Arc::new(Schema::new(fields))
});

static PLANNER: LazyLock<Planner> = LazyLock::new(|| Planner::new(SCHEMA.clone()));

fuzz_target!(|data: &[u8]| {
    // A write reads its filters as the body streams by. Without a repeated
    // member, which both entries refuse before a filter is read, that reading
    // takes the same tree or refuses too.
    let whole = serde_json::from_slice::<Filter>(data).ok();
    if !fyrr_core::mcp::repeats_a_member(data) {
        let mut deserializer = serde_json::Deserializer::from_slice(data);
        let streamed = Filter::streamed(&mut deserializer)
            .ok()
            .filter(|_| deserializer.end().is_ok());
        assert_eq!(streamed, whole, "the streamed reading differs");
    }
    let Some(filter) = whole else {
        return;
    };
    let written = serde_json::to_vec(&filter).expect("a filter serializes");
    let again = serde_json::from_slice::<Filter>(&written).unwrap_or_else(|error| {
        panic!(
            "the written filter is refused: {error}\n{}",
            String::from_utf8_lossy(&written)
        )
    });
    assert_eq!(again, filter, "the filter changed in a write and a parse");

    let Ok(sql) = fyrr_reader::filter_sql(&filter, &ATTRIBUTES) else {
        return;
    };
    let planned = PLANNER
        .parse_filter(&sql)
        .and_then(|expression| PLANNER.optimize_expr(expression))
        .and_then(|expression| PLANNER.create_physical_expr(&expression))
        .unwrap_or_else(|error| panic!("{sql}\ndoes not plan: {error}"));

    if let Filter::Compare(comparison) = &filter
        && let Some((text, expected)) = holds_own_text(comparison)
    {
        let row = RecordBatch::try_new(
            SCHEMA.clone(),
            SCHEMA
                .fields()
                .iter()
                .map(|field| -> ArrayRef {
                    if field.name() == "note" {
                        Arc::new(StringArray::from(vec![text]))
                    } else {
                        new_null_array(field.data_type(), 1)
                    }
                })
                .collect(),
        )
        .expect("one row");
        let answer = planned
            .evaluate(&row)
            .and_then(|value| value.into_array(1))
            .unwrap_or_else(|error| panic!("{sql}\ndoes not evaluate: {error}"));
        let answer = answer
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("a predicate is boolean");
        assert!(
            answer.is_valid(0) && answer.value(0) == expected,
            "{sql}\non note = {text:?} is {answer:?}, not {expected}"
        );
    }
});

/// For a comparison of `note` with a text, that text and what the comparison
/// answers on a row whose `note` is that text.
fn holds_own_text(comparison: &Comparison) -> Option<(&str, bool)> {
    if comparison.field != "note" {
        return None;
    }
    let text = match &comparison.value {
        Value::String(text) => text.as_str(),
        Value::Array(values) => values.first()?.as_str()?,
        _ => return None,
    };
    let expected = match comparison.op {
        Op::Eq | Op::In | Op::StartsWith | Op::Contains | Op::Lte | Op::Gte => true,
        Op::Ne | Op::NotIn | Op::NotStartsWith | Op::NotContains | Op::Lt | Op::Gt => false,
        _ => return None,
    };
    Some((text, expected))
}

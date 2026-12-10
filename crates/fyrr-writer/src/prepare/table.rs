//! The Arrow table of prepared rows: vector columns, the schema and attribute columns.

use arrow_array::builder::{
    BooleanBuilder, FixedSizeBinaryBuilder, Float64Builder, Int64Builder, ListBuilder,
    StringBuilder, TimestampMicrosecondBuilder, UInt64Builder,
};
use arrow_array::types::{Float16Type, Float32Type};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Float64Array,
    Int64Array, ListArray, StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use fyrr_core::attributes::{
    AttributeArray as A, AttributeError, AttributeSchema, AttributeType as T, AttributeValue as V,
    ElementType, check_name, check_value,
};
use fyrr_core::config::DenseElement;
use serde_json::{Map, Value};
use std::sync::Arc;

/// The `vector` column of `rows`, in the namespace's element type.
pub(crate) fn vector_column<'a>(
    element: DenseElement,
    dimensions: u32,
    rows: impl Iterator<Item = &'a [f32]>,
) -> ArrayRef {
    nullable_vector_column(element, dimensions, rows.map(Some))
}

/// The column of a named vector attribute: a row that is `None` is null.
pub(crate) fn nullable_vector_column<'a>(
    element: DenseElement,
    dimensions: u32,
    rows: impl Iterator<Item = Option<&'a [f32]>>,
) -> ArrayRef {
    // The dimension is at most 8192.
    let dimensions = dimensions as i32;
    match element {
        DenseElement::F16 => Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
                rows.map(|v| v.map(|v| v.iter().map(|x| Some(half::f16::from_f32(*x))))),
                dimensions,
            ),
        ),
        DenseElement::F32 => Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                rows.map(|v| v.map(|v| v.iter().copied().map(Some))),
                dimensions,
            ),
        ),
    }
}

/// The type of a vector column: fixed-size lists of the element type.
pub(crate) fn vector_type(element: DenseElement, dimensions: u32) -> DataType {
    DataType::FixedSizeList(
        Arc::new(Field::new(
            "item",
            match element {
                DenseElement::F16 => DataType::Float16,
                DenseElement::F32 => DataType::Float32,
            },
            true,
        )),
        dimensions as i32,
    )
}

/// The type of the column of a named vector attribute: a list of vectors when
/// it is multi-vector.
pub(crate) fn named_vector_type(
    element: DenseElement,
    spec: &fyrr_core::attributes::VectorAttribute,
) -> DataType {
    let vector = vector_type(element, spec.dimensions);
    if spec.multi {
        DataType::List(Arc::new(Field::new("item", vector, true)))
    } else {
        vector
    }
}

/// The column of a named vector attribute: a row that is `None` is null. A row
/// of a multi-vector attribute is its vectors one after the other, and a row
/// with none is null too.
pub(crate) fn named_vector_column<'a>(
    element: DenseElement,
    spec: &fyrr_core::attributes::VectorAttribute,
    rows: impl Iterator<Item = Option<&'a [f32]>>,
) -> ArrayRef {
    if !spec.multi {
        return nullable_vector_column(element, spec.dimensions, rows);
    }
    let dimensions = spec.dimensions as usize;
    let mut offsets = vec![0_i32];
    let mut valid = Vec::new();
    let mut vectors = Vec::new();
    for row in rows {
        let row = row.filter(|row| !row.is_empty());
        valid.push(row.is_some());
        vectors.extend(row.into_iter().flat_map(|row| row.chunks_exact(dimensions)));
        // A row holds at most as many vectors as its request's body has bytes.
        offsets.push(i32::try_from(vectors.len()).unwrap_or(i32::MAX));
    }
    let values = nullable_vector_column(element, spec.dimensions, vectors.into_iter().map(Some));
    Arc::new(ListArray::new(
        Arc::new(Field::new(
            "item",
            vector_type(element, spec.dimensions),
            true,
        )),
        OffsetBuffer::new(offsets.into()),
        values,
        Some(NullBuffer::from(valid)),
    ))
}

pub(crate) fn schema(dimensions: u32, element: DenseElement) -> Arc<Schema> {
    schema_with(dimensions, element, Vec::new())
}

/// The built-in columns and then `extra`: a namespace's attribute columns.
pub(crate) fn schema_with(
    dimensions: u32,
    element: DenseElement,
    extra: Vec<Field>,
) -> Arc<Schema> {
    let strings = DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)));
    let mut fields = vec![
        Field::new("source_id", DataType::Utf8, false),
        Field::new("root_id", DataType::Utf8, false),
        Field::new("record_id", DataType::Utf8, false),
        Field::new("source_revision", DataType::Utf8, false),
        Field::new("readers", strings.clone(), false),
        Field::new("vector", vector_type(element, dimensions), false),
        Field::new("searchable_text", DataType::Utf8, false),
        Field::new("metadata_json", DataType::Utf8, false),
        Field::new("record_order", DataType::UInt64, true),
        Field::new("connector_map", DataType::LargeBinary, true),
        Field::new("source_uri", DataType::Utf8, true),
        Field::new("source_type", DataType::Utf8, true),
        Field::new("project", DataType::Utf8, true),
        Field::new("author", DataType::Utf8, true),
        Field::new(
            "updated_at",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("attributes", strings, true),
    ];
    fields.extend(extra);
    Arc::new(Schema::new(fields))
}

pub(crate) fn string_lists<'a>(
    lists: impl IntoIterator<Item = &'a [String]>,
) -> arrow_array::ListArray {
    let mut builder = ListBuilder::new(StringBuilder::new()).with_field(Field::new(
        "item",
        DataType::Utf8,
        false,
    ));
    for values in lists {
        for value in values {
            builder.values().append_value(value);
        }
        builder.append(true);
    }
    builder.finish()
}

/// Typed attribute columns, built row by row from the values of a request, in
/// the order of `order`.
pub(crate) struct AttributeColumns {
    columns: Vec<AttributeColumn>,
}

struct AttributeColumn {
    name: String,
    kind: T,
    name_check: Result<(), AttributeError>,
    values: Vec<V>,
}

impl AttributeColumns {
    pub(crate) fn new(schema: &AttributeSchema, order: Vec<String>) -> Self {
        let columns = order
            .into_iter()
            .map(|name| AttributeColumn {
                kind: schema[&name],
                name_check: check_name(&name),
                name,
                values: Vec::new(),
            })
            .collect();
        Self { columns }
    }

    /// One row: each attribute of the schema takes its value from `values`, or
    /// is null. A value that does not fit its attribute is an error and the
    /// columns are not to be used.
    pub(crate) fn push(&mut self, values: &Map<String, Value>) -> Result<(), AttributeError> {
        for column in &mut self.columns {
            column.name_check?;
            column.values.push(match values.get(&column.name) {
                None | Some(Value::Null) => V::Null,
                Some(value) => check_value(column.kind, value)?,
            });
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<(String, ArrayRef)> {
        self.columns
            .into_iter()
            .map(|column| (column.name, attribute_array(column.kind, column.values)))
            .collect()
    }
}

/// The column of an attribute of type `kind`: each of `values` is of that type,
/// or null.
fn attribute_array(kind: T, values: Vec<V>) -> ArrayRef {
    match kind {
        T::String => Arc::new(StringArray::from_iter(values.iter().map(|v| match v {
            V::String(text) => Some(text.as_str()),
            _ => None,
        }))),
        T::Int => Arc::new(Int64Array::from_iter(values.iter().map(|v| match v {
            V::Int(number) => Some(*number),
            _ => None,
        }))),
        T::Uint => Arc::new(UInt64Array::from_iter(values.iter().map(|v| match v {
            V::Uint(number) => Some(*number),
            _ => None,
        }))),
        T::Float => Arc::new(Float64Array::from_iter(values.iter().map(|v| match v {
            V::Float(number) => Some(*number),
            _ => None,
        }))),
        T::Bool => Arc::new(BooleanArray::from_iter(values.iter().map(|v| match v {
            V::Bool(flag) => Some(*flag),
            _ => None,
        }))),
        T::Datetime => Arc::new(
            TimestampMicrosecondArray::from_iter(values.iter().map(|v| match v {
                V::Datetime(micros) => Some(*micros),
                _ => None,
            }))
            .with_timezone("UTC"),
        ),
        T::Uuid => Arc::new(FixedSizeBinaryArray::new(
            16,
            Buffer::from_iter(values.iter().flat_map(|v| match v {
                V::Uuid(bytes) => *bytes,
                _ => [0; 16],
            })),
            Some(NullBuffer::from_iter(
                values.iter().map(|v| matches!(v, V::Uuid(_))),
            )),
        )),
        T::Bytes => Arc::new(BinaryArray::from_iter(values.iter().map(|v| match v {
            V::Bytes(bytes) => Some(bytes.as_slice()),
            _ => None,
        }))),
        T::Array(element) => {
            let lengths = values.iter().map(|v| match v {
                V::Array(items) => items.len(),
                _ => 0,
            });
            let present = NullBuffer::from_iter(values.iter().map(|v| matches!(v, V::Array(_))));
            let offsets = OffsetBuffer::from_lengths(lengths);
            let count = offsets.last().copied().unwrap_or_default() as usize;
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", element.scalar().arrow_type(), false)),
                offsets,
                attribute_list_items(element, &values, count),
                Some(present),
            ))
        }
    }
}

fn attribute_list_items(element: ElementType, values: &[V], count: usize) -> ArrayRef {
    macro_rules! build {
        ($variant:ident, $builder:expr, |$out:ident, $items:ident| $append:expr) => {{
            let mut $out = $builder;
            for value in values {
                if let V::Array(A::$variant($items)) = value {
                    $append;
                }
            }
            Arc::new($out.finish())
        }};
    }
    match element {
        ElementType::String => build!(
            String,
            StringBuilder::with_capacity(count, 0),
            |out, items| {
                for item in items {
                    out.append_value(item);
                }
            }
        ),
        ElementType::Int => build!(Int, Int64Builder::with_capacity(count), |out, items| out
            .append_slice(items)),
        ElementType::Uint => build!(Uint, UInt64Builder::with_capacity(count), |out, items| out
            .append_slice(items)),
        ElementType::Float => build!(Float, Float64Builder::with_capacity(count), |out, items| {
            out.append_slice(items);
        }),
        ElementType::Bool => build!(Bool, BooleanBuilder::with_capacity(count), |out, items| out
            .append_slice(items)),
        ElementType::Datetime => build!(
            Datetime,
            TimestampMicrosecondBuilder::with_capacity(count).with_timezone("UTC"),
            |out, items| out.append_slice(items)
        ),
        ElementType::Uuid => build!(
            Uuid,
            FixedSizeBinaryBuilder::with_capacity(count, 16),
            |out, items| {
                for item in items {
                    out.append_value(item)
                        .unwrap_or_else(|_| unreachable!("UUIDs are 16 bytes"));
                }
            }
        ),
    }
}

//! Typed attributes: the schema a namespace keeps for them and the one
//! function that infers and validates a value against it.
//!
//! Every attribute is nullable and is stored as its own column of the table.
//! An undeclared attribute takes the type of its first value (`string`, `int`,
//! `float` or `bool`, or an array of one of them); `uint`, `datetime`, `uuid`
//! and `bytes` are never inferred, only declared.

use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Datelike, Timelike, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::config::{DIMENSIONS_MAX, DIMENSIONS_MULTIPLE, DenseMetric};
use crate::limits::schema::{
    MAX_ATTRIBUTES, MAX_NAME_BYTES, MAX_VALUE_BYTES, MAX_VECTOR_ATTRIBUTES,
};

pub mod analyzer;
use analyzer::Analyzer;

/// The columns of the table that are not attributes. An attribute cannot take
/// one of these names; `prepare::schema` in the writer is held to this list.
pub const BUILT_IN_COLUMNS: [&str; 16] = [
    "source_id",
    "root_id",
    "record_id",
    "source_revision",
    "readers",
    "vector",
    "searchable_text",
    "metadata_json",
    "record_order",
    "connector_map",
    "source_uri",
    "source_type",
    "project",
    "author",
    "updated_at",
    "attributes",
];

/// The fields of a connector document's metadata that are typed columns of a
/// namespace created for connectors. A namespace written through the API has
/// none of them; a new connector namespace declares them with the attributes of
/// its file and takes no other type for them.
pub const CONNECTOR_COLUMNS: [(&str, AttributeType); 5] = [
    ("title", AttributeType::String),
    ("team", AttributeType::String),
    ("status", AttributeType::String),
    ("labels", AttributeType::Array(ElementType::String)),
    ("created_at", AttributeType::Datetime),
];

/// Connector columns absent from `attributes` or declared with another type.
pub(crate) fn missing_connector_columns(
    attributes: &BTreeMap<String, AttributeType>,
) -> impl Iterator<Item = &'static str> + '_ {
    CONNECTOR_COLUMNS
        .into_iter()
        .filter_map(|(name, kind)| (attributes.get(name) != Some(&kind)).then_some(name))
}

/// The type of an attribute.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AttributeType {
    String,
    /// 64-bit signed integer.
    Int,
    /// 64-bit float.
    Float,
    Bool,
    /// An RFC 3339 string in requests, stored as UTC microseconds.
    Datetime,
    /// 64-bit unsigned integer.
    Uint,
    /// A UUID as 8-4-4-4-12 hexadecimal digits in requests, stored in 16 bytes.
    Uuid,
    /// Base64 in requests. Stored, never filtered, sorted or indexed.
    Bytes,
    /// A list of values of one scalar type, written `{"array": "string"}`.
    Array(ElementType),
}

/// The type of the elements of an array: every scalar type but `bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ElementType {
    String,
    Int,
    Float,
    Bool,
    Datetime,
    Uint,
    Uuid,
}

impl ElementType {
    /// The scalar type of a single element.
    pub fn scalar(self) -> AttributeType {
        match self {
            Self::String => AttributeType::String,
            Self::Int => AttributeType::Int,
            Self::Float => AttributeType::Float,
            Self::Bool => AttributeType::Bool,
            Self::Datetime => AttributeType::Datetime,
            Self::Uint => AttributeType::Uint,
            Self::Uuid => AttributeType::Uuid,
        }
    }
}

impl AttributeType {
    /// The type of the attribute's column.
    pub fn arrow_type(self) -> arrow_schema::DataType {
        use arrow_schema::{DataType, Field, TimeUnit};
        match self {
            Self::String => DataType::Utf8,
            Self::Int => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::Datetime => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Uint => DataType::UInt64,
            Self::Uuid => DataType::FixedSizeBinary(16),
            Self::Bytes => DataType::Binary,
            Self::Array(element) => DataType::List(std::sync::Arc::new(Field::new(
                "item",
                element.scalar().arrow_type(),
                false,
            ))),
        }
    }

    /// The scalar index for this type and setting.
    pub fn index_kind(self, index: FilterIndex) -> Option<&'static str> {
        if index == FilterIndex::Enabled(false) {
            return None;
        }
        match self {
            Self::Bytes => None,
            Self::Bool => Some("bitmap"),
            Self::Array(_) => Some("label_list"),
            Self::String if index.string_kind() == Some(StringIndex::Bitmap) => Some("bitmap"),
            _ => Some("btree"),
        }
    }
}

/// Choose automatically with `true`, scan with `false`, or pin a string index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum FilterIndex {
    Enabled(bool),
    Pinned(StringIndex),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum StringIndex {
    Bitmap,
    BTree,
}

impl Default for FilterIndex {
    fn default() -> Self {
        Self::Enabled(true)
    }
}

impl FilterIndex {
    pub fn of(options: &AttributeIndexes, name: &str) -> Self {
        options.get(name).map_or_else(Self::default, |o| o.index)
    }

    pub fn string_kind(self) -> Option<StringIndex> {
        match self {
            Self::Enabled(false) => None,
            Self::Enabled(true) => Some(StringIndex::BTree),
            Self::Pinned(kind) => Some(kind),
        }
    }
}

/// The name of an attribute's index. The prefix keeps it clear of the indexes
/// of the built-in columns.
pub fn index_name(attribute: &str) -> String {
    format!("attr_{attribute}_idx")
}

/// A namespace's attributes: name to type.
pub type AttributeSchema = BTreeMap<String, AttributeType>;

/// One of the indexes an attribute may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOption {
    /// The index of the attribute's type: see [`AttributeType::index_kind`].
    Scalar,
    FullText,
    Ngram,
}

impl IndexOption {
    pub const ALL: [Self; 3] = [Self::Scalar, Self::FullText, Self::Ngram];
}

impl AttributeType {
    /// Whether an attribute of this type can have the index: a `string` has the
    /// text indexes besides its scalar one, an array of strings has a full-text
    /// index with one document per element, `bytes` has none.
    pub(crate) fn supports(self, option: IndexOption) -> bool {
        match option {
            IndexOption::Scalar => self != Self::Bytes,
            IndexOption::FullText => {
                matches!(self, Self::String | Self::Array(ElementType::String))
            }
            IndexOption::Ngram => self == Self::String,
        }
    }
}

/// The indexes an attribute has: the scalar one unless it says otherwise, and a
/// full-text or an n-gram index when it asks for one. An attribute without an
/// index is still filtered and sorted: by a scan of the table. The settings of
/// the analyzer belong to the full-text index: without one they are kept and not
/// used. An index without an analyzer takes the namespace's text analyzer settings.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttributeIndex {
    #[serde(default)]
    pub index: FilterIndex,
    #[serde(default)]
    pub full_text: bool,
    #[serde(default)]
    pub ngram: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analyzer: Option<Analyzer>,
}

impl AttributeIndex {
    pub fn has(&self, option: IndexOption) -> bool {
        match option {
            IndexOption::Scalar => self.index != FilterIndex::Enabled(false),
            IndexOption::FullText => self.full_text,
            IndexOption::Ngram => self.ngram,
        }
    }
}

/// The attributes whose indexes are not the default: the entries that differ,
/// so that a schema that sets no option is written as before.
pub type AttributeIndexes = BTreeMap<String, AttributeIndex>;

/// The name of the index of an attribute. The prefixes keep the names of the
/// indexes of one attribute and of different attributes apart.
pub fn attribute_index_name(attribute: &str, option: IndexOption) -> String {
    match option {
        IndexOption::Scalar => index_name(attribute),
        IndexOption::FullText => format!("attrfts_{attribute}_idx"),
        IndexOption::Ngram => format!("attrngram_{attribute}_idx"),
    }
}

/// Every index an attribute of the schema can have, whether it has it or not:
/// attribute, its type, the index and the index's name.
pub fn possible_indexes(
    attributes: &AttributeSchema,
) -> impl Iterator<Item = (&str, AttributeType, IndexOption, String)> {
    attributes.iter().flat_map(|(name, kind)| {
        IndexOption::ALL
            .into_iter()
            .filter(|option| kind.supports(*option))
            .map(|option| {
                (
                    name.as_str(),
                    *kind,
                    option,
                    attribute_index_name(name, option),
                )
            })
    })
}

/// The options of the attributes of the schema that `has` an index of, as the
/// entries that differ from the default. A full-text index that is there has
/// the `analyzer` that `analyzer` gives for its attribute. A present string
/// index must have one known kind across all its segments.
pub fn indexes_present(
    attributes: &AttributeSchema,
    has: impl Fn(&str) -> bool,
    string_kind: impl Fn(&str) -> Option<StringIndex>,
    analyzer: impl Fn(&str) -> Option<Analyzer>,
) -> Option<AttributeIndexes> {
    let mut present = AttributeIndexes::new();
    for (name, kind) in attributes {
        let mut entry = AttributeIndex::default();
        for option in IndexOption::ALL.into_iter().filter(|o| kind.supports(*o)) {
            let index = attribute_index_name(name, option);
            let built = has(&index);
            match option {
                IndexOption::Scalar if built && *kind == AttributeType::String => {
                    // A built B-tree keeps its legacy encoding (true or omitted).
                    if string_kind(&index)? == StringIndex::Bitmap {
                        entry.index = FilterIndex::Pinned(StringIndex::Bitmap);
                    }
                }
                IndexOption::Scalar => entry.index = FilterIndex::Enabled(built),
                IndexOption::FullText => {
                    entry.full_text = built;
                    if built {
                        entry.analyzer = analyzer(name);
                    }
                }
                IndexOption::Ngram => entry.ngram = built,
            }
        }
        if entry != AttributeIndex::default() {
            present.insert(name.clone(), entry);
        }
    }
    Some(present)
}

/// The attributes whose full-text index is built with another analyzer than
/// `wanted` asks for: the ones to rebuild.
pub fn stale_analyzers<'a>(
    wanted: &'a AttributeIndexes,
    built: &'a AttributeIndexes,
) -> impl Iterator<Item = &'a str> {
    wanted
        .iter()
        .filter(|(name, options)| {
            options.full_text
                && built
                    .get(*name)
                    .is_some_and(|b| b.full_text && b.analyzer != options.analyzer)
        })
        .map(|(name, _)| name.as_str())
}

/// A value checked against its attribute's type.
#[derive(Debug, Clone, PartialEq)]
pub enum AttributeValue {
    Null,
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    /// UTC microseconds.
    Datetime(i64),
    Uint(u64),
    Uuid([u8; 16]),
    Bytes(Vec<u8>),
    Array(AttributeArray),
}

/// A checked array of non-null elements of one scalar type.
#[derive(Debug, Clone, PartialEq)]
pub enum AttributeArray {
    String(Vec<String>),
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bool(Vec<bool>),
    /// UTC microseconds.
    Datetime(Vec<i64>),
    Uint(Vec<u64>),
    Uuid(Vec<[u8; 16]>),
}

impl AttributeArray {
    pub fn len(&self) -> usize {
        match self {
            Self::String(items) => items.len(),
            Self::Int(items) | Self::Datetime(items) => items.len(),
            Self::Float(items) => items.len(),
            Self::Bool(items) => items.len(),
            Self::Uint(items) => items.len(),
            Self::Uuid(items) => items.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Declares [`AttributeError`] with its codes and [`AttributeError::ALL`] from one
/// list, so a variant cannot be left out of `ALL`.
macro_rules! attribute_errors {
    ($($variant:ident => $code:literal,)*) => {
        /// Why an attribute or a value was refused. The code is the named error; no
        /// message carries a value.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
        #[error("{}", self.code())]
        pub enum AttributeError {
            $($variant,)*
        }

        impl AttributeError {
            /// Every variant.
            pub const ALL: &[Self] = &[$(Self::$variant,)*];

            pub fn code(self) -> &'static str {
                match self {
                    $(Self::$variant => $code,)*
                }
            }
        }
    };
}

attribute_errors! {
    NameInvalid => "attribute_name_invalid",
    NameReserved => "attribute_name_reserved",
    TooMany => "attribute_limit_exceeded",
    ValueTooLarge => "attribute_value_too_large",
    TypeMismatch => "attribute_type_mismatch",
    ValueInvalid => "attribute_value_invalid",
    IndexInvalid => "attribute_index_invalid",
    VectorInvalid => "vector_attribute_invalid",
    MultiVectorMetric => "vector_attribute_metric_invalid",
}

/// A name is a lowercase letter followed by lowercase letters, digits and `_`,
/// at most [`MAX_NAME_BYTES`]: a Lance column name that needs
/// no quoting. A built-in column name or a leading `_` is reserved.
pub fn check_name(name: &str) -> Result<(), AttributeError> {
    if name.starts_with('_') || BUILT_IN_COLUMNS.contains(&name) {
        return Err(AttributeError::NameReserved);
    }
    let mut bytes = name.bytes();
    if name.len() > MAX_NAME_BYTES
        || !bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        || !bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(AttributeError::NameInvalid);
    }
    Ok(())
}

/// Checks a schema as a whole: names and the bound on its size.
pub(crate) fn check_schema(schema: &AttributeSchema) -> Result<(), AttributeError> {
    if schema.len() > MAX_ATTRIBUTES {
        return Err(AttributeError::TooMany);
    }
    schema.keys().try_for_each(|name| check_name(name))
}

/// Checks the index options of a schema: each names a declared attribute and
/// differs from the default, asks only for what the attribute's type can have,
/// and sets the analyzer, within its bounds, only where the type can have a
/// full-text index, whether it has one or not.
pub(crate) fn check_indexes(
    schema: &AttributeSchema,
    indexes: &AttributeIndexes,
) -> Result<(), AttributeError> {
    indexes.iter().try_for_each(|(name, options)| {
        let kind = schema.get(name).ok_or(AttributeError::IndexInvalid)?;
        let differs =
            |option: IndexOption| options.has(option) != AttributeIndex::default().has(option);
        if *options == AttributeIndex::default()
            || (matches!(options.index, FilterIndex::Pinned(_)) && *kind != AttributeType::String)
            || IndexOption::ALL
                .into_iter()
                .any(|option| differs(option) && !kind.supports(option))
            || options.analyzer.as_ref().is_some_and(|a| !a.is_valid())
            || (options.analyzer.is_some() && !kind.supports(IndexOption::FullText))
        {
            return Err(AttributeError::IndexInvalid);
        }
        Ok(())
    })
}

/// A named vector attribute: a nullable column of its own, of vectors of one
/// dimension, with a vector index of its own. The metric, the element type and
/// the index settings are the namespace's. The built-in `vector` column is not
/// one: it is the default attribute of every namespace and is not declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VectorAttribute {
    /// Numbers in each vector of the column, a multiple of 8 from 8 to 8192.
    #[schemars(
        range(min = DIMENSIONS_MULTIPLE, max = DIMENSIONS_MAX),
        extend("multipleOf" = DIMENSIONS_MULTIPLE)
    )]
    pub dimensions: u32,
    /// A declared `string` attribute whose value the writer embeds, with the
    /// namespace's embedding model, into a row that brings no vector of its
    /// own for this attribute. The model's dimensions must be `dimensions`.
    /// Without it, rows carry the vector or leave it null.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// A row holds a list of vectors of `dimensions` numbers, not one, and a
    /// search of the attribute takes several query vectors as one query: Lance
    /// scores a row by the sum, over the query vectors, of the best cosine
    /// similarity to any vector of the row. Only a namespace whose `dense_metric`
    /// is `cosine` offers it, and a row's vectors are not embedded from text
    /// (no `from`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub multi: bool,
}

/// A namespace's named vector attributes. They are fixed when it is created.
pub type VectorAttributes = BTreeMap<String, VectorAttribute>;

/// The name of the vector index of a named vector attribute.
pub fn vector_index_name(attribute: &str) -> String {
    format!("vec_{attribute}_idx")
}

/// Checks the vector attributes of a namespace: their number, their names,
/// which no attribute, built-in column or `id` may share, their dimensions, and a
/// `from` that is a declared `string` attribute whose embeddings have the
/// dimensions of the namespace's embedding model. A `multi` attribute needs the
/// cosine metric, the one Lance scores a list of vectors by, and has no `from`.
pub(crate) fn check_vectors(
    attributes: &AttributeSchema,
    vectors: &VectorAttributes,
    embedding_dimensions: u32,
    metric: DenseMetric,
) -> Result<(), AttributeError> {
    if vectors.len() > MAX_VECTOR_ATTRIBUTES {
        return Err(AttributeError::TooMany);
    }
    vectors.iter().try_for_each(|(name, vector)| {
        check_name(name)?;
        // `id` is the key of a row of the write API, so no row could carry it.
        // Unlike the built-in vector's, the dimensions of a vector attribute are
        // checked wherever they are, as the index cannot be built over another.
        if name == "id"
            || attributes.contains_key(name)
            || vector.dimensions == 0
            || u64::from(vector.dimensions) > DIMENSIONS_MAX
            || !u64::from(vector.dimensions).is_multiple_of(DIMENSIONS_MULTIPLE)
        {
            return Err(AttributeError::VectorInvalid);
        }
        if vector.multi && metric != DenseMetric::Cosine {
            return Err(AttributeError::MultiVectorMetric);
        }
        match &vector.from {
            Some(_) if vector.multi => Err(AttributeError::VectorInvalid),
            Some(source)
                if attributes.get(source) != Some(&AttributeType::String)
                    || vector.dimensions != embedding_dimensions =>
            {
                Err(AttributeError::VectorInvalid)
            }
            _ => Ok(()),
        }
    })
}

/// The UTC instants that both the attribute format and Lance filters can represent.
/// Leap seconds would collapse into the following second in a microsecond column.
pub fn parse_datetime(text: &str) -> Option<DateTime<Utc>> {
    let time = DateTime::parse_from_rfc3339(text).ok()?.with_timezone(&Utc);
    (time.nanosecond() < 1_000_000_000 && (0..=9999).contains(&time.year())).then_some(time)
}

/// The 16 bytes of a UUID written as 8-4-4-4-12 hexadecimal digits, either case.
pub fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    // Decoded group by group into the result: no temporary allocation.
    let text = text.as_bytes();
    if text.len() != 36 || [8, 13, 18, 23].iter().any(|&at| text[at] != b'-') {
        return None;
    }
    let mut bytes = [0; 16];
    for (digits, out) in [
        (0..8, 0..4),
        (9..13, 4..6),
        (14..18, 6..8),
        (19..23, 8..10),
        (24..36, 10..16),
    ] {
        hex::decode_to_slice(&text[digits], &mut bytes[out]).ok()?;
    }
    Some(bytes)
}

/// A UUID as 8-4-4-4-12 lowercase hexadecimal digits.
pub fn format_uuid(bytes: [u8; 16]) -> String {
    let mut text = [b'-'; 36];
    for (input, output) in [
        (0..4, 0..8),
        (4..6, 9..13),
        (6..8, 14..18),
        (8..10, 19..23),
        (10..16, 24..36),
    ] {
        hex::encode_to_slice(&bytes[input], &mut text[output])
            .unwrap_or_else(|_| unreachable!("UUID group widths are fixed"));
    }
    str::from_utf8(&text)
        .unwrap_or_else(|_| unreachable!("hexadecimal digits and hyphens are ASCII"))
        .to_owned()
}

/// The type of the elements an undeclared attribute takes from its first value.
fn element_of(value: &serde_json::Value) -> Option<ElementType> {
    use serde_json::Value;
    match value {
        Value::String(_) => Some(ElementType::String),
        Value::Bool(_) => Some(ElementType::Bool),
        Value::Number(number) if number.is_f64() => Some(ElementType::Float),
        Value::Number(_) => Some(ElementType::Int),
        _ => None,
    }
}

/// The type of an undeclared attribute's first value; none for an empty array.
fn inferred(value: &serde_json::Value) -> Result<Option<AttributeType>, AttributeError> {
    let invalid = AttributeError::ValueInvalid;
    match value {
        serde_json::Value::Array(items) => items
            .first()
            .map(|first| element_of(first).map(AttributeType::Array).ok_or(invalid))
            .transpose(),
        _ => element_of(value)
            .map(|element| Some(element.scalar()))
            .ok_or(invalid),
    }
}

fn bounded_text(value: &serde_json::Value) -> Result<&str, AttributeError> {
    let text = value.as_str().ok_or(AttributeError::TypeMismatch)?;
    if text.len() > MAX_VALUE_BYTES {
        return Err(AttributeError::ValueTooLarge);
    }
    Ok(text)
}

/// Checks a value against the type of an already known attribute.
pub fn check_value(
    kind: AttributeType,
    value: &serde_json::Value,
) -> Result<AttributeValue, AttributeError> {
    use serde_json::Value;
    let mismatch = AttributeError::TypeMismatch;
    let invalid = AttributeError::ValueInvalid;
    let string = |v: &Value| bounded_text(v).map(str::to_owned);
    let int = |v: &Value| {
        v.as_number()
            .filter(|n| !n.is_f64())
            .ok_or(mismatch)?
            .as_i64()
            .ok_or(invalid)
    };
    let uint = |v: &Value| {
        v.as_number()
            .filter(|n| !n.is_f64())
            .ok_or(mismatch)?
            .as_u64()
            .ok_or(invalid)
    };
    let float = |v: &Value| v.as_number().ok_or(mismatch)?.as_f64().ok_or(invalid);
    let boolean = |v: &Value| v.as_bool().ok_or(mismatch);
    let datetime = |v: &Value| {
        parse_datetime(bounded_text(v)?)
            .map(|time| time.timestamp_micros())
            .ok_or(invalid)
    };
    let uuid = |v: &Value| parse_uuid(v.as_str().ok_or(mismatch)?).ok_or(invalid);
    Ok(match (kind, value) {
        (_, Value::Null) => AttributeValue::Null,
        (AttributeType::String, _) => AttributeValue::String(string(value)?),
        (AttributeType::Int, _) => AttributeValue::Int(int(value)?),
        (AttributeType::Uint, _) => AttributeValue::Uint(uint(value)?),
        (AttributeType::Float, _) => AttributeValue::Float(float(value)?),
        (AttributeType::Bool, _) => AttributeValue::Bool(boolean(value)?),
        (AttributeType::Datetime, _) => AttributeValue::Datetime(datetime(value)?),
        (AttributeType::Uuid, _) => AttributeValue::Uuid(uuid(value)?),
        (AttributeType::Bytes, _) => {
            AttributeValue::Bytes(STANDARD.decode(bounded_text(value)?).map_err(|_| invalid)?)
        }
        (AttributeType::Array(element), Value::Array(items)) => {
            macro_rules! typed_array {
                ($variant:ident, $parse:ident) => {
                    AttributeArray::$variant(items.iter().map($parse).collect::<Result<_, _>>()?)
                };
            }
            AttributeValue::Array(match element {
                ElementType::String => typed_array!(String, string),
                ElementType::Int => typed_array!(Int, int),
                ElementType::Uint => typed_array!(Uint, uint),
                ElementType::Float => typed_array!(Float, float),
                ElementType::Bool => typed_array!(Bool, boolean),
                ElementType::Datetime => typed_array!(Datetime, datetime),
                ElementType::Uuid => typed_array!(Uuid, uuid),
            })
        }
        (AttributeType::Array(_), _) => return Err(mismatch),
    })
}

/// Infers and validates in one step. A declared attribute holds only its type;
/// an undeclared one is added to `schema` with the type of its value
/// (`string`, `int`, `float` or `bool`, or an array of one of them, by its
/// first element). A `null` is valid for every attribute and infers nothing,
/// and neither does an empty array of an undeclared one. On an error `schema`
/// is unchanged.
pub fn resolve(
    schema: &mut AttributeSchema,
    name: &str,
    value: &serde_json::Value,
) -> Result<AttributeValue, AttributeError> {
    check_name(name)?;
    if value.is_null() {
        return Ok(AttributeValue::Null);
    }
    let declared = schema.get(name).copied();
    let Some(kind) = declared.map_or_else(|| inferred(value), |kind| Ok(Some(kind)))? else {
        return Ok(AttributeValue::Null);
    };
    if declared.is_none() && schema.len() >= MAX_ATTRIBUTES {
        return Err(AttributeError::TooMany);
    }
    let typed = check_value(kind, value)?;
    // A declared attribute is in `schema` already: its name is not copied.
    if declared.is_none() {
        schema.insert(name.to_owned(), kind);
    }
    Ok(typed)
}

#[cfg(test)]
mod tests {
    use super::analyzer::{Language, NGRAM_LENGTH_MAX, STOP_WORD_BYTES_MAX, Tokenizer};
    use super::*;
    use serde_json::json;

    fn schema(entries: &[(&str, AttributeType)]) -> AttributeSchema {
        entries.iter().map(|(n, t)| ((*n).to_owned(), *t)).collect()
    }

    #[test]
    fn an_undeclared_attribute_takes_the_type_of_its_first_value() {
        let mut schema = AttributeSchema::new();
        for (name, value, kind, typed) in [
            (
                "a",
                json!("x"),
                AttributeType::String,
                AttributeValue::String("x".into()),
            ),
            ("b", json!(-7), AttributeType::Int, AttributeValue::Int(-7)),
            (
                "c",
                json!(1.5),
                AttributeType::Float,
                AttributeValue::Float(1.5),
            ),
            (
                "d",
                json!(true),
                AttributeType::Bool,
                AttributeValue::Bool(true),
            ),
            // A datetime is declared, never inferred.
            (
                "e",
                json!("2026-01-02T03:04:05Z"),
                AttributeType::String,
                AttributeValue::String("2026-01-02T03:04:05Z".into()),
            ),
        ] {
            assert_eq!(resolve(&mut schema, name, &value), Ok(typed));
            assert_eq!(schema[name], kind);
        }
        // A null is valid and infers nothing.
        assert_eq!(
            resolve(&mut schema, "f", &json!(null)),
            Ok(AttributeValue::Null)
        );
        assert!(!schema.contains_key("f"));
    }

    #[test]
    fn a_declared_attribute_keeps_its_type() {
        let mut schema = schema(&[
            ("when", AttributeType::Datetime),
            ("ratio", AttributeType::Float),
            ("count", AttributeType::Int),
        ]);
        assert_eq!(
            resolve(&mut schema, "when", &json!("2026-01-02T04:04:05+01:00")),
            Ok(AttributeValue::Datetime(1_767_323_045_000_000))
        );
        // A whole number is a float when the attribute says so.
        assert_eq!(
            resolve(&mut schema, "ratio", &json!(2)),
            Ok(AttributeValue::Float(2.0))
        );
        for (name, value, error) in [
            (
                "when",
                json!("9999-12-31T23:59:59-01:00"),
                AttributeError::ValueInvalid,
            ),
            (
                "when",
                json!("0000-01-01T00:00:00+01:00"),
                AttributeError::ValueInvalid,
            ),
            (
                "when",
                json!("2016-12-31T23:59:60Z"),
                AttributeError::ValueInvalid,
            ),
            ("when", json!("yesterday"), AttributeError::ValueInvalid),
            ("when", json!(5), AttributeError::TypeMismatch),
            ("count", json!(1.5), AttributeError::TypeMismatch),
            ("count", json!("1"), AttributeError::TypeMismatch),
            ("count", json!(u64::MAX), AttributeError::ValueInvalid),
            ("ratio", json!(true), AttributeError::TypeMismatch),
        ] {
            assert_eq!(
                resolve(&mut schema, name, &value),
                Err(error),
                "{name} {value}"
            );
        }
        assert_eq!(schema.len(), 3);
    }

    #[test]
    fn structured_values_are_refused() {
        let mut schema = AttributeSchema::new();
        for value in [
            json!({"a": 1}),
            json!([[1]]),
            json!([null]),
            json!([{"a": 1}]),
        ] {
            assert_eq!(
                resolve(&mut schema, "a", &value),
                Err(AttributeError::ValueInvalid),
                "{value}"
            );
        }
        assert!(schema.is_empty());
    }

    #[test]
    fn an_undeclared_array_takes_its_type_from_its_first_element() {
        let mut schema = AttributeSchema::new();
        for (name, value, element, items) in [
            (
                "a",
                json!(["x", "y"]),
                ElementType::String,
                AttributeArray::String(vec!["x".into(), "y".into()]),
            ),
            (
                "b",
                json!([1, 2]),
                ElementType::Int,
                AttributeArray::Int(vec![1, 2]),
            ),
            (
                "c",
                json!([1.5]),
                ElementType::Float,
                AttributeArray::Float(vec![1.5]),
            ),
            (
                "d",
                json!([true, false]),
                ElementType::Bool,
                AttributeArray::Bool(vec![true, false]),
            ),
        ] {
            assert_eq!(
                resolve(&mut schema, name, &value),
                Ok(AttributeValue::Array(items))
            );
            assert_eq!(schema[name], AttributeType::Array(element));
        }
        // The first element decides: a later one of another type does not fit.
        for value in [json!([1, "x"]), json!([1, null]), json!([1, [2]])] {
            assert_eq!(
                resolve(&mut schema, "e", &value),
                Err(AttributeError::TypeMismatch)
            );
            assert!(!schema.contains_key("e"));
        }
        // An empty array tells nothing of its elements.
        assert_eq!(
            resolve(&mut schema, "f", &json!([])),
            Ok(AttributeValue::Null)
        );
        assert!(!schema.contains_key("f"));
    }

    #[test]
    fn the_new_types_are_declared_and_checked() {
        let uuid = "0191e5c8-7b3a-7c2e-9f10-0123456789ab";
        let bytes = [0x01, 0x91, 0xe5, 0xc8, 0x7b, 0x3a, 0x7c, 0x2e];
        let mut schema = schema(&[
            ("big", AttributeType::Uint),
            ("id", AttributeType::Uuid),
            ("blob", AttributeType::Bytes),
            ("ids", AttributeType::Array(ElementType::Uuid)),
            ("when", AttributeType::Array(ElementType::Datetime)),
            ("tags", AttributeType::Array(ElementType::String)),
        ]);
        assert_eq!(
            resolve(&mut schema, "big", &json!(u64::MAX)),
            Ok(AttributeValue::Uint(u64::MAX))
        );
        assert_eq!(
            resolve(&mut schema, "id", &json!(uuid.to_uppercase())),
            Ok(AttributeValue::Uuid(parse_uuid(uuid).unwrap()))
        );
        assert_eq!(
            parse_uuid(uuid).unwrap()[..8],
            bytes,
            "the digits are the bytes in order"
        );
        assert_eq!(
            parse_uuid("00112233-4455-6677-8899-aabbccddeeff"),
            Some([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ]),
            "each group lands in its own bytes"
        );
        assert_eq!(format_uuid(parse_uuid(uuid).unwrap()), uuid);
        // Every hyphen is checked: a hex digit in its place keeps 36 bytes and valid groups.
        for at in [8, 13, 18, 23] {
            let mut text = uuid.as_bytes().to_vec();
            text[at] = b'0';
            assert_eq!(
                parse_uuid(std::str::from_utf8(&text).unwrap()),
                None,
                "hyphen at {at}"
            );
        }
        assert_eq!(parse_uuid(&format!("{uuid}0")), None, "a 37th byte");
        assert_eq!(
            resolve(&mut schema, "blob", &json!("AZHlyHs6fC4=")),
            Ok(AttributeValue::Bytes(bytes.to_vec()))
        );
        assert_eq!(
            resolve(&mut schema, "ids", &json!([uuid, uuid])),
            Ok(AttributeValue::Array(AttributeArray::Uuid(vec![
                parse_uuid(
                    uuid
                )
                .unwrap();
                2
            ])))
        );
        // A declared array takes an empty array, stored as one.
        assert_eq!(
            resolve(&mut schema, "tags", &json!([])),
            Ok(AttributeValue::Array(AttributeArray::String(vec![])))
        );
        for (name, value, error) in [
            ("big", json!(-1), AttributeError::ValueInvalid),
            ("big", json!(u64::MAX as f64), AttributeError::TypeMismatch),
            ("big", json!("1"), AttributeError::TypeMismatch),
            (
                "id",
                json!(uuid.replace('-', "")),
                AttributeError::ValueInvalid,
            ),
            (
                "id",
                json!(format!("{{{uuid}}}")),
                AttributeError::ValueInvalid,
            ),
            (
                "id",
                json!("0191e5c8-7b3a-7c2e-9f10-0123456789ag"),
                AttributeError::ValueInvalid,
            ),
            // A dash one place off, and a two-byte letter in place of two digits.
            (
                "id",
                json!("0191e5c8-7b3a7-c2e-9f10-0123456789ab"),
                AttributeError::ValueInvalid,
            ),
            (
                "id",
                json!("0191e5c8-7b3a-7c2e-9f10-01234567žab"),
                AttributeError::ValueInvalid,
            ),
            ("blob", json!("not base64!"), AttributeError::ValueInvalid),
            ("blob", json!(1), AttributeError::TypeMismatch),
            ("ids", json!([uuid, "x"]), AttributeError::ValueInvalid),
            ("ids", json!(uuid), AttributeError::TypeMismatch),
            ("tags", json!(["a", 1]), AttributeError::TypeMismatch),
            ("tags", json!(["a", null]), AttributeError::TypeMismatch),
            ("tags", json!("a"), AttributeError::TypeMismatch),
            ("when", json!(["yesterday"]), AttributeError::ValueInvalid),
            ("id", json!(["x"]), AttributeError::TypeMismatch),
        ] {
            assert_eq!(
                resolve(&mut schema, name, &value),
                Err(error),
                "{name} {value}"
            );
        }
    }

    /// A string at the value bound is taken; one byte more, in a string, an
    /// array element or a bytes value, is too large.
    #[test]
    fn a_value_is_bounded_at_its_edge() {
        let mut schema = schema(&[
            ("a", AttributeType::String),
            ("tags", AttributeType::Array(ElementType::String)),
            ("blob", AttributeType::Bytes),
        ]);
        let at = "x".repeat(MAX_VALUE_BYTES);
        assert!(resolve(&mut schema, "a", &json!(at)).is_ok());
        let over = format!("{at}x");
        for (name, value) in [
            ("a", json!(over)),
            ("tags", json!(["a", over])),
            ("blob", json!(over)),
        ] {
            assert_eq!(
                resolve(&mut schema, name, &value),
                Err(AttributeError::ValueTooLarge),
                "{name}"
            );
        }
    }

    #[test]
    fn bytes_have_no_index_and_no_array_type() {
        assert_eq!(
            AttributeType::Bytes.index_kind(FilterIndex::default()),
            None
        );
        assert_eq!(
            AttributeType::Uuid.index_kind(FilterIndex::default()),
            Some("btree")
        );
        assert_eq!(
            AttributeType::Uint.index_kind(FilterIndex::default()),
            Some("btree")
        );
        assert_eq!(
            AttributeType::Array(ElementType::Bool).index_kind(FilterIndex::default()),
            Some("label_list")
        );
        // The old forms keep their text, and an array is a table.
        let parsed: AttributeSchema =
            serde_json::from_value(json!({"a": "int", "b": {"array": "uuid"}, "c": "bytes"}))
                .unwrap();
        assert_eq!(parsed["a"], AttributeType::Int);
        assert_eq!(parsed["b"], AttributeType::Array(ElementType::Uuid));
        assert_eq!(parsed["c"], AttributeType::Bytes);
        assert!(serde_json::from_value::<AttributeType>(json!({"array": "bytes"})).is_err());
    }

    #[test]
    fn reserved_and_malformed_names_are_refused() {
        for name in ["_x", "_", "source_id", "updated_at", "attributes", "vector"] {
            assert_eq!(
                check_name(name),
                Err(AttributeError::NameReserved),
                "{name}"
            );
        }
        for name in ["", "A", "1a", "a-b", "a.b", "a b", "é"] {
            assert_eq!(check_name(name), Err(AttributeError::NameInvalid), "{name}");
        }
        for name in ["a", "a1", "a_b", "created_at"] {
            assert_eq!(check_name(name), Ok(()), "{name}");
        }
    }

    #[test]
    fn the_attribute_count_holds_at_its_edge() {
        let mut full: AttributeSchema = (0..MAX_ATTRIBUTES)
            .map(|n| (format!("a{n}"), AttributeType::Int))
            .collect();
        assert_eq!(check_schema(&full), Ok(()));
        // A declared attribute still takes values at the bound; a new one does not.
        assert!(resolve(&mut full, "a0", &json!(1)).is_ok());
        assert_eq!(
            resolve(&mut full, "extra", &json!(1)),
            Err(AttributeError::TooMany)
        );
        assert_eq!(full.len(), MAX_ATTRIBUTES);
        full.insert("extra".into(), AttributeType::Int);
        assert_eq!(check_schema(&full), Err(AttributeError::TooMany));
    }

    #[test]
    fn an_attribute_has_the_indexes_its_type_supports() {
        let schema = schema(&[
            ("title", AttributeType::String),
            ("count", AttributeType::Int),
            ("blob", AttributeType::Bytes),
        ]);
        // `bytes` has none.
        let names: Vec<_> = possible_indexes(&schema)
            .map(|(attribute, _, _, name)| (attribute.to_owned(), name))
            .collect();
        let expected = [
            ("count", "attr_count_idx"),
            ("title", "attr_title_idx"),
            ("title", "attrfts_title_idx"),
            ("title", "attrngram_title_idx"),
        ];
        assert_eq!(
            names,
            expected.map(|(attribute, name)| (attribute.to_owned(), name.to_owned()))
        );
        // What a table has, as the options that differ from the default.
        let built = ["attr_title_idx", "attrfts_title_idx"];
        let present = indexes_present(
            &schema,
            |name| built.contains(&name),
            |_| Some(StringIndex::BTree),
            |_| None,
        )
        .unwrap();
        assert_eq!(
            present,
            AttributeIndexes::from([
                (
                    "count".to_owned(),
                    AttributeIndex {
                        index: FilterIndex::Enabled(false),
                        ..Default::default()
                    }
                ),
                (
                    "title".to_owned(),
                    AttributeIndex {
                        full_text: true,
                        ..Default::default()
                    }
                ),
            ])
        );
        assert_eq!(
            indexes_present(&schema, |_| true, |_| Some(StringIndex::Bitmap), |_| None)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn an_array_of_strings_has_a_full_text_index_and_no_other_array_has() {
        let strings = AttributeType::Array(ElementType::String);
        assert!(strings.supports(IndexOption::FullText));
        assert!(!strings.supports(IndexOption::Ngram));
        assert!(strings.supports(IndexOption::Scalar));
        for element in [ElementType::Int, ElementType::Uuid, ElementType::Datetime] {
            assert!(!AttributeType::Array(element).supports(IndexOption::FullText));
        }
        let schema = schema(&[("tags", strings)]);
        let on = AttributeIndex {
            full_text: true,
            ..Default::default()
        };
        assert_eq!(
            check_indexes(&schema, &AttributeIndexes::from([("tags".to_owned(), on)])),
            Ok(())
        );
    }

    #[test]
    fn index_options_name_a_declared_attribute_and_what_its_type_can_have() {
        let schema = schema(&[
            ("title", AttributeType::String),
            ("blob", AttributeType::Bytes),
        ]);
        let options = |name: &str, options| AttributeIndexes::from([(name.to_owned(), options)]);
        let off = AttributeIndex {
            index: FilterIndex::Enabled(false),
            ..Default::default()
        };
        let text = AttributeIndex {
            ngram: true,
            ..Default::default()
        };
        assert_eq!(
            check_indexes(&schema, &options("title", off.clone())),
            Ok(())
        );
        assert_eq!(
            check_indexes(&schema, &options("title", text.clone())),
            Ok(())
        );
        let analyzed = |analyzer| AttributeIndex {
            full_text: true,
            analyzer: Some(analyzer),
            ..Default::default()
        };
        let ngram = |min, max| Analyzer {
            tokenizer: Tokenizer::Ngram,
            ngram_min_length: min,
            ngram_max_length: max,
            ..Default::default()
        };
        let german = Analyzer {
            language: Some(Language::German),
            stop_words: Some(vec!["und".to_owned()]),
            ascii_folding: true,
            ..Default::default()
        };
        assert_eq!(
            check_indexes(&schema, &options("title", analyzed(german.clone()))),
            Ok(())
        );
        assert_eq!(
            check_indexes(&schema, &options("title", analyzed(ngram(2, 5)))),
            Ok(())
        );
        // An analyzer without the index it belongs to is kept.
        let unused = AttributeIndex {
            full_text: false,
            ..analyzed(german)
        };
        assert_eq!(
            check_indexes(&schema, &options("title", unused.clone())),
            Ok(())
        );
        let word = |word: &str| Analyzer {
            stop_words: Some(vec![word.to_owned()]),
            ..Default::default()
        };
        for (name, entry) in [
            ("nope", off.clone()),
            ("title", AttributeIndex::default()),
            ("blob", off),
            ("blob", text),
            // An analyzer is of a type that can have a full-text index.
            ("blob", unused),
            // Every setting is within its bounds and meant for its tokenizer.
            ("title", analyzed(ngram(0, 3))),
            ("title", analyzed(ngram(4, 3))),
            ("title", analyzed(ngram(1, NGRAM_LENGTH_MAX + 1))),
            (
                "title",
                analyzed(Analyzer {
                    ngram_min_length: 2,
                    ..Default::default()
                }),
            ),
            (
                "title",
                analyzed(Analyzer {
                    language: Some(Language::English),
                    ..ngram(3, 3)
                }),
            ),
            (
                "title",
                analyzed(Analyzer {
                    max_token_length: 0,
                    ..Default::default()
                }),
            ),
            ("title", analyzed(word(""))),
            (
                "title",
                analyzed(word(&"w".repeat(STOP_WORD_BYTES_MAX + 1))),
            ),
        ] {
            assert_eq!(
                check_indexes(&schema, &options(name, entry)),
                Err(AttributeError::IndexInvalid),
                "{name}"
            );
        }
    }

    #[test]
    fn an_analyzer_that_differs_from_the_built_one_is_stale() {
        fn stale<'a>(wanted: &'a AttributeIndexes, built: &'a AttributeIndexes) -> Vec<&'a str> {
            stale_analyzers(wanted, built).collect()
        }
        let with = |analyzer: Option<Analyzer>| {
            AttributeIndexes::from([(
                "title".to_owned(),
                AttributeIndex {
                    full_text: true,
                    analyzer,
                    ..Default::default()
                },
            )])
        };
        let folded = Analyzer {
            ascii_folding: true,
            ..Default::default()
        };
        assert_eq!(stale(&with(Some(folded.clone())), &with(None)), ["title"]);
        assert_eq!(stale(&with(None), &with(Some(folded.clone()))), ["title"]);
        assert!(stale(&with(Some(folded.clone())), &with(Some(folded.clone()))).is_empty());
        assert!(stale(&with(None), &with(None)).is_empty());
        // An analyzer that is not used makes nothing stale.
        let unused = with(Some(folded.clone()))
            .into_iter()
            .map(|(name, options)| {
                let full_text = false;
                (
                    name,
                    AttributeIndex {
                        full_text,
                        ..options
                    },
                )
            })
            .collect();
        assert!(stale(&unused, &with(None)).is_empty());
        assert!(stale(&with(None), &unused).is_empty());
        // An index that is not built is built, not rebuilt.
        assert!(stale(&with(None), &AttributeIndexes::new()).is_empty());
    }

    #[test]
    fn every_error_has_a_distinct_code() {
        let errors = AttributeError::ALL;
        let codes: std::collections::BTreeSet<_> = errors.iter().map(|e| e.code()).collect();
        assert_eq!(codes.len(), errors.len());
        assert!(errors.iter().all(|e| e.to_string() == e.code()));
    }

    use fyrr_test_support::testgen::Rng;

    /// Generated names near the rule are accepted exactly as documented: not
    /// reserved (a built-in column or a leading `_`), then a lowercase ASCII
    /// letter and lowercase letters, digits and `_`, at most the bound.
    #[test]
    fn names_are_accepted_exactly_by_the_documented_rule() {
        let mut rng = Rng::new(359);
        let valid = ['a', 'q', 'z', '0', '9', '_'];
        for case in 0..30_000 {
            let chars = rng.size(MAX_NAME_BYTES);
            // Valid characters at every length, then at most one that is not.
            let mut name: Vec<char> = (0..chars).map(|_| *rng.pick(&valid)).collect();
            if rng.chance(0.4) && !name.is_empty() {
                let at = rng.index(name.len());
                name[at] = rng.char_from(&['A', '-', ' ', 'é', '_', '0']);
            }
            let name: String = if rng.chance(0.05) {
                rng.pick(&BUILT_IN_COLUMNS).to_string()
            } else {
                name.into_iter().collect()
            };
            let documented = if name.starts_with('_') || BUILT_IN_COLUMNS.contains(&name.as_str()) {
                Err(AttributeError::NameReserved)
            } else if name.len() <= MAX_NAME_BYTES
                && name.chars().next().is_some_and(|c| c.is_ascii_lowercase())
                && name
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            {
                Ok(())
            } else {
                Err(AttributeError::NameInvalid)
            };
            assert_eq!(check_name(&name), documented, "case {case}: {name:?}");
        }
    }

    /// A UUID parses exactly when it is 36 characters with dashes at 8, 13, 18
    /// and 23 and hexadecimal digits of either case elsewhere; it parses to the
    /// bytes its digits spell and is written back in lowercase, and every 16
    /// bytes are written as a UUID that parses back to them.
    #[test]
    fn uuids_parse_exactly_by_the_documented_form_and_round_trip() {
        let mut rng = Rng::new(487);
        for case in 0..30_000 {
            let bytes: [u8; 16] = std::array::from_fn(|_| rng.next_u64().to_le_bytes()[0]);
            assert_eq!(parse_uuid(&format_uuid(bytes)), Some(bytes), "case {case}");
            let mut chars: Vec<char> = format_uuid(bytes).chars().collect();
            for _ in 0..rng.below(3) {
                let at = rng.index(chars.len() + 1);
                match rng.below(4) {
                    0 if at < chars.len() => chars[at] = chars[at].to_ascii_uppercase(),
                    1 if at < chars.len() => {
                        chars.remove(at);
                    }
                    2 => chars.insert(at, rng.char_from(&['-', 'a', 'G', '0'])),
                    _ if at < chars.len() => chars[at] = rng.char_from(&['-', 'b', 'x', '+']),
                    _ => {}
                }
            }
            let text: String = chars.into_iter().collect();
            let dashes = [8, 13, 18, 23];
            let documented = text.chars().count() == 36
                && text.chars().enumerate().all(|(at, c)| {
                    if dashes.contains(&at) {
                        c == '-'
                    } else {
                        c.is_ascii_hexdigit()
                    }
                });
            let parsed = parse_uuid(&text);
            assert_eq!(parsed.is_some(), documented, "case {case}: {text:?}");
            if let Some(parsed) = parsed {
                assert_eq!(
                    format_uuid(parsed),
                    text.to_ascii_lowercase(),
                    "case {case}"
                );
            }
        }
    }

    fn generated_type(rng: &mut Rng) -> AttributeType {
        let elements = [
            ElementType::String,
            ElementType::Int,
            ElementType::Float,
            ElementType::Bool,
            ElementType::Datetime,
            ElementType::Uint,
            ElementType::Uuid,
        ];
        if rng.chance(0.3) {
            AttributeType::Array(*rng.pick(&elements))
        } else if rng.chance(0.1) {
            AttributeType::Bytes
        } else {
            rng.pick(&elements).scalar()
        }
    }

    fn generated_value(rng: &mut Rng, depth: u32) -> serde_json::Value {
        use serde_json::Value;
        match rng.below(if depth == 0 { 11 } else { 9 }) {
            0 => Value::Null,
            1 => json!(rng.chance(0.5)),
            2 => {
                let any = rng.next_u64() as i64;
                json!(*rng.pick(&[0, -1, 7, i64::MIN, i64::MAX, any]))
            }
            3 => {
                let any = rng.next_u64();
                json!(*rng.pick(&[i64::MAX as u64 + 1, u64::MAX, any]))
            }
            4 => json!(*rng.pick(&[0.0, -0.0, 1.5, -2.5e300, f64::MIN_POSITIVE, 2.0])),
            5 => json!(if rng.chance(0.2) {
                "x".repeat(MAX_VALUE_BYTES - 1 + rng.index(3))
            } else {
                rng.text(8)
            }),
            6 => json!(format_uuid(std::array::from_fn(|_| rng
                .next_u64()
                .to_le_bytes()[0]))),
            7 => json!(*rng.pick(&[
                "2026-01-02T03:04:05Z",
                "2026-01-02T03:04:05.123456789+14:00",
                "9999-12-31T23:59:59Z",
                "0000-01-01T00:00:00Z",
                "2026-13-01T00:00:00Z",
                "2026-01-02 03:04:05Z",
            ])),
            8 => json!(*rng.pick(&["", "AAEC", "AA==", "AA=", "!!", "YQ"])),
            9 => Value::Array(
                (0..rng.below(4))
                    .map(|_| generated_value(rng, depth + 1))
                    .collect(),
            ),
            _ => json!({ "k": generated_value(rng, depth + 1) }),
        }
    }

    /// Whether a value resolved for an attribute of `kind` is of that type.
    fn of_type(kind: AttributeType, value: &AttributeValue) -> bool {
        use {AttributeArray as A, AttributeType as T, AttributeValue as V, ElementType as E};
        matches!(
            (kind, value),
            (_, V::Null)
                | (T::Array(E::String), V::Array(A::String(_)))
                | (T::Array(E::Int), V::Array(A::Int(_)))
                | (T::Array(E::Float), V::Array(A::Float(_)))
                | (T::Array(E::Bool), V::Array(A::Bool(_)))
                | (T::Array(E::Datetime), V::Array(A::Datetime(_)))
                | (T::Array(E::Uint), V::Array(A::Uint(_)))
                | (T::Array(E::Uuid), V::Array(A::Uuid(_)))
                | (T::String, V::String(_))
                | (T::Int, V::Int(_))
                | (T::Float, V::Float(_))
                | (T::Bool, V::Bool(_))
                | (T::Datetime, V::Datetime(_))
                | (T::Uint, V::Uint(_))
                | (T::Uuid, V::Uuid(_))
                | (T::Bytes, V::Bytes(_))
        )
    }

    /// Over generated schemas, names and values: a refused value leaves the
    /// schema as it was; an accepted one only adds its own attribute, never
    /// changes a declared type, is of the attribute's type, and resolves again
    /// to the same value with the schema it left.
    #[test]
    fn resolving_only_adds_its_own_attribute_and_is_stable() {
        let mut rng = Rng::new(590);
        let names = ["a", "b", "c", "d", "e", "_x", "Bad", "source_id"];
        for case in 0..20_000 {
            let mut schema: AttributeSchema = (0..rng.below(4))
                .map(|_| (rng.pick(&names[..5]).to_string(), generated_type(&mut rng)))
                .collect();
            if rng.chance(0.05) {
                schema.extend((0..MAX_ATTRIBUTES).map(|n| (format!("f{n}"), AttributeType::Int)));
            }
            let name = *rng.pick(&names);
            let value = generated_value(&mut rng, 0);
            let before = schema.clone();
            let context = format!("case {case}: {name} = {value} in {before:?}");
            match resolve(&mut schema, name, &value) {
                Err(_) => assert_eq!(schema, before, "{context}"),
                Ok(typed) => {
                    for (key, kind) in &before {
                        assert_eq!(schema.get(key), Some(kind), "{context}");
                    }
                    assert!(
                        schema
                            .keys()
                            .all(|key| key == name || before.contains_key(key)),
                        "{context}"
                    );
                    if let Some(kind) = schema.get(name) {
                        assert!(of_type(*kind, &typed), "{context}: {typed:?}");
                    } else {
                        assert_eq!(typed, AttributeValue::Null, "{context}");
                    }
                    let after = schema.clone();
                    assert_eq!(resolve(&mut schema, name, &value), Ok(typed), "{context}");
                    assert_eq!(schema, after, "{context}");
                }
            }
        }
    }
}

use super::*;
use serde_json::value::RawValue;

thread_local! {
    /// Rows the body may still hold while it is parsed, and whether it held more.
    pub(super) static ROWS_LEFT: Cell<u64> = const { Cell::new(0) };
    pub(super) static ROWS_EXCEEDED: Cell<bool> = const { Cell::new(false) };
}
/// A list that stops being read at the row limit, so an oversized list is
/// never built.
pub(super) struct Rows<T>(pub(super) Vec<T>);
impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Rows<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<T> {
            type Value = Rows<T>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a list")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut rows = Vec::new();
                while let Some(row) = seq.next_element()? {
                    let left = ROWS_LEFT.get();
                    if left == 0 {
                        ROWS_EXCEEDED.set(true);
                        return Err(serde::de::Error::custom("too many rows"));
                    }
                    ROWS_LEFT.set(left - 1);
                    rows.push(row);
                }
                Ok(Rows(rows))
            }
        }
        deserializer.deserialize_seq(Visitor(std::marker::PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Payload {
    /// Settings of a new namespace, laid over the process defaults.
    #[serde(default)]
    pub(super) settings: Option<Box<RawValue>>,
    #[serde(default)]
    pub(super) upserts: Rows<Box<RawValue>>,
    #[serde(default)]
    pub(super) deletes: Rows<String>,
    /// Rows that write some attributes of a document that exists.
    #[serde(default)]
    pub(super) patches: Rows<Box<RawValue>>,
    /// A filter by the `id` of an upsert, a patch or a delete of the request,
    /// which the stored document with that id must meet for the change to apply.
    #[serde(default)]
    pub(super) conditions: BTreeMap<String, Value>,
    /// Deletes every document that matches the filter, before the rest of the
    /// request is applied.
    #[serde(default)]
    pub(super) delete_where: Option<Filter>,
    /// Writes the attributes of `set` into every document that matches the filter.
    #[serde(default)]
    pub(super) patch_where: Option<Object<PatchWhere>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PatchWhere {
    filter: Filter,
    /// A patch row without its `id`.
    set: Map<String, Value>,
}

/// The conditions of a request: as given, and as bound to the row of their id.
struct Conditions {
    given: BTreeMap<String, Value>,
    bound: BTreeMap<String, Filter>,
}
impl Conditions {
    /// Binds the condition of the document `id`, if it has one, to its incoming
    /// `row` (a delete has none): a comparison's value `{"row": "<attribute>"}`
    /// is what the row holds of that attribute. The filter is checked as the
    /// reader checks one.
    fn bind(
        &mut self,
        id: &str,
        row: Option<&Map<String, Value>>,
        attributes: &fyrr_core::attributes::AttributeSchema,
    ) -> Result<(), ApiError> {
        let Some(mut condition) = self.given.remove(id) else {
            return Ok(());
        };
        let invalid = || ApiError::CONDITION_INVALID;
        bind_row(&mut condition, row, attributes).ok_or_else(invalid)?;
        let filter: Filter = serde_json::from_value(condition).map_err(|_| invalid())?;
        fyrr_reader::filter_sql(&filter, attributes).map_err(|_| invalid())?;
        self.bound.insert(id.to_owned(), filter);
        Ok(())
    }
}

/// Puts the value of the incoming row where a comparison names its attribute.
/// `None` for a node that is no object, or a reference to an attribute the
/// namespace does not declare, or to a row there is none of.
fn bind_row(
    node: &mut Value,
    row: Option<&Map<String, Value>>,
    attributes: &fyrr_core::attributes::AttributeSchema,
) -> Option<()> {
    let node = node.as_object_mut()?;
    for key in ["and", "or"] {
        if let Some(nodes) = node.get_mut(key) {
            return nodes
                .as_array_mut()?
                .iter_mut()
                .try_for_each(|node| bind_row(node, row, attributes));
        }
    }
    if let Some(inner) = node.get_mut("not") {
        return bind_row(inner, row, attributes);
    }
    if let Some(value) = node.get_mut("value")
        && let Some(reference) = value.as_object()
    {
        let name = reference
            .get("row")
            .and_then(Value::as_str)
            .filter(|name| reference.len() == 1 && attributes.contains_key(*name))?;
        *value = row?.get(name).cloned().unwrap_or(Value::Null);
    }
    Some(())
}

/// What each patched document is given, by its id.
pub(super) type Patches = Vec<(String, DocumentPatch)>;

/// A row that passed its checks.
pub(super) struct Upsert {
    pub(super) id: String,
    pub(super) readers: Vec<String>,
    pub(super) text: String,
    pub(super) vector: Option<Vec<f32>>,
}

impl From<fyrr_core::attributes::AttributeError> for ApiError {
    fn from(error: fyrr_core::attributes::AttributeError) -> Self {
        Self(400, error.code())
    }
}

/// A row as `T`. It is read only when it is of a size a row can be.
fn read<'a, T: Deserialize<'a>>(raw: &'a RawValue) -> Result<T, ApiError> {
    if raw.get().len() > ROW_MAX_BYTES {
        return Err(ApiError::ROW_TOO_LARGE);
    }
    serde_json::from_str(raw.get()).map_err(|_| ApiError::BODY_INVALID)
}

/// The `vector` of a row of the body as it is read: a list's numbers go straight
/// to `f32`, as [`vector_in`] takes them from a tree of values, which is built
/// only for a map, the one value a tree reads as another (a raw value's key).
enum RowVector {
    Absent,
    Null,
    Numbers(Vec<f32>),
    /// A list with a value that is not a number, or a bool, number or string.
    Invalid,
    /// A map, as a tree of values reads it.
    Other(Value),
}

/// A number of a vector, as `Value::as_f64` reads it, or none for any other
/// value. A list or a map is read as a tree of values, with all that reading
/// one checks, and a map may be a number there.
struct Number(Option<f64>);
impl<'de> Deserialize<'de> for Number {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(AnyValue(|kind| match kind {
            Kind::Number(n) => Number(Some(n)),
            _ => Number(None),
        }))
    }
}
impl<'de> Deserialize<'de> for RowVector {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RowVector;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a vector")
            }
            // A vector is stored as float32: the numbers of a JSON body narrow to it.
            #[allow(clippy::cast_possible_truncation)]
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<RowVector, A::Error> {
                let mut numbers = Some(Vec::with_capacity(seq.size_hint().unwrap_or(0)));
                while let Some(Number(n)) = seq.next_element()? {
                    match (&mut numbers, n) {
                        (Some(list), Some(n)) => list.push(n as f32),
                        _ => numbers = None,
                    }
                }
                Ok(numbers.map_or(RowVector::Invalid, RowVector::Numbers))
            }
            fn visit_unit<E>(self) -> Result<RowVector, E> {
                Ok(RowVector::Null)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<RowVector, A::Error> {
                Value::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(RowVector::Other)
            }
            fn visit_bool<E>(self, _: bool) -> Result<RowVector, E> {
                Ok(RowVector::Invalid)
            }
            fn visit_i64<E>(self, _: i64) -> Result<RowVector, E> {
                Ok(RowVector::Invalid)
            }
            fn visit_u64<E>(self, _: u64) -> Result<RowVector, E> {
                Ok(RowVector::Invalid)
            }
            fn visit_f64<E>(self, _: f64) -> Result<RowVector, E> {
                Ok(RowVector::Invalid)
            }
            fn visit_str<E>(self, _: &str) -> Result<RowVector, E> {
                Ok(RowVector::Invalid)
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

/// What [`AnyValue`] saw: a number, or any other value.
enum Kind {
    Number(f64),
    Other,
}
/// Reads any value, and hands what it was to its function.
struct AnyValue<F>(F);
impl<'de, T, F: FnOnce(Kind) -> T> serde::de::Visitor<'de> for AnyValue<F> {
    type Value = T;
    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("any value")
    }
    // `Value::as_f64` of an integer.
    #[allow(clippy::cast_precision_loss)]
    fn visit_i64<E>(self, n: i64) -> Result<T, E> {
        Ok((self.0)(Kind::Number(n as f64)))
    }
    #[allow(clippy::cast_precision_loss)]
    fn visit_u64<E>(self, n: u64) -> Result<T, E> {
        Ok((self.0)(Kind::Number(n as f64)))
    }
    fn visit_f64<E>(self, n: f64) -> Result<T, E> {
        Ok((self.0)(Kind::Number(n)))
    }
    fn visit_bool<E>(self, _: bool) -> Result<T, E> {
        Ok((self.0)(Kind::Other))
    }
    fn visit_str<E>(self, _: &str) -> Result<T, E> {
        Ok((self.0)(Kind::Other))
    }
    fn visit_unit<E>(self) -> Result<T, E> {
        Ok((self.0)(Kind::Other))
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, seq: A) -> Result<T, A::Error> {
        Value::deserialize(serde::de::value::SeqAccessDeserializer::new(seq))?;
        Ok((self.0)(Kind::Other))
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        let value = Value::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
        Ok((self.0)(value.as_f64().map_or(Kind::Other, Kind::Number)))
    }
}

/// A row of the body: its values as a map, as `Map<String, Value>` reads it, but
/// its `vector` read as [`RowVector`]. The map keeps a `null` where the vector
/// was, so that taking it out leaves the others in main's order.
struct Fields {
    values: Map<String, Value>,
    vector: RowVector,
}
impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Fields;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a map")
            }
            fn visit_unit<E>(self) -> Result<Fields, E> {
                Ok(Fields {
                    values: Map::new(),
                    vector: RowVector::Absent,
                })
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Fields, A::Error> {
                let mut fields = self.visit_unit()?;
                while let Some(key) = map.next_key::<String>()? {
                    if key == "vector" {
                        fields.vector = map.next_value()?;
                        fields.values.insert(key, Value::Null);
                    } else {
                        let value = map.next_value()?;
                        fields.values.insert(key, value);
                    }
                }
                Ok(fields)
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// What an upsert, a patch or the `set` of a `patch_where` brings. A fault of a
/// value is kept with it: which one of several answers is the caller's order.
struct Row {
    readers: Result<Option<Vec<String>>, ApiError>,
    text: Result<Option<String>, ApiError>,
    vector: Result<Option<Vec<f32>>, ApiError>,
    /// The rest, in the order that taking the others out leaves.
    attributes: Map<String, Value>,
}
impl Row {
    fn new(attributes: Map<String, Value>, config: &Config, text_key: &str) -> Self {
        Self::with_vector(attributes, None, config, text_key)
    }
    /// The row of `attributes`; `read` is its `vector` when the row was read
    /// as [`Fields`].
    fn with_vector(
        mut attributes: Map<String, Value>,
        read: Option<RowVector>,
        config: &Config,
        text_key: &str,
    ) -> Self {
        let api = config.namespace.settings.write_api.as_ref();
        let readers = attributes.remove("readers").map(|value| {
            let readers = serde_json::from_value(value).map_err(|_| ApiError::READERS_INVALID)?;
            // Everyone reads every row of an open namespace: the permission the
            // caller asks for would not hold.
            if api.is_some_and(|api| api.open) {
                return Err(ApiError::READERS_NOT_ENFORCED);
            }
            Ok(readers)
        });
        let value = attributes.remove("vector");
        let vector = match read {
            None => value
                .filter(|value| !value.is_null())
                .map(|value| vector_in(value, config.embedding.dimensions, config)),
            Some(RowVector::Absent | RowVector::Null) => None,
            Some(RowVector::Numbers(vector)) => {
                Some(valid(vector, config.embedding.dimensions, config))
            }
            Some(RowVector::Invalid) => Some(Err(ApiError::VECTOR_INVALID)),
            Some(RowVector::Other(value)) => {
                (!value.is_null()).then(|| vector_in(value, config.embedding.dimensions, config))
            }
        };
        let text = attributes.remove(text_key).map(|value| match value {
            Value::String(text) if !text.is_empty() => Ok(text),
            _ => Err(ApiError::TEXT_MISSING),
        });
        Self {
            readers: readers.transpose(),
            text: text.transpose(),
            vector: vector.transpose(),
            attributes,
        }
    }
    /// A row of the body and its `id`. Its JSON is gone when its values are made.
    fn keyed(
        raw: Box<RawValue>,
        config: &Config,
        text_key: &str,
    ) -> Result<(String, Self), ApiError> {
        let Fields {
            values: mut row,
            vector,
        } = read(&raw)?;
        drop(raw);
        let Some(Value::String(id)) = row.remove("id") else {
            return Err(ApiError::ID_MISSING);
        };
        Ok((id, Self::with_vector(row, Some(vector), config, text_key)))
    }
}

/// The vectors of a row of a multi-vector attribute, one after the other: a
/// list of vectors of `dimensions` numbers, each one the element type stores.
fn vectors_in(value: Value, dimensions: u32, config: &Config) -> Result<Vec<f32>, ApiError> {
    let Value::Array(list) = value else {
        return Err(ApiError::VECTOR_INVALID);
    };
    let mut vectors = Vec::new();
    for vector in list {
        vectors.extend(vector_in(vector, dimensions, config)?);
    }
    Ok(vectors)
}

/// A vector of `dimensions` numbers, which the namespace's element type stores.
// A vector is stored as float32: the numbers of a JSON body narrow to it.
#[allow(clippy::cast_possible_truncation)]
fn vector_in(value: Value, dimensions: u32, config: &Config) -> Result<Vec<f32>, ApiError> {
    let Value::Array(list) = value else {
        return Err(ApiError::VECTOR_INVALID);
    };
    let vector = list
        .iter()
        .map(|n| n.as_f64().map(|n| n as f32))
        .collect::<Option<Vec<_>>>()
        .ok_or(ApiError::VECTOR_INVALID)?;
    valid(vector, dimensions, config)
}

/// `vector`, when it has `dimensions` numbers that the namespace's element type stores.
fn valid(vector: Vec<f32>, dimensions: u32, config: &Config) -> Result<Vec<f32>, ApiError> {
    fyrr_reader::embedding::validate(&vector, dimensions, config.namespace.settings.dense_element)
        .map(|()| vector)
        .map_err(|_| ApiError::VECTOR_INVALID)
}

/// What a patch `row` writes: the readers, the text with the vector of that
/// text, and the attributes it names. A patch keeps the stored vector. It may
/// change the text only with the vector of that text, which it then replaces, so
/// that the two never disagree.
fn patch_values(
    row: Row,
    config: &Config,
    tokens: &crate::apply::SourceTokens<'_>,
) -> Result<DocumentPatch, ApiError> {
    let readers = row
        .readers?
        .map(|raw| -> Result<_, ApiError> {
            // The check an upsert's readers get in its change.
            fyrr_core::connector::check_readers("readers", &raw)
                .map_err(|_| ApiError::DOCUMENT_INVALID)?;
            Ok(tokens.readers(&raw, &[])?)
        })
        .transpose()?;
    let (vector, text, attributes) = (row.vector?, row.text?, row.attributes);
    if let Some(text) = &text {
        if text.contains('\0') {
            return Err(ApiError::DOCUMENT_INVALID);
        }
        if text.len() > crate::chunk::MAX_BYTES {
            return Err(ApiError::TEXT_TOO_LARGE);
        }
    }
    // The vector goes with the text it stands for; a text without one would
    // need embedding, which a patch does not do.
    match (&text, &vector) {
        (None, Some(_)) => return Err(ApiError::VECTOR_NOT_PATCHABLE),
        (Some(_), None) if config.embedding.endpoint.is_empty() => {
            return Err(ApiError::EMBEDDING_NOT_CONFIGURED);
        }
        (Some(_), None) => return Err(ApiError::TEXT_NOT_PATCHABLE),
        _ => {}
    }
    // The stored vectors of the named vector attributes are kept as they are:
    // a patch brings none, and one that changes the attribute a vector was
    // embedded from would leave the two disagreeing.
    for name in attributes.keys() {
        let vectors = &config.namespace.settings.vectors;
        if vectors.contains_key(name) {
            return Err(ApiError::VECTOR_NOT_PATCHABLE);
        }
        if vectors.values().any(|v| v.from.as_deref() == Some(name)) {
            return Err(ApiError::TEXT_NOT_PATCHABLE);
        }
    }
    let schema = &config.namespace.settings.attributes;
    for (name, value) in &attributes {
        let kind = schema.get(name).ok_or(ApiError::ATTRIBUTE_UNDECLARED)?;
        fyrr_core::attributes::check_name(name)?;
        fyrr_core::attributes::check_value(*kind, value)?;
    }
    Ok(DocumentPatch {
        readers,
        text,
        vector,
        attributes,
    })
}

/// The checked writes by filter of the request. The filters are compiled as
/// the committer will compile them, so that one it cannot is refused here; the
/// documents they match are found by the committer. They carry `revision`, the
/// request's.
pub(super) fn checked_filter_writes(
    body: &mut Payload,
    config: &Config,
    text_key: &str,
    revision: &str,
) -> Result<Option<FilterWrites>, ApiError> {
    let compiles = |filter: &Filter| {
        fyrr_reader::filter_sql(filter, &config.namespace.settings.attributes)
            .map(drop)
            .map_err(|_| ApiError::FILTER_INVALID)
    };
    let delete = body.delete_where.take();
    let patch = body.patch_where.take();
    if delete.is_none() && patch.is_none() {
        return Ok(None);
    }
    if let Some(filter) = &delete {
        compiles(filter)?;
    }
    let patch = patch
        .map(|Object(patch)| -> Result<_, ApiError> {
            compiles(&patch.filter)?;
            let hasher = fyrr_reader::storage::Hasher::new(config);
            let tokens = crate::apply::SourceTokens::new(config, &hasher, API_SOURCE_ID);
            let values = patch_values(Row::new(patch.set, config, text_key), config, &tokens)?;
            // A text needs the vector of its own for each document.
            if values.text.is_some() {
                return Err(ApiError::TEXT_NOT_PATCHABLE);
            }
            Ok(FilterPatch {
                filter: patch.filter,
                values: Box::new(values),
            })
        })
        .transpose()?;
    Ok(Some(FilterWrites {
        source_revision: revision.to_owned(),
        revision_order: i64::MAX,
        delete,
        patch,
    }))
}

/// The checked rows of the request: its upserts, their attribute columns, its
/// patches and the filters of its conditions by the id they test.
type Checked = (
    Vec<Upsert>,
    Vec<(String, ArrayRef)>,
    Patches,
    BTreeMap<String, Filter>,
);

/// The checked rows of the request, against the schema, the text key and the
/// vector dimension the namespace was created with. The rows are taken from
/// `body`, not copied.
pub(super) fn checked(
    body: &mut Payload,
    config: &Config,
    text_key: &str,
    order: Vec<String>,
) -> Result<Checked, ApiError> {
    let attributes = &config.namespace.settings.attributes;
    let mut conditions = Conditions {
        given: std::mem::take(&mut body.conditions),
        bound: BTreeMap::new(),
    };
    let mut ids = std::collections::HashSet::new();
    let mut unique = |id: &String| {
        ids.insert(id.clone())
            .then_some(())
            .ok_or(ApiError::DUPLICATE_ID)
    };
    body.deletes.0.iter().try_for_each(&mut unique)?;
    let mut rows = Vec::with_capacity(body.upserts.0.len());
    let vectors = &config.namespace.settings.vectors;
    // One column of rows for each vector attribute, in name order.
    let mut named: Vec<Vec<Option<Vec<f32>>>> = vec![Vec::new(); vectors.len()];
    let mut columns = crate::prepare::AttributeColumns::new(
        attributes,
        order
            .iter()
            .filter(|name| attributes.contains_key(*name))
            .cloned()
            .collect(),
    );
    for raw in std::mem::take(&mut body.upserts.0) {
        let (id, row) = Row::keyed(raw, config, text_key)?;
        unique(&id)?;
        let readers = row.readers?.unwrap_or_default();
        let text = row.text?.ok_or(ApiError::TEXT_MISSING)?;
        if text.len() > crate::chunk::MAX_BYTES {
            // A row is one record: no chunking. The reader counts every row
            // of such a namespace as a document
            // (`PreparedReader::scan_documents`).
            return Err(ApiError::TEXT_TOO_LARGE);
        }
        // The row's own vector, or the provider's embedding of its text.
        let vector = row.vector?;
        if vector.is_none() && config.embedding.endpoint.is_empty() {
            return Err(ApiError::EMBEDDING_NOT_CONFIGURED);
        }
        let mut row = row.attributes;
        // A vector attribute left out or `null` is null. One that names the
        // attribute it is embedded from takes the embedding of its value,
        // which the writer makes, unless the row brings the vector.
        for ((name, spec), column) in vectors.iter().zip(&mut named) {
            let own = match row.remove(name) {
                None | Some(Value::Null) => None,
                Some(value) if spec.multi => Some(vectors_in(value, spec.dimensions, config)?),
                Some(value) => Some(vector_in(value, spec.dimensions, config)?),
            };
            let embedded = own.is_none()
                && spec.from.as_ref().is_some_and(|source| {
                    matches!(row.get(source), Some(Value::String(text)) if !text.is_empty())
                });
            if embedded && config.embedding.endpoint.is_empty() {
                return Err(ApiError::EMBEDDING_NOT_CONFIGURED);
            }
            column.push(own);
        }
        if row.keys().any(|name| !attributes.contains_key(name)) {
            return Err(ApiError::ATTRIBUTE_UNDECLARED);
        }
        conditions.bind(&id, Some(&row), attributes)?;
        columns.push(&row)?;
        rows.push(Upsert {
            id,
            readers,
            text,
            vector,
        });
    }
    let mut patches = Vec::with_capacity(body.patches.0.len());
    let hasher = fyrr_reader::storage::Hasher::new(config);
    let tokens = crate::apply::SourceTokens::new(config, &hasher, API_SOURCE_ID);
    for raw in std::mem::take(&mut body.patches.0) {
        let (id, row) = Row::keyed(raw, config, text_key)?;
        // The check that the envelope makes of every id, made before anything is
        // published for the request.
        fyrr_core::limits::check_id("id", &id).map_err(|_| ApiError::DOCUMENT_INVALID)?;
        unique(&id)?;
        let patch = patch_values(row, config, &tokens)?;
        conditions.bind(&id, Some(&patch.attributes), attributes)?;
        patches.push((id, patch));
    }
    // A delete has no row to refer to, and a condition names an id of the request.
    for id in &body.deletes.0 {
        conditions.bind(id, None, attributes)?;
    }
    if !conditions.given.is_empty() {
        return Err(ApiError::CONDITION_INVALID);
    }
    // A null row of a vector column holds the room of a vector too, and a row of
    // a multi-vector column the room of the vectors it carries. The columns are
    // refused here, by the bound an envelope is held to, before they are
    // allocated: the request's text and attributes are bounded by its body, these
    // are not.
    let numbers: u64 = vectors
        .values()
        .zip(&named)
        .map(|(spec, column)| {
            if spec.multi {
                column.iter().flatten().map(|row| row.len() as u64).sum()
            } else {
                (rows.len() as u64).saturating_mul(u64::from(spec.dimensions))
            }
        })
        .sum();
    if numbers.saturating_mul(config.namespace.settings.dense_element.bytes())
        > config.writer.commit.group_max_bytes.as_u64()
    {
        return Err(ApiError::REQUEST_TOO_LARGE);
    }
    // The columns follow the table's: the typed ones, then the vectors.
    let mut typed = columns.finish();
    typed.extend(vectors.iter().zip(named).map(|((name, spec), column)| {
        (
            name.clone(),
            crate::prepare::named_vector_column(
                config.namespace.settings.dense_element,
                spec,
                column.iter().map(Option::as_deref),
            ),
        )
    }));
    typed.sort_by_key(|(name, _)| order.iter().position(|ordered| ordered == name));
    Ok((rows, typed, patches, conditions.bound))
}

/// The attributes that the upserts and patches of the request name and the schema
/// does not declare (not `patch_where`: the committer may refuse that write after
/// the schema is published), each with the type of its first value (`resolve` infers it and
/// checks the name, the bound and the value). A row that is too large or not an
/// object is left to the check of the rows. A `null` or an empty array infers
/// nothing: the attribute stays undeclared.
pub(super) fn inferred_attributes(
    body: &Payload,
    settings: &NamespaceSettings,
) -> Result<AttributeSchema, ApiError> {
    let text_key = settings
        .namespace
        .write_api
        .as_ref()
        .map_or("text", |api| api.text_attribute.as_str());
    let mut schema = settings.namespace.attributes.clone();
    let reserved = |name: &str| {
        matches!(name, "id" | "readers" | "vector")
            || name == text_key
            || settings.namespace.vectors.contains_key(name)
    };
    for raw in body.upserts.0.iter().chain(&body.patches.0) {
        let Ok(row) = read::<BTreeMap<String, &RawValue>>(raw) else {
            continue;
        };
        for (name, value) in row {
            if !reserved(&name) && !schema.contains_key(&name) {
                let value =
                    serde_json::from_str(value.get()).map_err(|_| ApiError::BODY_INVALID)?;
                fyrr_core::attributes::resolve(&mut schema, &name, &value)?;
            }
        }
    }
    schema.retain(|name, _| !settings.namespace.attributes.contains_key(name));
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row read with its vector apart is the row main read through a map of
    /// values: the same id, readers, text, vector to the bit, and attributes in
    /// the same order, whatever the vector is and wherever it stands; and a row
    /// main refused is refused for the same code. Main's reading checks every
    /// value of a vector as a tree of values does: its depth, the range of its
    /// numbers, the surrogates of its strings, and a raw value's key, which turns a
    /// map into the value of its string.
    #[test]
    fn a_row_read_with_its_vector_apart_is_the_row_of_its_map() {
        let (mut config, _) = crate::lease::tests::local_config("row-vector");
        config.embedding.dimensions = 4;
        let code = |ApiError(status, code)| (status, code);
        let outcome = |row: Row| {
            (
                row.readers.map_err(code),
                row.text.map_err(code),
                row.vector
                    .map(|v| v.map(|v| v.iter().map(|n| n.to_bits()).collect::<Vec<_>>()))
                    .map_err(code),
                row.attributes.into_iter().collect::<Vec<_>>(),
            )
        };
        // What main's `keyed` answered: the row read as a map of values.
        let main = |raw: &RawValue| {
            let mut map: Map<String, Value> = read(raw).map_err(code)?;
            let Some(Value::String(id)) = map.remove("id") else {
                return Err((400, "id_missing"));
            };
            Ok((id, outcome(Row::new(map, &config, "text"))))
        };
        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        let deep_number = format!("{}1{}", "[".repeat(200), "]".repeat(200));
        let raw = "$serde_json::private::RawValue";
        let vectors = [
            "[1, 2.5, -0, 3e-45]".to_owned(),
            "[1e38, 4e38, -1, 18446744073709551615]".to_owned(),
            "[1, 2, 3]".to_owned(),
            "[1, 2, 3, \"4\"]".to_owned(),
            "[1, [2], 3, 4]".to_owned(),
            "[1, [], 3, 4]".to_owned(),
            "[1, null, 3, 4]".to_owned(),
            "[1, {\"a\": 1}, 3, 4]".to_owned(),
            "[1, {\"a\": 1, \"a\": 2}, 3, 4]".to_owned(),
            "[]".to_owned(),
            "null".to_owned(),
            "\"ž\"".to_owned(),
            "7".to_owned(),
            "true".to_owned(),
            "{}".to_owned(),
            "{\"vector\": [1, 2, 3, 4]}".to_owned(),
            // What only reading a value as a tree refuses.
            format!("[1, {deep}, 3, 4]"),
            deep.clone(),
            format!("{{\"a\": {deep}}}"),
            format!("{}{}", "[".repeat(127), "]".repeat(127)),
            format!("{}{}", "[".repeat(128), "]".repeat(128)),
            "[1, [1e400], 3, 4]".to_owned(),
            "[1e400, 2, 3, 4]".to_owned(),
            "{\"a\": 1e400}".to_owned(),
            "[1, [\"\\ud800\"], 3, 4]".to_owned(),
            "[1, \"\\ud800\", 3, 4]".to_owned(),
            "{\"a\": \"\\ud800\"}".to_owned(),
            "{\"\\ud800\": 1}".to_owned(),
            // A raw value's key: the map is the value its string holds.
            format!("{{\"{raw}\": \"[1, 2, 3, 4]\"}}"),
            format!("{{\"{raw}\": \"null\"}}"),
            format!("{{\"{raw}\": \"[1, 2]\"}}"),
            format!("{{\"{raw}\": \"[1, 2, 3, 4\"}}"),
            format!("{{\"{raw}\": 1}}"),
            format!("{{\"{raw}\": \"[1, 2, 3, 4]\", \"a\": 1}}"),
            format!("[1, {{\"{raw}\": \"2\"}}, 3, 4]"),
            format!("[1, {{\"{raw}\": \"[2]\"}}, 3, 4]"),
            format!("[1, {{\"{raw}\": \"1e400\"}}, 3, 4]"),
            // Numbers at and beyond the edges of a float.
            "[-0.0, 1e-39, 1.4e-45, 1e-46]".to_owned(),
            "[1e38, 3.4028235e38, -3.4028235e38, 1]".to_owned(),
            "[3.5e38, 1, 2, 3]".to_owned(),
            "[1e308, 1, 2, 3]".to_owned(),
            "[-1e400, 1, 2, 3]".to_owned(),
            "[18446744073709551615, -9223372036854775808, 0, 1]".to_owned(),
            "[0.1, 0.30000000000000004, 1.0000000000000002, 16777217]".to_owned(),
            "[1, 2, 3, 4, 5]".to_owned(),
            "[1, 2, 3, \"NaN\"]".to_owned(),
            "[1, 2, 3, NaN]".to_owned(),
            "[1, 2, 3, null]".to_owned(),
            "\"NaN\"".to_owned(),
            "[1, 2, 3, \"\\ud800\"]".to_owned(),
            "\"\\ud800\"".to_owned(),
            "[1, {\"a\": \"\\ud800\"}, 3, 4]".to_owned(),
            "[1, {\"\\ud800\": 1}, 3, 4]".to_owned(),
            "{\"\\udc00\": 1}".to_owned(),
            "[1, [-1e999], 3, 4]".to_owned(),
            "[1, 2, 3, 4,]".to_owned(),
            "[1, [2, 3, 4]]".to_owned(),
            deep_number.clone(),
            format!("{{\"a\":{deep_number}}}"),
            format!("[1,{deep_number}]"),
        ];
        let mut differ = Vec::new();
        for vector in &vectors {
            for row in [
                format!(r#"{{"id":"ž","vector":{vector},"a":1,"text":"t","b":[1,2],"c":"č"}}"#),
                format!(r#"{{"a":1,"id":"x","text":"t","b":2,"vector":{vector}}}"#),
                format!(r#"{{"vector":[9],"id":"x","a":{{}},"vector":{vector},"z":null}}"#),
                format!(r#"{{"id":"x","readers":["grp:a"],"vector":{vector},"vector":null}}"#),
                format!(r#"{{"id":"x","vector":{vector},"vector":[1,2,3,4]}}"#),
                format!(r#"{{"vector":{vector}}}"#),
                format!(r#"{{"vector":{vector},"id":7}}"#),
                format!(r#"{{"id":"x","text":"t","vector":[1,2,3,4],"vector":{vector}}}"#),
                format!(r#"{{"id":"x","text":"t","\u0076ector":{vector},"b":2}}"#),
                format!(r#"{{"id":"x","text":"t","\u0076ector":{vector},"vector":[1,2,3,4]}}"#),
                format!(r#"{{"vector":{vector},"id":"x","text":"t","ü":[1],"vector":[4,3,2,1]}}"#),
                r#"{"id":"x","b":1,"a":2}"#.to_owned(),
            ] {
                // A body whose raw rows do not read is refused before either,
                // a raw value's key among them since serde_json 1.0.157.
                let Ok(raw) = serde_json::from_str::<Box<RawValue>>(&row) else {
                    continue;
                };
                let main = main(&raw);
                let read = Row::keyed(raw, &config, "text")
                    .map(|(id, row)| (id, outcome(row)))
                    .map_err(code);
                if read != main {
                    differ.push(format!("{row}\n  main: {main:?}\n  read: {read:?}"));
                }
            }
        }
        assert!(
            differ.is_empty(),
            "{} rows differ:\n{}",
            differ.len(),
            differ.join("\n")
        );
        // A row that is not an object is refused as main refused it.
        for row in ["null", "[1]", "\"row\"", "1"] {
            let raw: Box<RawValue> = serde_json::from_str(row).expect("raw");
            assert_eq!(
                Row::keyed(raw, &config, "text")
                    .map(|(id, _)| id)
                    .map_err(code),
                serde_json::from_str::<Map<String, Value>>(row)
                    .map(|_| String::new())
                    .map_err(|_| (400, "body_invalid")),
                "{row}"
            );
        }
    }

    /// An upsert and a patch read the same values, and each names the first fault
    /// of its own order.
    #[test]
    fn a_row_with_several_faults_is_refused_for_the_first_of_its_kind() {
        let (mut config, _) = crate::lease::tests::local_config("row-faults");
        config.namespace.settings.write_api =
            Some(serde_json::from_value(json!({})).expect("settings"));
        let answer = |kind: &str, rows: &[&str]| {
            ROWS_LEFT.set(10);
            let body = format!(r#"{{"{kind}":[{}]}}"#, rows.join(","));
            let mut body: Payload = serde_json::from_str(&body).expect("body");
            checked(&mut body, &config, "text", Vec::new())
                .map(drop)
                .map_err(|ApiError(status, code)| (status, code))
        };
        let large = "ř".repeat(crate::chunk::MAX_BYTES / 2 + 1);
        // Of one row: each step puts right what the one before it was refused for.
        let steps = |kind: &str, steps: &[(&str, Value, (u16, &str))]| {
            let mut row = json!({
                "id": "ž", "readers": "grp:x", "text": "", "vector": [1], "other": 1
            });
            for (name, value, refused) in steps {
                row[name] = value.clone();
                let row = row.to_string();
                assert_eq!(answer(kind, &[&row]), Err(*refused), "{kind} {row}");
            }
        };
        let vector = json!(vec![1.0; config.embedding.dimensions as usize]);
        steps(
            "upserts",
            &[
                ("readers", json!([1]), (400, "readers_invalid")),
                ("readers", json!([]), (400, "text_missing")),
                ("text", json!(large), (413, "text_too_large")),
                ("text", json!("ř"), (400, "vector_invalid")),
                ("vector", Value::Null, (400, "attribute_undeclared")),
                ("vector", vector.clone(), (400, "attribute_undeclared")),
            ],
        );
        steps(
            "patches",
            &[
                ("readers", json!([1]), (400, "readers_invalid")),
                ("readers", json!(["ž"]), (400, "document_invalid")),
                ("readers", json!([]), (400, "vector_invalid")),
                ("vector", Value::Null, (400, "text_missing")),
                ("vector", vector.clone(), (400, "text_missing")),
                (
                    "text",
                    json!(format!("{large}\0")),
                    (400, "document_invalid"),
                ),
                ("text", json!(large), (413, "text_too_large")),
                ("text", json!("ř"), (400, "attribute_undeclared")),
            ],
        );
        for kind in ["upserts", "patches"] {
            let long = format!(r#"{{"text":"{}"}}"#, "x".repeat(ROW_MAX_BYTES));
            for (row, refused) in [
                (long.as_str(), (413, "row_too_large")),
                (r#"["id"]"#, (400, "body_invalid")),
                (r#"{"text":1e999}"#, (400, "body_invalid")),
                (r#"{"id":1,"readers":1}"#, (400, "id_missing")),
            ] {
                assert_eq!(answer(kind, &[row]), Err(refused), "{kind}");
            }
        }
        let patch = r#"{"id":"ž"}"#;
        assert_eq!(answer("patches", &[patch]), Ok(()));
        // A null `vector` is none: the text of the patch has no vector.
        let null = r#"{"id":"ž","vector":null}"#;
        assert_eq!(answer("patches", &[null]), Ok(()));
        let text = r#"{"id":"ž","text":"ř","vector":null}"#;
        assert_eq!(answer("patches", &[text]), Err((400, "text_not_patchable")));
        assert_eq!(
            answer("patches", &[patch, r#"{"id":"ž","readers":1}"#]),
            Err((400, "duplicate_id"))
        );
    }

    /// The checked columns are in the order of the table's, whatever it is:
    /// the writer refuses a request whose columns differ from the table's
    /// (`503 busy`), so an upsert into a namespace that exists depends on it.
    #[test]
    fn the_columns_of_the_rows_follow_the_table() {
        let (process, _) = crate::lease::tests::local_config("column-order");
        let request = json!({
            "embedding": {"dimensions": 2},
            "write_api": {},
            "attributes": {"a": "string", "b": "int", "c": "float"},
            "vectors": {"img": {"dimensions": 2}},
        });
        let settings = super::super::schema::laid_over(
            &crate::commit::namespace_settings(&process),
            Some(&request),
        )
        .expect("settings");
        let config = process.with_settings(&settings).expect("config");
        let row = json!({"upserts": [{
            "id": "r", "text": "red hat", "vector": [1.0, 0.0],
            "a": "x", "b": 1, "c": 1.5, "img": [0.0, 1.0],
        }]});
        // A table created with `c`, `a` and `img`, then given `b`.
        for order in [["c", "a", "img", "b"], ["a", "b", "c", "img"]] {
            let order: Vec<String> = order.map(String::from).into();
            ROWS_LEFT.set(10);
            let mut body: Payload = serde_json::from_str(&row.to_string()).expect("body");
            let (_, columns, _, _) = checked(&mut body, &config, "text", order.clone())
                .map_err(|ApiError(status, code)| (status, code))
                .expect("checked");
            let names: Vec<_> = columns.into_iter().map(|(name, _)| name).collect();
            assert_eq!(names, order);
        }
    }
}

use super::*;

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
    pub(super) settings: Option<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    pub(super) upserts: Rows<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    pub(super) deletes: Rows<String>,
    /// Rows that write some attributes of a document that exists.
    #[serde(default)]
    pub(super) patches: Rows<Box<serde_json::value::RawValue>>,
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
    pub(super) patch_where: Option<PatchWhere>,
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
        let invalid = || ApiError(400, "condition_invalid");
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

/// The vector of a row, of the namespace's dimension.
fn vector_of(value: Value, config: &Config) -> Result<Vec<f32>, ApiError> {
    vector_in(value, config.embedding.dimensions, config)
}

/// The vectors of a row of a multi-vector attribute, one after the other: a
/// list of vectors of `dimensions` numbers, each one the element type stores.
fn vectors_in(value: Value, dimensions: u32, config: &Config) -> Result<Vec<f32>, ApiError> {
    let Value::Array(list) = value else {
        return Err(ApiError(400, "vector_invalid"));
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
    match value {
        Value::Array(list) => list
            .iter()
            .map(|n| n.as_f64().map(|n| n as f32))
            .collect::<Option<Vec<_>>>()
            .filter(|vector| {
                fyrr_reader::embedding::validate(
                    vector,
                    dimensions,
                    config.namespace.settings.dense_element,
                )
                .is_ok()
            })
            .ok_or(ApiError(400, "vector_invalid")),
        _ => Err(ApiError(400, "vector_invalid")),
    }
}

/// The readers of a row: a list of strings.
fn reader_list(value: Value) -> Result<Vec<String>, ApiError> {
    match value {
        Value::Array(list) => list
            .into_iter()
            .map(|v| match v {
                Value::String(reader) => Some(reader),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .ok_or(ApiError(400, "readers_invalid")),
        _ => Err(ApiError(400, "readers_invalid")),
    }
}

/// The checked patches of the request: what each row writes, by the id of its
/// document. A patch keeps the stored vector. It may change the text only
/// with the vector of that text, which it then replaces, so that the two never
/// disagree. The ids join the ones `ids` holds.
fn checked_patches(
    body: &mut Payload,
    config: &Config,
    text_key: &str,
    ids: &mut std::collections::HashSet<String>,
    conditions: &mut Conditions,
) -> Result<Patches, ApiError> {
    let mut patches = Vec::with_capacity(body.patches.0.len());
    for raw in std::mem::take(&mut body.patches.0) {
        if raw.get().len() > ROW_MAX_BYTES {
            return Err(ApiError(413, "row_too_large"));
        }
        let Ok(mut row) = serde_json::from_str::<Map<String, Value>>(raw.get()) else {
            return Err(ApiError(400, "body_invalid"));
        };
        drop(raw);
        let Some(Value::String(id)) = row.remove("id") else {
            return Err(ApiError(400, "id_missing"));
        };
        // The check that the envelope makes of every id, made before anything is
        // published for the request.
        fyrr_core::limits::check_id("id", &id).map_err(|_| ApiError(400, "document_invalid"))?;
        if !ids.insert(id.clone()) {
            return Err(ApiError(400, "duplicate_id"));
        }
        let patch = patch_values(row, config, text_key)?;
        conditions.bind(
            &id,
            Some(&patch.attributes),
            &config.namespace.settings.attributes,
        )?;
        patches.push((id, patch));
    }
    Ok(patches)
}

/// What a patch row writes, once its `id` is taken off: the readers, the text
/// with the vector of that text, and the attributes it names.
fn patch_values(
    mut row: Map<String, Value>,
    config: &Config,
    text_key: &str,
) -> Result<DocumentPatch, ApiError> {
    let open = config
        .namespace
        .settings
        .write_api
        .as_ref()
        .is_some_and(|api| api.open);
    // An open namespace ignores readers, as an upsert does.
    let readers = row
        .remove("readers")
        .map(reader_list)
        .transpose()?
        .filter(|_| !open)
        .map(|raw| -> Result<_, ApiError> {
            // The check an upsert's readers get in its change.
            fyrr_core::connector::check_readers("readers", &raw)
                .map_err(|_| ApiError(400, "document_invalid"))?;
            Ok(crate::apply::permission_readers(
                config,
                API_SOURCE_ID,
                &raw,
                &[],
            )?)
        })
        .transpose()?;
    let vector = row
        .remove("vector")
        .map(|value| vector_of(value, config))
        .transpose()?;
    let text = match row.remove(text_key) {
        None => None,
        Some(Value::String(text)) if !text.is_empty() => Some(text),
        Some(_) => return Err(ApiError(400, "text_missing")),
    };
    if text.as_ref().is_some_and(|t| t.contains('\0')) {
        return Err(ApiError(400, "document_invalid"));
    }
    if text
        .as_ref()
        .is_some_and(|t| t.len() > crate::chunk::MAX_BYTES)
    {
        return Err(ApiError(413, "text_too_large"));
    }
    // The vector goes with the text it stands for; a text without one would
    // need embedding, which a patch does not do.
    match (&text, &vector) {
        (None, Some(_)) => return Err(ApiError(400, "vector_not_patchable")),
        (Some(_), None) if config.embedding.endpoint.is_empty() => {
            return Err(ApiError(400, "embedding_not_configured"));
        }
        (Some(_), None) => return Err(ApiError(400, "text_not_patchable")),
        _ => {}
    }
    // The stored vectors of the named vector attributes are kept as they are:
    // a patch brings none, and one that changes the attribute a vector was
    // embedded from would leave the two disagreeing.
    for name in row.keys() {
        let vectors = &config.namespace.settings.vectors;
        if vectors.contains_key(name) {
            return Err(ApiError(400, "vector_not_patchable"));
        }
        if vectors.values().any(|v| v.from.as_deref() == Some(name)) {
            return Err(ApiError(400, "text_not_patchable"));
        }
    }
    let mut schema = config.namespace.settings.attributes.clone();
    for (name, value) in &row {
        if !schema.contains_key(name) {
            return Err(ApiError(400, "attribute_undeclared"));
        }
        fyrr_core::attributes::resolve(&mut schema, name, value)
            .map_err(|error| ApiError(400, error.code()))?;
    }
    Ok(DocumentPatch {
        readers,
        text,
        vector,
        attributes: row,
    })
}

/// The checked writes by filter of the request. The filters are compiled as
/// the committer will compile them, so that one it cannot is refused here; the
/// documents they match are found by the committer. The revision is set with
/// the sequence of the envelope.
pub(super) fn checked_filter_writes(
    body: &mut Payload,
    config: &Config,
    text_key: &str,
) -> Result<Option<FilterWrites>, ApiError> {
    let compiles = |filter: &Filter| {
        fyrr_reader::filter_sql(filter, &config.namespace.settings.attributes)
            .map(drop)
            .map_err(|_| ApiError(400, "filter_invalid"))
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
        .map(|patch| -> Result<_, ApiError> {
            compiles(&patch.filter)?;
            let values = patch_values(patch.set, config, text_key)?;
            // A text needs the vector of its own for each document.
            if values.text.is_some() {
                return Err(ApiError(400, "text_not_patchable"));
            }
            Ok(FilterPatch {
                filter: patch.filter,
                values: Box::new(values),
            })
        })
        .transpose()?;
    Ok(Some(FilterWrites {
        source_revision: format!("rev-{}", u64::MAX),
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
    for id in &body.deletes.0 {
        if !ids.insert(id.clone()) {
            return Err(ApiError(400, "duplicate_id"));
        }
    }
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
        // A row is read one at a time, as a tree only when it is of a size a row can be.
        if raw.get().len() > ROW_MAX_BYTES {
            return Err(ApiError(413, "row_too_large"));
        }
        let Ok(mut row) = serde_json::from_str::<Map<String, Value>>(raw.get()) else {
            return Err(ApiError(400, "body_invalid"));
        };
        drop(raw);
        let Some(Value::String(id)) = row.remove("id") else {
            return Err(ApiError(400, "id_missing"));
        };
        if !ids.insert(id.clone()) {
            return Err(ApiError(400, "duplicate_id"));
        }
        let readers = row
            .remove("readers")
            .map(reader_list)
            .transpose()?
            .unwrap_or_default();
        let text = match row.remove(text_key) {
            Some(Value::String(text)) if !text.is_empty() => text,
            _ => return Err(ApiError(400, "text_missing")),
        };
        if text.len() > crate::chunk::MAX_BYTES {
            // A row is one record: no chunking.
            return Err(ApiError(413, "text_too_large"));
        }
        // The row's own vector, or the provider's embedding of its text.
        let vector = row
            .remove("vector")
            .map(|value| vector_of(value, config))
            .transpose()?;
        if vector.is_none() && config.embedding.endpoint.is_empty() {
            return Err(ApiError(400, "embedding_not_configured"));
        }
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
                return Err(ApiError(400, "embedding_not_configured"));
            }
            column.push(own);
        }
        if row.keys().any(|name| !attributes.contains_key(name)) {
            return Err(ApiError(400, "attribute_undeclared"));
        }
        conditions.bind(&id, Some(&row), attributes)?;
        columns
            .push(&row)
            .map_err(|error| ApiError(400, error.code()))?;
        rows.push(Upsert {
            id,
            readers,
            text,
            vector,
        });
    }
    let patches = checked_patches(body, config, text_key, &mut ids, &mut conditions)?;
    // A delete has no row to refer to, and a condition names an id of the request.
    for id in &body.deletes.0 {
        conditions.bind(id, None, attributes)?;
    }
    if !conditions.given.is_empty() {
        return Err(ApiError(400, "condition_invalid"));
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
        return Err(ApiError(413, "request_too_large"));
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
    let infer = |schema: &mut AttributeSchema, name: &str, value: &Value| {
        fyrr_core::attributes::resolve(schema, name, value)
            .map(drop)
            .map_err(|error| ApiError(400, error.code()))
    };
    let undeclared = |schema: &AttributeSchema, name: &str| {
        !matches!(name, "id" | "readers" | "vector")
            && name != text_key
            && !settings.namespace.vectors.contains_key(name)
            && !schema.contains_key(name)
    };
    for raw in body.upserts.0.iter().chain(&body.patches.0) {
        if raw.get().len() > ROW_MAX_BYTES {
            continue;
        }
        let Ok(row) =
            serde_json::from_str::<BTreeMap<String, &serde_json::value::RawValue>>(raw.get())
        else {
            continue;
        };
        for (name, value) in row {
            if undeclared(&schema, &name) {
                let value =
                    serde_json::from_str(value.get()).map_err(|_| ApiError(400, "body_invalid"))?;
                infer(&mut schema, &name, &value)?;
            }
        }
    }
    schema.retain(|name, _| !settings.namespace.attributes.contains_key(name));
    Ok(schema)
}

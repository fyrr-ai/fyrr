use super::*;
use fyrr_core::mcp::WriteCondition;
use serde_json::value::RawValue;

/// The rows a body may still hold while it is parsed, and whether it held more.
pub(super) struct RowBudget {
    left: u64,
    pub(super) exceeded: bool,
}
impl RowBudget {
    pub(super) fn new(max_rows: u64) -> Self {
        Self {
            left: max_rows,
            exceeded: false,
        }
    }
}
/// A list that stops being read at the row limit, so an oversized list is
/// never built.
pub(super) struct Rows<T>(pub(super) Vec<T>);
impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}
struct RowsSeed<'a, T>(&'a mut RowBudget, std::marker::PhantomData<T>);
impl<'de, T: Deserialize<'de>> serde::de::DeserializeSeed<'de> for RowsSeed<'_, T> {
    type Value = Rows<T>;
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct Visitor<'a, T>(&'a mut RowBudget, std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<'_, T> {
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
                    if self.0.left == 0 {
                        self.0.exceeded = true;
                        return Err(serde::de::Error::custom("too many rows"));
                    }
                    self.0.left -= 1;
                    rows.push(row);
                }
                Ok(Rows(rows))
            }
        }
        deserializer.deserialize_seq(Visitor(self.0, self.1))
    }
}

/// Above the ordinary row limit, only the contents of section text strings
/// get more room. Measure them on the blocking parser thread, without a tree
/// or a list of sections. Keep errors until the row's turn, after retry lookup.
pub(super) struct RawUpsert {
    raw: Box<RawValue>,
    large: Option<Result<TextSize, ApiError>>,
}
impl<'de> Deserialize<'de> for RawUpsert {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        let large = (raw.get().len() > ROW_MAX_BYTES).then(|| TextSize::measure(&raw));
        Ok(Self { raw, large })
    }
}

#[derive(Clone, Copy, Default)]
struct TextSize {
    encoded: usize,
    decoded: usize,
    vectors: bool,
    too_long: bool,
}
impl TextSize {
    fn measure(raw: &RawValue) -> Result<Self, ApiError> {
        #[derive(Deserialize)]
        struct Document {
            #[serde(deserialize_with = "measure_sections")]
            sections: TextSize,
        }
        let Object(row) = serde_json::from_str::<Object<Document>>(raw.get())
            .map_err(|_| ApiError::ROW_TOO_LARGE)?;
        let size = row.sections;
        if raw.get().len() - size.encoded > ROW_MAX_BYTES {
            return Err(ApiError::ROW_TOO_LARGE);
        }
        if size.too_long {
            return Err(ApiError::TEXT_TOO_LARGE);
        }
        Ok(size)
    }
}

fn measure_sections<'de, D: serde::Deserializer<'de>>(d: D) -> Result<TextSize, D::Error> {
    #[derive(Deserialize)]
    struct Passage<'a> {
        #[serde(borrow)]
        text: &'a RawValue,
        vector: Option<serde::de::IgnoredAny>,
    }
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = TextSize;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("sections")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut size = TextSize::default();
            // Even the shortest section costs an object and its leading
            // '[' or ','. Stop scanning dense arrays once no row could fit.
            let mut left = ROW_MAX_BYTES / r#",{"text":""}"#.len();
            while let Some(Object(passage)) = seq.next_element::<Object<Passage>>()? {
                if left == 0 {
                    return Err(serde::de::Error::custom("too many sections"));
                }
                left -= 1;
                let text = passage.text.get();
                if !text.starts_with('"') {
                    return Err(serde::de::Error::custom("expected section text"));
                }
                // A JSON escape takes at most six bytes per decoded byte.
                // Never allocate a whole oversized string to reject it.
                let encoded = text.len() - 2;
                let decoded = if encoded <= 6 * crate::chunk::MAX_BYTES && text.contains('\\') {
                    serde_json::from_str::<String>(text)
                        .map_err(serde::de::Error::custom)?
                        .len()
                } else {
                    encoded
                };
                size.too_long |= decoded > crate::chunk::MAX_BYTES;
                size.encoded += encoded;
                size.decoded += decoded;
                size.vectors |= passage.vector.is_some();
            }
            Ok(size)
        }
    }
    d.deserialize_seq(Visitor)
}

pub(super) struct Payload {
    pub(super) idempotency_key: Option<String>,
    /// Settings of a new namespace, laid over the process defaults.
    pub(super) settings: Option<Box<RawValue>>,
    pub(super) upserts: Rows<RawUpsert>,
    pub(super) deletes: Rows<String>,
    /// Rows that write some attributes of a document that exists.
    pub(super) patches: Rows<Box<RawValue>>,
    /// A filter by the `id` of an upsert, a patch or a delete of the request,
    /// which the stored document with that id must meet for the change to apply.
    /// Kept as text, at most [`MAX_ROWS`] of them, until it is bound to its row.
    pub(super) conditions: BTreeMap<String, Raw>,
    /// Deletes every document that matches the filter, before the rest of the
    /// request is applied.
    pub(super) delete_where: Option<Filter>,
    /// Writes the attributes of `set` into every document that matches the filter.
    pub(super) patch_where: Option<Object<PatchWhere>>,
    /// Whether the body sets `conditions`, `delete_where` or `patch_where`,
    /// which only a key with the `admin` role may: of a body read without
    /// that role, they are only read through, and none is kept.
    pub(super) needs_admin: bool,
    /// Whether `conditions` names more ids than a request can hold.
    pub(super) too_many_conditions: bool,
}

impl Payload {
    pub(super) fn has_large_upsert(&self) -> bool {
        self.upserts.0.iter().any(|row| row.large.is_some())
    }

    /// Before keyword-only namespaces, a first write could supply vectors
    /// without declaring a profile. Its first row selects the default profile
    /// and all rows must then carry valid vectors of that width.
    pub(super) fn brings_vectors(&self) -> Result<bool, ApiError> {
        #[derive(Deserialize)]
        struct FirstRow {
            vector: Option<serde::de::IgnoredAny>,
            sections: Option<Vec<Passage>>,
        }
        #[derive(Deserialize)]
        struct Passage {
            vector: Option<serde::de::IgnoredAny>,
        }
        let Some(row) = self.upserts.0.first() else {
            return Ok(false);
        };
        if let Some(size) = row.large {
            return Ok(size?.vectors);
        }
        let row = read::<FirstRow>(&row.raw)?;
        Ok(row.vector.is_some() || row.sections.iter().flatten().any(|s| s.vector.is_some()))
    }
}

/// JSON text that `serde_json::Value` reads, checked without building the tree.
pub(super) struct Raw(pub(super) Box<RawValue>);
impl<'de> Deserialize<'de> for Raw {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        serde_json::from_str::<fyrr_core::mcp::Distinct>(raw.get())
            .map_err(serde::de::Error::custom)?;
        Ok(Self(raw))
    }
}

/// A filter of the body, read as it streams by within the bounds of one.
struct Streamed(Filter);
impl<'de> Deserialize<'de> for Streamed {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Filter::streamed(deserializer).map(Self)
    }
}

/// The `conditions` of a body: their text by id when they are kept, and
/// whether there was one.
struct ConditionsSeed {
    keep: bool,
}
impl<'de> serde::de::DeserializeSeed<'de> for ConditionsSeed {
    type Value = (BTreeMap<String, Raw>, bool, bool);
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}
impl<'de> serde::de::Visitor<'de> for ConditionsSeed {
    type Value = (BTreeMap<String, Raw>, bool, bool);
    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a map")
    }
    /// A condition names an id of the request: past [`MAX_ROWS`] of them the
    /// rest is only read through.
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let (mut given, mut present, mut too_many) = (BTreeMap::new(), false, false);
        while let Some(id) = map.next_key::<String>()? {
            present = true;
            too_many |= self.keep && given.len() as u64 == MAX_ROWS;
            if self.keep && !too_many {
                if given.insert(id, map.next_value::<Raw>()?).is_some() {
                    return Err(serde::de::Error::custom("repeated member"));
                }
            } else {
                map.next_value::<fyrr_core::mcp::Distinct>()?;
            }
        }
        Ok((given, present, too_many))
    }
}

/// Deserializes a [`Payload`], an object, with one row budget for `upserts`,
/// `deletes` and `patches` together, for a key with the `admin` role or not.
pub(super) struct PayloadSeed<'a>(pub(super) &'a mut RowBudget, pub(super) bool);
impl<'de> serde::de::DeserializeSeed<'de> for PayloadSeed<'_> {
    type Value = Payload;
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            IdempotencyKey,
            Settings,
            Upserts,
            Deletes,
            Patches,
            Conditions,
            DeleteWhere,
            PatchWhere,
        }
        struct Visitor<'a>(&'a mut RowBudget, bool);
        impl<'de> serde::de::Visitor<'de> for Visitor<'_> {
            type Value = Payload;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct Payload")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut idempotency_key = None;
                let mut settings = None;
                let mut upserts = None;
                let mut deletes = None;
                let mut patches = None;
                let mut conditions = None;
                let mut delete_where = None;
                let mut patch_where = None;
                let admin = self.1;
                macro_rules! set {
                    ($slot:ident, $name:literal, $val:expr) => {{
                        if $slot.is_some() {
                            return Err(serde::de::Error::duplicate_field($name));
                        }
                        $slot = Some($val);
                    }};
                }
                while let Some(key) = map.next_key::<Field>()? {
                    match key {
                        Field::IdempotencyKey => set!(
                            idempotency_key,
                            "idempotency_key",
                            map.next_value::<String>()?
                        ),
                        Field::Settings => set!(settings, "settings", map.next_value()?),
                        Field::Upserts => set!(
                            upserts,
                            "upserts",
                            map.next_value_seed(RowsSeed(self.0, std::marker::PhantomData))?
                        ),
                        Field::Deletes => set!(
                            deletes,
                            "deletes",
                            map.next_value_seed(RowsSeed(self.0, std::marker::PhantomData))?
                        ),
                        Field::Patches => set!(
                            patches,
                            "patches",
                            map.next_value_seed(RowsSeed(self.0, std::marker::PhantomData))?
                        ),
                        Field::Conditions => set!(
                            conditions,
                            "conditions",
                            map.next_value_seed(ConditionsSeed { keep: admin })?
                        ),
                        Field::DeleteWhere if admin => set!(
                            delete_where,
                            "delete_where",
                            map.next_value::<Option<Streamed>>()?
                                .map(|Streamed(filter)| Some(filter))
                        ),
                        Field::PatchWhere if admin => set!(
                            patch_where,
                            "patch_where",
                            map.next_value::<Option<Object<PatchWhere>>>()?.map(Some)
                        ),
                        Field::DeleteWhere => set!(
                            delete_where,
                            "delete_where",
                            map.next_value::<Option<fyrr_core::mcp::Distinct>>()?
                                .map(|_| None)
                        ),
                        Field::PatchWhere => set!(
                            patch_where,
                            "patch_where",
                            map.next_value::<Option<fyrr_core::mcp::Distinct>>()?
                                .map(|_| None)
                        ),
                    }
                }
                let (conditions, given, too_many_conditions) = conditions.unwrap_or_default();
                // A member that is `null` is none; one without `admin` is not kept.
                let (delete_where, patch_where) = (delete_where.flatten(), patch_where.flatten());
                Ok(Payload {
                    idempotency_key,
                    settings: settings.unwrap_or_default(),
                    upserts: upserts.unwrap_or_default(),
                    deletes: deletes.unwrap_or_default(),
                    patches: patches.unwrap_or_default(),
                    conditions,
                    needs_admin: given || delete_where.is_some() || patch_where.is_some(),
                    delete_where: delete_where.flatten(),
                    patch_where: patch_where.flatten(),
                    too_many_conditions,
                })
            }
        }
        deserializer.deserialize_map(Visitor(self.0, self.1))
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PatchWhere {
    #[serde(deserialize_with = "Filter::streamed")]
    pub(super) filter: Filter,
    /// A patch row without its `id`, read as a row is.
    #[serde(deserialize_with = "object")]
    set: Raw,
}
/// [`Raw`] text of an object.
fn object<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Raw, D::Error> {
    let raw = Raw::deserialize(deserializer)?;
    if raw.0.get().starts_with('{') {
        Ok(raw)
    } else {
        Err(serde::de::Error::custom("not an object"))
    }
}

/// The conditions of a request: as given, and as bound to the row of their id.
struct Conditions {
    given: BTreeMap<String, Raw>,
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
        let Some(Raw(condition)) = self.given.remove(id) else {
            return Ok(());
        };
        let invalid = || ApiError::CONDITION_INVALID;
        let condition: WriteCondition =
            serde_json::from_str(condition.get()).map_err(|_| invalid())?;
        // A reference names an attribute the namespace declares, of a row
        // there is: one the row does not set holds `null`.
        let filter = condition
            .bind(|name| {
                attributes.contains_key(name).then_some(())?;
                Some(row?.get(name).unwrap_or(&Value::Null))
            })
            .ok_or_else(invalid)?;
        fyrr_reader::filter_sql(&filter, attributes).map_err(|_| invalid())?;
        self.bound.insert(id.to_owned(), filter);
        Ok(())
    }
}

/// What each patched document is given, by its id.
pub(super) type Patches = Vec<(String, DocumentPatch)>;

/// A row that passed its checks.
pub(super) struct Upsert {
    pub(super) source_uri: Option<String>,
    pub(super) source_type: Option<String>,
    pub(super) author: Option<String>,
    pub(super) project: Option<String>,
    pub(super) updated_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) id: String,
    pub(super) readers: Vec<String>,
    pub(super) sections: Vec<Section>,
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

/// A row whose size has already been checked, deserialized with `seed`.
fn read_seed<'a, S: serde::de::DeserializeSeed<'a>>(
    raw: &'a RawValue,
    seed: S,
) -> Result<S::Value, ApiError> {
    let mut de = serde_json::Deserializer::from_str(raw.get());
    let value = seed
        .deserialize(&mut de)
        .map_err(|_| ApiError::BODY_INVALID)?;
    de.end().map_err(|_| ApiError::BODY_INVALID)?;
    Ok(value)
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

/// A named vector attribute of a row read directly from JSON without building
/// an intermediate `Vec<Value>`.
enum RowNamedVector {
    Absent,
    Null,
    Single(Vec<f32>),
    /// Pre-validated flattened vectors of a multi-vector attribute.
    Multi(Vec<f32>),
    Invalid,
    /// A map, as a tree of values reads it.
    Other(Value),
}
impl From<RowVector> for RowNamedVector {
    fn from(vector: RowVector) -> Self {
        match vector {
            RowVector::Absent => Self::Absent,
            RowVector::Null => Self::Null,
            RowVector::Numbers(numbers) => Self::Single(numbers),
            RowVector::Invalid => Self::Invalid,
            RowVector::Other(value) => Self::Other(value),
        }
    }
}

/// Deserializes a multi-vector attribute straight into a flat `Vec<f32>`,
/// validating each inner vector as it arrives while draining every remaining
/// JSON value so syntax, depth, number-range and surrogate errors stay `BODY_INVALID`.
struct MultiVectorSeed {
    dimensions: u32,
    element: fyrr_core::config::DenseElement,
}
impl<'de> serde::de::DeserializeSeed<'de> for MultiVectorSeed {
    type Value = RowNamedVector;
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}
impl<'de> serde::de::Visitor<'de> for MultiVectorSeed {
    type Value = RowNamedVector;
    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a list of vectors")
    }
    #[allow(clippy::cast_possible_truncation)]
    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> Result<RowNamedVector, A::Error> {
        let mut flat: Option<Vec<f32>> = Some(Vec::new());
        while let Some(item) = seq.next_element::<RowVector>()? {
            let Some(buf) = flat.as_mut() else {
                continue;
            };
            match item {
                RowVector::Numbers(v)
                    if fyrr_reader::embedding::validate(&v, self.dimensions, self.element)
                        .is_ok() =>
                {
                    buf.extend(v);
                }
                RowVector::Other(Value::Array(list)) => {
                    let start = buf.len();
                    let ok = list.iter().all(|n| {
                        n.as_f64().is_some_and(|n| {
                            buf.push(n as f32);
                            true
                        })
                    });
                    if !ok
                        || fyrr_reader::embedding::validate(
                            &buf[start..],
                            self.dimensions,
                            self.element,
                        )
                        .is_err()
                    {
                        flat = None;
                    }
                }
                _ => flat = None,
            }
        }
        Ok(flat.map_or(RowNamedVector::Invalid, RowNamedVector::Multi))
    }
    fn visit_unit<E>(self) -> Result<RowNamedVector, E> {
        Ok(RowNamedVector::Null)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<RowNamedVector, A::Error> {
        Value::deserialize(serde::de::value::MapAccessDeserializer::new(map))
            .map(RowNamedVector::Other)
    }
    fn visit_bool<E>(self, _: bool) -> Result<RowNamedVector, E> {
        Ok(RowNamedVector::Invalid)
    }
    fn visit_i64<E>(self, _: i64) -> Result<RowNamedVector, E> {
        Ok(RowNamedVector::Invalid)
    }
    fn visit_u64<E>(self, _: u64) -> Result<RowNamedVector, E> {
        Ok(RowNamedVector::Invalid)
    }
    fn visit_f64<E>(self, _: f64) -> Result<RowNamedVector, E> {
        Ok(RowNamedVector::Invalid)
    }
    fn visit_str<E>(self, _: &str) -> Result<RowNamedVector, E> {
        Ok(RowNamedVector::Invalid)
    }
}

/// A row of the body: its values as a map, as `Map<String, Value>` reads it, but
/// its `vector` and any declared named vector attributes read straight into float
/// vectors. The map keeps a `null` where each vector was, so that taking it out
/// leaves the others in main's order.
struct Fields {
    values: Map<String, Value>,
    vector: RowVector,
    named: Vec<RowNamedVector>,
}
struct FieldsSeed<'a> {
    vectors: &'a [(&'a str, &'a fyrr_core::attributes::VectorAttribute)],
    element: fyrr_core::config::DenseElement,
    text_key: &'a str,
}
impl<'de> serde::de::DeserializeSeed<'de> for FieldsSeed<'_> {
    type Value = Fields;
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}
impl<'de> serde::de::Visitor<'de> for FieldsSeed<'_> {
    type Value = Fields;
    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a map")
    }
    fn visit_unit<E>(self) -> Result<Fields, E> {
        Ok(Fields {
            values: Map::new(),
            vector: RowVector::Absent,
            named: (0..self.vectors.len())
                .map(|_| RowNamedVector::Absent)
                .collect(),
        })
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Fields, A::Error> {
        let mut fields = Fields {
            values: Map::new(),
            vector: RowVector::Absent,
            named: (0..self.vectors.len())
                .map(|_| RowNamedVector::Absent)
                .collect(),
        };
        while let Some(key) = map.next_key::<String>()? {
            if key == "vector" {
                fields.vector = map.next_value()?;
                fields.values.insert(key, Value::Null);
            } else if !self.vectors.is_empty()
                && key != "id"
                && key != "readers"
                && key != self.text_key
                && let Ok(index) = self
                    .vectors
                    .binary_search_by_key(&key.as_str(), |(name, _)| *name)
            {
                let spec = self.vectors[index].1;
                fields.named[index] = if spec.multi {
                    map.next_value_seed(MultiVectorSeed {
                        dimensions: spec.dimensions,
                        element: self.element,
                    })?
                } else {
                    RowNamedVector::from(map.next_value::<RowVector>()?)
                };
                fields.values.insert(key, Value::Null);
            } else {
                let value = map.next_value()?;
                fields.values.insert(key, value);
            }
        }
        Ok(fields)
    }
}

/// What an upsert, a patch or the `set` of a `patch_where` brings. A fault of a
/// value is kept with it: which one of several answers is the caller's order.
struct Row {
    readers: Result<Option<Vec<String>>, ApiError>,
    text: Result<Option<String>, ApiError>,
    vector: Result<Option<Vec<f32>>, ApiError>,
    /// Named vector attributes parsed directly alongside `vector` (empty for patches).
    named: Vec<RowNamedVector>,
    /// The rest, in the order that taking the others out leaves.
    attributes: Map<String, Value>,
}
impl Row {
    fn new(attributes: Map<String, Value>, config: &Config, text_key: &str) -> Self {
        Self::with_vector(attributes, None, Vec::new(), config, text_key)
    }
    /// The row of `attributes`; `read` is its `vector` when the row was read
    /// as [`Fields`].
    fn with_vector(
        mut attributes: Map<String, Value>,
        read: Option<RowVector>,
        named: Vec<RowNamedVector>,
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
                .map(|value| vector_in(value, config.embedding.vector_dimensions(), config)),
            Some(RowVector::Absent | RowVector::Null) => None,
            Some(RowVector::Numbers(vector)) => {
                Some(valid(vector, config.embedding.vector_dimensions(), config))
            }
            Some(RowVector::Invalid) => Some(Err(ApiError::VECTOR_INVALID)),
            Some(RowVector::Other(value)) => (!value.is_null())
                .then(|| vector_in(value, config.embedding.vector_dimensions(), config)),
        };
        let text = attributes.remove(text_key).map(|value| match value {
            Value::String(text) if !text.is_empty() => Ok(text),
            _ => Err(ApiError::TEXT_MISSING),
        });
        Self {
            readers: readers.transpose(),
            text: text.transpose(),
            vector: if config.embedding.omitted && vector.is_some() {
                Err(WriterError::NamespaceHasNoVectors.into())
            } else {
                vector.transpose()
            },
            named,
            attributes,
        }
    }
    /// A row of the body and its `id`. Its JSON is gone when its values are made.
    fn keyed(
        raw: Box<RawValue>,
        config: &Config,
        text_key: &str,
    ) -> Result<(String, Self), ApiError> {
        if raw.get().len() > ROW_MAX_BYTES {
            return Err(ApiError::ROW_TOO_LARGE);
        }
        Self::keyed_with_named(raw, config, text_key, &[])
    }
    fn keyed_with_named(
        raw: Box<RawValue>,
        config: &Config,
        text_key: &str,
        vectors: &[(&str, &fyrr_core::attributes::VectorAttribute)],
    ) -> Result<(String, Self), ApiError> {
        let Fields {
            values: mut row,
            vector,
            named,
        } = read_seed(
            &raw,
            FieldsSeed {
                vectors,
                element: config.namespace.settings.dense_element,
                text_key,
            },
        )?;
        drop(raw);
        let Some(Value::String(id)) = row.remove("id") else {
            return Err(ApiError::ID_MISSING);
        };
        Ok((
            id,
            Self::with_vector(row, Some(vector), named, config, text_key),
        ))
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
        (Some(_), None) if !config.embedding.omitted && config.embedding.endpoint.is_empty() => {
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
            let hasher = fyrr_storage::Hasher::new(config);
            let tokens = crate::apply::SourceTokens::new(config, &hasher, API_SOURCE_ID);
            let Raw(set) = patch.set;
            let values = patch_values(Row::new(read(&set)?, config, text_key), config, &tokens)?;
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
    let vector_specs: Vec<(&str, &fyrr_core::attributes::VectorAttribute)> = vectors
        .iter()
        .map(|(name, spec)| (name.as_str(), spec))
        .collect();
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
    // A published attribute or text key named "sections" keeps its meaning.
    let accepts_sections = text_key != "sections"
        && !attributes.contains_key("sections")
        && !vectors.contains_key("sections");
    let open = config
        .namespace
        .settings
        .write_api
        .as_ref()
        .is_some_and(|api| api.open);
    let mut sectioned = false;
    let (mut supplied, mut missing) = (false, false);
    for RawUpsert { raw, large } in std::mem::take(&mut body.upserts.0) {
        if let Some(size) = large {
            if !accepts_sections {
                return Err(ApiError::ROW_TOO_LARGE);
            }
            if size?.decoded as u64 > config.writer.document_max_bytes.as_u64() {
                return Err(ApiError::DOCUMENT_TOO_LARGE);
            }
        }
        let (id, row) = Row::keyed_with_named(raw, config, text_key, &vector_specs)?;
        unique(&id)?;
        let readers = row.readers?.unwrap_or_default();
        let mut values = row.attributes;
        let sections = if accepts_sections
            && let Some(value) = values.remove("sections")
            && let Some(sections) =
                fyrr_core::http_api::write_sections(value).map_err(|_| ApiError::BODY_INVALID)?
        {
            if row.text?.is_some() || row.vector?.is_some() {
                return Err(ApiError::DOCUMENT_INVALID);
            }
            sectioned = true;
            for section in &sections {
                if open && section.readers.is_some() {
                    return Err(ApiError::READERS_NOT_ENFORCED);
                }
                if section.text.len() > crate::chunk::MAX_BYTES {
                    return Err(ApiError::TEXT_TOO_LARGE);
                }
                if let Some(vector) = &section.vector {
                    supplied = true;
                    if config.embedding.omitted {
                        return Err(WriterError::NamespaceHasNoVectors.into());
                    }
                    fyrr_reader::embedding::validate(
                        vector,
                        config.embedding.vector_dimensions(),
                        config.namespace.settings.dense_element,
                    )
                    .map_err(|_| ApiError::VECTOR_INVALID)?;
                } else {
                    missing = true;
                }
            }
            sections
        } else {
            let text = row.text?.ok_or(ApiError::TEXT_MISSING)?;
            if text.len() > crate::chunk::MAX_BYTES {
                return Err(ApiError::TEXT_TOO_LARGE);
            }
            let vector = row.vector?;
            supplied |= vector.is_some();
            missing |= vector.is_none();
            vec![Section {
                text,
                location: None,
                readers: None,
                vector,
            }]
        };
        // Keep the provider's existing per-row fallback for simple writes.
        if sectioned && supplied && missing {
            return Err(ApiError::VECTOR_INVALID);
        }
        if missing && !config.embedding.omitted && config.embedding.endpoint.is_empty() {
            return Err(ApiError::EMBEDDING_NOT_CONFIGURED);
        }
        let named_row = row.named;
        let mut row = values;
        // A vector attribute left out or `null` is null. One that names the
        // attribute it is embedded from takes the embedding of its value,
        // which the writer makes, unless the row brings the vector.
        for (((name, spec), parsed), column) in vectors.iter().zip(named_row).zip(&mut named) {
            row.remove(name);
            let own = match parsed {
                RowNamedVector::Absent | RowNamedVector::Null => None,
                RowNamedVector::Single(vector) => Some(valid(vector, spec.dimensions, config)?),
                RowNamedVector::Multi(vectors) => Some(vectors),
                RowNamedVector::Invalid => return Err(ApiError::VECTOR_INVALID),
                RowNamedVector::Other(value) if value.is_null() => None,
                RowNamedVector::Other(value) if spec.multi => {
                    Some(vectors_in(value, spec.dimensions, config)?)
                }
                RowNamedVector::Other(value) => Some(vector_in(value, spec.dimensions, config)?),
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
        // Only upserts take metadata. The shared document check enforces
        // string bounds before publishing any part of the request.
        let mut string = |name: &str| match row.remove(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value)),
            _ => Err(ApiError::BODY_INVALID),
        };
        let source_uri = string("source_uri")?;
        let source_type = string("source_type")?;
        let author = string("author")?;
        let project = string("project")?;
        let updated_at = string("updated_at")?
            .map(|s| fyrr_core::attributes::parse_datetime(&s).ok_or(ApiError::BODY_INVALID))
            .transpose()?;
        if row.keys().any(|name| !attributes.contains_key(name)) {
            return Err(ApiError::ATTRIBUTE_UNDECLARED);
        }
        conditions.bind(&id, Some(&row), attributes)?;
        columns.push(&row)?;
        rows.push(Upsert {
            source_uri,
            source_type,
            author,
            project,
            updated_at,
            id,
            readers,
            sections,
        });
    }
    let mut patches = Vec::with_capacity(body.patches.0.len());
    let hasher = fyrr_storage::Hasher::new(config);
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
    let reserved = |name: &str, upsert: bool| {
        matches!(name, "id" | "readers" | "vector" | "sections")
            || (upsert
                && matches!(
                    name,
                    "source_uri" | "source_type" | "author" | "project" | "updated_at"
                ))
            || name == text_key
            || settings.namespace.vectors.contains_key(name)
    };
    let upserts = body
        .upserts
        .0
        .iter()
        .filter(|row| !matches!(row.large, Some(Err(_))))
        .map(|row| (&row.raw, true));
    let patches = body
        .patches
        .0
        .iter()
        .filter(|row| row.get().len() <= ROW_MAX_BYTES)
        .map(|row| (row, false));
    for (raw, upsert) in upserts.chain(patches) {
        let Ok(row) = serde_json::from_str::<BTreeMap<String, &RawValue>>(raw.get()) else {
            continue;
        };
        for (name, raw) in row {
            if !reserved(&name, upsert) && !schema.contains_key(&name) {
                let value = read::<Value>(raw)?;
                // serde_json promotes integer overflow to f64. Only the first
                // element determines an array's type. Inspect that number's
                // spelling before a rounded value can declare a float column.
                if value.get(0).unwrap_or(&value).is_f64() {
                    let text = raw.get();
                    let first = text
                        .strip_prefix('[')
                        .unwrap_or(text)
                        .split([',', ']'])
                        .next()
                        .unwrap_or_default()
                        .trim_ascii();
                    if first != "-0" && !first.contains(['.', 'e', 'E']) {
                        return Err(fyrr_core::attributes::AttributeError::ValueInvalid.into());
                    }
                }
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
            let body = format!(r#"{{"{kind}":[{}]}}"#, rows.join(","));
            let mut body = parsed(body.as_bytes(), true)
                .map_err(|ApiError(status, code)| (status, code))
                .expect("body");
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
        let settings =
            super::super::schema::laid_over(&process.namespace_settings(), Some(&request))
                .expect("settings");
        let config = process.with_settings(&settings).expect("config");
        let row = json!({"upserts": [{
            "id": "r", "text": "red hat", "vector": [1.0, 0.0],
            "a": "x", "b": 1, "c": 1.5, "img": [0.0, 1.0],
        }]});
        // A table created with `c`, `a` and `img`, then given `b`.
        for order in [["c", "a", "img", "b"], ["a", "b", "c", "img"]] {
            let order: Vec<String> = order.map(String::from).into();
            let mut body = parsed(row.to_string().as_bytes(), true)
                .map_err(|ApiError(status, code)| (status, code))
                .expect("body");
            let (_, columns, _, _) = checked(&mut body, &config, "text", order.clone())
                .map_err(|ApiError(status, code)| (status, code))
                .expect("checked");
            let names: Vec<_> = columns.into_iter().map(|(name, _)| name).collect();
            assert_eq!(names, order);
        }
    }

    /// `PayloadSeed` enforces the shared row budget across `upserts`, `deletes`
    /// and `patches`.
    #[test]
    fn payload_seed_enforces_shared_row_budget() {
        let parse = |json: &str, max_rows: u64| {
            let mut budget = RowBudget::new(max_rows);
            let mut de = serde_json::Deserializer::from_str(json);
            let res = PayloadSeed(&mut budget, true)
                .deserialize(&mut de)
                .and_then(|p| de.end().map(|()| p));
            (res, budget.left, budget.exceeded)
        };
        let body = r#"{"upserts":[{"id":"a"},{"id":"b"}],"deletes":["c"],"patches":[{"id":"d"}]}"#;
        let (ok, left, exceeded) = parse(body, 4);
        let payload = ok.expect("exact budget fits");
        assert_eq!(
            (
                payload.upserts.0.len(),
                payload.deletes.0.len(),
                payload.patches.0.len()
            ),
            (2, 1, 1)
        );
        assert_eq!(left, 0);
        assert!(!exceeded);

        // One row over budget in any list stops early and marks `exceeded`.
        for (over, limit) in [
            (r#"{"upserts":[{"id":"a"},{"id":"b"}]}"#, 1),
            (r#"{"upserts":[{"id":"a"}],"deletes":["b","c"]}"#, 2),
            (body, 3),
        ] {
            let (err, left, exceeded) = parse(over, limit);
            assert!(err.is_err(), "{over}");
            assert_eq!(left, 0);
            assert!(exceeded, "{over}");
        }

        // Unknown fields, duplicate fields and non-objects fail without marking `exceeded`.
        for bad in [
            r#"{"unknown":1}"#,
            r#"{"deletes":["a"],"deletes":["b"]}"#,
            r#"[]"#,
        ] {
            let (err, _, exceeded) = parse(bad, 10);
            assert!(err.is_err(), "{bad}");
            assert!(!exceeded, "{bad}");
        }
    }

    /// Named single-vector and multi-vector attributes parsed directly via
    /// `FieldsSeed` produce the exact same values and error codes as parsing
    /// them through `Map<String, Value>`.
    #[test]
    fn named_vectors_read_directly_match_value_parsing() {
        let (process, _) = crate::lease::tests::local_config("named-vectors");
        let request = json!({
            "embedding": {"dimensions": 2},
            "write_api": {},
            "attributes": {"title": "string"},
            "vectors": {
                "img": {"dimensions": 2},
                "tok": {"dimensions": 2, "multi": true},
                "emb": {"dimensions": 2, "from": "title"}
            }
        });
        let settings =
            super::super::schema::laid_over(&process.namespace_settings(), Some(&request))
                .expect("settings");
        let f16_config = process.with_settings(&settings).expect("f16 config");
        let mut f32_config = f16_config.clone();
        f32_config.namespace.settings.dense_element = fyrr_core::config::DenseElement::F32;
        let order = vec![
            "title".to_owned(),
            "emb".to_owned(),
            "img".to_owned(),
            "tok".to_owned(),
        ];

        let run = |config: &Config, row: &str| {
            let mut budget = RowBudget::new(10);
            let body_str = format!(r#"{{"upserts":[{row}]}}"#);
            let mut de = serde_json::Deserializer::from_str(&body_str);
            let mut body = PayloadSeed(&mut budget, true)
                .deserialize(&mut de)
                .expect("payload");
            checked(&mut body, config, "text", order.clone())
                .map(|(_, cols, _, _)| cols)
                .map_err(|ApiError(status, code)| (status, code))
        };

        // Valid single, multi, null, empty multi-vector and non-ASCII text.
        let valid_row = r#"{"id":"ž","text":"ř","vector":[1.0,0.0],"title":"č","img":[0.5,-0.5],"tok":[[1,0],[0,-1]],"emb":null}"#;
        for config in [&f16_config, &f32_config] {
            let cols = run(config, valid_row).expect("valid row");
            assert_eq!(cols.len(), 4);
            let empty_multi = r#"{"id":"a","text":"t","vector":[1.0,0.0],"img":null,"tok":[]}"#;
            assert!(run(config, empty_multi).is_ok());
        }

        // Exact error codes for invalid single & multi named vectors and JSON faults.
        let deep = format!("{}{}", "[".repeat(140), "]".repeat(140));
        for (row, expected) in [
            (
                r#"{"id":"a","text":"t","vector":[1,0],"img":[1]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"img":[0,0]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"img":[70000,1]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"img":[1,"x"]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"img":"ž"}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[[1,0],[1,2,3]]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[[1,0],[0,0]]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[[1,0],[70000,1]]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[null]}"#,
                (400, "vector_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":7}"#,
                (400, "vector_invalid"),
            ),
            // A valid vector after an invalid one must still be drained and report `vector_invalid`.
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[[1,"x"],[1,2]]}"#,
                (400, "vector_invalid"),
            ),
            // A JSON fault AFTER an invalid inner vector must still report `body_invalid`.
            (
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[[1,"x"],[1e400]]}"#,
                (400, "body_invalid"),
            ),
            (
                r#"{"id":"a","text":"t","vector":[1,0],"img":[1e400,1]}"#,
                (400, "body_invalid"),
            ),
            (
                &format!(r#"{{"id":"a","text":"t","vector":[1,0],"tok":[{deep}]}}"#),
                (400, "body_invalid"),
            ),
        ] {
            assert_eq!(run(&f16_config, row).map(drop), Err(expected), "{row}");
        }
        // F16 rejects 70000.0 while F32 accepts it and rejects 3.5e38 (overflow to inf).
        assert!(
            run(
                &f32_config,
                r#"{"id":"a","text":"t","vector":[1,0],"img":[70000,1],"tok":[[70000,1]]}"#
            )
            .is_ok()
        );
        assert_eq!(
            run(
                &f32_config,
                r#"{"id":"a","text":"t","vector":[1,0],"tok":[[3.5e38,1]]}"#
            )
            .map(drop),
            Err((400, "vector_invalid"))
        );

        // Unconfigured embedding endpoint still refuses a `from` attribute when its vector is null.
        let mut no_embed = f16_config.clone();
        no_embed.embedding.endpoint.clear();
        assert_eq!(
            run(
                &no_embed,
                r#"{"id":"a","text":"t","vector":[1,0],"title":"hello","emb":null}"#
            )
            .map(drop),
            Err((400, "embedding_not_configured"))
        );

        // Patching a named vector still returns `vector_not_patchable`.
        let mut budget = RowBudget::new(10);
        let patch_body = r#"{"patches":[{"id":"a","img":[1,0]}]}"#;
        let mut de = serde_json::Deserializer::from_str(patch_body);
        let mut body = PayloadSeed(&mut budget, true)
            .deserialize(&mut de)
            .expect("payload");
        assert_eq!(
            checked(&mut body, &f16_config, "text", order)
                .map(drop)
                .map_err(|ApiError(s, c)| (s, c)),
            Err((400, "vector_not_patchable"))
        );
    }
}

//! One OpenAI-compatible protocol, with conservative per-attempt spending.
use super::validate;
use super::{EmbeddingError::*, Result};
use crate::provider::BodyError;
use fyrr_core::config::{DenseElement, EmbeddingConfig, EmbeddingRole, ProcessEnvironment};
use serde::Serialize;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use std::hash::BuildHasher;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// Retries after the first attempt of a provider call.
const MAX_RETRIES: u32 = 3;

/// Largest non-200 response body drained so HTTP/1.1 keep-alive connections
/// return to the pool without buffering unbounded error bodies.
const MAX_ERROR_BODY_DRAIN: usize = 64 * 1024;

/// Longest time spent draining a non-200 response body so a slow or stalled
/// error stream cannot consume the remaining budget needed for backoff/retry.
const MAX_ERROR_BODY_DRAIN_WAIT: Duration = Duration::from_millis(100);

/// Largest model catalog response accepted during verification.
#[cfg(feature = "writer-support")]
const CATALOG_MAX_BYTES: usize = 4 * 1024 * 1024;

/// What a final answer other than `200` is: a refusal that asking again does not
/// change (the request, the key, the model or the endpoint is wrong), or the
/// provider failing.
fn unanswered(status: u16) -> super::EmbeddingError {
    match status {
        400 | 401 | 403 | 404 | 413 | 422 => EmbeddingProviderRefused,
        _ => EmbeddingProviderUnavailable,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    #[cfg(feature = "writer-support")]
    Document,
    Query,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ProviderStats {
    pub calls: u64,
    pub embedding_calls: u64,
    pub reserved_microusd: u64,
}

/// Shared across all workers and serving generations of one reader process.
/// Writers use one instance per source worker with an invocation-assigned cap.
pub struct EmbeddingClient {
    config: EmbeddingConfig,
    http: Arc<crate::provider::RuntimeHttp>,
    #[cfg(feature = "writer-support")]
    verified: tokio::sync::Mutex<bool>,
    reserved: Arc<AtomicU64>,
    /// Retries scheduled after a 429, 5xx, transport failure or timeout.
    retried: AtomicU64,
    pool: Option<crate::generation::MemoryPool>,
}

impl std::fmt::Debug for EmbeddingClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EmbeddingClient")
            .field("reserved_microusd", &self.reserved_microusd())
            .finish_non_exhaustive()
    }
}

/// Writes `prefix` followed by `text` as one JSON string without allocating an
/// intermediate `String` (using `serde_json::Serializer::collect_str`).
struct PrefixedText<'a> {
    prefix: &'a str,
    text: &'a str,
}

impl Serialize for PrefixedText<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        if self.prefix.is_empty() {
            serializer.serialize_str(self.text)
        } else {
            serializer.collect_str(&format_args!("{}{}", self.prefix, self.text))
        }
    }
}

/// Streams a batch of prefixed inputs as a JSON array without allocating a
/// `Vec<Cow<str>>` or prefixed copies.
struct PrefixedInputs<'a> {
    prefix: &'a str,
    texts: &'a [&'a str],
}

impl Serialize for PrefixedInputs<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = serializer.serialize_seq(Some(self.texts.len()))?;
        for &text in self.texts {
            seq.serialize_element(&PrefixedText {
                prefix: self.prefix,
                text,
            })?;
        }
        seq.end()
    }
}

/// Counts exact serialized JSON bytes with zero heap allocations.
struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize)]
struct EmbeddingRequest<'a> {
    model: &'a str,
    input: PrefixedInputs<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_type: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dimensions: Option<u32>,
}

struct Item {
    index: usize,
    embedding: Vec<f32>,
}
struct Response {
    model_mismatch: bool,
    data: Vec<Item>,
}

/// Compares a JSON string against `expected` without allocating a `String` or
/// invoking `serde_json`'s `peek_invalid_type` string formatting.
#[cfg(feature = "writer-support")]
struct MatchesStr<'a>(&'a str);
#[cfg(feature = "writer-support")]
impl<'de> DeserializeSeed<'de> for MatchesStr<'_> {
    type Value = bool;
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<bool, D::Error> {
        struct StrVisitor<'a>(&'a str);
        impl Visitor<'_> for StrVisitor<'_> {
            type Value = bool;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a string")
            }
            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<bool, E> {
                Ok(value == self.0)
            }
        }
        deserializer.deserialize_any(StrVisitor(self.0))
    }
}

/// Compares an optional JSON string (`string` or `null`) against `expected`
/// without allocating a `String` or formatting unexpected strings in errors.
struct MatchesOptionalStr<'a>(&'a str);
impl<'de> DeserializeSeed<'de> for MatchesOptionalStr<'_> {
    type Value = Option<bool>;
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Option<bool>, D::Error> {
        struct OptVisitor<'a>(&'a str);
        impl Visitor<'_> for OptVisitor<'_> {
            type Value = Option<bool>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an optional string")
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Option<bool>, E> {
                Ok(None)
            }
            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Option<bool>, E> {
                Ok(Some(value == self.0))
            }
        }
        deserializer.deserialize_any(OptVisitor(self.0))
    }
}

/// Decodes an `f32` from a borrowed `RawValue` slice so rounding matches
/// `serde_json`'s `deserialize_f32` (including `float_roundtrip`) bit-for-bit
/// while non-numeric tokens (such as huge strings) fail with a fixed error
/// without triggering `peek_invalid_type` string formatting.
struct BoundedF32;
impl<'de> DeserializeSeed<'de> for BoundedF32 {
    type Value = f32;
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<f32, D::Error> {
        let raw = <&serde_json::value::RawValue as de::Deserialize>::deserialize(deserializer)?;
        let text = raw.get();
        if !matches!(text.as_bytes().first(), Some(b'-' | b'0'..=b'9')) {
            return Err(de::Error::custom("expected float"));
        }
        serde_json::from_str::<f32>(text).map_err(|_| de::Error::custom("expected float"))
    }
}

/// Decodes a `usize` via `deserialize_any` so a JSON string in an index slot
/// never triggers `serde_json::peek_invalid_type`'s `{:?}` string formatting.
struct BoundedUsize;
impl<'de> DeserializeSeed<'de> for BoundedUsize {
    type Value = usize;
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<usize, D::Error> {
        struct UsizeVisitor;
        impl Visitor<'_> for UsizeVisitor {
            type Value = usize;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a non-negative integer")
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<usize, E> {
                usize::try_from(value).map_err(|_| de::Error::custom("index out of range"))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<usize, E> {
                Err(de::Error::custom("expected integer"))
            }
        }
        deserializer.deserialize_any(UsizeVisitor)
    }
}

/// Fails immediately when a JSON sequence contains more items than expected,
/// without deserializing or allocating the extra element.
struct RejectExtraItem;
impl<'de> DeserializeSeed<'de> for RejectExtraItem {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, _: D) -> std::result::Result<(), D::Error> {
        Err(de::Error::custom("too many embedding items"))
    }
}

/// Scans a catalog JSON body for `expected` without buffering `Vec<Model>` or
/// allocating `String` keys/IDs.
#[cfg(feature = "writer-support")]
fn catalog_has_model(bytes: &[u8], expected: &str) -> std::result::Result<bool, serde_json::Error> {
    enum ModelField {
        Id,
        Ignore,
    }
    impl<'de> de::Deserialize<'de> for ModelField {
        fn deserialize<D: de::Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            struct FieldVisitor;
            impl Visitor<'_> for FieldVisitor {
                type Value = ModelField;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a catalog model field")
                }
                fn visit_str<E: de::Error>(
                    self,
                    value: &str,
                ) -> std::result::Result<ModelField, E> {
                    Ok(match value {
                        "id" => ModelField::Id,
                        _ => ModelField::Ignore,
                    })
                }
                fn visit_bytes<E: de::Error>(
                    self,
                    value: &[u8],
                ) -> std::result::Result<ModelField, E> {
                    Ok(match value {
                        b"id" => ModelField::Id,
                        _ => ModelField::Ignore,
                    })
                }
            }
            deserializer.deserialize_identifier(FieldVisitor)
        }
    }
    struct ModelSeed<'a>(&'a str);
    impl<'de> DeserializeSeed<'de> for ModelSeed<'_> {
        type Value = bool;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<bool, D::Error> {
            struct MapVisitor<'a>(&'a str);
            impl<'de> Visitor<'de> for MapVisitor<'_> {
                type Value = bool;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a catalog model object")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<bool, E> {
                    Err(de::Error::custom("expected catalog model"))
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<bool, A::Error> {
                    let matched = seq
                        .next_element_seed(MatchesStr(self.0))?
                        .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                    let _ = seq.next_element_seed(RejectExtraItem)?;
                    Ok(matched)
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<bool, A::Error> {
                    let mut matched = None;
                    while let Some(field) = map.next_key::<ModelField>()? {
                        match field {
                            ModelField::Id => {
                                if matched.is_some() {
                                    return Err(de::Error::duplicate_field("id"));
                                }
                                matched = Some(map.next_value_seed(MatchesStr(self.0))?);
                            }
                            ModelField::Ignore => {
                                let _ = map.next_value::<de::IgnoredAny>()?;
                            }
                        }
                    }
                    matched.ok_or_else(|| de::Error::missing_field("id"))
                }
            }
            deserializer.deserialize_any(MapVisitor(self.0))
        }
    }
    struct CatalogData<'a>(&'a str);
    impl<'de> DeserializeSeed<'de> for CatalogData<'_> {
        type Value = bool;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<bool, D::Error> {
            struct SeqVisitor<'a>(&'a str);
            impl<'de> Visitor<'de> for SeqVisitor<'_> {
                type Value = bool;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a sequence of catalog models")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<bool, E> {
                    Err(de::Error::custom("expected catalog sequence"))
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<bool, A::Error> {
                    let mut found = false;
                    while let Some(matched) = seq.next_element_seed(ModelSeed(self.0))? {
                        found |= matched;
                    }
                    Ok(found)
                }
            }
            deserializer.deserialize_any(SeqVisitor(self.0))
        }
    }
    enum CatalogField {
        Data,
        Ignore,
    }
    impl<'de> de::Deserialize<'de> for CatalogField {
        fn deserialize<D: de::Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            struct FieldVisitor;
            impl Visitor<'_> for FieldVisitor {
                type Value = CatalogField;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a catalog object field")
                }
                fn visit_str<E: de::Error>(
                    self,
                    value: &str,
                ) -> std::result::Result<CatalogField, E> {
                    Ok(match value {
                        "data" => CatalogField::Data,
                        _ => CatalogField::Ignore,
                    })
                }
                fn visit_bytes<E: de::Error>(
                    self,
                    value: &[u8],
                ) -> std::result::Result<CatalogField, E> {
                    Ok(match value {
                        b"data" => CatalogField::Data,
                        _ => CatalogField::Ignore,
                    })
                }
            }
            deserializer.deserialize_identifier(FieldVisitor)
        }
    }
    struct CatalogSeed<'a>(&'a str);
    impl<'de> DeserializeSeed<'de> for CatalogSeed<'_> {
        type Value = bool;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<bool, D::Error> {
            struct MapVisitor<'a>(&'a str);
            impl<'de> Visitor<'de> for MapVisitor<'_> {
                type Value = bool;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a model catalog object")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<bool, E> {
                    Err(de::Error::custom("expected catalog object"))
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<bool, A::Error> {
                    let mut found = None;
                    while let Some(field) = map.next_key::<CatalogField>()? {
                        match field {
                            CatalogField::Data => {
                                if found.is_some() {
                                    return Err(de::Error::duplicate_field("data"));
                                }
                                found = Some(map.next_value_seed(CatalogData(self.0))?);
                            }
                            CatalogField::Ignore => {
                                let _ = map.next_value::<de::IgnoredAny>()?;
                            }
                        }
                    }
                    found.ok_or_else(|| de::Error::missing_field("data"))
                }
            }
            deserializer.deserialize_any(MapVisitor(self.0))
        }
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let found = CatalogSeed(expected).deserialize(&mut de)?;
    de.end()?;
    Ok(found)
}

/// Decodes an embedding response while bounding `data` and each `embedding`
/// vector during deserialization so malformed responses cannot allocate beyond
/// the reserved batch shape.
fn deserialize_response(
    bytes: &[u8],
    expected_model: &str,
    max_items: usize,
    max_dims: usize,
) -> Result<Response> {
    struct EmbeddingSeed<'a> {
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for EmbeddingSeed<'_> {
        type Value = Vec<f32>;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Vec<f32>, D::Error> {
            struct VecVisitor<'a> {
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for VecVisitor<'_> {
                type Value = Vec<f32>;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a float embedding vector")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Vec<f32>, E> {
                    Err(de::Error::custom("expected embedding vector"))
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<Vec<f32>, A::Error> {
                    let mut values = Vec::with_capacity(self.max_dims);
                    while values.len() < self.max_dims {
                        let Some(value) = seq.next_element_seed(BoundedF32)? else {
                            return Ok(values);
                        };
                        values.push(value);
                    }
                    if seq.next_element_seed(BoundedF32)?.is_some() {
                        *self.too_long = true;
                        return Err(de::Error::custom("embedding exceeds dimensions"));
                    }
                    Ok(values)
                }
            }
            deserializer.deserialize_any(VecVisitor {
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    enum ItemField {
        Index,
        Embedding,
        Ignore,
    }
    impl<'de> de::Deserialize<'de> for ItemField {
        fn deserialize<D: de::Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            struct FieldVisitor;
            impl Visitor<'_> for FieldVisitor {
                type Value = ItemField;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an embedding item field")
                }
                fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<ItemField, E> {
                    Ok(match value {
                        "index" => ItemField::Index,
                        "embedding" => ItemField::Embedding,
                        _ => ItemField::Ignore,
                    })
                }
                fn visit_bytes<E: de::Error>(
                    self,
                    value: &[u8],
                ) -> std::result::Result<ItemField, E> {
                    Ok(match value {
                        b"index" => ItemField::Index,
                        b"embedding" => ItemField::Embedding,
                        _ => ItemField::Ignore,
                    })
                }
            }
            deserializer.deserialize_identifier(FieldVisitor)
        }
    }
    struct ItemSeed<'a> {
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for ItemSeed<'_> {
        type Value = Item;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Item, D::Error> {
            struct ItemVisitor<'a> {
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for ItemVisitor<'_> {
                type Value = Item;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an embedding response item")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Item, E> {
                    Err(de::Error::custom("expected embedding item"))
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<Item, A::Error> {
                    let mut index = None;
                    let mut embedding = None;
                    while let Some(field) = map.next_key::<ItemField>()? {
                        match field {
                            ItemField::Index => {
                                if index.is_some() {
                                    return Err(de::Error::duplicate_field("index"));
                                }
                                index = Some(map.next_value_seed(BoundedUsize)?);
                            }
                            ItemField::Embedding => {
                                if embedding.is_some() {
                                    return Err(de::Error::duplicate_field("embedding"));
                                }
                                embedding = Some(map.next_value_seed(EmbeddingSeed {
                                    max_dims: self.max_dims,
                                    too_long: self.too_long,
                                })?);
                            }
                            ItemField::Ignore => {
                                let _ = map.next_value::<de::IgnoredAny>()?;
                            }
                        }
                    }
                    Ok(Item {
                        index: index.ok_or_else(|| de::Error::missing_field("index"))?,
                        embedding: embedding
                            .ok_or_else(|| de::Error::missing_field("embedding"))?,
                    })
                }
            }
            deserializer.deserialize_any(ItemVisitor {
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    struct ItemsSeed<'a> {
        max_items: usize,
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for ItemsSeed<'_> {
        type Value = Vec<Item>;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Vec<Item>, D::Error> {
            struct ItemsVisitor<'a> {
                max_items: usize,
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for ItemsVisitor<'_> {
                type Value = Vec<Item>;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a sequence of embedding items")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Vec<Item>, E> {
                    Err(de::Error::custom("expected embedding items"))
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<Vec<Item>, A::Error> {
                    let mut items = Vec::with_capacity(self.max_items);
                    while items.len() < self.max_items {
                        let Some(item) = seq.next_element_seed(ItemSeed {
                            max_dims: self.max_dims,
                            too_long: self.too_long,
                        })?
                        else {
                            return Ok(items);
                        };
                        items.push(item);
                    }
                    let _ = seq.next_element_seed(RejectExtraItem)?;
                    Ok(items)
                }
            }
            deserializer.deserialize_any(ItemsVisitor {
                max_items: self.max_items,
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    enum ResponseField {
        Model,
        Data,
        Ignore,
    }
    impl<'de> de::Deserialize<'de> for ResponseField {
        fn deserialize<D: de::Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            struct FieldVisitor;
            impl Visitor<'_> for FieldVisitor {
                type Value = ResponseField;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an embedding response field")
                }
                fn visit_str<E: de::Error>(
                    self,
                    value: &str,
                ) -> std::result::Result<ResponseField, E> {
                    Ok(match value {
                        "model" => ResponseField::Model,
                        "data" => ResponseField::Data,
                        _ => ResponseField::Ignore,
                    })
                }
                fn visit_bytes<E: de::Error>(
                    self,
                    value: &[u8],
                ) -> std::result::Result<ResponseField, E> {
                    Ok(match value {
                        b"model" => ResponseField::Model,
                        b"data" => ResponseField::Data,
                        _ => ResponseField::Ignore,
                    })
                }
            }
            deserializer.deserialize_identifier(FieldVisitor)
        }
    }
    struct ResponseSeed<'a> {
        expected_model: &'a str,
        max_items: usize,
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for ResponseSeed<'_> {
        type Value = Response;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Response, D::Error> {
            struct ResponseVisitor<'a> {
                expected_model: &'a str,
                max_items: usize,
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for ResponseVisitor<'_> {
                type Value = Response;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an embedding response object")
                }
                fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Response, E> {
                    Err(de::Error::custom("expected response object"))
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<Response, A::Error> {
                    let mut model_matches = None;
                    let mut data = None;
                    while let Some(field) = map.next_key::<ResponseField>()? {
                        match field {
                            ResponseField::Model => {
                                if model_matches.is_some() {
                                    return Err(de::Error::duplicate_field("model"));
                                }
                                model_matches = Some(
                                    map.next_value_seed(MatchesOptionalStr(self.expected_model))?,
                                );
                            }
                            ResponseField::Data => {
                                if data.is_some() {
                                    return Err(de::Error::duplicate_field("data"));
                                }
                                data = Some(map.next_value_seed(ItemsSeed {
                                    max_items: self.max_items,
                                    max_dims: self.max_dims,
                                    too_long: self.too_long,
                                })?);
                            }
                            ResponseField::Ignore => {
                                let _ = map.next_value::<de::IgnoredAny>()?;
                            }
                        }
                    }
                    Ok(Response {
                        model_mismatch: model_matches.flatten() == Some(false),
                        data: data.ok_or_else(|| de::Error::missing_field("data"))?,
                    })
                }
            }
            deserializer.deserialize_any(ResponseVisitor {
                expected_model: self.expected_model,
                max_items: self.max_items,
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    let mut too_long = false;
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let response = ResponseSeed {
        expected_model,
        max_items,
        max_dims,
        too_long: &mut too_long,
    }
    .deserialize(&mut de)
    .and_then(|response| {
        de.end()?;
        Ok(response)
    });
    match response {
        Ok(response) => Ok(response),
        Err(_) if too_long => Err(EmbeddingInvalid),
        Err(_) => Err(EmbeddingResponseInvalid),
    }
}

fn retry_after_delay(value: &str) -> Option<Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        // An overflowing delay is still a request to wait beyond any operation
        // budget, never permission to fall back to an early retry.
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    let at = httpdate::parse_http_date(value).ok()?;
    Some(
        at.duration_since(fyrr_core::clock::now().into())
            .unwrap_or(Duration::ZERO),
    )
}

impl EmbeddingClient {
    pub fn new(config: &EmbeddingConfig, pool: Option<Arc<Semaphore>>) -> Result<Self> {
        Self::with_http(
            config,
            pool.map(|permits| crate::generation::MemoryPool::new(permits, 0)),
            |timeout| crate::provider::RuntimeHttp::new_embedding(timeout).map(Arc::new),
        )
    }
    /// [`new`](Self::new) over the per-runtime HTTP client pool `http` gives
    /// for the timeout of `config`, which other clients may share.
    pub(super) fn with_http(
        config: &EmbeddingConfig,
        pool: Option<crate::generation::MemoryPool>,
        http: impl FnOnce(Duration) -> Option<Arc<crate::provider::RuntimeHttp>>,
    ) -> Result<Self> {
        if config.batch_size == 0
            || u64::from(config.batch_size) > fyrr_core::config::BATCH_SIZE_MAX
            || config.timeout.as_duration().is_zero()
        {
            return Err(EmbeddingConfigurationInvalid);
        }
        if config.spend.as_ref().is_some_and(|spend| {
            spend.limit_microusd == 0
                || spend.max_call_microusd == 0
                || spend.max_call_microusd > spend.limit_microusd
        }) {
            return Err(EmbeddingSpendConfigurationInvalid);
        }
        super::check_profile(config)?;
        let http = http(config.timeout.as_duration()).ok_or(EmbeddingConfigurationInvalid)?;
        Ok(Self {
            config: config.clone(),
            http,
            #[cfg(feature = "writer-support")]
            verified: false.into(),
            reserved: Arc::default(),
            retried: AtomicU64::new(0),
            pool,
        })
    }
    /// This client charges its calls to `spent`, which other clients share.
    #[must_use]
    pub fn charging(mut self, spent: Arc<AtomicU64>) -> Self {
        self.reserved = spent;
        self
    }
    /// Retries this client has scheduled after a 429, 5xx, transport failure
    /// or timeout.
    pub fn retried(&self) -> u64 {
        self.retried.load(Ordering::Relaxed)
    }
    /// What every client sharing this one's spend has reserved.
    pub(crate) fn reserved_microusd(&self) -> u64 {
        self.reserved.load(Ordering::Relaxed)
    }
    fn role(&self, role: Role) -> &EmbeddingRole {
        match role {
            #[cfg(feature = "writer-support")]
            Role::Document => &self.config.roles.document,
            Role::Query => &self.config.roles.query,
        }
    }
    fn reserve(&self, stats: &mut ProviderStats) -> Result<()> {
        let spend = self
            .config
            .spend
            .as_ref()
            .ok_or(EmbeddingSpendLimitRequired)?;
        if spend.max_call_microusd == 0 {
            return Err(EmbeddingSpendConfigurationInvalid);
        }
        if !crate::provider::reserve_spend(
            &self.reserved,
            spend.max_call_microusd,
            spend.limit_microusd,
        ) {
            return Err(EmbeddingSpendLimitExceeded);
        }
        stats.reserved_microusd += spend.max_call_microusd;
        Ok(())
    }
    fn reserve_memory(&self, bytes: usize) -> Result<Option<OwnedSemaphorePermit>> {
        self.pool
            .as_ref()
            .map(|pool| {
                pool.try_claim_pages(crate::generation::pages(bytes))
                    .ok_or(EmbeddingMemoryBudgetExhausted)
            })
            .transpose()
    }
    async fn request(
        &self,
        url: &reqwest::Url,
        body: Option<&hyper::body::Bytes>,
        maximum: usize,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<(u16, Vec<u8>, Option<Duration>)> {
        let http = self.http.client().ok_or(EmbeddingProviderUnavailable)?;
        let mut request = if let Some(body) = body {
            http.post(url.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.clone())
        } else {
            http.get(url.clone())
        };
        if let Some(key) = &self.config.api_key {
            let secret = key
                .resolve(&ProcessEnvironment)
                .map_err(|_| EmbeddingCredentialsUnavailable)?;
            request = request.bearer_auth(secret.expose());
        }
        if Instant::now() >= deadline {
            return Err(EmbeddingTimeout);
        }
        self.reserve(stats)?;
        stats.calls += 1;
        if body.is_some() {
            stats.embedding_calls += 1;
        }
        let response = request.send().await.map_err(|error| {
            if error.is_timeout() {
                EmbeddingTimeout
            } else {
                EmbeddingProviderUnavailable
            }
        })?;
        let status = response.status().as_u16();
        if status != 200 {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(retry_after_delay);
            let drain_deadline = Instant::now()
                .checked_add(MAX_ERROR_BODY_DRAIN_WAIT)
                .map_or(deadline, |limit| limit.min(deadline));
            crate::provider::drain_body(response, MAX_ERROR_BODY_DRAIN, drain_deadline).await;
            return Ok((status, Vec::new(), retry_after));
        }
        let bytes = crate::provider::bounded_body(response, maximum)
            .await
            .map_err(|error| match error {
                BodyError::Transport => EmbeddingProviderUnavailable,
                BodyError::Timeout => EmbeddingTimeout,
                BodyError::TooLarge => EmbeddingResponseInvalid,
            })?;
        Ok((status, bytes, None))
    }
    async fn send(
        &self,
        path: &str,
        body: Option<&hyper::body::Bytes>,
        maximum: usize,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<(u16, Vec<u8>)> {
        let url = fyrr_core::config::embedding_url(&self.config.endpoint, path)
            .ok_or(EmbeddingConfigurationInvalid)?;
        let mut last = EmbeddingProviderUnavailable;
        for attempt in 0..=MAX_RETRIES {
            if Instant::now() >= deadline {
                return Err(EmbeddingTimeout);
            }
            let retry_after = match self.request(&url, body, maximum, stats, deadline).await {
                Ok((status, _, retry_after)) if status == 429 || status >= 500 => {
                    last = EmbeddingProviderUnavailable;
                    retry_after
                }
                Ok((status, bytes, _)) => return Ok((status, bytes)),
                Err(code @ (EmbeddingProviderUnavailable | EmbeddingTimeout)) => {
                    last = code;
                    None
                }
                Err(code) => return Err(code),
            };
            if attempt < MAX_RETRIES {
                let backoff_ms = 50 * (1u64 << attempt.min(5));
                let jitter_ms = std::collections::hash_map::RandomState::new().hash_one(attempt)
                    % (backoff_ms / 2 + 1);
                let delay = retry_after
                    .unwrap_or_default()
                    .max(Duration::from_millis(backoff_ms))
                    .checked_add(Duration::from_millis(jitter_ms))
                    .ok_or(EmbeddingTimeout)?;
                let wake = Instant::now()
                    .checked_add(delay)
                    .filter(|wake| *wake < deadline)
                    .ok_or(EmbeddingTimeout)?;
                // Record before sleeping so callers throttling on `retried()`
                // (e.g. writer batch concurrency) react immediately during backoff.
                self.retried.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep_until(wake).await;
                if Instant::now() >= deadline {
                    return Err(EmbeddingTimeout);
                }
            }
        }
        Err(last)
    }
    #[cfg(feature = "writer-support")]
    pub const MODEL_PROBE: &'static str = "fyrr model verification";

    /// Check the configured model against the provider's catalog, or with one
    /// probe embedding where it has none. The writer does this at startup and
    /// before its first document embedding; a query never does (see
    /// [`Self::embed`]).
    #[cfg(feature = "writer-support")]
    pub async fn verify_model(&self, stats: &mut ProviderStats) -> Result<()> {
        self.verify_model_until(stats, Instant::now() + self.config.timeout.as_duration())
            .await
    }
    #[cfg(feature = "writer-support")]
    async fn verify_model_until(&self, stats: &mut ProviderStats, deadline: Instant) -> Result<()> {
        if self.config.spend.is_none() {
            return Err(EmbeddingSpendLimitRequired);
        }
        match tokio::time::timeout_at(deadline, self.verify_model_inner(stats, deadline)).await {
            Ok(result) => result,
            Err(_) => Err(EmbeddingTimeout),
        }
    }
    #[cfg(feature = "writer-support")]
    async fn verify_model_inner(&self, stats: &mut ProviderStats, deadline: Instant) -> Result<()> {
        let mut verified = self.verified.lock().await;
        if *verified {
            return Ok(());
        }
        // Buffered catalog JSON (up to 2x when chunked without Content-Length);
        // `catalog_has_model` scans model IDs in O(1) memory without Vec<Model>.
        // `bounded_body` caps the raw response buffer at `CATALOG_MAX_BYTES`
        // (peak <2x during growth), and `catalog_has_model` allocates no
        // `Model`/`String` values; reserving 4x also covers worst-case
        // `serde_json` string-unescape scratch growth on escaped keys/IDs.
        let _memory = self.reserve_memory(CATALOG_MAX_BYTES * 4)?;
        let (status, bytes) = self
            .send(
                "embeddings/models",
                None,
                CATALOG_MAX_BYTES,
                stats,
                deadline,
            )
            .await?;
        let (status, bytes) = if status == 404 {
            self.send("models", None, CATALOG_MAX_BYTES, stats, deadline)
                .await?
        } else {
            (status, bytes)
        };
        if status == 404 {
            // No model catalog (Voyage's own API): verify with one reserved probe
            // embedding; the response's model, dimension and vector are checked.
            // The fixed input contains no document or query text.
            drop(_memory);
            self.post_embeddings(&[Self::MODEL_PROBE], Role::Document, stats, deadline)
                .await?
                .ok_or(EmbeddingProviderRefused)?;
            *verified = true;
            return Ok(());
        }
        if status != 200 {
            return Err(unanswered(status));
        }

        if !catalog_has_model(&bytes, &self.config.model).map_err(|_| EmbeddingResponseInvalid)? {
            return Err(EmbeddingModelMismatch);
        }
        *verified = true;
        Ok(())
    }
    /// Validate the complete response before returning any vector to a cache.
    /// One absolute timeout includes verification, retries and response decoding.
    /// A document embedding first verifies the model. A query does not: it runs
    /// on a reader request, under its deadline, and the checks of its response
    /// (the model it names, the count, the dimensions and every vector) are
    /// what it relies on.
    pub async fn embed(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
    ) -> Result<Vec<Vec<f32>>> {
        self.try_embed(texts, role, stats)
            .await?
            .ok_or(EmbeddingProviderRefused)
    }

    /// A document POST refused with 400, 413 or 422 may fit as smaller inputs.
    /// Only that response returns None. Verification and query errors stay final.
    pub async fn try_embed(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
    ) -> Result<Option<Vec<Vec<f32>>>> {
        let deadline = Instant::now() + self.config.timeout.as_duration();
        match tokio::time::timeout_at(deadline, self.embed_inner(texts, role, stats, deadline))
            .await
        {
            Ok(result) => result,
            Err(_) => Err(EmbeddingTimeout),
        }
    }
    async fn embed_inner(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<Option<Vec<Vec<f32>>>> {
        if texts.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let maximum_batch = match role {
            #[cfg(feature = "writer-support")]
            Role::Document => self.config.batch_size as usize,
            Role::Query => 16,
        };
        if texts.len() > maximum_batch {
            return Err(EmbeddingBatchInvalid);
        }
        let input_bytes = texts
            .iter()
            .map(|text| text.len() + self.role(role).prefix.as_ref().map_or(0, String::len))
            .sum::<usize>();
        if input_bytes > 64 * 1024 * 1024 {
            return Err(EmbeddingBatchInvalid);
        }
        #[cfg(feature = "writer-support")]
        if role == Role::Document {
            self.verify_model_until(stats, deadline).await?;
        }
        self.post_embeddings(texts, role, stats, deadline).await
    }
    async fn post_embeddings(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<Option<Vec<Vec<f32>>>> {
        let prefix = self.role(role).prefix.as_deref().unwrap_or("");
        let request = EmbeddingRequest {
            model: &self.config.model,
            input: PrefixedInputs { prefix, texts },
            input_type: self.role(role).input_type.as_deref(),
            dimensions: self
                .config
                .send_dimensions
                .then_some(self.config.dimensions),
        };
        let mut counter = ByteCounter(0);
        serde_json::to_writer(&mut counter, &request).map_err(|_| EmbeddingConfigurationInvalid)?;
        let payload_len = counter.0;
        // Reserve before allocating the serialized request or response buffers.
        // Phase 1 (HTTP): exact `payload_len` (no realloc or prefix copies) +
        // `bounded_body` (capacity <= `maximum`, realloc peak < 2x `maximum`).
        // Phase 2 (after `drop(body)`): `bytes` (<= `maximum`) + worst-case
        // `serde_json` unescape scratch realloc (< 3x `maximum`) + `decoded`
        // (capped to exact batch shape and per-item headers).
        let maximum = texts.len() * self.config.dimensions as usize * 32 + 65536;
        let decoded = texts.len() * self.config.dimensions as usize * std::mem::size_of::<f32>()
            + texts.len() * 64;
        let send_peak = maximum.saturating_mul(2).saturating_add(payload_len);
        let decode_peak = maximum.saturating_mul(4).saturating_add(decoded);
        let _memory = self.reserve_memory(send_peak.max(decode_peak))?;
        let mut payload = Vec::with_capacity(payload_len);
        serde_json::to_writer(&mut payload, &request).map_err(|_| EmbeddingConfigurationInvalid)?;
        let body = hyper::body::Bytes::from(payload);
        let (status, bytes) = self
            .send("embeddings", Some(&body), maximum, stats, deadline)
            .await?;
        drop(body);
        #[cfg(feature = "writer-support")]
        if role == Role::Document && matches!(status, 400 | 413 | 422) {
            return Ok(None);
        }
        // Another query may be waiting for only part of this shared batch.
        // Its subset can fit the provider's limit even though this POST did not.
        if status == 413 && role == Role::Query {
            return Err(EmbeddingBatchInvalid);
        }
        if status != 200 {
            return Err(unanswered(status));
        }

        let response = deserialize_response(
            &bytes,
            &self.config.model,
            texts.len(),
            self.config.dimensions as usize,
        )?;
        if response.model_mismatch {
            return Err(EmbeddingModelMismatch);
        }
        if response.data.len() != texts.len() {
            return Err(EmbeddingResponseInvalid);
        }
        let mut vectors = vec![None; texts.len()];
        for item in response.data {
            // The element type is the namespace's: a reader process serves
            // several. Its check follows, on the search path in `dense_traced`.
            validate(&item.embedding, self.config.dimensions, DenseElement::F32)?;
            let entry = vectors
                .get_mut(item.index)
                .ok_or(EmbeddingResponseInvalid)?;
            if entry.replace(item.embedding).is_some() {
                return Err(EmbeddingResponseInvalid);
            }
        }
        vectors
            .into_iter()
            .map(|vector| vector.ok_or(EmbeddingResponseInvalid))
            .collect::<Result<_>>()
            .map(Some)
    }
}

#[cfg(test)]
mod tests;

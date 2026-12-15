//! The member of refused arguments: where in the published schema a request
//! failed, never what it holds.

use std::fmt::Write as _;

use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use super::schema_of;

/// A member of the arguments of a tool or of a JSON body, as a path in its
/// published schema, such as `caps[1].max`. It is made of the names of the
/// schema and the positions in arrays only: never a value of a request, nor a
/// name a request gives that the schema does not have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member(String);

impl Member {
    /// The member `name` of the arguments.
    pub(crate) fn named(name: &'static str) -> Self {
        Self(name.into())
    }
    /// Element `index` of this array.
    pub(crate) fn at(mut self, index: usize) -> Self {
        let _ = write!(self.0, "[{index}]");
        self
    }
    /// Member `name` of this object.
    pub(crate) fn then(mut self, name: &'static str) -> Self {
        self.0.push('.');
        self.0.push_str(name);
        self
    }
    /// `self`, a member of `outer`.
    pub(crate) fn within(self, outer: Self) -> Self {
        Self(format!("{}.{}", outer.0, self.0))
    }
    /// The path, such as `caps[1].max`.
    pub fn as_str(&self) -> &str {
        &self.0
    }
    /// The member that `path` leads to in `value`, decoded as the schema
    /// `root` describes it. Each name of the path must be a member the schema
    /// declares there, or there is none: a name the request gives that the
    /// schema lacks is never repeated. A path that ends at an object that
    /// lacks a member the schema requires there names that member. The root
    /// is no member.
    pub(crate) fn of_path(
        path: &serde_path_to_error::Path,
        mut value: &Value,
        root: &'static Value,
    ) -> Option<Self> {
        use serde_path_to_error::Segment;
        let mut member = None;
        let mut schema = root;
        for segment in path {
            match segment {
                Segment::Seq { index } => {
                    schema = find(schema, root, &|schema| schema.get("items"))?;
                    value = value.get(index).unwrap_or(&Value::Null);
                    member = Some(Self::at(member?, *index));
                }
                Segment::Map { key } => {
                    // The name the schema declares, not the request's.
                    let (name, declared) =
                        alternatives(schema, root).into_iter().find_map(|schema| {
                            schema.get("properties")?.as_object()?.get_key_value(key)
                        })?;
                    schema = declared;
                    value = value.get(name).unwrap_or(&Value::Null);
                    member = Some(Self::below(member, name));
                }
                // An enum variant or a step serde does not say: the member
                // is the one before it.
                Segment::Enum { .. } | Segment::Unknown => break,
            }
        }
        // The one member that the schemas of the object, which declare each
        // of its members and whose tags it does not contradict, require and
        // it lacks. Otherwise the member is the object.
        if let Some(object) = value.as_object() {
            let lacking: std::collections::BTreeSet<&'static str> = alternatives(schema, root)
                .into_iter()
                .filter(|schema| {
                    tags_fit(schema, object)
                        && schema
                            .get("properties")
                            .and_then(Value::as_object)
                            .is_some_and(|declared| {
                                object.keys().all(|name| declared.contains_key(name))
                            })
                })
                .filter_map(|schema| {
                    schema
                        .get("required")?
                        .as_array()?
                        .iter()
                        .filter_map(Value::as_str)
                        .find(|name| !object.contains_key(*name))
                })
                .collect();
            if let Some(name) = lacking.first().filter(|_| lacking.len() == 1) {
                member = Some(Self::below(member, name));
            }
        }
        member
    }
    /// The member `name` of `outer`, or of the arguments.
    fn below(outer: Option<Self>, name: &'static str) -> Self {
        match outer {
            Some(outer) => outer.then(name),
            None => Self::named(name),
        }
    }
}

impl std::fmt::Display for Member {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Check container shapes and reject numeric indices for string tags.
/// serde reads a JSON array as the positional form of a struct,
/// which no schema of a request allows; the arguments of every tool and the
/// body of every JSON route are checked here before they are decoded. `Err`
/// of the member that holds one, `None` at the top of the request or under a
/// name the schema does not declare.
pub(crate) fn misfit(value: &Value, root: &'static Value) -> Result<(), Option<Member>> {
    /// `here` names the member at `value` only when a misfit is found; a
    /// branch of `anyOf` is tried with no name.
    fn walk(
        value: &Value,
        schema: &'static Value,
        root: &'static Value,
        here: &dyn Fn() -> Option<Member>,
    ) -> Result<(), Option<Member>> {
        // `false`, a member a closed object does not declare, admits nothing;
        // so an `anyOf` branch matches only on the members it declares.
        let Some(schema) = schema.as_object() else {
            return if schema == &Value::Bool(false) {
                Err(here())
            } else {
                Ok(())
            };
        };
        if !(value.is_array() || value.is_object()) {
            return Ok(());
        }
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            // A reference that resolves to nothing admits nothing.
            match reference
                .strip_prefix('#')
                .and_then(|path| root.pointer(path))
            {
                Some(target) => walk(value, target, root, here)?,
                None => return Err(here()),
            }
        }
        let branches = |key: &str| schema.get(key).and_then(Value::as_array);
        for branch in branches("allOf").into_iter().flatten() {
            walk(value, branch, root, here)?;
        }
        if ["anyOf", "oneOf"].into_iter().any(|key| {
            branches(key)
                .is_some_and(|any| any.iter().all(|s| walk(value, s, root, &|| None).is_err()))
        }) {
            return Err(here());
        }
        // A branch of another type, such as `null` beside an object, admits
        // no array and no object.
        let kind = if value.is_array() { "array" } else { "object" };
        if !admits(schema, kind) {
            return Err(here());
        }
        match value {
            Value::Array(items) => {
                let prefix = schema.get("prefixItems").and_then(Value::as_array);
                let rest = schema.get("items");
                for (at, item) in items.iter().enumerate() {
                    if let Some(s) = prefix.and_then(|prefix| prefix.get(at)).or(rest) {
                        walk(item, s, root, &|| Some(here()?.at(at)))?;
                    }
                }
            }
            Value::Object(members) => {
                let properties = schema.get("properties").and_then(Value::as_object);
                let rest = schema.get("additionalProperties");
                for (name, member) in members {
                    match properties.and_then(|properties| properties.get_key_value(name)) {
                        // The name the schema declares.
                        Some((name, s)) => {
                            // serde accepts a variant index for an internally
                            // tagged enum, e.g. 0 for a boost's "attribute".
                            if member.is_u64() && s.get("const").is_some_and(Value::is_string) {
                                return Err(here());
                            }
                            walk(member, s, root, &|| Some(Member::below(here(), name)))?;
                        }
                        None => {
                            if let Some(s) = rest {
                                walk(member, s, root, &|| None).map_err(|_| None)?;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    walk(value, root, root, &|| None)
}

/// Whether the `type` of `schema`, if it has one, is or includes `kind`.
fn admits(schema: &Map<String, Value>, kind: &str) -> bool {
    match schema.get("type") {
        Some(Value::String(name)) => name == kind,
        Some(Value::Array(names)) => names.iter().any(|name| name == kind),
        _ => true,
    }
}

/// Whether `object` holds no value other than the `const` that `schema`
/// gives one of its members, such as the `function` of a boost.
fn tags_fit(schema: &Value, object: &Map<String, Value>) -> bool {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .all(|(name, member)| {
            member
                .get("const")
                .is_none_or(|tag| object.get(name).is_none_or(|value| value == tag))
        })
}

/// Whether `schema` takes an object of members of any name: a map, or any
/// value at all.
fn open(schema: &Value) -> bool {
    match schema {
        Value::Bool(any) => *any,
        Value::Object(schema) => match schema.get("additionalProperties") {
            Some(rest) => rest != &Value::Bool(false),
            None => {
                !schema.contains_key("properties")
                    && match schema.get("type") {
                        Some(_) => admits(schema, "object"),
                        // Only its branches or its reference say what it takes.
                        None => !["$ref", "allOf", "anyOf", "oneOf", "enum", "const"]
                            .into_iter()
                            .any(|key| schema.contains_key(key)),
                    }
            }
        },
        _ => false,
    }
}

/// Whether each name of an object in `value` is one that the schema `root`
/// declares there, in a schema whose tags the object does not contradict, or
/// one of a map whose names the schema leaves open.
pub(crate) fn declares_all(value: &Value, root: &Value) -> bool {
    fn walk(value: &Value, schema: &Value, root: &Value) -> bool {
        match value {
            Value::Object(members) => {
                // A tag that no schema gives, such as an unknown `function`
                // of a boost, contradicts them all: its names are read in
                // every schema then.
                let every = alternatives(schema, root);
                let fitting: Vec<&Value> = every
                    .iter()
                    .copied()
                    .filter(|schema| tags_fit(schema, members))
                    .collect();
                let tagged = fitting
                    .iter()
                    .any(|schema| schema.get("properties").is_some());
                let all = if tagged { fitting } else { every };
                members.iter().all(|(name, member)| {
                    match all
                        .iter()
                        .find_map(|schema| schema.get("properties")?.get(name))
                    {
                        Some(schema) => walk(member, schema, root),
                        None => all.iter().any(|schema| open(schema)),
                    }
                })
            }
            Value::Array(items) => {
                // Without `items`, an element is any value only where the
                // schema takes any array; elsewhere it declares no name.
                let any = Value::Bool(alternatives(schema, root).into_iter().any(|schema| {
                    match schema {
                        Value::Bool(any) => *any,
                        Value::Object(schema) => {
                            admits(schema, "array")
                                && !["$ref", "allOf", "anyOf", "oneOf", "enum", "const"]
                                    .into_iter()
                                    .any(|key| schema.contains_key(key))
                        }
                        _ => false,
                    }
                }));
                let element = find(schema, root, &|schema| schema.get("items")).unwrap_or(&any);
                items.iter().all(|item| walk(item, element, root))
            }
            _ => true,
        }
    }
    walk(value, root, root)
}

/// `schema`, the target of its `$ref` and its `allOf`, `anyOf` and `oneOf`
/// branches, at any depth.
fn alternatives<'a>(schema: &'a Value, root: &'a Value) -> Vec<&'a Value> {
    fn walk<'a>(schema: &'a Value, root: &'a Value, depth: u8, all: &mut Vec<&'a Value>) {
        if depth > 16 {
            return;
        }
        all.push(schema);
        let reference = schema
            .get("$ref")
            .and_then(Value::as_str)
            .and_then(|reference| reference.strip_prefix('#'))
            .and_then(|path| root.pointer(path));
        let branches = ["allOf", "anyOf", "oneOf"]
            .into_iter()
            .filter_map(|key| schema.get(key)?.as_array())
            .flatten();
        for branch in reference.into_iter().chain(branches) {
            walk(branch, root, depth + 1, all);
        }
    }
    let mut all = Vec::new();
    walk(schema, root, 0, &mut all);
    all
}

/// The first schema of [`alternatives`] for which `pick` gives one.
fn find<'a>(
    schema: &'a Value,
    root: &'a Value,
    pick: &dyn Fn(&'a Value) -> Option<&'a Value>,
) -> Option<&'a Value> {
    alternatives(schema, root).into_iter().find_map(pick)
}

/// Arguments refused as `invalid_argument`, and the member that failed when it
/// can be named.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Refused {
    pub member: Option<Member>,
}

impl From<Member> for Refused {
    fn from(member: Member) -> Self {
        Self {
            member: Some(member),
        }
    }
}

/// `Ok` when `valid`, else the refusal of `member`.
pub(crate) fn check(valid: bool, member: impl FnOnce() -> Member) -> Result<(), Refused> {
    if valid { Ok(()) } else { Err(member().into()) }
}

/// The refusal of `arguments` that do not decode as `T`, naming the member
/// serde failed at.
pub(crate) fn refusal<T: DeserializeOwned + JsonSchema + 'static>(arguments: &Value) -> Refused {
    match serde_path_to_error::deserialize::<_, T>(arguments) {
        Ok(_) => Refused::default(),
        Err(error) => Refused {
            member: Member::of_path(error.path(), arguments, schema_of::<T>()),
        },
    }
}

/// The refusal of the part `P` of `object`, which a body flattens next to its
/// other members: the members of `object` that the schema of `P` declares,
/// decoded as `P`. `None` when they decode.
pub(crate) fn refusal_of_part<P: DeserializeOwned + JsonSchema + 'static>(
    object: &Map<String, Value>,
) -> Option<Refused> {
    let declared = schema_of::<P>().get("properties")?.as_object()?;
    let part: Map<String, Value> = object
        .iter()
        .filter(|(name, _)| declared.contains_key(name.as_str()))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    let part = Value::Object(part);
    serde_path_to_error::deserialize::<_, P>(&part)
        .err()
        .map(|error| Refused {
            member: Member::of_path(error.path(), &part, schema_of::<P>()),
        })
}

/// The refusal of the member `name` of `object`, which a body holds next to
/// the parts it flattens, when it does not decode as `V`.
pub(crate) fn refusal_of_member<V: DeserializeOwned>(
    object: &Map<String, Value>,
    name: &'static str,
) -> Option<Refused> {
    V::deserialize(object.get(name)?)
        .err()
        .map(|_| Member::named(name).into())
}

/// A JSON body that [`super::decode_bytes`] reads. serde names no path into a
/// member that a body flattens: such a body names the member that failed in
/// its flattened parts with [`Body::refusal_in_parts`].
pub trait Body: DeserializeOwned + JsonSchema + 'static {
    /// `bytes` read straight into the body, when that reads them as the whole
    /// decoder would. `None` refuses nothing.
    fn flat(_bytes: &[u8]) -> Option<Self> {
        None
    }
    /// The refusal of the flattened parts of `object`, if one of them fails.
    fn refusal_in_parts(_object: &Map<String, Value>) -> Option<Refused> {
        None
    }
}

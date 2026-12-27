//! SCIM 2.0 resources are encrypted inputs, atomically published under the namespace lease.
use crate::WriterError;
use fyrr_core::{
    Contract,
    config::Config,
    directory::{DirectoryGroup, DirectorySnapshot, DirectoryStatePointer, DirectoryUser},
    publication::ServingHead,
};
use fyrr_storage::{Hasher, namespace_store};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher as StdHasher};
use std::rc::Rc;
use tokio::time::Instant;

pub(crate) const USER_SCHEMA: &str = "urn:ietf:params:scim:schemas:core:2.0:User";
pub(crate) const GROUP_SCHEMA: &str = "urn:ietf:params:scim:schemas:core:2.0:Group";
pub(crate) const IDENTITY_EXTENSION: &str =
    "urn:fyrr:params:scim:schemas:extension:identity:2.0:User";
const IDENTITY_EXTENSION_SUBJECTS: &str =
    "urn:fyrr:params:scim:schemas:extension:identity:2.0:User:subjects";
const PATCH_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:PatchOp";
const MAX_REPLAYS: usize = 1024;
const MAX_DIRECTORY_ENTRIES: usize = 100_000;
const MAX_DIRECTORY_EDGES: usize = 1_000_000;
const MAX_USER_IDENTIFIERS: usize = 64;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ScimError {
    pub status: u16,
    pub kind: &'static str,
    /// The closed code of the writer error it answers, if any: logged, never
    /// sent.
    pub code: Option<&'static str>,
    /// The cause of a storage failure it answers, if known: logged, never sent.
    pub cause: Option<crate::StorageCause>,
    /// Whether a later try may pass, and nothing of this one was published:
    /// what `Retry-After` asks for.
    pub retryable: bool,
}
impl ScimError {
    pub(crate) fn new(status: u16, kind: &'static str) -> Self {
        Self {
            status,
            kind,
            code: None,
            cause: None,
            retryable: status == 503,
        }
    }

    /// A `503` for which another attempt is unsafe or cannot help.
    pub(crate) fn lasting(self) -> Self {
        Self {
            retryable: false,
            ..self
        }
    }
}
type Result<T> = std::result::Result<T, ScimError>;
impl From<fyrr_storage::StorageError> for ScimError {
    fn from(code: fyrr_storage::StorageError) -> Self {
        WriterError::from(code).into()
    }
}
/// A writer error answers `503`, which a provider retries, except permanent
/// expansion limits, which answer `413` so a provider does not retry them. It
/// carries `Retry-After` when a later try may pass: [`mutate`] answers a change
/// that may have been published with [`OUTCOME_UNKNOWN`] instead.
impl From<WriterError> for ScimError {
    fn from(error: WriterError) -> Self {
        let base = match error {
            WriterError::MembershipExpansionLimit => Self::new(413, "tooLarge"),
            _ => Self::new(503, "temporarilyUnavailable"),
        };
        Self {
            code: Some(error.as_str()),
            cause: error.cause(),
            retryable: base.retryable && crate::write_api::ApiError::from(error).retryable(),
            ..base
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScimState {
    pub users: BTreeMap<String, Value>,
    pub groups: BTreeMap<String, Value>,
    #[serde(default)]
    pub replays: BTreeMap<String, String>,
}
impl std::fmt::Debug for ScimState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScimState(<redacted>)")
    }
}
fn text<'a>(resource: &'a Value, field: &str) -> Result<&'a str> {
    resource
        .get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && s.len() <= 4096)
        .ok_or(ScimError::new(400, "invalidValue"))
}
fn clean_name(value: &str) -> String {
    value.trim().to_lowercase()
}
/// Compares `raw` against an already-`clean_name`d `cleaned` value with
/// identical semantics to `clean_name(raw) == cleaned`, avoiding heap
/// allocation except for context-sensitive Greek capital sigma (`U+03A3`).
fn equals_cleaned(raw: &str, cleaned: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_ascii() {
        return trimmed.len() == cleaned.len()
            && trimmed
                .bytes()
                .zip(cleaned.bytes())
                .all(|(a, b)| a.to_ascii_lowercase() == b);
    }
    if trimmed.contains('\u{03A3}') {
        return trimmed.to_lowercase() == cleaned;
    }
    trimmed
        .chars()
        .flat_map(char::to_lowercase)
        .eq(cleaned.chars())
}
fn is_valid_email(value: &str) -> bool {
    let Some((local, domain)) = value.split_once('@') else {
        return false;
    };
    let bad = |c: char| c.is_whitespace() || c.is_control();
    value.len() <= 4096
        && !local.is_empty()
        && !domain.is_empty()
        && !domain.contains('@')
        && !local.chars().any(bad)
        && !domain.chars().any(bad)
}
fn raw_email(resource: &Value) -> Result<&str> {
    let emails = resource.get("emails").and_then(Value::as_array);
    let value = emails
        .and_then(|list| {
            list.iter()
                .find(|v| v["primary"].as_bool() == Some(true))
                .or_else(|| list.first())
        })
        .and_then(|v| v["value"].as_str())
        .or_else(|| resource["userName"].as_str())
        .ok_or(ScimError::new(400, "invalidValue"))?;
    if value.len() > 4096 || !value.contains('@') {
        return Err(ScimError::new(400, "invalidValue"));
    }
    Ok(value)
}
pub(crate) fn email(resource: &Value) -> Result<String> {
    let value = raw_email(resource)?;
    if !is_valid_email(value) {
        return Err(ScimError::new(400, "invalidValue"));
    }
    Ok(clean_name(value))
}
/// Entra's work address selector contains its own equality expression.
pub(crate) const WORK_EMAIL: &str = r#"emails[type eq "work"].value"#;

pub(crate) fn eq_filter(filter: &str) -> Option<(&str, &str)> {
    let (field, value) = filter
        .rsplit_once(" eq \"")
        .filter(|(field, _)| field.eq_ignore_ascii_case(WORK_EMAIL))
        .or_else(|| filter.split_once(" eq \""))?;
    Some((field, value.strip_suffix('"')?))
}

pub(crate) fn filter_emails(resources: &mut Vec<Value>, expected: &str, work: bool) {
    let expected = clean_name(expected);
    let matches = |entry: &Value| {
        (!work
            || entry["type"]
                .as_str()
                .is_some_and(|t| t.eq_ignore_ascii_case("work")))
            && entry["value"]
                .as_str()
                .is_some_and(|s| equals_cleaned(s, &expected))
    };
    resources.retain(|v| {
        v["emails"]
            .as_array()
            .is_some_and(|emails| emails.iter().any(matches))
    });
}

/// Keeps the resources whose `field` is `value`: as it is or, if none has that, as the
/// text of a JSON string (RFC 7644, 3.4.2.2). This order keeps what a client that does
/// not escape `"` and `\` finds today.
pub(crate) fn filter_field(resources: &mut Vec<Value>, field: &str, value: &str) {
    let has = |v: &Value, expected: &str| {
        v[field]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case(expected))
    };
    let decoded = if value.contains('\\') && !resources.iter().any(|v| has(v, value)) {
        serde_json::from_str::<String>(&format!("\"{value}\"")).ok()
    } else {
        None
    };
    let expected = decoded.as_deref().unwrap_or(value);
    resources.retain(|v| has(v, expected));
}

fn canonical_field(value: &str) -> Option<&'static str> {
    [
        "userName",
        "active",
        "emails",
        "displayName",
        "externalId",
        "name",
        "members",
        IDENTITY_EXTENSION,
    ]
    .into_iter()
    .find(|v| v.eq_ignore_ascii_case(value))
}
// RFC 7644 section 3.10 permits a resource's own core schema prefix.
// Never interpret an extension URI as a field of the core schema.
fn patch_path(path: &str, users: bool) -> Result<&str> {
    if path.len() > 4096 {
        return Err(ScimError::new(400, "invalidPath"));
    }
    let schema = if users { USER_SCHEMA } else { GROUP_SCHEMA };
    if let Some((prefix, rest)) = path.split_at_checked(schema.len())
        && prefix.eq_ignore_ascii_case(schema)
        && let Some(field) = rest.strip_prefix(':')
        && !field.split('[').next().unwrap_or_default().contains(':')
    {
        return Ok(field);
    }
    Ok(path)
}

// RFC 7643 complex attributes have only simple subattributes. Check their
// names even when the writer discards the whole attribute.
fn known_subattributes(item: &Value, known: impl Fn(&str) -> bool) -> bool {
    let entries = item
        .as_array()
        .map_or(std::slice::from_ref(item), Vec::as_slice);
    entries.iter().all(|entry| match entry {
        Value::Object(fields) => fields.iter().all(|(name, value)| {
            known(&name.to_ascii_lowercase()) && !value.is_object() && !value.is_array()
        }),
        Value::Array(_) => false,
        _ => true,
    })
}

// Parse the part after '[' once, before scanning any entries. Let the JSON
// decoder consume each string so escaped quotes, ']' and " and " stay data.
fn value_path(mut input: &str, mut accept: impl FnMut(&str, Value) -> bool) -> Option<&str> {
    loop {
        let (key, rest) = input.split_once(' ')?;
        let (op, rest) = rest.split_once(' ')?;
        if !op.eq_ignore_ascii_case("eq") {
            return None;
        }
        let key = key.to_ascii_lowercase();
        let (literal, tail) = if rest.starts_with('"') {
            let mut strings = serde_json::Deserializer::from_str(rest).into_iter::<String>();
            (strings.next()?.ok()?, &rest[strings.byte_offset()..])
        } else if key == "primary" {
            let (literal, tail) = rest.split_at(rest.find([' ', ']'])?);
            (literal.to_owned(), tail)
        } else {
            return None;
        };
        let mut expected = Value::String(literal);
        if key == "primary" {
            // Entra also sends the quoted boolean "True".
            expected = active(&expected).ok()?;
        }
        if !accept(&key, expected) {
            return None;
        }
        if let Some(suffix) = tail.strip_prefix(']') {
            return Some(suffix);
        }
        let (join, next) = tail.strip_prefix(' ')?.split_once(' ')?;
        if !join.eq_ignore_ascii_case("and") {
            return None;
        }
        input = next;
    }
}

// RFC 7643 sections 4.1 and 4.3. Discard these before building a resource
// or a replay fingerprint. Unknown attributes must still fail the whole request.
fn ignored_user_attribute(path: &str, item: &Value) -> bool {
    const ENTERPRISE: &str = "urn:ietf:params:scim:schemas:extension:enterprise:2.0:user";
    let enterprise_field = |field: &str, value: &Value| match field {
        "manager" => {
            known_subattributes(value, |key| matches!(key, "value" | "$ref" | "displayname"))
        }
        "employeenumber"
        | "costcenter"
        | "organization"
        | "division"
        | "department"
        | "manager.value"
        | "manager.$ref"
        | "manager.displayname" => !value.is_object() && !value.is_array(),
        _ => false,
    };
    if path.eq_ignore_ascii_case(ENTERPRISE) {
        return item.is_null()
            || item.as_object().is_some_and(|fields| {
                fields
                    .iter()
                    .all(|(key, value)| enterprise_field(&key.to_ascii_lowercase(), value))
            });
    }
    if let Some((prefix, tail)) = path.split_at_checked(ENTERPRISE.len())
        && prefix.eq_ignore_ascii_case(ENTERPRISE)
        && let Some(sub) = tail.strip_prefix(':')
    {
        return enterprise_field(&sub.to_ascii_lowercase(), item);
    }
    let (field, suffix) = path.split_at(path.find(['[', '.']).unwrap_or(path.len()));
    let field = field.to_ascii_lowercase();
    match field.as_str() {
        "nickname" | "profileurl" | "title" | "usertype" | "preferredlanguage" | "locale"
        | "timezone" | "password" => suffix.is_empty(),
        "phonenumbers" | "ims" | "photos" | "addresses" | "groups" | "entitlements" | "roles"
        | "x509certificates" => {
            let known = |key: &str| {
                matches!(key, "type" | "primary" | "display" | "$ref" | "value")
                    || field == "addresses"
                        && matches!(
                            key,
                            "formatted"
                                | "streetaddress"
                                | "locality"
                                | "region"
                                | "postalcode"
                                | "country"
                        )
            };
            let suffix = if let Some(filter) = suffix.strip_prefix('[') {
                let Some(tail) = value_path(filter, |key, _| known(key)) else {
                    return false;
                };
                tail
            } else {
                suffix
            };
            if suffix.is_empty() {
                known_subattributes(item, known)
            } else {
                suffix
                    .strip_prefix('.')
                    .is_some_and(|key| known(&key.to_ascii_lowercase()))
            }
        }
        _ => false,
    }
}

fn active(item: &Value) -> Result<Value> {
    match item {
        Value::Bool(_) => Ok(item.clone()),
        Value::String(s) if s.eq_ignore_ascii_case("true") => Ok(Value::Bool(true)),
        Value::String(s) if s.eq_ignore_ascii_case("false") => Ok(Value::Bool(false)),
        _ => Err(ScimError::new(400, "invalidValue")),
    }
}

fn validate_with(resource: &Value, users: bool, strict_email: bool) -> Result<()> {
    const LIMIT: usize = 1024 * 1024;
    if !resource.is_object() {
        return Err(ScimError::new(400, "invalidSyntax"));
    }
    if users {
        let _ = text(resource, "userName")?;
        if strict_email {
            let _ = email(resource)?;
        } else {
            let _ = raw_email(resource)?;
        }
        if !resource["active"].is_boolean() {
            return Err(ScimError::new(400, "invalidValue"));
        }
        if let Some(emails) = resource.get("emails") {
            let emails = emails
                .as_array()
                .filter(|v| v.len() <= 64)
                .ok_or(ScimError::new(400, "invalidValue"))?;
            if emails.iter().any(|v| text(v, "value").is_err())
                || emails
                    .iter()
                    .filter(|v| v["primary"].as_bool() == Some(true))
                    .count()
                    > 1
            {
                return Err(ScimError::new(400, "invalidValue"));
            }
        }
        if let Some(extension) = resource.get(IDENTITY_EXTENSION) {
            let subjects = extension["subjects"]
                .as_array()
                .filter(|s| s.len() <= 64)
                .ok_or(ScimError::new(400, "invalidValue"))?;
            for subject in subjects {
                let _ = text(subject, "issuer")?;
                let _ = text(subject, "subject")?;
            }
        }
    } else {
        let _ = text(resource, "displayName")?;
        if let Some(members) = resource.get("members") {
            let members = members
                .as_array()
                .filter(|s| s.len() <= 100_000)
                .ok_or(ScimError::new(400, "invalidValue"))?;
            for member in members {
                let _ = text(member, "value")?;
                if member
                    .get("type")
                    .is_some_and(|v| !matches!(v.as_str(), Some("User" | "Group")))
                {
                    return Err(ScimError::new(400, "invalidValue"));
                }
            }
        }
    }
    let size = fyrr_core::limits::try_json_len(resource)
        .map_err(|_| ScimError::new(400, "invalidSyntax"))?;
    if size > LIMIT {
        // Normalization checks the resource before we add the revision.
        // On reload discount only that exact member, including its comma.
        let meta = &resource["meta"];
        let overhead = if meta.as_object().is_some_and(|fields| fields.len() == 1)
            && meta["version"].is_u64()
        {
            br#","meta":"#.len()
                + fyrr_core::limits::json_len(meta, fyrr_core::limits::Json::Compact)
        } else {
            0
        };
        if size > LIMIT + overhead {
            return Err(ScimError::new(413, "tooLarge"));
        }
    }
    Ok(())
}
fn normalize(body: &Value, users: bool, id: &str) -> Result<Value> {
    normalize_with(body, users, id, true)
}
fn normalize_with(body: &Value, users: bool, id: &str, strict_email: bool) -> Result<Value> {
    let object = body
        .as_object()
        .ok_or(ScimError::new(400, "invalidSyntax"))?;
    if !body["schemas"].as_array().is_some_and(|v| {
        v.iter()
            .any(|s| s.as_str() == Some(if users { USER_SCHEMA } else { GROUP_SCHEMA }))
    }) {
        return Err(ScimError::new(400, "invalidValue"));
    }
    let mut value = json!({"id":id,"schemas":[if users{USER_SCHEMA}else{GROUP_SCHEMA}]});
    if users {
        value["active"] = json!(true);
    }
    for (key, item) in object {
        if matches!(key.as_str(), "schemas" | "id" | "meta") {
            continue;
        }
        let Some(field) = canonical_field(key) else {
            if users && ignored_user_attribute(key, item) {
                continue;
            }
            return Err(ScimError::new(400, "invalidValue"));
        };
        if users && field == "members"
            || !users && !matches!(field, "members" | "displayName" | "externalId")
        {
            return Err(ScimError::new(400, "invalidValue"));
        }
        value[field] = if field == "active" {
            active(item)?
        } else {
            item.clone()
        };
    }
    if value.get(IDENTITY_EXTENSION).is_some() {
        value["schemas"]
            .as_array_mut()
            .unwrap_or_else(|| unreachable!("normalize installs the schemas array"))
            .push(json!(IDENTITY_EXTENSION));
    }
    validate_with(&value, users, strict_email)?;
    Ok(canonical_json(&value))
}
// Object order is not part of SCIM semantics, including retry fingerprints and ETags.
fn canonical_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), canonical_json(v)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(canonical_json).collect()),
        other => other.clone(),
    }
}
fn etag(resource: &Value) -> String {
    format!(
        "W/\"{}\"",
        &fyrr_reader::embedding::digest(
            &serde_json::to_vec(resource).unwrap_or_else(|_| unreachable!("JSON values serialize"))
        )[7..]
    )
}
pub(crate) fn response(resource: &Value, users: bool) -> Value {
    let mut value = resource.clone();
    value["meta"] = json!({"resourceType":if users{"User"}else{"Group"},"version":etag(resource),"location":format!("/scim/v2/{}/{}",if users{"Users"}else{"Groups"},resource["id"].as_str().unwrap_or_default())});
    value
}

// Plain array additions use ValueKey directly. After a filter, a subsequent
// add must not re-hash a large shared value for every matching entry.
#[derive(Clone, PartialEq, Eq)]
struct PatchValue {
    value: Value,
    hash: u64,
}

impl PatchValue {
    fn shared(value: Value) -> Rc<Self> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        hash_json_value(&value, &mut hasher);
        Rc::new(Self {
            value,
            hash: hasher.finish(),
        })
    }
}

impl Hash for PatchValue {
    fn hash<H: StdHasher>(&self, state: &mut H) {
        self.hash.hash(state);
    }
}

// A filter can apply one replacement to every member or email. Keep the four
// fields filters can edit separate from the rest of the entry, so neither a
// field edit nor a whole-entry replacement copies the payload per match.
const EDITABLE: [&str; 4] = ["value", "type", "primary", "display"];

#[derive(Clone, PartialEq, Eq, Hash)]
struct PatchEntry {
    rest: Rc<PatchValue>,
    fields: [Option<Rc<PatchValue>>; EDITABLE.len()],
}

impl PatchEntry {
    fn new(mut item: Value) -> Self {
        let fields = EDITABLE.map(|key| item.as_object_mut()?.remove(key).map(PatchValue::shared));
        Self {
            rest: PatchValue::shared(item),
            fields,
        }
    }

    fn finish(self, remaining: &mut usize) -> Result<Value> {
        // Count before copying any shared payload. Punctuation and keys are
        // included by the normal size check on the complete resource.
        for value in std::iter::once(&self.rest).chain(self.fields.iter().flatten()) {
            let bytes = fyrr_core::limits::try_json_len(&value.value)
                .map_err(|_| ScimError::new(400, "invalidSyntax"))?;
            *remaining = remaining
                .checked_sub(bytes)
                .ok_or(ScimError::new(413, "tooLarge"))?;
        }
        let mut item = Rc::unwrap_or_clone(self.rest).value;
        for (key, field) in EDITABLE.into_iter().zip(self.fields) {
            if let Some(value) = field {
                item[key] = Rc::unwrap_or_clone(value).value;
            }
        }
        Ok(item)
    }
}

#[derive(Default)]
struct PatchArrays(BTreeMap<&'static str, Vec<PatchEntry>>);

impl PatchArrays {
    // Once filtered, this array is held here until it is replaced or removed.
    // Other fields and ordinary unfiltered patches keep using the JSON directly.
    fn apply(
        &mut self,
        resource: &mut Value,
        path: &str,
        op: &str,
        item: &Value,
        users: bool,
    ) -> Result<()> {
        if let Some((field, sub)) = path.split_once('.')
            && field.eq_ignore_ascii_case("name")
        {
            let sub = [
                "formatted",
                "familyName",
                "givenName",
                "middleName",
                "honorificPrefix",
                "honorificSuffix",
            ]
            .into_iter()
            .find(|f| f.eq_ignore_ascii_case(sub))
            .ok_or(ScimError::new(400, "invalidPath"))?;
            if resource.get("name").is_none() && op != "remove" {
                resource["name"] = json!({});
            }
            if !resource["name"].is_object() {
                return Err(ScimError::new(400, "noTarget"));
            }
            return apply(&mut resource["name"], sub, op, item);
        }
        let Some(field) = canonical_field(path) else {
            if users && ignored_user_attribute(path, item) {
                return Ok(());
            }
            return Err(ScimError::new(400, "invalidPath"));
        };
        if users && field == "active" && op == "remove" {
            return Err(ScimError::new(400, "invalidValue"));
        }
        if field == "active" && op != "remove" {
            resource[field] = active(item)?;
            return Ok(());
        }
        let list = if users { "emails" } else { "members" };
        if op == "add" {
            if let Some(entries) = self.0.get_mut(field) {
                let additions = item.as_array().ok_or(ScimError::new(400, "invalidValue"))?;
                let mut seen: HashSet<_> = entries.iter().cloned().collect();
                for entry in additions.iter().cloned().map(PatchEntry::new) {
                    if seen.insert(entry.clone()) {
                        entries.push(entry);
                    }
                }
                return Ok(());
            }
        } else if op == "remove" && field == list && !item.is_null() {
            return self.remove_named(resource, field, item);
        } else {
            self.0.remove(field);
        }
        apply(resource, field, op, item)
    }

    // Some providers name the entries to remove in the `value` of the operation, not in a filter.
    // The entries' own `value` decides, their other keys do not. Members compare as in a filter.
    // Emails compare as the directory compares them, or a removal could leave the access of an
    // address it names. No name at all is refused: the provider may mean the whole list.
    fn remove_named(&mut self, resource: &mut Value, field: &str, item: &Value) -> Result<()> {
        let invalid = || ScimError::new(400, "invalidValue");
        let compared: fn(&str) -> String = match field {
            "emails" => clean_name,
            _ => str::to_ascii_lowercase,
        };
        let names = item.as_array().filter(|names| !names.is_empty());
        let named = names.ok_or_else(invalid)?.iter();
        let named = named.map(|entry| Ok(compared(text(entry, "value")?)));
        let named = named.collect::<Result<HashSet<_>>>()?;
        let kept = |value: &Value| !value.as_str().is_some_and(|v| named.contains(&compared(v)));
        if let Some(entries) = self.0.get_mut(field) {
            // A filter can give many entries one large value: decide once for each allocation.
            // None is made while the entries are filtered, so no address stands for two values.
            let mut decided = HashMap::new();
            entries.retain(|entry| match &entry.fields[0] {
                Some(value) => *decided
                    .entry(Rc::as_ptr(value))
                    .or_insert_with(|| kept(&value.value)),
                None => true,
            });
        } else if let Some(entries) = resource.get_mut(field) {
            let entries = entries.as_array_mut().ok_or_else(invalid)?;
            entries.retain(|entry| kept(&entry["value"]));
        }
        Ok(())
    }
}

fn patch(resource: &Value, body: &Value, users: bool) -> Result<Value> {
    if !body["schemas"]
        .as_array()
        .is_some_and(|s| s.iter().any(|v| v.as_str() == Some(PATCH_SCHEMA)))
    {
        return Err(ScimError::new(400, "invalidSyntax"));
    }
    let ops = body["Operations"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 100)
        .ok_or(ScimError::new(400, "invalidSyntax"))?;
    let mut value = resource.clone();
    let mut arrays = PatchArrays::default();
    for operation in ops {
        let op = text(operation, "op")?.to_lowercase();
        if !matches!(op.as_str(), "add" | "replace" | "remove") {
            return Err(ScimError::new(400, "invalidSyntax"));
        }
        let path = match operation.get("path") {
            None => None,
            Some(Value::String(path)) => Some(path.as_str()),
            Some(_) => return Err(ScimError::new(400, "invalidPath")),
        };
        let Some(path) = path else {
            if op == "remove" {
                return Err(ScimError::new(400, "noTarget"));
            }
            let fields = operation["value"]
                .as_object()
                .ok_or(ScimError::new(400, "invalidValue"))?;
            for (field, item) in fields {
                let field = patch_path(field, users)?;
                if field.eq_ignore_ascii_case("id") && item == &resource["id"] {
                    continue;
                }
                arrays.apply(&mut value, field, &op, item, users)?;
            }
            continue;
        };
        let path = patch_path(path, users)?;
        if path.eq_ignore_ascii_case(IDENTITY_EXTENSION_SUBJECTS) {
            if op == "remove" {
                apply(&mut value, IDENTITY_EXTENSION, "remove", &Value::Null)?;
            } else {
                if value.get(IDENTITY_EXTENSION).is_none() {
                    value[IDENTITY_EXTENSION] = json!({});
                }
                if !value[IDENTITY_EXTENSION].is_object() {
                    return Err(ScimError::new(400, "invalidValue"));
                }
                apply(
                    &mut value[IDENTITY_EXTENSION],
                    "subjects",
                    &op,
                    &operation["value"],
                )?;
            }
        } else if let Some((field, tail)) = path.split_once('[')
            && let Some(field @ ("members" | "emails")) = canonical_field(field)
        {
            let mut filters = Vec::new();
            let suffix = value_path(tail, |key, expected| {
                // Keep group membership changes limited to the existing selectors.
                if field == "members" && (!filters.is_empty() || !matches!(key, "value" | "type")) {
                    return false;
                }
                let Some(index) = EDITABLE.iter().position(|name| *name == key) else {
                    return false;
                };
                filters.push((index, expected));
                true
            })
            .ok_or(ScimError::new(400, "invalidFilter"))?;
            let sub = if suffix.is_empty() {
                None
            } else {
                Some(
                    suffix
                        .strip_prefix('.')
                        .and_then(|name| {
                            EDITABLE
                                .iter()
                                .position(|key| key.eq_ignore_ascii_case(name))
                        })
                        .ok_or(ScimError::new(400, "invalidPath"))?,
                )
            };
            let array = value[field]
                .as_array_mut()
                .ok_or(ScimError::new(400, "noTarget"))?;
            let entries = arrays.0.entry(field).or_insert_with(|| {
                std::mem::take(array)
                    .into_iter()
                    .map(PatchEntry::new)
                    .collect()
            });
            let mut matched = false;
            let mut missing = false;
            let item = &operation["value"];
            let remove = op == "remove";
            let replacement = (!remove && sub.is_none()).then(|| PatchEntry::new(item.clone()));
            let field_value = (!remove && sub.is_some()).then(|| PatchValue::shared(item.clone()));
            entries.retain_mut(|entry| {
                if !filters.iter().all(|(index, expected)| {
                    entry.fields[*index].as_ref().is_some_and(|field| {
                        match (&field.value, expected) {
                            (Value::String(actual), Value::String(want)) => {
                                actual.eq_ignore_ascii_case(want)
                            }
                            (actual, want) => actual == want,
                        }
                    })
                }) {
                    return true;
                }
                matched = true;
                if let Some(i) = sub {
                    missing |= remove && entry.fields[i].is_none();
                    entry.fields[i].clone_from(&field_value);
                } else if let Some(replacement) = &replacement {
                    *entry = replacement.clone();
                } else {
                    return false;
                }
                true
            });
            if !matched || missing {
                return Err(ScimError::new(400, "noTarget"));
            }
            if sub.is_some() && !remove && item.is_null() {
                return Err(ScimError::new(400, "invalidValue"));
            }
        } else {
            arrays.apply(&mut value, path, &op, &operation["value"], users)?;
        }
    }
    let mut remaining = 1024 * 1024;
    for (field, entries) in arrays.0 {
        value[field] = Value::Array(
            entries
                .into_iter()
                .map(|entry| entry.finish(&mut remaining))
                .collect::<Result<_>>()?,
        );
    }
    // Revalidate the complete result once: a later failure discards every preceding operation.
    // Stored legacy emails stay patchable on unrelated fields; incoming email edits are
    // strictly checked by the caller.
    normalize_with(&value, users, text(resource, "id")?, false)
}
/// Hashable reference to a [`serde_json::Value`] whose equality and hash match
/// `serde_json::Value::eq` even with `preserve_order` enabled (order-independent
/// object comparison and hashing without allocating or sorting keys).
#[derive(Clone, Copy)]
struct ValueKey<'a>(&'a Value);

impl PartialEq for ValueKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for ValueKey<'_> {}
impl Hash for ValueKey<'_> {
    fn hash<H: StdHasher>(&self, state: &mut H) {
        hash_json_value(self.0, state);
    }
}

fn hash_json_value<H: StdHasher>(value: &Value, state: &mut H) {
    std::mem::discriminant(value).hash(state);
    match value {
        Value::Null => {}
        Value::Bool(b) => b.hash(state),
        Value::Number(n) => n.hash(state),
        Value::String(s) => s.hash(state),
        Value::Array(items) => {
            items.len().hash(state);
            for item in items {
                hash_json_value(item, state);
            }
        }
        Value::Object(map) => {
            map.len().hash(state);
            let mut combined = 0u64;
            for (k, v) in map {
                let mut entry = std::collections::hash_map::DefaultHasher::new();
                k.hash(&mut entry);
                hash_json_value(v, &mut entry);
                combined = combined.wrapping_add(entry.finish());
            }
            combined.hash(state);
        }
    }
}

fn apply(resource: &mut Value, field: &str, op: &str, item: &Value) -> Result<()> {
    if op == "remove" {
        if resource
            .as_object_mut()
            .unwrap_or_else(|| unreachable!("validated SCIM resource object"))
            .remove(field)
            .is_none()
        {
            return Err(ScimError::new(400, "noTarget"));
        }
    } else if op == "add" && field == IDENTITY_EXTENSION {
        let incoming = item
            .as_object()
            .ok_or(ScimError::new(400, "invalidValue"))?;
        if incoming.len() != 1 || !incoming.contains_key("subjects") {
            return Err(ScimError::new(400, "invalidValue"));
        }
        let target = resource
            .as_object_mut()
            .unwrap_or_else(|| unreachable!("validated SCIM resource object"))
            .entry(IDENTITY_EXTENSION)
            .or_insert_with(|| json!({}));
        if !target.is_object() {
            return Err(ScimError::new(400, "invalidValue"));
        }
        apply(target, "subjects", "add", &incoming["subjects"])?;
    } else if op == "add" && matches!(field, "members" | "emails" | "subjects") {
        let additions = item.as_array().ok_or(ScimError::new(400, "invalidValue"))?;
        let existing = resource
            .as_object_mut()
            .unwrap_or_else(|| unreachable!("validated SCIM resource object"))
            .entry(field)
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .ok_or(ScimError::new(400, "invalidValue"))?;
        if additions.len() <= 1 {
            for value in additions {
                if !existing.contains(value) {
                    existing.push(value.clone());
                }
            }
        } else {
            let mut seen: HashSet<ValueKey<'_>> =
                HashSet::with_capacity(existing.len().saturating_add(additions.len()));
            for value in existing.iter() {
                seen.insert(ValueKey(value));
            }
            let mut to_add = Vec::new();
            for value in additions {
                if seen.insert(ValueKey(value)) {
                    to_add.push(value.clone());
                }
            }
            existing.extend(to_add);
        }
    } else {
        if item.is_null() {
            return Err(ScimError::new(400, "invalidValue"));
        }
        resource[field] = item.clone();
    }
    Ok(())
}
impl ScimState {
    pub(crate) async fn load(
        config: &Config,
        snapshot: Option<&DirectorySnapshot>,
    ) -> Result<Self> {
        let Some(pointer) = snapshot.and_then(|s| s.state.as_ref()) else {
            return Ok(Self::default());
        };
        let (store, root) = namespace_store(config)?;
        let state: Self = crate::secrets::read_json(
            config,
            store.as_ref(),
            &fyrr_storage::object_path(&root, &pointer.object),
            crate::secrets::DIRECTORY_READ_MAX,
        )
        .await?;
        Self::checked(state, &pointer.digest)
    }
    /// `state` as read, checked: its digest, `digest`, is of the JSON it
    /// parses to, and each resource is valid.
    fn checked(mut state: Self, digest: &str) -> Result<Self> {
        if fyrr_reader::embedding::digest(
            &serde_json::to_vec(&state)
                .map_err(|_| ScimError::new(503, "temporarilyUnavailable"))?,
        ) != digest
        {
            return Err(ScimError::new(503, "temporarilyUnavailable"));
        }
        // A user's deletion by an earlier release stored `"members": null`
        // in each group without members: such a group is read without them,
        // and the next change stores it so.
        for group in state.groups.values_mut().filter_map(Value::as_object_mut) {
            if group.get("members").is_some_and(Value::is_null) {
                group.remove("members");
            }
        }
        for value in state.users.values() {
            validate_with(value, true, false)?;
        }
        for value in state.groups.values() {
            validate_with(value, false, false)?;
        }
        Ok(state)
    }
    fn snapshot(&self, config: &Config) -> Result<DirectorySnapshot> {
        let mut snapshot = crate::directory_pull::base(config, "scim");
        let hasher = Hasher::new(config);
        let oidc = config.identity.oidc.as_ref();
        snapshot.users.reserve(self.users.len());
        for (id, user) in &self.users {
            let raw = raw_email(user)?;
            let valid_email = is_valid_email(raw);
            let email = clean_name(raw);
            let corporate = valid_email && crate::directory_pull::corporate(config, &email);
            let principal = if corporate {
                email
            } else {
                format!("scim-unmapped:{id}")
            };
            let key = hasher.principal("key", &principal)?;
            let aliases = user["emails"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v["value"].as_str())
                .filter(|e| corporate && is_valid_email(e))
                .filter_map(|e| {
                    if e == raw {
                        return Some(Ok(key.clone()));
                    }
                    let cleaned = clean_name(e);
                    crate::directory_pull::corporate(config, &cleaned)
                        .then(|| hasher.principal("key", &cleaned))
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let mut subjects = Vec::new();
            let explicit = user[IDENTITY_EXTENSION]["subjects"].as_array();
            if explicit.is_none_or(Vec::is_empty)
                && let Some(oidc) = oidc.filter(|o| o.bind_external_id)
                && let Some(id) = user["externalId"].as_str()
                && let Some(subject) = oidc.profile.and_then(|p| p.subject(&oidc.issuer, id))
                && !text(user, "userName")?.trim().eq_ignore_ascii_case(id)
            {
                subjects.push(hasher.principal("key", &subject)?);
            }
            for s in explicit.into_iter().flatten() {
                let issuer = text(s, "issuer")?;
                let subject = text(s, "subject")?;
                // Stored subjects from a prior issuer are omitted so an issuer
                // change grants nothing from them without bricking mutations.
                if Some(issuer) != config.identity.directory.issuer.as_deref() {
                    continue;
                }
                if let Some(profile) = oidc.and_then(|o| o.profile) {
                    if let Some(subject) = profile.subject(issuer, subject) {
                        subjects.push(hasher.principal("key", &subject)?);
                    }
                } else {
                    subjects.push(crate::directory::subject_key_with(
                        &hasher, issuer, subject,
                    )?);
                }
            }
            snapshot.users.push(DirectoryUser {
                key,
                token: hasher.principal("tok", &format!("usr:{principal}"))?,
                active: user["active"].as_bool() == Some(true) && corporate,
                aliases,
                subjects,
            });
        }
        // Users were pushed in ID order. Borrow both sides of the lookup
        // for the lifetime of the group pass.
        let keys: std::collections::HashMap<_, _> = self
            .users
            .keys()
            .zip(&snapshot.users)
            .map(|(id, user)| (id.as_str(), &user.key))
            .collect();
        // Each group's token, hashed where it is first needed: as a member
        // of another group or as the group's own.
        let mut tokens: BTreeMap<String, String> = BTreeMap::new();
        let mut token = |id: &str| -> Result<String> {
            if let Some(token) = tokens.get(id) {
                return Ok(token.clone());
            }
            let token = hasher.principal("tok", &format!("grp:scim:{id}"))?;
            tokens.insert(id.to_owned(), token.clone());
            Ok(token)
        };
        for (id, group) in &self.groups {
            let entries = group["members"].as_array().map_or(&[][..], Vec::as_slice);
            let mut members = Vec::with_capacity(entries.len());
            for member in entries {
                let reference = text(member, "value")?;
                if let Some(&key) = keys.get(reference) {
                    if member["type"].as_str() == Some("Group") {
                        return Err(ScimError::new(400, "invalidValue"));
                    }
                    members.push(key.clone());
                } else if self.groups.contains_key(reference) {
                    if member["type"].as_str() == Some("User") {
                        return Err(ScimError::new(400, "invalidValue"));
                    }
                    members.push(token(reference)?);
                } else {
                    return Err(ScimError::new(400, "invalidValue"));
                }
            }
            snapshot.groups.push(DirectoryGroup {
                token: token(id)?,
                members,
            });
        }
        snapshot
            .validate()
            .map_err(|_| classify_snapshot_error(&snapshot))?;
        Ok(snapshot)
    }
}
fn classify_snapshot_error(snapshot: &DirectorySnapshot) -> ScimError {
    let total_members = snapshot
        .groups
        .iter()
        .map(|g| g.members.len())
        .fold(0usize, usize::saturating_add);
    let total_identifiers = snapshot
        .users
        .iter()
        .map(|u| u.aliases.len().saturating_add(u.subjects.len()))
        .fold(0usize, usize::saturating_add);
    if snapshot.users.len() > MAX_DIRECTORY_ENTRIES
        || snapshot.groups.len() > MAX_DIRECTORY_ENTRIES
        || snapshot.links.len() > MAX_DIRECTORY_ENTRIES
        || total_members > MAX_DIRECTORY_EDGES
        || total_identifiers > MAX_DIRECTORY_EDGES
        || snapshot
            .groups
            .iter()
            .any(|g| g.members.len() > MAX_DIRECTORY_ENTRIES)
        || snapshot.users.iter().any(|u| {
            u.aliases.len() > MAX_USER_IDENTIFIERS || u.subjects.len() > MAX_USER_IDENTIFIERS
        })
    {
        return ScimError::new(413, "tooLarge");
    }
    let mut keys = BTreeSet::new();
    let mut tokens = BTreeSet::new();
    for u in &snapshot.users {
        if !keys.insert(u.key.as_str()) || !tokens.insert(u.token.as_str()) {
            return ScimError::new(409, "uniqueness");
        }
    }
    for g in &snapshot.groups {
        if !tokens.insert(g.token.as_str()) {
            return ScimError::new(409, "uniqueness");
        }
    }
    ScimError::new(400, "invalidValue")
}
/// A single resource mutation, including its optimistic concurrency precondition.
pub(crate) struct Mutation {
    pub users: bool,
    pub method: String,
    pub id: Option<String>,
    pub version: Option<String>,
    pub idempotency: Option<String>,
    pub body: Value,
}
impl std::fmt::Debug for Mutation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Mutation(<redacted>)")
    }
}
/// How long a SCIM change may take to acquire the lease, read and write what
/// it publishes, all but the head write. That write is not under it: once
/// sent it is awaited, as a directory pull's is, since storage may take it
/// after the response is lost.
const DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);
/// A change whose head write was sent and failed, while the release of the
/// lease could not tell whether storage took it: it may be published or not.
const OUTCOME_UNKNOWN: ScimError = ScimError {
    status: 500,
    kind: "outcomeUnknown",
    code: Some("outcome_unknown"),
    cause: None,
    retryable: false,
};
/// What a mutation publishes, read and written within [`DEADLINE`].
enum Built {
    /// Nothing changes: the answer.
    Unchanged(Value),
    Changed(Box<Change>),
}
/// A change, written but for its head.
struct Change {
    /// The head that publishes it; none when the snapshot is the published one.
    head: Option<ServingHead>,
    /// The identity of the head it was read from.
    before: fyrr_core::publication::GenerationPointer,
    value: Option<Value>,
}
pub(crate) async fn mutate(config: &Config, mut request: Mutation) -> Result<(u16, Value)> {
    let deadline = Instant::now() + DEADLINE;
    let held = crate::lease::Held::wait_unscanned(config, deadline).await?;
    let build = build(config, &mut request, held.lease());
    let built = match tokio::time::timeout_at(deadline, build).await {
        // Synchronous work can finish without yielding to the timer.
        Ok(result) if Instant::now() < deadline => result,
        _ => Err(ScimError::new(503, "temporarilyUnavailable")),
    };
    let Change {
        head,
        before,
        value,
    } = match built {
        Ok(Built::Changed(change)) => *change,
        Ok(Built::Unchanged(body)) => {
            held.release().await?;
            return Ok((200, body));
        }
        Err(error) => {
            let _ = held.release().await;
            return Err(error);
        }
    };
    // Nothing but the head write between the deadline and the publication:
    // the answer is built once its outcome is known.
    let written = match head {
        Some(head) => held.lease().publish(head).await,
        None => Ok(()),
    };
    match written {
        // Published: a release that fails after it changes nothing that was.
        Ok(()) => {
            let _ = held.release().await;
        }
        // The head write was sent, and its response may be lost after
        // storage took it: the release says. See [`after_lost_write`].
        Err(WriterError::HeadCasFailed) => {
            after_lost_write(held.release_head().await, &before)?;
        }
        Err(error) => {
            let _ = held.release().await;
            return Err(error.into());
        }
    }
    let status = match request.method.as_str() {
        "POST" => 201,
        "DELETE" => 204,
        _ => 200,
    };
    Ok((
        status,
        value.map_or(Value::Null, |v| response(&v, request.users)),
    ))
}
/// The outcome of a change read from the identity `before` whose head write
/// failed, from the head that the release of its lease wrote back. The release
/// reads the stored head while it names this lease and writes it back under
/// the version it read (on S3 a PUT with `If-Match`). That head is final: the
/// change's own write carried `If-Match` on the version before it, so once
/// the release changed that version, the write can no longer land. A head
/// with another identity than `before` published the change; one with
/// `before` did not, and the change answers `503`, which a provider retries.
/// A release that failed, the head gone or naming another lease, says
/// neither: `500`.
fn after_lost_write(
    released: crate::Result<Option<ServingHead>>,
    before: &fyrr_core::publication::GenerationPointer,
) -> Result<()> {
    match released {
        Ok(Some(head)) if head.identity != *before => Ok(()),
        Ok(Some(_)) => Err(WriterError::HeadCasFailed.into()),
        Ok(None) | Err(_) => Err(OUTCOME_UNKNOWN),
    }
}
/// What `request` publishes, read under `lease`.
async fn build(
    config: &Config,
    request: &mut Mutation,
    lease: &crate::lease::LeaseGuard,
) -> Result<Built> {
    let head = lease.head().await?;
    let revision = head
        .identity
        .generation
        .checked_add(1)
        .ok_or(ScimError::new(503, "temporarilyUnavailable"))?;
    // The identity and the snapshot are read once, here: the publication
    // takes them as read under this lease.
    let prior = crate::directory::Prior::read(config, &head).await?;
    let current = &prior.snapshot;
    if current.as_ref().is_some_and(|s| s.provider != "scim") {
        return Err(ScimError {
            code: Some(WriterError::DirectoryOfAnotherProvider.as_str()),
            ..ScimError::new(409, "invalidValue")
        });
    }
    let mut state = ScimState::load(config, current.as_ref()).await?;
    // Okta omits externalId on replacement. Carry the stored ID into
    // normalization so the size limit and replay comparison see it too.
    if request.users
        && request.method == "PUT"
        && config
            .identity
            .oidc
            .as_ref()
            .is_some_and(|o| o.bind_external_id)
        && let Some(old) = request.id.as_ref().and_then(|id| state.users.get(id))
        && let Some(id) = old.get("externalId")
        && let Some(body) = request.body.as_object_mut()
        && !body.keys().any(|k| k.eq_ignore_ascii_case("externalId"))
    {
        body.insert("externalId".into(), id.clone());
    }
    let value = match apply_mutation(
        &mut state,
        request,
        revision,
        config.identity.directory.issuer.as_deref(),
    )? {
        MutationResult::Unchanged(body) => return Ok(Built::Unchanged(body)),
        MutationResult::Changed(value) => value,
    };
    let mut snapshot = state.snapshot(config)?;
    // A timer or empty recovery confirmation can publish links before SCIM starts.
    if let Some(current) = current
        && (current.state.is_some() || config.identity.directory.links_file.is_none())
    {
        snapshot.links.clone_from(&current.links);
    } else {
        snapshot.links = crate::directory_pull::initial_links(config).await?;
    }
    let bytes = serde_json::to_vec(&state).map_err(|_| ScimError::new(400, "invalidSyntax"))?;
    drop(state);
    let digest = fyrr_reader::embedding::digest(&bytes);
    let epoch = lease.holder().epoch;
    let object = format!("directory/state-{epoch}-{}.json", &digest[7..]);
    snapshot.state = Some(DirectoryStatePointer {
        object: object.clone(),
        digest,
    });
    // A state or snapshot over its bound would fail every change after
    // it: this one is refused for good, before anything is sealed.
    if bytes.len() as u64 > config.identity.max_state_bytes.as_u64()
        || fyrr_core::limits::json_len(&snapshot, fyrr_core::limits::Json::Contract) as u64
            > config.identity.max_snapshot_bytes.as_u64()
    {
        return Err(ScimError::new(413, "tooLarge"));
    }
    // Prepare and expand memberships before writing the sealed state object so
    // a refused graph leaks no `directory/state-*.json`. `directory::prepare`
    // does not read `snapshot.state`, and `head.json` is published only after
    // `build` returns.
    let (_, published) =
        crate::directory::prepare(config, &snapshot, lease, Some(prior), None).await?;
    if published.is_some() {
        let (store, root) = namespace_store(config)?;
        // The bytes of the digest are the ones stored.
        crate::secrets::put_plaintext(
            config,
            store.as_ref(),
            &fyrr_storage::object_path(&root, &object),
            &bytes,
            config.identity.max_state_bytes.as_u64(),
        )
        .await?;
    }
    Ok(Built::Changed(Box::new(Change {
        head: published,
        before: head.identity,
        value,
    })))
}
/// The stored resources of one kind in ID order, as stored: a read formats
/// with `response` only the ones it returns.
pub(crate) async fn resources(config: &Config, users: bool) -> Result<Vec<Value>> {
    let state = published(config).await?;
    Ok(if users { state.users } else { state.groups }
        .into_values()
        .collect())
}
/// The stored resource of one kind with `id`, looked up by its key: a resource
/// is stored under its `id`.
pub(crate) async fn resource(config: &Config, users: bool, id: &str) -> Result<Option<Value>> {
    let state = published(config).await?;
    Ok(if users { state.users } else { state.groups }.remove(id))
}
/// The state the published head names.
async fn published(config: &Config) -> Result<ScimState> {
    let head = fyrr_storage::optional_head(config)
        .await?
        // Deleted: a retry finds none either.
        .ok_or(ScimError::new(503, "temporarilyUnavailable").lasting())?;
    let snapshot = crate::directory_pull::current(config, &head).await?;
    ScimState::load(config, snapshot.as_ref()).await
}

/// Discovery describes the supported SCIM attributes, including issuer-scoped bindings.
pub(crate) fn schemas() -> Vec<Value> {
    fn attribute(name: &str, kind: &str, multi: bool, required: bool, mutability: &str) -> Value {
        json!({"name":name,"type":kind,"multiValued":multi,"description":"Provisioned directory attribute","required":required,"caseExact":false,"mutability":mutability,"returned":"default","uniqueness":"none"})
    }
    let text = |name| attribute(name, "string", false, false, "readWrite");
    let mut emails = attribute("emails", "complex", true, false, "readWrite");
    emails["subAttributes"] = json!([
        text("value"),
        text("type"),
        text("display"),
        attribute("primary", "boolean", false, false, "readWrite")
    ]);
    let mut name = attribute("name", "complex", false, false, "readWrite");
    name["subAttributes"] = json!([
        text("formatted"),
        text("familyName"),
        text("givenName"),
        text("middleName"),
        text("honorificPrefix"),
        text("honorificSuffix")
    ]);
    let mut members = attribute("members", "complex", true, false, "readWrite");
    members["subAttributes"] = json!([
        attribute("value", "string", false, true, "immutable"),
        text("type"),
        text("display")
    ]);
    let mut subjects = attribute("subjects", "complex", true, false, "readWrite");
    subjects["subAttributes"] = json!([
        attribute("issuer", "string", false, true, "readWrite"),
        attribute("subject", "string", false, true, "readWrite")
    ]);
    vec![
        json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:Schema"],"id":USER_SCHEMA,"name":"User","description":"Canonical directory user","attributes":[attribute("userName","string",false,true,"readWrite"),attribute("active","boolean",false,false,"readWrite"),emails,name,text("displayName"),text("externalId")]}),
        json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:Schema"],"id":GROUP_SCHEMA,"name":"Group","description":"Nested directory group","attributes":[attribute("displayName","string",false,true,"readWrite"),members,text("externalId")]}),
        json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:Schema"],"id":IDENTITY_EXTENSION,"name":"Issuer subjects","description":"Trusted issuer and subject bindings","attributes":[subjects]}),
    ]
}

enum MutationResult {
    Unchanged(Value),
    Changed(Option<Value>),
}
fn user_subjects(resource: &Value) -> BTreeSet<(&str, &str)> {
    resource
        .get(IDENTITY_EXTENSION)
        .and_then(|e| e["subjects"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|s| Some((s["issuer"].as_str()?, s["subject"].as_str()?)))
        .collect()
}
fn validate_incoming_issuers(
    incoming: &Value,
    existing: Option<&Value>,
    expected_issuer: Option<&str>,
) -> Result<()> {
    let prior = existing.map_or_default(user_subjects);
    for (issuer, subject) in user_subjects(incoming) {
        if prior.contains(&(issuer, subject)) {
            continue;
        }
        if Some(issuer) != expected_issuer {
            return Err(ScimError::new(400, "invalidValue"));
        }
    }
    Ok(())
}
fn check_subject_array_issuers(subjects: &Value, expected_issuer: Option<&str>) -> Result<()> {
    let Some(items) = subjects.as_array() else {
        return Ok(());
    };
    for subject in items {
        if let Some(issuer) = subject.get("issuer").and_then(Value::as_str)
            && Some(issuer) != expected_issuer
        {
            return Err(ScimError::new(400, "invalidValue"));
        }
    }
    Ok(())
}
/// Rejects any subject explicitly supplied by a PATCH `add` or `replace`
/// operation whose `issuer` does not match `expected_issuer`, while letting
/// PATCH operations on unrelated fields (and `remove`) succeed on users that
/// still carry stored subjects from a prior issuer.
fn validate_patch_issuers(body: &Value, expected_issuer: Option<&str>) -> Result<()> {
    let Some(ops) = body["Operations"].as_array() else {
        return Ok(());
    };
    for operation in ops {
        let Some(op) = operation.get("op").and_then(Value::as_str) else {
            continue;
        };
        if !op.eq_ignore_ascii_case("add") && !op.eq_ignore_ascii_case("replace") {
            continue;
        }
        match operation.get("path").and_then(Value::as_str) {
            None => {
                if let Some(fields) = operation["value"].as_object() {
                    for (field, item) in fields {
                        if canonical_field(field) == Some(IDENTITY_EXTENSION) {
                            check_subject_array_issuers(&item["subjects"], expected_issuer)?;
                        }
                    }
                }
            }
            Some(path) if canonical_field(path) == Some(IDENTITY_EXTENSION) => {
                check_subject_array_issuers(&operation["value"]["subjects"], expected_issuer)?;
            }
            Some(path) if path.eq_ignore_ascii_case(IDENTITY_EXTENSION_SUBJECTS) => {
                check_subject_array_issuers(&operation["value"], expected_issuer)?;
            }
            Some(_) => {}
        }
    }
    Ok(())
}
fn replay_digest(users: bool, body: &Value, idempotency: &str) -> Result<String> {
    Ok(fyrr_reader::embedding::digest(
        &serde_json::to_vec(&(users, canonical_json(body), idempotency))
            .map_err(|_| ScimError::new(400, "invalidSyntax"))?,
    ))
}
fn prune_and_cap_replays(state: &mut ScimState, max: usize) {
    state.replays.retain(|_, resource| {
        state.users.contains_key(resource) || state.groups.contains_key(resource)
    });
    if state.replays.len() > max {
        let drop_count = state.replays.len() - max;
        let mut entries: Vec<(u64, String)> = state
            .replays
            .iter()
            .map(|(replay, resource)| {
                let version = state
                    .users
                    .get(resource)
                    .or_else(|| state.groups.get(resource))
                    .and_then(|v| v["meta"]["version"].as_u64())
                    .unwrap_or(0);
                (version, replay.clone())
            })
            .collect();
        entries.select_nth_unstable(drop_count - 1);
        for (_, replay) in entries.into_iter().take(drop_count) {
            state.replays.remove(&replay);
        }
    }
}
fn apply_mutation(
    state: &mut ScimState,
    request: &Mutation,
    revision: u64,
    expected_issuer: Option<&str>,
) -> Result<MutationResult> {
    let replay = if request.method == "POST" {
        let normalized = normalize(&request.body, request.users, "request")?;
        if request.users {
            validate_incoming_issuers(&normalized, None, expected_issuer)?;
        }
        if let Some(key) = &request.idempotency {
            let digest = replay_digest(request.users, &normalized, key)?;
            if let Some(id) = state.replays.get(&digest) {
                let resources = if request.users {
                    &state.users
                } else {
                    &state.groups
                };
                if let Some(existing) = resources.get(id)
                    && normalize_with(existing, request.users, "request", false)? == normalized
                {
                    return Ok(MutationResult::Unchanged(response(existing, request.users)));
                }
            }
            Some(digest)
        } else {
            if request.users {
                let target = clean_name(normalized["userName"].as_str().unwrap_or_default());
                if let Some((_, existing)) = state.users.iter().find(|(_, u)| {
                    equals_cleaned(u["userName"].as_str().unwrap_or_default(), &target)
                }) && normalize_with(existing, true, "request", false)? == normalized
                {
                    return Ok(MutationResult::Unchanged(response(existing, true)));
                }
            } else if let Some((_, existing)) = state.groups.iter().find(|(_, g)| {
                g["displayName"] == normalized["displayName"]
                    && normalize_with(g, false, "request", false).ok().as_ref() == Some(&normalized)
            }) {
                return Ok(MutationResult::Unchanged(response(existing, false)));
            }
            None
        }
    } else {
        None
    };
    if request.method == "POST" && state.users.len() + state.groups.len() >= MAX_DIRECTORY_ENTRIES {
        return Err(ScimError::new(413, "tooLarge"));
    }
    let resources = if request.users {
        &mut state.users
    } else {
        &mut state.groups
    };
    let id = if request.method == "POST" {
        let mut random = [0; 16];
        SystemRandom::new()
            .fill(&mut random)
            .map_err(|_| ScimError::new(503, "temporarilyUnavailable"))?;
        hex::encode(random)
    } else {
        request.id.clone().ok_or(ScimError::new(404, "notFound"))?
    };
    let old = resources.get(&id).cloned();
    if request.method != "POST" {
        let old = old.as_ref().ok_or(ScimError::new(404, "notFound"))?;
        if request
            .version
            .as_ref()
            .is_some_and(|version| *version != etag(old))
        {
            return Err(ScimError::new(412, "invalidVers"));
        }
    }
    let mut value = match request.method.as_str() {
        "POST" => {
            let normalized = normalize(&request.body, request.users, &id)?;
            if request.users {
                validate_incoming_issuers(&normalized, None, expected_issuer)?;
            }
            Some(normalized)
        }
        "PUT" => {
            let mut normalized = normalize(&request.body, request.users, &id)?;
            if request.users {
                // A replacement that does not say whether the person is active
                // leaves them as they are.
                if let (Some(old), Some(body)) = (&old, request.body.as_object())
                    && !body.keys().any(|key| key.eq_ignore_ascii_case("active"))
                {
                    normalized["active"] = old["active"].clone();
                }
                validate_incoming_issuers(&normalized, old.as_ref(), expected_issuer)?;
            }
            Some(normalized)
        }
        "PATCH" => {
            let old = old
                .as_ref()
                .unwrap_or_else(|| unreachable!("existing resource required above"));
            let patched = patch(old, &request.body, request.users)?;
            if request.users {
                if raw_email(&patched)? != raw_email(old)? && !is_valid_email(raw_email(&patched)?)
                {
                    return Err(ScimError::new(400, "invalidValue"));
                }
                validate_patch_issuers(&request.body, expected_issuer)?;
                validate_incoming_issuers(&patched, Some(old), expected_issuer)?;
            }
            Some(patched)
        }
        "DELETE" => None,
        _ => return Err(ScimError::new(405, "invalidSyntax")),
    };
    if request.users
        && value.as_ref().is_some_and(|v| {
            let target = clean_name(v["userName"].as_str().unwrap_or_default());
            state.users.iter().any(|(other, u)| {
                *other != id && equals_cleaned(u["userName"].as_str().unwrap_or_default(), &target)
            })
        })
    {
        return Err(ScimError::new(409, "uniqueness"));
    }
    let previous = old
        .as_ref()
        .map(|v| normalize_with(v, request.users, &id, false))
        .transpose()?;
    if value == previous {
        return Ok(MutationResult::Unchanged(response(
            old.as_ref()
                .unwrap_or_else(|| unreachable!("existing resource required above")),
            request.users,
        )));
    }
    // A representation restored to earlier values must not restore its ETag:
    // an old conditional request could otherwise replay across an ABA change.
    // Reuse the leased, monotonic identity generation rather than another counter.
    if let Some(value) = &mut value {
        value["meta"] = json!({"version":revision});
    }

    let resources = if request.users {
        &mut state.users
    } else {
        &mut state.groups
    };
    if let Some(value) = &value {
        resources.insert(id.clone(), value.clone());
        if request.method != "POST" {
            state.replays.retain(|_, resource| resource != &id);
        }
    } else {
        resources.remove(&id);
        let mut invalidated = BTreeSet::from([id.clone()]);
        for (group_id, group) in &mut state.groups {
            // Not `group["members"]`, which would add `"members": null` to a
            // group without members, a value no read accepts.
            if let Some(members) = group.get_mut("members").and_then(Value::as_array_mut) {
                let prior = members.len();
                members.retain(|m| m["value"].as_str() != Some(&id));
                if members.len() != prior {
                    group["meta"] = json!({"version":revision});
                    invalidated.insert(group_id.clone());
                }
            }
        }
        state
            .replays
            .retain(|_, resource| !invalidated.contains(resource));
    }
    if let Some(replay) = replay {
        prune_and_cap_replays(state, MAX_REPLAYS.saturating_sub(1));
        state.replays.insert(replay, id);
    } else {
        prune_and_cap_replays(state, MAX_REPLAYS);
    }
    Ok(MutationResult::Changed(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::path::Path;

    /// A user's deletion leaves a group without members as it was, and a
    /// state that an earlier release stored with `"members": null` in such a
    /// group is read without them.
    #[test]
    fn a_user_s_deletion_leaves_a_group_without_members_as_it_was() {
        let mut state = ScimState::default();
        let post = |users: bool, body: Value| Mutation {
            users,
            method: "POST".into(),
            id: None,
            version: None,
            idempotency: None,
            body,
        };
        let created = |result: Result<MutationResult>| match result.unwrap() {
            MutationResult::Changed(Some(value)) => value,
            _ => panic!("a POST creates a resource"),
        };
        let user = created(apply_mutation(
            &mut state,
            &post(
                true,
                json!({"schemas":[USER_SCHEMA],"userName":"gone@example.test"}),
            ),
            1,
            None,
        ));
        let group = created(apply_mutation(
            &mut state,
            &post(
                false,
                json!({"schemas":[GROUP_SCHEMA],"displayName":"empty"}),
            ),
            2,
            None,
        ));
        let delete = Mutation {
            method: "DELETE".into(),
            id: Some(user["id"].as_str().unwrap().to_owned()),
            version: Some(etag(&user)),
            ..post(true, Value::Null)
        };
        apply_mutation(&mut state, &delete, 3, None).unwrap();
        let id = group["id"].as_str().unwrap();
        assert_eq!(state.groups[id], group);

        // A state an earlier release stored with `"members": null` in such a
        // group is read without them.
        state.groups.get_mut(id).unwrap()["members"] = Value::Null;
        let digest = fyrr_reader::embedding::digest(&serde_json::to_vec(&state).unwrap());
        let read = ScimState::checked(state, &digest).unwrap();
        assert_eq!(read.groups[id], group);
    }

    /// A change whose head write failed is published when the head that the
    /// release wrote back holds another identity than the one it read, is
    /// refused with `503` when it holds that one, and is unknown, `500`, when
    /// the release failed or found no head.
    #[test]
    fn a_lost_head_write_is_answered_by_the_head_the_release_wrote() {
        let head: ServingHead = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        let before = head.identity.clone();
        let mut published = head.clone();
        published.identity.generation += 1;
        let answer = |released| after_lost_write(released, &before).map_err(|e| (e.status, e.code));
        assert_eq!(answer(Ok(Some(published))), Ok(()));
        assert_eq!(
            answer(Ok(Some(head))),
            Err((503, Some(WriterError::HeadCasFailed.as_str())))
        );
        for unknown in [Ok(None), Err(WriterError::LeaseLost)] {
            assert_eq!(answer(unknown), Err((500, Some("outcome_unknown"))));
        }
    }

    #[test]
    fn replay_at_live_capacity_preserves_the_resource_and_refuses_new_posts() {
        let mut state = ScimState::default();
        let mut request = Mutation {
            users: true,
            method: "POST".into(),
            id: None,
            version: None,
            idempotency: Some("capacity-fixture".into()),
            body: json!({"schemas":[USER_SCHEMA],"userName":"replay@example.test"}),
        };
        let MutationResult::Changed(Some(original)) =
            apply_mutation(&mut state, &request, 1, None).unwrap()
        else {
            panic!("first POST must create a resource");
        };
        let id = original["id"].as_str().unwrap().to_owned();
        for index in 0..99_999 {
            let group = format!("group-{index}");
            let mut value = normalize(
                &json!({"schemas":[GROUP_SCHEMA],"displayName":group}),
                false,
                &group,
            )
            .unwrap();
            value["meta"] = json!({"version":1});
            state.groups.insert(group, value);
        }
        let MutationResult::Unchanged(replayed) =
            apply_mutation(&mut state, &request, 2, None).unwrap()
        else {
            panic!("a matching replay must not publish a resource mutation");
        };
        assert_eq!(replayed, response(&original, true));
        assert_eq!(state.users[&id], original);
        assert_eq!((state.users.len(), state.groups.len()), (1, 99_999));

        request.body["userName"] = json!("new@example.test");
        let error = apply_mutation(&mut state, &request, 2, None).err().unwrap();
        assert_eq!((error.status, error.kind), (413, "tooLarge"));
        assert_eq!((state.users.len(), state.groups.len()), (1, 99_999));

        // A deleted user takes its receipt with it, so the same POST is a new user.
        request.body["userName"] = json!("replay@example.test");
        let delete = Mutation {
            method: "DELETE".into(),
            id: Some(id.clone()),
            version: Some(etag(&original)),
            ..request
        };
        apply_mutation(&mut state, &delete, 3, None).unwrap();
        let post = Mutation {
            method: "POST".into(),
            id: None,
            version: None,
            ..delete
        };
        let MutationResult::Changed(Some(recreated)) =
            apply_mutation(&mut state, &post, 4, None).unwrap()
        else {
            panic!("the POST of a deleted user must create a resource");
        };
        assert_ne!(recreated["id"], json!(id));
        assert_eq!((state.users.len(), state.groups.len()), (1, 99_999));
        assert_eq!(state.replays.len(), 1);
    }

    fn scim_config(name: &str, issuer: &str) -> (Config, std::path::PathBuf) {
        let (mut config, root) = crate::lease::tests::local_config(name);
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        config.identity.directory.provider = fyrr_core::config::DirectoryProvider::Scim;
        config.identity.directory.issuer = Some(issuer.into());
        config.identity.directory.verified_domains = vec!["example.test".into()];
        (config, root)
    }

    fn post_user(body: Value, idempotency: Option<&str>) -> Mutation {
        Mutation {
            users: true,
            method: "POST".into(),
            id: None,
            version: None,
            idempotency: idempotency.map(str::to_owned),
            body,
        }
    }

    fn changed_value(result: Result<MutationResult>) -> Value {
        match result.unwrap() {
            MutationResult::Changed(Some(value)) => value,
            _ => panic!("expected a changed resource"),
        }
    }

    #[test]
    fn patch_supports_identity_extension_and_rejects_non_string_paths() {
        let user = normalize(
            &json!({
                "schemas": [USER_SCHEMA],
                "userName": "ada@example.test",
                "active": false
            }),
            true,
            "u1",
        )
        .unwrap();
        let patch_op = |ops: Value| json!({"schemas": [PATCH_SCHEMA], "Operations": ops});

        for operation in [
            json!({"op": "remove", "path": "active"}),
            json!({"op": "remove", "path": "Active", "value": true}),
            json!({"op": "remove", "path": format!("{USER_SCHEMA}:active")}),
            json!({"op": "replace", "path": "active", "value": null}),
            json!({"op": "replace", "value": {"active": null}}),
        ] {
            let err = patch(&user, &patch_op(json!([operation])), true).unwrap_err();
            assert_eq!((err.status, err.kind), (400, "invalidValue"), "{operation}");
        }

        // Add, replace, append via :subjects, and remove the identity extension.
        let added = patch(
            &user,
            &patch_op(json!([{
                "op": "add",
                "path": IDENTITY_EXTENSION,
                "value": {"subjects": [{"issuer": "https://issuer.one", "subject": "s1"}]}
            }])),
            true,
        )
        .unwrap();
        assert!(
            added["schemas"]
                .as_array()
                .unwrap()
                .contains(&json!(IDENTITY_EXTENSION))
        );
        assert_eq!(
            added[IDENTITY_EXTENSION]["subjects"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // `add` on the whole extension merges into existing subjects rather than wiping them.
        let merged_pathed = patch(
            &added,
            &patch_op(json!([{
                "op": "add",
                "path": IDENTITY_EXTENSION,
                "value": {"subjects": [{"issuer": "https://issuer.one", "subject": "s1b"}]}
            }])),
            true,
        )
        .unwrap();
        assert_eq!(
            merged_pathed[IDENTITY_EXTENSION]["subjects"],
            json!([
                {"issuer": "https://issuer.one", "subject": "s1"},
                {"issuer": "https://issuer.one", "subject": "s1b"}
            ])
        );
        let merged_pathless = patch(
            &merged_pathed,
            &patch_op(json!([{
                "op": "add",
                "value": {
                    IDENTITY_EXTENSION: {
                        "subjects": [{"issuer": "https://issuer.one", "subject": "s1c"}]
                    }
                }
            }])),
            true,
        )
        .unwrap();
        assert_eq!(
            merged_pathless[IDENTITY_EXTENSION]["subjects"],
            json!([
                {"issuer": "https://issuer.one", "subject": "s1"},
                {"issuer": "https://issuer.one", "subject": "s1b"},
                {"issuer": "https://issuer.one", "subject": "s1c"}
            ])
        );

        let replaced = patch(
            &added,
            &patch_op(json!([{
                "op": "replace",
                "path": IDENTITY_EXTENSION.to_ascii_uppercase(),
                "value": {"subjects": [{"issuer": "https://issuer.one", "subject": "s2"}]}
            }])),
            true,
        )
        .unwrap();
        assert_eq!(
            replaced[IDENTITY_EXTENSION]["subjects"],
            json!([{"issuer": "https://issuer.one", "subject": "s2"}])
        );

        let appended = patch(
            &replaced,
            &patch_op(json!([{
                "op": "add",
                "path": IDENTITY_EXTENSION_SUBJECTS.to_ascii_uppercase(),
                "value": [
                    {"issuer": "https://issuer.one", "subject": "s2"},
                    {"issuer": "https://issuer.one", "subject": "s3"}
                ]
            }])),
            true,
        )
        .unwrap();
        assert_eq!(
            appended[IDENTITY_EXTENSION]["subjects"],
            json!([
                {"issuer": "https://issuer.one", "subject": "s2"},
                {"issuer": "https://issuer.one", "subject": "s3"}
            ])
        );

        let removed = patch(
            &appended,
            &patch_op(json!([{"op": "remove", "path": IDENTITY_EXTENSION}])),
            true,
        )
        .unwrap();
        assert!(removed.get(IDENTITY_EXTENSION).is_none());
        assert_eq!(removed["schemas"], json!([USER_SCHEMA]));

        let removed_sub = patch(
            &appended,
            &patch_op(json!([{"op": "remove", "path": IDENTITY_EXTENSION_SUBJECTS}])),
            true,
        )
        .unwrap();
        assert!(removed_sub.get(IDENTITY_EXTENSION).is_none());
        assert_eq!(removed_sub["schemas"], json!([USER_SCHEMA]));

        let no_target = patch(
            &user,
            &patch_op(json!([{"op": "remove", "path": IDENTITY_EXTENSION_SUBJECTS}])),
            true,
        )
        .unwrap_err();
        assert_eq!((no_target.status, no_target.kind), (400, "noTarget"));

        // Non-string "path" values must fail with 400 invalidPath, never run pathless.
        for bad_path in [json!(123), json!(true), json!([]), json!({}), json!(null)] {
            let err = patch(
                &user,
                &patch_op(json!([{
                    "op": "replace",
                    "path": bad_path,
                    "value": {"displayName": "should-not-apply"}
                }])),
                true,
            )
            .unwrap_err();
            assert_eq!((err.status, err.kind), (400, "invalidPath"), "{bad_path}");
        }

        // Omitted "path" remains a valid pathless PATCH.
        let pathless = patch(
            &user,
            &patch_op(json!([{"op": "replace", "value": {"displayName": "Ada"}}])),
            true,
        )
        .unwrap();
        assert_eq!(pathless["displayName"], "Ada");

        // `eq_filter` handles ASCII, non-ASCII, empty values and boundary rejections.
        for (input, want) in [
            (
                "userName eq \"alice@example.test\"",
                Some(("userName", "alice@example.test")),
            ),
            (
                "displayName eq \"žluťoučký kůň\"",
                Some(("displayName", "žluťoučký kůň")),
            ),
            ("externalId eq \"\"", Some(("externalId", ""))),
            ("value eq \"a\"b\"", Some(("value", "a\"b"))),
            (
                "displayName eq \"a eq \"b\"",
                Some(("displayName", "a eq \"b")),
            ),
            ("userName eq \"a\" ", None),
            ("userName eq \"a\" trailing", None),
            ("userName EQ \"a\"", None),
            ("userName eq \"unterminated", None),
            ("userName ne \"alice\"", None),
            ("userName eq alice", None),
        ] {
            assert_eq!(eq_filter(input), want, "{input}");
        }

        // A name is found escaped as JSON and as it is, also where that reads as an escape
        // or as another name.
        let names = [
            r#"The "A" Team"#,
            r"R\D",
            r"CORP\finance",
            r"Ops\u0041",
            "OpsA",
            "Žofie",
        ];
        for name in names {
            for literal in [json!(name).to_string(), format!("\"{name}\"")] {
                let mut found: Vec<_> = names.map(|n| json!({"displayName": n})).into();
                let filter = format!("displayName eq {literal}");
                let (field, value) = eq_filter(&filter).unwrap();
                filter_field(&mut found, field, value);
                assert_eq!(found, [json!({"displayName": name})], "{filter}");
            }
        }
    }

    /// A PUT without `active` keeps the person as they are, and a new person is active.
    #[test]
    fn a_put_without_active_keeps_it() {
        let mut state = ScimState::default();
        let body = |name: &str| json!({"schemas": [USER_SCHEMA], "userName": name});
        let mut user = changed_value(apply_mutation(
            &mut state,
            &post_user(body("a@example.test"), None),
            1,
            None,
        ));
        assert_eq!(user["active"], true);
        for (revision, stated, active) in [
            (2, None, true),
            (3, Some(("Active", false)), false),
            (4, None, false),
            (5, Some(("active", true)), true),
        ] {
            let mut body = body(&format!("a{revision}@example.test"));
            if let Some((key, value)) = stated {
                body[key] = json!(value);
            }
            let put = Mutation {
                users: true,
                method: "PUT".into(),
                id: Some(user["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&user)),
                idempotency: None,
                body,
            };
            user = changed_value(apply_mutation(&mut state, &put, revision, None));
            assert_eq!(user["active"], active, "revision {revision}");
        }
    }

    #[test]
    fn replays_are_scoped_to_idempotency_key_invalidated_on_update_and_bounded() {
        let mut state = ScimState::default();
        let a_body =
            json!({"schemas": [USER_SCHEMA], "userName": "a@example.test", "active": true});
        let a = changed_value(apply_mutation(
            &mut state,
            &post_user(a_body.clone(), None),
            1,
            None,
        ));
        assert!(
            state.replays.is_empty(),
            "POST without Idempotency-Key must not populate replays"
        );

        // Identical POST without Idempotency-Key while unmodified still replays cleanly.
        let MutationResult::Unchanged(replayed) =
            apply_mutation(&mut state, &post_user(a_body.clone(), None), 2, None).unwrap()
        else {
            panic!("unmodified identical POST should replay");
        };
        assert_eq!(replayed["id"], a["id"]);

        // PUT a -> b (active: false), then POST a must create a new user, not return b.
        let put_b = Mutation {
            users: true,
            method: "PUT".into(),
            id: Some(a["id"].as_str().unwrap().to_owned()),
            version: Some(etag(&a)),
            idempotency: None,
            body: json!({"schemas": [USER_SCHEMA], "userName": "b@example.test", "active": false}),
        };
        let b = changed_value(apply_mutation(&mut state, &put_b, 3, None));
        let a2 = changed_value(apply_mutation(
            &mut state,
            &post_user(a_body, None),
            4,
            None,
        ));
        assert_ne!(a2["id"], b["id"]);
        assert_eq!(a2["userName"], "a@example.test");
        assert_eq!(a2["active"], true);

        // Idempotency-Key receipt is invalidated on PATCH and PUT.
        let c_body =
            json!({"schemas": [USER_SCHEMA], "userName": "c@example.test", "active": true});
        let c = changed_value(apply_mutation(
            &mut state,
            &post_user(c_body.clone(), Some("k-patch")),
            5,
            None,
        ));
        assert_eq!(state.replays.len(), 1);
        let patch_c = Mutation {
            users: true,
            method: "PATCH".into(),
            id: Some(c["id"].as_str().unwrap().to_owned()),
            version: Some(etag(&c)),
            idempotency: None,
            body: json!({
                "schemas": [PATCH_SCHEMA],
                "Operations": [{"op": "replace", "path": "active", "value": false}]
            }),
        };
        changed_value(apply_mutation(&mut state, &patch_c, 6, None));
        assert!(
            state.replays.is_empty(),
            "PATCH must invalidate replay receipt"
        );
        let conflict = apply_mutation(&mut state, &post_user(c_body, Some("k-patch")), 7, None)
            .err()
            .unwrap();
        assert_eq!((conflict.status, conflict.kind), (409, "uniqueness"));

        let d_body =
            json!({"schemas": [USER_SCHEMA], "userName": "d@example.test", "active": true});
        let d = changed_value(apply_mutation(
            &mut state,
            &post_user(d_body.clone(), Some("k-put")),
            8,
            None,
        ));
        let put_e = Mutation {
            users: true,
            method: "PUT".into(),
            id: Some(d["id"].as_str().unwrap().to_owned()),
            version: Some(etag(&d)),
            idempotency: None,
            body: json!({"schemas": [USER_SCHEMA], "userName": "e@example.test", "active": false}),
        };
        changed_value(apply_mutation(&mut state, &put_e, 9, None));
        assert!(
            state.replays.is_empty(),
            "PUT must invalidate replay receipt"
        );
        let d2 = changed_value(apply_mutation(
            &mut state,
            &post_user(d_body, Some("k-put")),
            10,
            None,
        ));
        assert_ne!(d2["id"], d["id"]);

        // Deleting a member modifies the group and invalidates that group's replay receipt.
        let group_req = Mutation {
            users: false,
            method: "POST".into(),
            id: None,
            version: None,
            idempotency: Some("k-group".into()),
            body: json!({
                "schemas": [GROUP_SCHEMA],
                "displayName": "team",
                "members": [{"value": d2["id"], "type": "User"}]
            }),
        };
        let group = changed_value(apply_mutation(&mut state, &group_req, 11, None));
        let delete_d2 = Mutation {
            users: true,
            method: "DELETE".into(),
            id: Some(d2["id"].as_str().unwrap().to_owned()),
            version: Some(etag(&d2)),
            idempotency: None,
            body: Value::Null,
        };
        apply_mutation(&mut state, &delete_d2, 12, None).unwrap();
        assert!(
            !state
                .replays
                .values()
                .any(|id| id == group["id"].as_str().unwrap()),
            "modifying a group during member deletion must invalidate its replay receipt"
        );

        // Keyless identical POST /Groups replays cleanly with the original ID and no replays growth.
        let keyless_group_req = Mutation {
            users: false,
            method: "POST".into(),
            id: None,
            version: None,
            idempotency: None,
            body: json!({"schemas": [GROUP_SCHEMA], "displayName": "ops"}),
        };
        let keyless_group = changed_value(apply_mutation(&mut state, &keyless_group_req, 13, None));
        let replays_before = state.replays.len();
        let MutationResult::Unchanged(replayed_group) =
            apply_mutation(&mut state, &keyless_group_req, 14, None).unwrap()
        else {
            panic!("unmodified keyless POST /Groups must replay cleanly");
        };
        assert_eq!(replayed_group["id"], keyless_group["id"]);
        assert_eq!(state.groups.len(), 2);
        assert_eq!(state.replays.len(), replays_before);

        // Pre-upgrade state with a stale Idempotency-Key receipt pointing to a
        // user later renamed by an older release must NOT return the renamed user.
        let legacy_a_body =
            json!({"schemas": [USER_SCHEMA], "userName": "legacy-a@example.test", "active": true});
        let legacy_norm = normalize(&legacy_a_body, true, "request").unwrap();
        let legacy_digest = replay_digest(true, &legacy_norm, "k-legacy").unwrap();
        let mut legacy_b = normalize(
            &json!({"schemas": [USER_SCHEMA], "userName": "legacy-b@example.test", "active": false}),
            true,
            "legacy-id",
        )
        .unwrap();
        legacy_b["meta"] = json!({"version": 15});
        state.users.insert("legacy-id".into(), legacy_b);
        state.replays.insert(legacy_digest, "legacy-id".to_owned());
        let recreated_a = changed_value(apply_mutation(
            &mut state,
            &post_user(legacy_a_body, Some("k-legacy")),
            16,
            None,
        ));
        assert_ne!(recreated_a["id"], "legacy-id");
        assert_eq!(recreated_a["userName"], "legacy-a@example.test");

        // Replays are bounded at MAX_REPLAYS, evicting oldest entries first
        // (breaking version ties deterministically by digest key), and any
        // upgraded oversized replay map is trimmed on PUT/PATCH/DELETE too.
        let mut bounded = ScimState::default();
        let mut first_req = None;
        let mut last_req = None;
        for i in 0..(MAX_REPLAYS + 5) {
            let req = post_user(
                json!({"schemas": [USER_SCHEMA], "userName": format!("u{i}@example.test")}),
                Some(&format!("key-{i}")),
            );
            changed_value(apply_mutation(&mut bounded, &req, (i + 1) as u64, None));
            if i == 0 {
                first_req = Some(req);
            } else if i == MAX_REPLAYS + 4 {
                last_req = Some(req);
            }
        }
        assert_eq!(bounded.replays.len(), MAX_REPLAYS);
        // Oldest entry was evicted (replaying it now hits userName uniqueness -> 409).
        let evicted = apply_mutation(&mut bounded, first_req.as_ref().unwrap(), 9999, None)
            .err()
            .unwrap();
        assert_eq!((evicted.status, evicted.kind), (409, "uniqueness"));
        // Newest entry is still retained and replays cleanly.
        assert!(matches!(
            apply_mutation(&mut bounded, last_req.as_ref().unwrap(), 9999, None).unwrap(),
            MutationResult::Unchanged(_)
        ));
        // Upgraded state with > MAX_REPLAYS entries (including same-version ties)
        // is pruned and capped on a non-POST mutation too.
        let target_id = bounded.users.keys().next().unwrap().clone();
        let target_etag = etag(&bounded.users[&target_id]);
        for i in 0..10 {
            bounded
                .replays
                .insert(format!("sha256:tie-{i:02}"), target_id.clone());
        }
        for i in 0..10 {
            bounded.replays.insert(
                format!("sha256:other-{i:02}"),
                bounded.users.keys().nth(1).unwrap().clone(),
            );
        }
        assert!(bounded.replays.len() > MAX_REPLAYS);
        let patch_trim = Mutation {
            users: true,
            method: "PATCH".into(),
            id: Some(target_id),
            version: Some(target_etag),
            idempotency: None,
            body: json!({
                "schemas": [PATCH_SCHEMA],
                "Operations": [{"op": "replace", "path": "displayName", "value": "Trimmed"}]
            }),
        };
        changed_value(apply_mutation(&mut bounded, &patch_trim, 10_000, None));
        assert!(bounded.replays.len() <= MAX_REPLAYS);
    }

    #[tokio::test(start_paused = true)]
    async fn scim_waits_in_memory_for_the_local_holder_until_its_deadline() {
        use crate::lease::{Held, tests};

        let (config, root) = tests::created("scim-wait").await;
        let held = Held::acquire_unscanned(&config).await.unwrap();
        // Any probe of storage while the local holder works would fail.
        let head = root.join("namespaces/scim-wait/head.json");
        let hidden = root.join("held");
        std::fs::rename(&head, &hidden).unwrap();
        let change = || mutate(&config, post_user(json!({}), None));
        let began = Instant::now();
        let restore = async {
            // Restore the head before the holder renews at 20 seconds.
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            std::fs::rename(hidden, head).unwrap();
        };
        let (first, next, ()) = tokio::join!(change(), change(), restore);
        assert_eq!(began.elapsed(), std::time::Duration::from_secs(30));
        for error in [first.unwrap_err(), next.unwrap_err()] {
            assert_eq!(
                (error.status, error.code, error.retryable),
                (503, Some("committer_busy"), true)
            );
        }
        held.release().await.unwrap();

        // A conditional acquisition already sent must finish. If its answer
        // is late, return the lease without starting the change.
        let error = tests::answered_late(DEADLINE, change()).await.unwrap_err();
        assert_eq!((error.status, error.code), (503, Some("committer_busy")));
        Held::acquire_unscanned(&config)
            .await
            .unwrap()
            .release()
            .await
            .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn membership_expansion_limit_returns_413_and_leaves_no_orphan_state() {
        let mapped = ScimError::from(WriterError::MembershipExpansionLimit);
        assert_eq!(
            (mapped.status, mapped.kind, mapped.code),
            (413, "tooLarge", Some("membership_expansion_limit"))
        );

        crate::secrets::tests::THREAD_KEYS
            .with_borrow_mut(|keys| keys.insert("FYRR_SCIM_EXPANSION_KEY".into(), "cd".repeat(32)));
        let (mut config, root) = crate::lease::tests::created("scim-expansion-limit").await;
        config.identity.encryption_key = Some(fyrr_core::config::SecretRef {
            env: "FYRR_SCIM_EXPANSION_KEY".into(),
        });
        config.identity.directory.provider = fyrr_core::config::DirectoryProvider::Scim;
        config.identity.directory.issuer = Some("https://issuer.one".into());
        config.identity.directory.verified_domains = vec!["example.test".into()];

        // 216 groups: 0..215 each reference all 216 groups while 215 is empty
        // (work = 215 * (1 + 215 * 216) + 1 = 9,984,816 <= 10,000,000).
        let mut initial = ScimState::default();
        let all_members: Vec<Value> = (0..216)
            .map(|i| json!({"value": format!("g{i:03}"), "type": "Group"}))
            .collect();
        for i in 0..216 {
            let id = format!("g{i:03}");
            let mut body = json!({"schemas": [GROUP_SCHEMA], "displayName": id});
            if i < 215 {
                body["members"] = Value::Array(all_members.clone());
            }
            let mut group = normalize(&body, false, &id).unwrap();
            group["meta"] = json!({"version": 1});
            initial.groups.insert(id, group);
        }
        let target_etag = etag(&initial.groups["g215"]);
        let bytes = serde_json::to_vec(&initial).unwrap();
        let digest = fyrr_reader::embedding::digest(&bytes);
        let mut snapshot = initial.snapshot(&config).unwrap();
        let state_object = format!("directory/state-0-{}.json", &digest[7..]);
        snapshot.state = Some(DirectoryStatePointer {
            object: state_object.clone(),
            digest,
        });
        let (store, ns_root) = namespace_store(&config).unwrap();
        crate::secrets::put_plaintext(
            &config,
            store.as_ref(),
            &Path::from(format!("{ns_root}/{state_object}")),
            &bytes,
            config.identity.max_state_bytes.as_u64(),
        )
        .await
        .unwrap();
        let held = crate::lease::Held::acquire_unscanned(&config)
            .await
            .unwrap();
        crate::directory::publish_held(&config, &snapshot, held.lease())
            .await
            .unwrap();
        held.release().await.unwrap();

        let directory_objects = async || -> BTreeSet<String> {
            use futures::TryStreamExt;
            store
                .list(Some(&ns_root.clone().join("directory")))
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .into_iter()
                .map(|m| fyrr_storage::relative_path(&m.location, &ns_root))
                .collect()
        };
        let before_directory = directory_objects().await;
        assert!(
            before_directory
                .iter()
                .any(|p| p.starts_with("directory/state-"))
        );

        // Closing the 216-clique raises expansion work to 10,077,912 > 10,000,000.
        let err = mutate(
            &config,
            Mutation {
                users: false,
                method: "PUT".into(),
                id: Some("g215".into()),
                version: Some(target_etag),
                idempotency: None,
                body: json!({
                    "schemas": [GROUP_SCHEMA],
                    "displayName": "g215",
                    "members": all_members
                }),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            (err.status, err.kind, err.code),
            (413, "tooLarge", Some("membership_expansion_limit"))
        );
        assert_eq!(
            directory_objects().await,
            before_directory,
            "a refused membership graph must not leave any orphaned directory/ objects"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn snapshot_maps_total_membership_limit_to_413_and_duplicates_to_409() {
        let (config, _root) = scim_config("scim-limits", "https://issuer.one");

        // Total group memberships > 1,000,000 must map to 413 tooLarge, not 409 uniqueness.
        let mut over_edges = ScimState::default();
        let user = normalize(
            &json!({"schemas": [USER_SCHEMA], "userName": "u@example.test"}),
            true,
            "u0",
        )
        .unwrap();
        over_edges.users.insert("u0".into(), user);
        let members = Value::Array(vec![json!({"value": "u0", "type": "User"}); 91_000]);
        for i in 0..11 {
            let id = format!("g{i}");
            let mut group = normalize(
                &json!({"schemas": [GROUP_SCHEMA], "displayName": id}),
                false,
                &id,
            )
            .unwrap();
            group["members"] = members.clone();
            over_edges.groups.insert(id, group);
        }
        let err = over_edges.snapshot(&config).unwrap_err();
        assert_eq!((err.status, err.kind), (413, "tooLarge"));

        // Duplicate corporate primary email across two users still maps to 409 uniqueness.
        let mut dup = ScimState::default();
        for (id, name) in [("u1", "first@example.test"), ("u2", "second@example.test")] {
            let user = normalize(
                &json!({
                    "schemas": [USER_SCHEMA],
                    "userName": name,
                    "emails": [{"value": "shared@example.test", "primary": true}]
                }),
                true,
                id,
            )
            .unwrap();
            dup.users.insert(id.into(), user);
        }
        let err = dup.snapshot(&config).unwrap_err();
        assert_eq!((err.status, err.kind), (409, "uniqueness"));

        // Malformed non-limit, non-duplicate snapshot errors map to 400 invalidValue.
        let mut bad = crate::directory_pull::base(&config, "scim");
        bad.hashing.algorithm = "invalid".into();
        let err = bad
            .validate()
            .map_err(|_| classify_snapshot_error(&bad))
            .unwrap_err();
        assert_eq!((err.status, err.kind), (400, "invalidValue"));
    }

    #[test]
    fn issuer_change_allows_updating_and_deleting_users_while_rejecting_wrong_incoming_issuer() {
        let (mut config, _root) = scim_config("scim-issuer", "https://issuer.one");
        let mut state = ScimState::default();
        let u1 = changed_value(apply_mutation(
            &mut state,
            &post_user(
                json!({
                    "schemas": [USER_SCHEMA, IDENTITY_EXTENSION],
                    "userName": "alice@example.test",
                    "active": true,
                    IDENTITY_EXTENSION: {
                        "subjects": [{"issuer": "https://issuer.one", "subject": "sub-1"}]
                    }
                }),
                None,
            ),
            1,
            config.identity.directory.issuer.as_deref(),
        ));
        assert_eq!(state.snapshot(&config).unwrap().users[0].subjects.len(), 1);

        // Operator changes configured issuer to issuer.two.
        config.identity.directory.issuer = Some("https://issuer.two".into());
        let issuer = config.identity.directory.issuer.as_deref();

        // Snapshot succeeds and omits old-issuer subjects so they grant nothing.
        let snap = state.snapshot(&config).unwrap();
        assert!(snap.users[0].subjects.is_empty());

        // Incoming POST with old/wrong issuer is rejected.
        let bad_post = apply_mutation(
            &mut state,
            &post_user(
                json!({
                    "schemas": [USER_SCHEMA, IDENTITY_EXTENSION],
                    "userName": "bob@example.test",
                    IDENTITY_EXTENSION: {
                        "subjects": [{"issuer": "https://issuer.one", "subject": "sub-old"}]
                    }
                }),
                None,
            ),
            2,
            issuer,
        )
        .err()
        .unwrap();
        assert_eq!((bad_post.status, bad_post.kind), (400, "invalidValue"));

        // Incoming POST with new issuer succeeds while old-issuer u1 is still stored.
        let u2 = changed_value(apply_mutation(
            &mut state,
            &post_user(
                json!({
                    "schemas": [USER_SCHEMA, IDENTITY_EXTENSION],
                    "userName": "bob@example.test",
                    IDENTITY_EXTENSION: {
                        "subjects": [{"issuer": "https://issuer.two", "subject": "sub-2"}]
                    }
                }),
                None,
            ),
            2,
            issuer,
        ));
        let snap = state.snapshot(&config).unwrap();
        assert_eq!(
            snap.users.iter().map(|u| u.subjects.len()).sum::<usize>(),
            1
        );

        // PATCH u1 without touching subjects succeeds even though u1 holds an old issuer.
        let u1 = changed_value(apply_mutation(
            &mut state,
            &Mutation {
                users: true,
                method: "PATCH".into(),
                id: Some(u1["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&u1)),
                idempotency: None,
                body: json!({
                    "schemas": [PATCH_SCHEMA],
                    "Operations": [{"op": "replace", "path": "active", "value": false}]
                }),
            },
            3,
            issuer,
        ));
        assert_eq!(u1["active"], false);

        // PATCH adding a new subject with a mismatched issuer is rejected.
        let bad_patch = apply_mutation(
            &mut state,
            &Mutation {
                users: true,
                method: "PATCH".into(),
                id: Some(u1["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&u1)),
                idempotency: None,
                body: json!({
                    "schemas": [PATCH_SCHEMA],
                    "Operations": [{
                        "op": "add",
                        "path": IDENTITY_EXTENSION_SUBJECTS,
                        "value": [{"issuer": "https://issuer.one", "subject": "sub-new-bad"}]
                    }]
                }),
            },
            4,
            issuer,
        )
        .err()
        .unwrap();
        assert_eq!((bad_patch.status, bad_patch.kind), (400, "invalidValue"));

        // PATCH explicitly replacing :subjects with an already-stored old-issuer
        // binding is rejected rather than silently succeeding.
        let bad_patch_replace = apply_mutation(
            &mut state,
            &Mutation {
                users: true,
                method: "PATCH".into(),
                id: Some(u1["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&u1)),
                idempotency: None,
                body: json!({
                    "schemas": [PATCH_SCHEMA],
                    "Operations": [{
                        "op": "replace",
                        "path": IDENTITY_EXTENSION_SUBJECTS,
                        "value": [{"issuer": "https://issuer.one", "subject": "sub-1"}]
                    }]
                }),
            },
            4,
            issuer,
        )
        .err()
        .unwrap();
        assert_eq!(
            (bad_patch_replace.status, bad_patch_replace.kind),
            (400, "invalidValue")
        );

        // PUT round-trip (GET -> modify unrelated field -> PUT) preserving the
        // unchanged stored old-issuer subject succeeds, while snapshot still omits it.
        let u1 = changed_value(apply_mutation(
            &mut state,
            &Mutation {
                users: true,
                method: "PUT".into(),
                id: Some(u1["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&u1)),
                idempotency: None,
                body: json!({
                    "schemas": [USER_SCHEMA, IDENTITY_EXTENSION],
                    "userName": "alice@example.test",
                    "displayName": "Alice Updated",
                    "active": false,
                    IDENTITY_EXTENSION: {
                        "subjects": [{"issuer": "https://issuer.one", "subject": "sub-1"}]
                    }
                }),
            },
            4,
            issuer,
        ));
        assert_eq!(u1["displayName"], "Alice Updated");
        assert_eq!(
            state
                .snapshot(&config)
                .unwrap()
                .users
                .iter()
                .map(|u| u.subjects.len())
                .sum::<usize>(),
            1
        );

        // PUT introducing a NEW mismatched-issuer subject is rejected.
        let bad_put = apply_mutation(
            &mut state,
            &Mutation {
                users: true,
                method: "PUT".into(),
                id: Some(u1["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&u1)),
                idempotency: None,
                body: json!({
                    "schemas": [USER_SCHEMA, IDENTITY_EXTENSION],
                    "userName": "alice@example.test",
                    IDENTITY_EXTENSION: {
                        "subjects": [{"issuer": "https://issuer.one", "subject": "sub-new-bad"}]
                    }
                }),
            },
            5,
            issuer,
        )
        .err()
        .unwrap();
        assert_eq!((bad_put.status, bad_put.kind), (400, "invalidValue"));

        // DELETE u1 succeeds cleanly after the issuer change, leaving u2 intact.
        apply_mutation(
            &mut state,
            &Mutation {
                users: true,
                method: "DELETE".into(),
                id: Some(u1["id"].as_str().unwrap().to_owned()),
                version: Some(etag(&u1)),
                idempotency: None,
                body: Value::Null,
            },
            4,
            issuer,
        )
        .unwrap();
        let snap = state.snapshot(&config).unwrap();
        assert_eq!(snap.users.len(), 1);
        assert_eq!(snap.users[0].subjects.len(), 1);
        let _ = u2;
    }

    #[test]
    fn email_validation_is_strict_and_non_corporate_users_do_not_collide() {
        for (raw, expected) in [
            ("ada@example.test", Ok("ada@example.test")),
            ("Ada@EXAMPLE.TEST", Ok("ada@example.test")),
            ("ådå@example.test", Ok("ådå@example.test")),
            ("ÅDÅ@EXAMPLE.TEST", Ok("ådå@example.test")),
            ("@example.test", Err((400, "invalidValue"))),
            ("ada@", Err((400, "invalidValue"))),
            ("a@evil.com@example.test", Err((400, "invalidValue"))),
            ("ada @example.test", Err((400, "invalidValue"))),
            ("ada@example.test ", Err((400, "invalidValue"))),
            (" ada@example.test", Err((400, "invalidValue"))),
            ("ada\t@example.test", Err((400, "invalidValue"))),
            ("ada\n@example.test", Err((400, "invalidValue"))),
            ("ada@example\r.test", Err((400, "invalidValue"))),
            ("ada\0@example.test", Err((400, "invalidValue"))),
            ("ada\u{00a0}@example.test", Err((400, "invalidValue"))),
            ("no-at-sign", Err((400, "invalidValue"))),
        ] {
            let user = json!({"userName": raw});
            let actual = email(&user).map_err(|e| (e.status, e.kind));
            assert_eq!(actual, expected.map(str::to_owned), "{raw:?}");
        }

        // Two non-corporate users sharing a primary email must not collide on token.
        let (config, _root) = scim_config("scim-non-corp", "https://issuer.one");
        let mut state = ScimState::default();
        for (rev, name) in [(1, "ext1@outside.test"), (2, "ext2@outside.test")] {
            changed_value(apply_mutation(
                &mut state,
                &post_user(
                    json!({
                        "schemas": [USER_SCHEMA],
                        "userName": name,
                        "active": true,
                        "emails": [{"value": "shared@outside.test", "primary": true}]
                    }),
                    None,
                ),
                rev,
                config.identity.directory.issuer.as_deref(),
            ));
        }
        // A corporate user with a malformed alias must not emit that alias.
        changed_value(apply_mutation(
            &mut state,
            &post_user(
                json!({
                    "schemas": [USER_SCHEMA],
                    "userName": "corp@example.test",
                    "active": true,
                    "emails": [
                        {"value": "corp@example.test", "primary": true},
                        {"value": "a@evil.com@example.test"},
                        {"value": "bad @example.test"}
                    ]
                }),
                None,
            ),
            3,
            config.identity.directory.issuer.as_deref(),
        ));
        let snap = state.snapshot(&config).unwrap();
        assert_eq!(snap.users.len(), 3);
        let non_corp: Vec<_> = snap.users.iter().filter(|u| !u.active).collect();
        assert_eq!(non_corp.len(), 2);
        assert_ne!(non_corp[0].key, non_corp[1].key);
        assert_ne!(non_corp[0].token, non_corp[1].token);
        let corp = snap.users.iter().find(|u| u.active).unwrap();
        assert_eq!(corp.aliases.as_slice(), std::slice::from_ref(&corp.key));

        // Legacy stored state with pre-PR malformed emails (`a@@outside.test`,
        // trailing space `"ada@example.test "`) must remain loadable, fail closed
        // in `snapshot()` (non-corporate, inactive, no aliases), and allow PATCH
        // deactivation, PUT repair, and DELETE without bricking the directory.
        let mut legacy = ScimState::default();
        for (id, raw) in [("leg1", "a@@outside.test"), ("leg2", "ada@example.test ")] {
            let mut u = canonical_json(&json!({
                "id": id,
                "schemas": [USER_SCHEMA],
                "userName": raw,
                "active": true,
                "meta": {"version": 1}
            }));
            u["meta"] = json!({"version": 1});
            legacy.users.insert(id.into(), u);
        }
        let legacy_digest = fyrr_reader::embedding::digest(&serde_json::to_vec(&legacy).unwrap());
        let mut legacy = ScimState::checked(legacy, &legacy_digest).unwrap();
        let leg_snap = legacy.snapshot(&config).unwrap();
        assert_eq!(leg_snap.users.len(), 2);
        assert!(
            leg_snap
                .users
                .iter()
                .all(|u| !u.active && u.aliases.is_empty())
        );
        assert_ne!(leg_snap.users[0].key, leg_snap.users[1].key);
        assert_ne!(leg_snap.users[0].token, leg_snap.users[1].token);

        // PATCH on an unrelated field (active = false) works on the legacy user.
        let leg1_v1 = etag(&legacy.users["leg1"]);
        let leg1_patched = changed_value(apply_mutation(
            &mut legacy,
            &Mutation {
                users: true,
                method: "PATCH".into(),
                id: Some("leg1".into()),
                version: Some(leg1_v1),
                idempotency: None,
                body: json!({
                    "schemas": [PATCH_SCHEMA],
                    "Operations": [{"op": "replace", "path": "active", "value": false}]
                }),
            },
            2,
            None,
        ));
        assert_eq!(leg1_patched["active"], false);
        // PATCH attempting to set a new malformed email is still rejected.
        let bad_email_patch = apply_mutation(
            &mut legacy,
            &Mutation {
                users: true,
                method: "PATCH".into(),
                id: Some("leg1".into()),
                version: Some(etag(&leg1_patched)),
                idempotency: None,
                body: json!({
                    "schemas": [PATCH_SCHEMA],
                    "Operations": [{"op": "replace", "path": "userName", "value": "b@@outside.test"}]
                }),
            },
            3,
            None,
        )
        .err()
        .unwrap();
        assert_eq!(
            (bad_email_patch.status, bad_email_patch.kind),
            (400, "invalidValue")
        );
        // PUT repairing the legacy email restores normal corporate membership.
        let leg2_v1 = etag(&legacy.users["leg2"]);
        changed_value(apply_mutation(
            &mut legacy,
            &Mutation {
                users: true,
                method: "PUT".into(),
                id: Some("leg2".into()),
                version: Some(leg2_v1),
                idempotency: None,
                body: json!({
                    "schemas": [USER_SCHEMA],
                    "userName": "ada@example.test",
                    "active": true
                }),
            },
            3,
            None,
        ));
        assert_eq!(
            legacy
                .snapshot(&config)
                .unwrap()
                .users
                .iter()
                .filter(|u| u.active)
                .count(),
            1
        );
        // DELETE removes the remaining legacy user cleanly.
        apply_mutation(
            &mut legacy,
            &Mutation {
                users: true,
                method: "DELETE".into(),
                id: Some("leg1".into()),
                version: Some(etag(&leg1_patched)),
                idempotency: None,
                body: Value::Null,
            },
            4,
            None,
        )
        .unwrap();
        assert_eq!(legacy.users.len(), 1);
    }

    #[test]
    fn validate_size_patch_add_and_equals_cleaned_match_semantics_including_unicode() {
        // 1. `validate_with` byte bound via `try_json_len` matches `serde_json::to_vec().len()`
        //    at exact 1 MiB and 1 MiB + 1 boundaries, including multibyte UTF-8.
        let mut group = json!({
            "id": "g1",
            "schemas": [GROUP_SCHEMA],
            "displayName": "žluťoučký-kůň",
            "members": []
        });
        let entry = json!({"value": "u0000000000000000000000000000000", "type": "User"});
        // Grow just below 1 MiB.
        let entry_bytes = serde_json::to_vec(&entry).unwrap().len() + 1;
        let base_bytes = serde_json::to_vec(&group).unwrap().len();
        let count = (1024 * 1024 - base_bytes - 64) / entry_bytes;
        let members = group["members"].as_array_mut().unwrap();
        for _ in 0..count {
            members.push(entry.clone());
        }
        // Pad displayName to land on exact 1 MiB (1_048_576 bytes).
        let current = serde_json::to_vec(&group).unwrap().len();
        let pad = 1024 * 1024 - current;
        let name = format!(
            "{}{}",
            group["displayName"].as_str().unwrap(),
            "a".repeat(pad)
        );
        group["displayName"] = Value::String(name);
        assert_eq!(
            fyrr_core::limits::try_json_len(&group).unwrap(),
            serde_json::to_vec(&group).unwrap().len()
        );
        assert_eq!(serde_json::to_vec(&group).unwrap().len(), 1024 * 1024);
        assert!(validate_with(&group, false, false).is_ok());

        // One extra byte exceeds 1 MiB -> 413 tooLarge.
        let mut over = group.clone();
        let over_name = format!("{}b", over["displayName"].as_str().unwrap());
        over["displayName"] = Value::String(over_name);
        assert_eq!(serde_json::to_vec(&over).unwrap().len(), 1024 * 1024 + 1);
        let err = validate_with(&over, false, false).unwrap_err();
        assert_eq!((err.status, err.kind), (413, "tooLarge"));

        // Only the server's version is outside the bound, even as it grows.
        for revision in [9, 10, u64::MAX] {
            group["meta"] = json!({"version": revision});
            assert!(validate_with(&group, false, false).is_ok());
            over["meta"] = group["meta"].clone();
            assert_eq!(validate_with(&over, false, false).unwrap_err().status, 413);
        }
        group["meta"]["extra"] = json!(true);
        assert_eq!(validate_with(&group, false, false).unwrap_err().status, 413);

        // 2. `PATCH add` deduplicates in O(M+A) preserving exact order, including
        //    object key-order differences, duplicates within `additions`, and non-ASCII.
        let mut existing_members: Vec<Value> = (0..2_000)
            .map(|i| json!({"value": format!("u-{i:04}"), "type": "User"}))
            .collect();
        existing_members.push(json!({"value": "ž-user", "type": "User"}));
        let group_res = normalize(
            &json!({
                "schemas": [GROUP_SCHEMA],
                "displayName": "team-ž",
                "members": existing_members
            }),
            false,
            "g-patch",
        )
        .unwrap();
        // Note reversed key order `{"type": "User", "value": ...}` for an existing member!
        let mut additions = vec![
            json!({"type": "User", "value": "u-0000"}),
            json!({"value": "new-1", "type": "User"}),
            json!({"type": "User", "value": "ž-user"}),
            json!({"type": "User", "value": "new-1"}),
            json!({"value": "new-ž", "type": "User"}),
        ];
        for i in 0..500 {
            additions.push(json!({"value": format!("u-{i:04}"), "type": "User"}));
        }
        let patched = patch(
            &group_res,
            &json!({
                "schemas": [PATCH_SCHEMA],
                "Operations": [{"op": "add", "path": "members", "value": additions}]
            }),
            false,
        )
        .unwrap();
        let got_members = patched["members"].as_array().unwrap();
        assert_eq!(got_members.len(), 2_003);
        assert_eq!(
            got_members[2_001],
            json!({"type": "User", "value": "new-1"})
        );
        assert_eq!(
            got_members[2_002],
            json!({"type": "User", "value": "new-ž"})
        );

        // `remove` with a `value` removes the entries it names and no others, also from a list
        // that a filter of the same request edited.
        let named = |list: &str, first: Value, value: Value| -> std::result::Result<Value, _> {
            let mut entries = json!([{"value": "a@x.test"}, {"value": "ž@x.test"}]);
            let mut resource = json!({"displayName": "team", "schemas": [GROUP_SCHEMA]});
            let users = list == "emails";
            if users {
                resource =
                    json!({"userName": "a@x.test", "active": true, "schemas": [USER_SCHEMA]});
                entries[0]["primary"] = json!(true);
            }
            resource[list] = entries;
            let mut last = json!({"op": "Remove", "path": list});
            if value != "absent" {
                last["value"] = value;
            }
            let mut ops = first.as_array().unwrap().clone();
            ops.push(last);
            let body = json!({"schemas": [PATCH_SCHEMA], "Operations": ops});
            let resource = normalize(&resource, users, "named").unwrap();
            let patched = patch(&resource, &body, users).map_err(|e| (e.status, e.kind))?;
            let left = patched.get(list).and_then(Value::as_array).cloned();
            let left = left.unwrap_or_default().into_iter();
            Ok(left.map(|mut entry| entry["value"].take()).collect())
        };
        let none = json!([]);
        for (list, foreign, other_case) in [
            ("members", "emails", json!(["a@x.test", "ž@x.test"])),
            ("emails", "members", json!(["a@x.test"])),
        ] {
            let filtered = json!([{"op": "replace", "path": format!(r#"{list}[value eq "a@x.test"].display"#), "value": "A"}]);
            for first in [&none, &filtered] {
                for (value, left) in [
                    (
                        json!([{"value": "ž@x.test", "$ref": null}]),
                        json!(["a@x.test"]),
                    ),
                    (
                        json!([{"value": "gone"}, {"value": "A@x.test"}]),
                        json!(["ž@x.test"]),
                    ),
                    (json!([{"value": "gone"}]), json!(["a@x.test", "ž@x.test"])),
                    // Only the directory's comparison of addresses takes these for one.
                    (json!([{"value": " Ž@x.test"}]), other_case.clone()),
                    (
                        json!([{"value": "a@x.test"}, {"value": "ž@x.test"}]),
                        none.clone(),
                    ),
                    (json!(null), none.clone()),
                    (json!("absent"), none.clone()),
                ] {
                    let got = named(list, first.clone(), value.clone());
                    assert_eq!(got, Ok(left), "{list} {first} {value}");
                }
                for value in [
                    none.clone(),
                    json!("a@x.test"),
                    json!({"value": "a@x.test"}),
                    json!(["a@x.test"]),
                    json!([{"value": "a@x.test"}, {"display": "A"}]),
                    json!([{"value": 1}]),
                    json!([{"value": ""}]),
                ] {
                    let got = named(list, first.clone(), value.clone());
                    assert_eq!(got, Err((400, "invalidValue")), "{list} {first} {value}");
                }
            }
            // `add` takes no single entry for a list, either.
            let single = json!([{"op": "add", "path": list, "value": {"value": "a@x.test"}}]);
            let got = named(list, single, json!("absent"));
            assert_eq!(got, Err((400, "invalidValue")), "{list}");
            // The other kind of resource has this list.
            let foreign = json!([{"op": "remove", "path": foreign, "value": [{"value": "gone"}]}]);
            let got = named(list, foreign, json!("absent"));
            assert_eq!(got, Err((400, "noTarget")), "{list}");
            // No list is left to name an entry of.
            let removed = json!([{"op": "remove", "path": list}]);
            let got = named(list, removed, json!([{"value": "a@x.test"}]));
            assert_eq!(got, Ok(none.clone()), "{list}");
        }

        // Filtered replacements may temporarily describe more than 4 MiB.
        // Later filters see the changes and can reduce the result before validation.
        let large = "ž".repeat(1100);
        let mut ops = json!({"schemas": [PATCH_SCHEMA], "Operations": [
            {"op": "replace", "path": r#"members[type eq "User"]"#,
                "value": {"value":"same", "type":"User", "extra":large}},
            {"op": "add", "path": r#"members[value eq "same"].display"#, "value":large}
        ]});
        let err = patch(&group_res, &ops, false).unwrap_err();
        assert_eq!((err.status, err.kind), (413, "tooLarge"));
        let changes = ops["Operations"].as_array_mut().unwrap();
        changes.push(json!({"op":"add", "path":"members", "value":[
            {"type":"User","value":"same","extra":large,"display":large},
            {"type":"User","value":"kept"},
            {"value":"kept","type":"User"}
        ]}));
        changes.push(json!({"op":"remove","path":r#"members[value eq "same"]"#}));
        changes
            .push(json!({"op":"add","path":"members", "value":[{"value":"kept","type":"User"}]}));
        let result = patch(&group_res, &ops, false).unwrap();
        assert_eq!(result["members"], json!([{"value":"kept","type":"User"}]));

        // 3. `equals_cleaned` matches `clean_name(a) == clean_name(b)` on ASCII,
        //    Unicode whitespace, multi-char case folding (`İ`), sharp S (`ẞ`/`ß`),
        //    and context-sensitive Greek final sigma (`ΟΔΥΣΣΕΥΣ` -> `οδυσσευς`).
        let samples = [
            "",
            "   \t\u{2003}",
            "ada@example.test",
            "Ada@EXAMPLE.TEST",
            " \u{00a0}Ada@EXAMPLE.TEST\u{2003} ",
            "ådå@example.test",
            "ÅDÅ@EXAMPLE.TEST",
            "  Žluťoučký@EXAMPLE.TEST ",
            "žluťoučký@example.test",
            "İ@example.test",
            "i\u{0307}@example.test",
            "ẞ@example.test",
            "ß@example.test",
            "ss@example.test",
            "ΟΔΥΣΣΕΥΣ@example.test",
            "οδυσσευς@example.test",
            "οδυσσευσ@example.test",
            "Σ@example.test",
            "σ@example.test",
            "ς@example.test",
        ];
        for a in samples {
            for b in samples {
                let cleaned_b = clean_name(b);
                assert_eq!(
                    equals_cleaned(a, &cleaned_b),
                    clean_name(a) == cleaned_b,
                    "mismatch for raw={a:?} vs target={b:?}"
                );
            }
        }

        // End-to-end uniqueness conflict across Unicode case variants.
        let mut state = ScimState::default();
        changed_value(apply_mutation(
            &mut state,
            &post_user(
                json!({"schemas": [USER_SCHEMA], "userName": "ΟΔΥΣΣΕΥΣ@example.test"}),
                None,
            ),
            1,
            None,
        ));
        let dup_sigma = apply_mutation(
            &mut state,
            &post_user(
                json!({"schemas": [USER_SCHEMA], "userName": "οδυσσευς@EXAMPLE.TEST", "displayName": "dup"}),
                None,
            ),
            2,
            None,
        )
        .err()
        .unwrap();
        assert_eq!((dup_sigma.status, dup_sigma.kind), (409, "uniqueness"));
        // Non-final sigma spelling is distinct under `str::to_lowercase`.
        changed_value(apply_mutation(
            &mut state,
            &post_user(
                json!({"schemas": [USER_SCHEMA], "userName": "οδυσσευσ@example.test"}),
                None,
            ),
            2,
            None,
        ));
    }
}

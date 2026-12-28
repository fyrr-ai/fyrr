use super::*;
use crate::commit::takes_row_key;
use crate::lease::rewritten;

/// How long a schema change waits for the lease: tries, and the pause between them.
const LEASE_WAIT_TRIES: u32 = 50;
const LEASE_WAIT: Duration = Duration::from_millis(100);

fn merge(into: &mut Value, patch: &Value) {
    match (into, patch) {
        (Value::Object(into), Value::Object(patch)) => {
            for (key, value) in patch {
                merge(into.entry(key.clone()).or_insert(Value::Null), value);
            }
        }
        (into, patch) => *into = patch.clone(),
    }
}

/// `base` with the request's settings laid over it.
pub(super) fn laid_over(
    base: &NamespaceSettings,
    request: Option<&Value>,
) -> Result<NamespaceSettings, WriterError> {
    let invalid = WriterError::SettingsInvalid;
    let mut value = serde_json::to_value(base).map_err(|_| invalid)?;
    if let Some(request) = request {
        // A setting this build does not know is refused, never dropped.
        if !NamespaceSettings::names_only_settings(request) {
            return Err(invalid);
        }
        merge(&mut value, request);
    }
    let mut settings: NamespaceSettings = serde_json::from_value(value).map_err(|_| invalid)?;
    // A request declares the model and dimension of its vectors. The profile
    // that binds them is derived unless the request sends it: a wrong one is
    // refused by the settings' validation, or differs from an existing namespace's.
    if let Some(embedding) = &mut settings.embedding
        && request.is_none_or(|request| request.pointer("/embedding/fingerprint").is_none())
    {
        embedding.fingerprint = embedding
            .settings
            .fingerprint(&embedding.model, embedding.dimensions);
    }
    // A request cannot make a namespace that the API does not write.
    if settings.namespace.write_api.is_none() {
        return Err(invalid);
    }
    settings.namespace.normalize_indexes();
    Ok(settings)
}

/// The settings of an existing namespace with the request's `settings` laid
/// over them. They may add attributes and set the indexes of attributes, and
/// nothing else: a removed attribute, a changed type or any other setting is
/// refused with its own error.
pub(super) fn changed_schema(
    current: &NamespaceSettings,
    request: Option<&Value>,
) -> Result<NamespaceSettings, WriterError> {
    // `null` is how a request says that an attribute goes.
    if request
        .and_then(|request| request.get("attributes")?.as_object())
        .is_some_and(|attributes| attributes.values().any(Value::is_null))
    {
        return Err(WriterError::AttributeRemoval);
    }
    if current.embedding.is_none() && request.is_some_and(|s| s.get("embedding").is_some()) {
        return Err(WriterError::NamespaceSettingsFixed);
    }
    let next = laid_over(current, request)?;
    crate::commit::check_schema_change(current, &next)?;
    if next != *current {
        // One that has it already goes on.
        check_settings(&next, takes_row_key(&next, Some(current)))?;
    }
    Ok(next)
}

/// Settings are held to the bounds of a configuration before anything is built
/// from them.
fn check_settings(settings: &NamespaceSettings, takes_row_key: bool) -> Result<(), WriterError> {
    if settings.validate().is_err() || takes_row_key {
        return Err(WriterError::SettingsInvalid);
    }
    Ok(())
}

/// The policy that `head` serves, of a namespace that the API writes.
pub(super) async fn writable_policy(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &object_store::path::Path,
    head: &ServingHead,
) -> Result<PolicyArtifact, ApiError> {
    let policy = crate::commit::rewritable_policy(config, store, root, head).await?;
    if policy.settings.namespace.write_api.is_none() {
        return Err(ApiError::NAMESPACE_NOT_WRITABLE);
    }
    Ok(policy)
}

/// The namespace a request was checked against, `incarnation`, is the one it is
/// written into: another may have taken its place since.
pub(super) fn same_namespace(head: &ServingHead, incarnation: &str) -> Result<()> {
    if head.incarnation == incarnation {
        Ok(())
    } else {
        Err(WriterError::NamespaceChanged)
    }
}

/// The namespace as it is served, when it exists, and the settings the request is
/// checked against: the namespace's with the schema the request asks for, or
/// those the request would create it with. Nothing is created or changed here.
pub(super) async fn resolve_namespace(
    config: &Config,
    requested: Option<&Value>,
) -> Result<(Option<(ServingHead, PolicyArtifact)>, NamespaceSettings), ApiError> {
    let Some(head) = fyrr_storage::optional_head(config).await? else {
        let mut base = config.namespace_settings();
        if base.embedding.is_none()
            && requested.is_some_and(|s| {
                s.get("embedding").is_some()
                    || s.get("vectors")
                        .and_then(Value::as_object)
                        .is_some_and(|v| !v.is_empty())
            })
        {
            base.embedding = Some(config.embedding.identity());
        }
        let settings = laid_over(&base, requested)?;
        check_settings(&settings, takes_row_key(&settings, None))?;
        return Ok((None, settings));
    };
    rewritten::<ServingHead>(head.schema_version)?;
    let (store, root) = fyrr_storage::namespace_store(config)?;
    let policy = writable_policy(config, store.as_ref(), &root, &head).await?;
    let settings = match requested {
        // Validated as they were read, so their fingerprint is that of their
        // profile and no attribute index is the default: `changed_schema`
        // would only rebuild the same settings through JSON.
        None => policy.settings.clone(),
        Some(_) => changed_schema(&policy.settings, requested)?,
    };
    Ok((Some((head, policy)), settings))
}

/// The attributes in the order of the table's columns, which is the order they
/// were added in. A fragment names its columns by position, so the columns of
/// the rows follow it, whatever the order of the names. A table that does not
/// exist yet is created with them in name order.
pub(super) async fn attribute_order(
    config: &Config,
    head: Option<&ServingHead>,
) -> Result<Vec<String>, ApiError> {
    // The vector attributes are columns of the table too, after the typed ones
    // it was created with.
    let (attributes, vectors) = (
        &config.namespace.settings.attributes,
        &config.namespace.settings.vectors,
    );
    let declared = |name: &String| attributes.contains_key(name) || vectors.contains_key(name);
    let mut order = Vec::new();
    if let Some(head) =
        head.filter(|head| head.content.is_some() && !(attributes.is_empty() && vectors.is_empty()))
    {
        let dataset = fyrr_storage::pinned(config, head).await?;
        order.extend(
            dataset
                .schema()
                .fields
                .iter()
                .filter(|field| declared(&field.name))
                .map(|field| field.name.clone()),
        );
    }
    let missing: Vec<_> = attributes
        .keys()
        .chain(vectors.keys())
        .filter(|name| !order.contains(name))
        .cloned()
        .collect();
    order.extend(missing);
    Ok(order)
}

/// Publishes the attributes `added` to the schema of the namespace, as a request
/// that carries only a schema does. The first attribute committed under a name
/// decides its type: one that a request inferred another type for meanwhile is
/// refused.
pub(super) async fn add_inferred(
    access: &SchemaAccess,
    config: &Config,
    head: &ServingHead,
    added: &AttributeSchema,
) -> Result<(), ApiError> {
    change_schema_waiting(access, config, &head.incarnation, |current| {
        let mut next = current.clone();
        for (name, kind) in added {
            if next
                .namespace
                .attributes
                .entry(name.clone())
                .or_insert(*kind)
                != kind
            {
                return Err(WriterError::AttributeTypeChange);
            }
        }
        // Another request may have filled the schema meanwhile.
        if next.namespace.attributes.len() > fyrr_core::limits::schema::MAX_ATTRIBUTES {
            return Err(WriterError::SettingsInvalid);
        }
        Ok(next)
    })
    .await
    .map_err(|error| match error {
        WriterError::AttributeTypeChange => ApiError::ATTRIBUTE_TYPE_MISMATCH,
        other => other.into(),
    })
}

/// A fragment names its columns by position, so rows laid out in another order
/// than the table's would put their values in the wrong attributes. When another
/// writer added columns first, nothing is written (`503 busy`; the request is sent
/// again).
pub(super) fn columns_unchanged(predicted: &[String], actual: &[String]) -> Result<(), ApiError> {
    if predicted == actual {
        Ok(())
    } else {
        Err(ApiError::BUSY)
    }
}

#[derive(Clone, Debug)]
pub(super) struct SchemaAccess {
    pub(super) scheduler: Arc<crate::scheduler::Scheduler>,
    pub(super) stop: tokio_util::sync::CancellationToken,
}

/// Changes the schema of the namespace under the lease. The committer holds the
/// lease while it publishes, and a request it answered may not have released it
/// yet: it waits for it a moment. A namespace that was replaced since `incarnation`
/// is refused.
/// Maintenance gives it up at its next boundary.
/// Boxed: the future of `execute` is at the compiler's depth limit.
pub(super) fn change_schema_waiting<'a>(
    access: &'a SchemaAccess,
    config: &'a Config,
    incarnation: &'a str,
    change: impl Fn(&NamespaceSettings) -> Result<NamespaceSettings> + Send + Sync + 'a,
) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let deadline = tokio::time::Instant::now() + execute::ANSWER_DEADLINE;
        let mut waited = 0;
        let mut waits = None;
        loop {
            if access.stop.is_cancelled() {
                return Err(WriterError::RuntimeUnavailable);
            }
            let changed = crate::commit::change_schema(config, |held, current| {
                if access.stop.is_cancelled() {
                    return Err(WriterError::RuntimeUnavailable);
                }
                same_namespace(held, incarnation)?;
                change(current)
            })
            .await;
            match changed {
                Err(WriterError::CommitterBusy) if waited < LEASE_WAIT_TRIES => {
                    waited += 1;
                    let waiter = waits.get_or_insert_with(|| {
                        access.scheduler.wait_for_schema(&config.namespace.name)
                    });
                    // Only cancel the wait. An in-flight publication must finish.
                    tokio::select! {
                        biased;
                        () = access.stop.cancelled() => return Err(WriterError::RuntimeUnavailable),
                        () = tokio::time::sleep_until(deadline) => return Err(WriterError::CommitterBusy),
                        () = waiter.retry_after(LEASE_WAIT) => {}
                    }
                }
                other => break other,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The name of a row's key is refused wherever a request declares it, before
    /// the namespace exists.
    #[tokio::test]
    async fn a_namespace_that_takes_the_name_of_the_row_key_is_not_created() {
        let (config, root) = crate::lease::tests::local_config("row-key");
        let resolve = async |settings: Value| {
            resolve_namespace(&config, Some(&settings))
                .await
                .map(|(existing, _)| existing.is_none())
                .map_err(|ApiError(status, code)| (status, code))
        };
        for (taken, free) in [
            (
                json!({"attributes": {"sections": "int"}}),
                json!({"attributes": {"section": "int"}}),
            ),
            (
                json!({"vectors": {"sections": {"dimensions": 16}}}),
                json!({"vectors": {"section": {"dimensions": 16}}}),
            ),
            (
                json!({"write_api": {"text_attribute": "sections"}}),
                json!({"write_api": {"text_attribute": "section"}}),
            ),
            (
                json!({"attributes": {"id": "int"}}),
                json!({"attributes": {"key": "int"}}),
            ),
            (
                json!({"vectors": {"id": {"dimensions": 16}}}),
                json!({"vectors": {"key": {"dimensions": 16}}}),
            ),
            (
                json!({"write_api": {"text_attribute": "id"}}),
                json!({"write_api": {"text_attribute": "key"}}),
            ),
        ] {
            let writable = |settings: &Value| {
                let mut writable = json!({"write_api": {}});
                merge(&mut writable, settings);
                writable
            };
            assert_eq!(resolve(writable(&free)).await, Ok(true), "{free}");
            assert_eq!(
                resolve(writable(&taken)).await,
                Err((400, "settings_invalid")),
                "{taken}"
            );
        }
        // A request cannot create a namespace that the API does not write.
        assert_eq!(resolve(json!({})).await, Err((400, "settings_invalid")));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Creates a namespace of the write API on local storage with what
    /// `requested` adds to the settings of the configuration.
    async fn created(config: &Config, requested: Value) -> NamespaceSettings {
        let mut base = config.namespace_settings();
        // The connector columns of a configuration without a write API.
        base.namespace.attributes.clear();
        base.namespace.attribute_indexes.clear();
        let settings = laid_over(&base, Some(&requested)).unwrap();
        crate::commit::create_with(config, settings.clone())
            .await
            .unwrap();
        settings
    }

    /// A request without settings takes the stored ones, in every member: they
    /// are what a schema change that asks for nothing would make of them.
    #[tokio::test]
    async fn a_write_without_settings_takes_the_stored_ones() {
        let (mut config, root) = crate::lease::tests::local_config("stored-settings");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let dimensions = config.embedding.dimensions;
        let stored = created(
            &config,
            json!({
                "embedding": {"settings": {
                    "roles": {"document": {"prefix": "d: "}, "query": {"input_type": "query"}},
                    "send_dimensions": true,
                }},
                "rerank": {"model": "r", "candidates": 9, "weight": 0.1, "text_chars": 500},
                "retrieval": {"dense_weight": 0.3, "source_cap": 0, "max_documents": 10},
                "fts_positions": true,
                "analyzer": {"language": "english", "ascii_folding": true},
                "dense_metric": "dot",
                "dense_element": "f16",
                "attributes": {"title": "string", "tags": {"array": "string"}, "rank": "float"},
                "attribute_indexes": {
                    "title": {"full_text": true, "analyzer": {}},
                    "rank": {"index": false},
                },
                "vectors": {"summary": {"dimensions": dimensions, "from": "title"}},
                "write_api": {"text_attribute": "body", "open": true},
            }),
        )
        .await;
        let (existing, settings) = resolve_namespace(&config, None).await.unwrap();
        let (_, policy) = existing.unwrap();
        assert_eq!(settings, stored);
        assert_eq!(settings, policy.settings);
        assert_eq!(changed_schema(&policy.settings, None).unwrap(), settings);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// What the settings of an ordinary write cost, with few and with many
    /// attributes: the whole read of the namespace, and beside it a schema
    /// change that asks for nothing and a clone of the settings. Optimized:
    /// `CARGO_PROFILE_DEV_OPT_LEVEL=2 mbx test --locked -p fyrr-writer
    /// --features fyrr-reader/test-store --lib -- --ignored --nocapture
    /// write_settings_timing`
    #[tokio::test]
    #[ignore = "a timing run, not a check"]
    #[allow(clippy::print_stdout)]
    async fn write_settings_timing() {
        const RUNS: usize = 4001;
        fn median(mut times: Vec<Duration>) -> Duration {
            times.sort_unstable();
            times[times.len() / 2]
        }
        fn timed<T>(mut work: impl FnMut() -> T) -> Duration {
            median(
                (0..RUNS)
                    .map(|_| {
                        let started = std::time::Instant::now();
                        std::hint::black_box(work());
                        started.elapsed()
                    })
                    .collect(),
            )
        }
        for count in [0, 8, 128] {
            let (mut config, root) = crate::lease::tests::local_config("settings-timing");
            config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
            let attributes: serde_json::Map<_, _> = (0..count)
                .map(|n| (format!("attribute_{n:03}"), json!("string")))
                .collect();
            let requested = json!({"write_api": {}, "attributes": attributes});
            let stored = created(&config, requested).await;
            let mut resolved = Vec::with_capacity(RUNS);
            for _ in 0..RUNS {
                let started = std::time::Instant::now();
                std::hint::black_box(resolve_namespace(&config, None).await.unwrap());
                resolved.push(started.elapsed());
            }
            println!(
                "{count} attributes: resolve_namespace {:?}, changed_schema {:?}, clone {:?}",
                median(resolved),
                timed(|| changed_schema(std::hint::black_box(&stored), None).unwrap()),
                timed(|| std::hint::black_box(&stored).clone()),
            );
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    fn generated_json(rng: &mut fyrr_test_support::testgen::Rng, depth: u32) -> Value {
        match rng.below(if depth < 3 { 7 } else { 5 }) {
            0 => Value::Null,
            1 => json!(rng.chance(0.5)),
            2 => json!(*rng.pick(&[0, 1, -1, i64::MAX])),
            3 => json!(rng.text(3)),
            4 => json!(1.5),
            5 => Value::Array(
                (0..rng.below(3))
                    .map(|_| generated_json(rng, depth + 1))
                    .collect(),
            ),
            _ => Value::Object(
                (0..rng.below(4))
                    .map(|_| {
                        let key = rng.pick(&["a", "b", "c", "embedding"]).to_string();
                        (key, generated_json(rng, depth + 1))
                    })
                    .collect(),
            ),
        }
    }

    /// Whether every member that `patch` sets reads in `merged` as the patch
    /// sets it: an object member by member, anything else as a whole.
    fn sets(merged: &Value, patch: &Value) -> bool {
        match (merged, patch) {
            (Value::Object(merged), Value::Object(patch)) => patch
                .iter()
                .all(|(key, value)| merged.get(key).is_some_and(|m| sets(m, value))),
            (_, Value::Object(_)) => false,
            _ => merged == patch,
        }
    }

    /// Whether `merged` holds every member of `base` that `patch` does not set,
    /// at every depth, and no member that neither has.
    fn keeps(merged: &Value, base: &Value, patch: &Value) -> bool {
        let (Value::Object(merged), Value::Object(base), Value::Object(patch)) =
            (merged, base, patch)
        else {
            return true;
        };
        merged
            .keys()
            .all(|key| base.contains_key(key) || patch.contains_key(key))
            && base.iter().all(|(key, value)| match patch.get(key) {
                None => merged.get(key) == Some(value),
                Some(set) => merged.get(key).is_some_and(|m| keeps(m, value, set)),
            })
    }

    /// Generated settings laid over generated settings: every member the
    /// request sets reads as it sets it, every other member of the base is
    /// kept, laying the same request over again changes nothing, and an empty
    /// request or the base itself changes nothing.
    #[test]
    fn a_request_laid_over_settings_sets_its_members_and_keeps_the_rest() {
        let mut rng = fyrr_test_support::testgen::Rng::new(10);
        for case in 0..20_000 {
            let base = generated_json(&mut rng, 0);
            let patch = generated_json(&mut rng, 0);
            let mut merged = base.clone();
            merge(&mut merged, &patch);
            let context = format!("case {case}: {patch} over {base} is {merged}");
            assert!(sets(&merged, &patch), "{context}");
            assert!(keeps(&merged, &base, &patch), "{context}");
            let mut again = merged.clone();
            merge(&mut again, &patch);
            assert_eq!(again, merged, "{context}");
            let mut itself = base.clone();
            merge(&mut itself, &base);
            assert_eq!(itself, base, "{context}");
            if base.is_object() {
                let mut empty = base.clone();
                merge(&mut empty, &json!({}));
                assert_eq!(empty, base, "{context}");
            }
        }
    }
}

use super::*;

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
    let invalid = WriterError::PublicationInvalid;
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
    if request.is_none_or(|request| request.pointer("/embedding/fingerprint").is_none()) {
        let embedding = &mut settings.embedding;
        embedding.fingerprint = embedding
            .settings
            .fingerprint(&embedding.model, embedding.dimensions);
    }
    // A request cannot make a namespace that the API does not write.
    if settings.namespace.write_api.is_none() {
        return Err(invalid);
    }
    // An option that is the default is not an entry: a schema has one spelling.
    settings
        .namespace
        .attribute_indexes
        .retain(|_, options| *options != fyrr_core::attributes::AttributeIndex::default());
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
    let next = laid_over(current, request)?;
    crate::commit::check_schema_change(current, &next)?;
    if next != *current
        && (next.validate().is_err() || next.namespace.attributes.contains_key("id"))
    {
        return Err(WriterError::PublicationInvalid);
    }
    Ok(next)
}

/// The attributes in the order of the table's columns, which is the order they
/// were added in. A fragment names its columns by position, so the columns of
/// the rows follow it, whatever the order of the names. A table that does not
/// exist yet is created with them in name order.
pub(super) async fn attribute_order(
    config: &Config,
    head: Option<&fyrr_core::publication::ServingHead>,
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
        let dataset = fyrr_reader::storage::pinned(config, head).await?;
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
/// that carries only a schema does, and returns the head and the policy that
/// serve them. The first attribute committed under a name decides its type: one
/// that a request inferred another type for meanwhile is refused. The rows of
/// the request were laid out in the column order `predicted`, from the schema as
/// it was read: when another writer added columns first, the table's order
/// differs and nothing is written (`503 busy`; the request is sent again).
/// Boxed: the future of `execute` is at the compiler's depth limit.
pub(super) fn add_inferred<'a>(
    process: &'a Config,
    config: &'a Config,
    head: &'a fyrr_core::publication::ServingHead,
    added: &'a AttributeSchema,
    predicted: Option<&'a [String]>,
) -> futures::future::BoxFuture<
    'a,
    Result<(fyrr_core::publication::ServingHead, PolicyArtifact), ApiError>,
> {
    Box::pin(async move {
        change_schema_waiting(process, &head.incarnation, |current| {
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
                return Err(WriterError::PublicationInvalid);
            }
            Ok(next)
        })
        .await
        .map_err(|error| match error {
            WriterError::AttributeTypeChange => ApiError(400, "attribute_type_mismatch"),
            other => other.into(),
        })?;
        let (store, root) = fyrr_reader::storage::namespace_store(config)?;
        let current = fyrr_reader::storage::optional_head(config)
            .await?
            .ok_or(ApiError(503, "unavailable"))?;
        // The namespace the request was checked against is the one it is written
        // into: it may have been deleted and created again since the lease was freed.
        if current.incarnation != head.incarnation {
            return Err(ApiError(409, "namespace_changed"));
        }
        if let Some(predicted) = predicted {
            columns_unchanged(predicted, &attribute_order(config, Some(&current)).await?)?;
        }
        let policy = fyrr_reader::storage::artifact(store.as_ref(), &root, &current.policy).await?;
        Ok((current, policy))
    })
}

/// A fragment names its columns by position, so rows laid out in another order
/// than the table's would put their values in the wrong attributes.
pub(super) fn columns_unchanged(predicted: &[String], actual: &[String]) -> Result<(), ApiError> {
    if predicted == actual {
        Ok(())
    } else {
        Err(ApiError(503, "busy"))
    }
}

/// Changes the schema of the namespace under the lease. The committer holds the
/// lease while it publishes, and a request it answered may not have released it
/// yet: it waits for it a moment. A namespace that was replaced since `incarnation`
/// is refused.
/// Boxed: the future of `execute` is at the compiler's depth limit.
pub(super) fn change_schema_waiting<'a>(
    config: &'a Config,
    incarnation: &'a str,
    change: impl Fn(&NamespaceSettings) -> Result<NamespaceSettings> + Send + Sync + 'a,
) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let mut waited = 0;
        loop {
            let changed = crate::commit::change_schema(config, |held, current| {
                if held.incarnation != incarnation {
                    return Err(WriterError::NamespaceChanged);
                }
                change(current)
            })
            .await;
            match changed {
                Err(WriterError::CommitterBusy) if waited < LEASE_WAIT_TRIES => {
                    waited += 1;
                    tokio::time::sleep(LEASE_WAIT).await;
                }
                other => break other,
            }
        }
    })
}

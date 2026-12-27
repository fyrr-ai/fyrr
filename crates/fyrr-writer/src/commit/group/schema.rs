//! A schema change on a namespace that exists: attributes are added and the
//! indexes of attributes are switched on or off. It is one publication, so a
//! reader keeps the version it serves until the head holds the new schema.

use super::*;
use fyrr_core::attributes::possible_indexes;

/// Whether `next` is `current` with attributes added and attribute indexes
/// set: nothing else of the settings changes, and an attribute is neither
/// removed nor given another type, which would change what its stored values mean.
pub(crate) fn check_schema_change(
    current: &NamespaceSettings,
    next: &NamespaceSettings,
) -> Result<()> {
    let mut rest = next.clone();
    rest.namespace
        .attributes
        .clone_from(&current.namespace.attributes);
    rest.namespace
        .attribute_indexes
        .clone_from(&current.namespace.attribute_indexes);
    if rest != *current {
        return Err(WriterError::NamespaceSettingsFixed);
    }
    for (name, kind) in &current.namespace.attributes {
        match next.namespace.attributes.get(name) {
            None => return Err(WriterError::AttributeRemoval),
            Some(other) if other != kind => return Err(WriterError::AttributeTypeChange),
            Some(_) => {}
        }
    }
    Ok(())
}

/// Publishes the namespace with the settings `change` makes of the ones it has
/// under the lease, so that two changes at once both apply. `change` also sees
/// the head, to refuse a namespace that is not the one the request was made
/// for. A new attribute is a column that reads null
/// for the rows already stored. An index switched off is dropped with the
/// publication; one switched on is built by the next maintenance, and a filter
/// on its attribute is a scan until then.
pub(crate) async fn change_schema(
    config: &Config,
    change: impl FnOnce(&ServingHead, &NamespaceSettings) -> Result<NamespaceSettings> + Send,
) -> Result<()> {
    LeaseGuard::with(config, |lease| async move {
        let (store, root) = namespace_store(config)?;
        let mut head = lease.head().await?;
        crate::io::check_hashing_key(config, head.hashing_key_mac.as_deref())?;
        let current = rewritable_policy(config, store.as_ref(), &root, &head).await?;
        // Judged under the lease, against the policy the head serves.
        if current.read_only {
            return Err(WriterError::NamespaceReadOnly);
        }
        // Before the first publication every envelope that waits was prepared
        // with the settings the table is to be created from: they stay fixed.
        if head.content.is_none() {
            return Err(WriterError::NamespaceNotPublished);
        }
        let next = change(&head, &current.settings)?;
        check_schema_change(&current.settings, &next)?;
        if current.settings == next {
            return Ok(());
        }
        let config = &config
            .with_settings(&next)
            .ok_or(WriterError::ConfigurationInvalid)?;
        let mut policy = current;
        policy.settings = next;
        policy.generation = head
            .policy
            .generation
            .checked_add(1)
            .ok_or(WriterError::PolicyGenerationOverflow)?;
        head.policy = crate::prepare::put_generation(
            store.as_ref(),
            &root,
            "policy",
            policy.generation,
            &policy,
        )
        .await?;
        let mut work = native::ContentWork::open(config, &lease, &head, false).await?;
        let dataset = work
            .dataset
            .as_mut()
            .ok_or(WriterError::PublicationInvalid)?;
        Box::pin(add_attribute_columns(
            config,
            &lease,
            dataset,
            &mut work.lineage,
            None,
        ))
        .await?;
        drop_attribute_indexes(config, &lease, dataset, &mut work.lineage).await?;
        publish(
            config,
            &lease,
            dataset,
            head,
            work.lineage,
            PublishOptions {
                has_hidden: Some(!policy.hidden_documents.is_empty()),
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    })
    .await
}

/// Drops the indexes of the attributes that the settings no longer ask for.
pub(crate) async fn drop_attribute_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
) -> Result<()> {
    let built: BTreeSet<_> = dataset
        .load_indices()
        .await?
        .iter()
        .map(|index| index.name.clone())
        .collect();
    for name in switched_off(config, &built) {
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.drop_index(&name),
            WriterError::IndexBuildFailed,
        )
        .await?;
        record_transaction(dataset, lineage, before).await?;
    }
    Ok(())
}

/// The attribute indexes among `built` that the settings have switched off:
/// those [`drop_attribute_indexes`] drops, in the order it drops them.
pub(crate) fn switched_off(config: &Config, built: &BTreeSet<String>) -> Vec<String> {
    let wanted: BTreeSet<_> = fyrr_reader::search::attribute_indexes(
        &config.namespace.settings.attributes,
        &config.namespace.settings.attribute_indexes,
    )
    .map(|(_, name, _)| name)
    .collect();
    possible_indexes(&config.namespace.settings.attributes)
        .map(|(_, _, _, name)| name)
        .filter(|name| built.contains(name) && !wanted.contains(name))
        .collect()
}

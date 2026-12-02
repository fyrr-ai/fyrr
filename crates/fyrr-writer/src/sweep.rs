//! The namespaces that nobody writes to: `writer serve` looks for those whose
//! maintenance is due, by reads alone, beside what it does.
use crate::maintenance::{Due, age, due};
use crate::{Result, WriterError};
use chrono::{DateTime, Utc};
use fyrr_core::config::{Config, is_namespace_name};
use fyrr_core::limits::VERSION_GRACE;
use fyrr_core::publication::ServingHead;
use fyrr_reader::storage::{deployment_root, list_namespaces, namespace_store, optional_head};
use tokio::sync::mpsc;

/// A namespace whose maintenance is due.
pub(crate) struct Found {
    pub(crate) namespace: String,
    pub(crate) due: Due,
    /// When its last maintenance was complete.
    pub(crate) completed: Option<DateTime<Utc>>,
}

/// Looks at the namespaces of the deployment at the start and then, at a
/// `writer.commit.coalescing_timer`, once per `VERSION_GRACE`: nothing is due by age
/// sooner. It reads no further ahead than the committer takes what it finds.
pub(crate) async fn run(config: Config, found: mpsc::Sender<Found>) {
    let mut timer = tokio::time::interval(config.writer.commit.coalescing_timer.as_duration());
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last: Option<DateTime<Utc>> = None;
    loop {
        timer.tick().await;
        // A clock stepped back leaves the last time in the future.
        if last.is_some_and(|at| age(at).is_some_and(|age| age < VERSION_GRACE)) {
            continue;
        }
        last = Some(fyrr_core::clock::now());
        pass(&config, &found).await;
    }
}

/// What cannot be read is looked at again the next time.
#[allow(clippy::print_stderr)]
async fn pass(config: &Config, found: &mpsc::Sender<Found>) {
    let names = match list(config).await {
        Ok(names) => names,
        Err(error) => {
            eprintln!("writer_service event=sweep_failed code={}", error.as_str());
            return;
        }
    };
    let mut unread = 0;
    for name in names {
        // The timer of the committer judges the configured namespace.
        if name == config.namespace.name || !is_namespace_name(&name) {
            continue;
        }
        match look(&crate::write_api::named(config, &name)).await {
            Ok(None) => {}
            Ok(Some(of)) => {
                if found.send(of).await.is_err() {
                    return;
                }
            }
            Err(_) => unread += 1,
        }
    }
    if unread > 0 {
        eprintln!("writer_service event=sweep_incomplete unread={unread}");
    }
}

async fn list(config: &Config) -> Result<Vec<String>> {
    let (store, root) = namespace_store(config)?;
    Ok(list_namespaces(store.as_ref(), &deployment_root(&root), &[]).await?)
}

/// Whether maintenance of the namespace of `config` is due, from its head and the served
/// manifest alone. One that is being written is not looked at, nor is one that this
/// process cannot maintain: of connector sources, which it does not know, or of a newer release.
async fn look(config: &Config) -> Result<Option<Found>> {
    let name = &config.namespace.name;
    let Some(head) = optional_head(config).await? else {
        return Ok(None);
    };
    let leased = head.lease.as_ref();
    if head.namespace != *name
        || crate::lease::rewritten::<ServingHead>(head.schema_version).is_err()
        || leased.is_some_and(|lease| lease.expires_at > fyrr_core::clock::now())
    {
        return Ok(None);
    }
    let (store, root) = namespace_store(config)?;
    let manifest = match crate::commit::rewritable_manifest(store.as_ref(), &root, &head).await {
        Ok(Some(manifest)) => manifest,
        Ok(None) | Err(WriterError::NewerReleaseRequired) => return Ok(None),
        Err(error) => return Err(error),
    };
    if manifest.settings.namespace.write_api.is_none() {
        return Ok(None);
    }
    // Those of the policy, but for an attribute index that is to be built: the turn reads them.
    let Some(config) = config.with_settings(&manifest.settings) else {
        return Ok(None);
    };
    let due = due(&config, &manifest);
    Ok(due.any().then(|| Found {
        namespace: name.clone(),
        due,
        completed: manifest.maintenance_completed_at,
    }))
}

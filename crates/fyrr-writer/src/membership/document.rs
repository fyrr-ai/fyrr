//! Publish document withdrawals independently of the content revision.
use crate::{Result, WriterError, apply, commit, io, lease::LeaseGuard};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::mcp::DocumentKey;
use fyrr_core::publication::{HiddenRows, PolicyArtifact, ServingHead};
use fyrr_storage::{namespace_store, pinned, sql};
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq, Eq, clap::Subcommand)]
pub enum DocumentAction {
    /// Hide every revision of a document from all readers.
    Hide(Selector),
    /// Restore the document's normal access checks.
    Show(Selector),
    /// List hidden source and root IDs.
    List,
}

#[derive(Debug, Clone, PartialEq, Eq, clap::Args)]
pub struct Selector {
    /// Source ID. Use with --root-id.
    #[arg(long, required_unless_present = "url", requires = "root_id", value_parser = identifier)]
    pub(super) source: Option<String>,
    /// Exact document ID in the source.
    #[arg(long, requires = "source", value_parser = identifier)]
    pub(super) root_id: Option<String>,
    /// Exact source URL of one published document.
    #[arg(long, conflicts_with_all = ["source", "root_id"], value_parser = source_url)]
    pub(super) url: Option<String>,
}

pub(super) fn identifier(text: &str) -> Result<String, String> {
    fyrr_core::limits::check_id("identifier", text)?;
    Ok(text.to_owned())
}

fn source_url(text: &str) -> Result<String, String> {
    let lookup = fyrr_core::mcp::FetchInput {
        uri: Some(text.to_owned()),
        source_id: None,
        root_id: None,
        documents: None,
        cursor: None,
        window: None,
        deadline_ms: None,
    };
    lookup
        .validate()
        .map_err(|_| "expected a valid source URL".to_owned())?;
    Ok(text.trim().to_owned())
}

impl Selector {
    async fn resolve(&self, config: &Config, head: &ServingHead) -> Result<DocumentKey> {
        if let (Some(source), Some(root)) = (&self.source, &self.root_id) {
            return Ok(DocumentKey {
                source_id: source.clone(),
                root_id: root.clone(),
            });
        }
        let url = self
            .url
            .as_deref()
            .ok_or(WriterError::ConfigurationInvalid)?;
        if head.content.is_none() {
            return Err(WriterError::DocumentUrlNotUnique);
        }
        let dataset = pinned(config, head).await?;
        let mut rows = dataset
            .scan()
            .filter(&format!("source_uri={}", sql(url)))?
            .project(&["source_id", "root_id"])?
            .try_into_stream()
            .await?;
        let mut found = None;
        while let Some(batch) = rows.try_next().await? {
            let sources = apply::strings(&batch, "source_id")?;
            let roots = apply::strings(&batch, "root_id")?;
            for row in 0..batch.num_rows() {
                let source = sources.value(row);
                if source.starts_with(fyrr_core::connector::STATE_SOURCE_PREFIX) {
                    continue;
                }
                let key = found.get_or_insert_with(|| DocumentKey {
                    source_id: source.to_owned(),
                    root_id: roots.value(row).to_owned(),
                });
                if key.source_id != source || key.root_id != roots.value(row) {
                    return Err(WriterError::DocumentUrlNotUnique);
                }
            }
        }
        found.ok_or(WriterError::DocumentUrlNotUnique)
    }
}

/// Use the same Lance row IDs that reader admission consumes. A partial mask
/// would expose rows, so omit the whole optimization when it exceeds the cap.
pub(crate) async fn hidden_rows(
    dataset: &lance::Dataset,
    policy: &PolicyArtifact,
) -> Result<Option<HiddenRows>> {
    use arrow_array::{Array, UInt64Array};
    let predicate = fyrr_storage::hidden_predicate(policy);
    let mut scan = dataset.scan();
    scan.project::<&str>(&[])?
        .with_row_id()
        .filter(&predicate)?
        .limit(Some((HiddenRows::MAX_ROWS + 1) as i64), None)?;
    let mut stream = scan.try_into_stream().await?;
    let mut ids = lance::dataset::scanner::RowAddrTreeMap::new();
    let mut count = 0;
    while let Some(batch) = stream.try_next().await? {
        let column = batch
            .column_by_name("_rowid")
            .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
            .filter(|a| a.null_count() == 0)
            .ok_or(WriterError::PublicationInvalid)?;
        count += column.len() as u64;
        if count > HiddenRows::MAX_ROWS {
            return Ok(None);
        }
        ids.extend(column.values().iter().copied());
    }
    // Scan batches need not arrive in address order. Lance returns sorted,
    // merged runs within each fragment, even across batch boundaries.
    let mut ranges = Vec::new();
    for (fragment, offsets) in ids.iter_runs() {
        if ranges.len() == HiddenRows::MAX_RANGES {
            return Ok(None);
        }
        let base = u64::from(fragment) << 32;
        let start = base + u64::from(*offsets.start());
        let last = base + u64::from(*offsets.end());
        ranges.push([
            start,
            last.checked_add(1).ok_or(WriterError::PublicationInvalid)?,
        ]);
    }
    Ok(Some(HiddenRows {
        dataset_version: dataset.version().version,
        ranges,
    }))
}

pub(crate) async fn run(config: &Config, action: &DocumentAction) -> Result<Value> {
    let (store, root) = namespace_store(config)?;
    let (selector, hide) = match action {
        DocumentAction::Hide(selector) => (selector, true),
        DocumentAction::Show(selector) => (selector, false),
        DocumentAction::List => {
            let head = fyrr_storage::head_in(store.as_ref(), &root)
                .await?
                .ok_or(WriterError::NamespaceUnavailable)?;
            let policy = io::policy_in(config, store.as_ref(), &root, &head).await?;
            return Ok(json!(policy.hidden_documents));
        }
    };
    LeaseGuard::with_unscanned(config, |lease| async move {
        let head = lease.head().await?;
        let mut policy = commit::rewritable_policy(config, store.as_ref(), &root, &head).await?;
        let key = selector.resolve(config, &head).await?;
        let changed = if hide {
            policy.hidden_documents.insert(key)
        } else {
            policy.hidden_documents.remove(&key)
        };
        if policy.hidden_documents.len() > PolicyArtifact::MAX_HIDDEN_DOCUMENTS {
            return Err(WriterError::HiddenDocumentsFull);
        }
        let schema_version = policy.publication_version();
        if changed {
            policy.schema_version = schema_version;
            policy.hidden_rows = if head.content.is_some() && !policy.hidden_documents.is_empty() {
                hidden_rows(&pinned(config, &head).await?, &policy).await?
            } else {
                None
            };
            commit::publish_policy(config, &lease, head, policy).await?;
        }
        Ok(json!({"changed":changed,"schema_version":schema_version}))
    })
    .await
}

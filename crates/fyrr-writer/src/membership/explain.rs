//! Writer-only diagnosis. Return only closed reasons and publication coordinates.
use super::{grants, input};
use crate::{Result, WriterError, apply, commit, io};
use arrow_array::BooleanArray;
use futures::TryStreamExt;
use fyrr_core::config::{Config, DirectoryProvider, PermissionsMode};
use fyrr_core::connector::{API_SOURCE_ID, SyncKind};
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::envelope::{DocumentIntent, EnvelopePayload};
use fyrr_core::identity::{IdentityInputKind, IndexedIdentity};
use fyrr_core::publication::{PolicyArtifact, ServingHead};
use fyrr_storage::{Hasher, namespace_store, sql};
use std::collections::BTreeSet;
use std::sync::Arc;

type Answer = (&'static str, &'static str);
const UNKNOWN: Answer = (
    "unknown",
    "Check the source scope, root ID and sync history.",
);
const URL: Answer = (
    "unknown",
    "Use the source and root ID. The URL must identify one published document.",
);

#[derive(Debug, Clone, PartialEq, Eq, clap::Parser)]
pub struct Explain {
    /// Canonical person, as for identity.stdio_user.
    #[arg(long, value_parser = explain_id)]
    person: String,
    /// Configured source ID. Use with --root-id.
    #[arg(long, required_unless_present = "url", requires = "root_id", value_parser = explain_id)]
    source: Option<String>,
    /// Exact document ID in the source.
    #[arg(long, requires = "source", value_parser = explain_id)]
    root_id: Option<String>,
    /// Exact source URL of one published document.
    #[arg(long, conflicts_with_all = ["source", "root_id"], value_parser = explain_url)]
    url: Option<String>,
}

fn explain_id(text: &str) -> Result<String, String> {
    fyrr_core::limits::check_id("identifier", text)?;
    Ok(text.to_owned())
}

fn explain_url(text: &str) -> Result<String, String> {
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

pub(crate) async fn run(config: &Config, args: &Explain) -> Result<serde_json::Value> {
    let source = args.source.as_deref();
    let root_id = args.root_id.as_deref();
    crate::secrets::check_key(config)?;
    let (store, root) = namespace_store(config)?;
    let store = store.as_ref();
    let head = fyrr_storage::head_in(store, &root)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let identity = io::identity_in(config, store, &root, &head).await?;
    io::check_hashing_key(config, identity.hashing_key_mac.as_deref())?;
    let identity = IndexedIdentity::from(Arc::unwrap_or_clone(identity));
    let inputs = input::inputs(&identity)?;
    let directory =
        input::read_directory(config, store, &root, inputs, &identity.hashing, None).await?;
    // A plausible key is not proof. Without a directory, authenticate against
    // an encrypted membership input before looking for even an unpublished root.
    if directory.is_none() {
        let member = inputs
            .iter()
            .find(|i| i.kind == IdentityInputKind::Source && !i.id.starts_with("permissions:"))
            .ok_or(WriterError::DirectorySnapshotUnavailable)?;
        grants::member_snapshot(config, store, &root, member).await?;
    }
    let policy = io::policy_in(config, store, &root, &head).await?;
    if head.namespace != config.namespace.name
        || identity.namespace != head.namespace
        || policy.namespace != head.namespace
        || policy.generation != head.policy.generation
        || identity.generation != head.identity.generation
        || head
            .content
            .as_ref()
            .is_some_and(|p| policy.row_acl_sequence.is_some_and(|n| n > p.sequence))
    {
        return Err(WriterError::AuthorizationUnavailable);
    }
    let mut config = config.clone();
    config.identity.stdio_user = Some(args.person.clone());
    let lookup = match (source, root_id, args.url.as_deref()) {
        (Some(s), Some(r), None) => format!("source_id={} AND root_id={}", sql(s), sql(r)),
        (None, None, Some(url)) => format!("source_uri={}", sql(url)),
        _ => return Err(WriterError::ConfigurationInvalid),
    };
    let answer = if head.content.is_some() {
        published(
            &config,
            &head,
            &identity,
            &policy,
            directory.as_deref(),
            &lookup,
        )
        .await?
    } else {
        None
    };
    let (reason, next) = match (answer, source, root_id) {
        (Some(answer), _, _) => answer,
        (None, Some(source), Some(id)) => absent(&config, &head, source, id).await?,
        _ => URL,
    };
    Ok(serde_json::json!({
        "publication_id": head.content.as_ref().map(|p| &p.publication_id),
        "lance_version": head.content.as_ref().map(|p| p.lance_version),
        "identity_generation": head.identity.generation,
        "policy_generation": head.policy.generation,
        "reason":reason, "next":next,
    }))
}

async fn published(
    config: &Config,
    head: &ServingHead,
    identity: &IndexedIdentity,
    policy: &PolicyArtifact,
    directory: Option<&DirectorySnapshot>,
    lookup: &str,
) -> Result<Option<Answer>> {
    let access = fyrr_reader::search::PreparedReader::stdio_access(config, identity, policy);
    let allowed = access
        .as_ref()
        .map_or("false", |(_, predicate)| predicate.as_str());
    let dataset = fyrr_storage::pinned(config, head).await?;
    // Check every section with the reader's predicate. Do not fetch text.
    let mut rows = dataset
        .scan()
        .filter(lookup)?
        .project_with_transform(&[
            ("source_id", "source_id"),
            ("root_id", "root_id"),
            ("readers", "readers"),
            ("metadata_json", "metadata_json"),
            ("allowed", allowed),
        ])?
        .try_into_stream()
        .await?;
    let mut document = None;
    let mut readers = BTreeSet::new();
    let mut visible = false;
    while let Some(batch) = rows.try_next().await? {
        let allowed = batch
            .column_by_name("allowed")
            .and_then(|a| a.as_any().downcast_ref::<BooleanArray>())
            .ok_or(WriterError::ChangedRowsInvalid)?;
        for row in 0..batch.num_rows() {
            let source = apply::strings(&batch, "source_id")?.value(row);
            let id = apply::strings(&batch, "root_id")?.value(row);
            if source.starts_with(fyrr_core::connector::STATE_SOURCE_PREFIX) {
                continue;
            }
            if let Some((s, r, _)) = &document {
                if s != source || r != id {
                    return Ok(Some(URL));
                }
            } else {
                document = Some((source.to_owned(), id.to_owned(), apply::state(&batch, row)?));
            }
            visible |= allowed.value(row);
            readers.extend(apply::tokens(&batch, row)?);
        }
    }
    let Some((source, _, state)) = document else {
        return Ok(None);
    };
    let answer = if policy.retired_sources.contains_key(&source) {
        ("source_retired", "Check why the source was retired.")
    } else if identity.closed().is_some() || !fyrr_storage::directory_published(config, identity) {
        (
            "unknown",
            "Check directory sync and recovery with writer status.",
        )
    } else if let Ok((key, _)) = access {
        let synced = config
            .sources
            .iter()
            .any(|s| s.id == source && s.permissions == PermissionsMode::Sync);
        if visible {
            (
                "visible",
                "Compare the identity and publication used for fetch.",
            )
        } else if policy.fixed_grants.contains_key(&source) {
            (
                "fixed_grants",
                "Check the configured readers and run `fyrr writer commit`.",
            )
        } else if source == API_SOURCE_ID && readers.is_empty() {
            (
                "no_readers",
                "The document names no readers. Write it again with readers.",
            )
        } else if source == API_SOURCE_ID {
            ("unknown", "Check the readers supplied with the document.")
        } else if !synced {
            (
                "unknown",
                "Check the source configuration and permissions sync.",
            )
        } else if state.awaits_permissions() {
            (
                "awaiting_permissions",
                "Run `fyrr writer sync --kind permissions` and `fyrr writer commit` for this revision.",
            )
        } else if state.permission.is_some_and(|p| p.readers.is_empty()) {
            (
                "no_source_readers",
                "Check withdrawn access at the source and sync permissions.",
            )
        } else {
            denied(config, identity, directory, &source, &key, readers).await?
        }
    } else {
        (
            "principal_unavailable",
            "Check the directory entry and token limit.",
        )
    };
    Ok(Some(answer))
}

async fn denied(
    config: &Config,
    identity: &IndexedIdentity,
    directory: Option<&DirectorySnapshot>,
    source: &str,
    key: &str,
    readers: BTreeSet<String>,
) -> Result<Answer> {
    let Some(input) = input::inputs(identity)?.iter().find(|i| {
        i.kind == IdentityInputKind::Source && i.id == source && !super::unsynced(i, config)
    }) else {
        return Ok((
            "unknown",
            "Check the source readers and the last membership sync.",
        ));
    };
    let (store, root) = namespace_store(config)?;
    let members = grants::member_snapshot(config, store.as_ref(), &root, input).await?;
    let active = directory
        .iter()
        .flat_map(|d| &d.users)
        .filter(|u| u.active)
        .map(|u| u.key.as_str())
        .collect();
    let resolver = directory.map(|d| crate::directory::DirectoryResolver::new(d, &active));
    let hasher = Hasher::new(config);
    let mut linked = false;
    grants::resolve_accounts(
        &hasher,
        input,
        members.users,
        resolver.as_ref(),
        |_, person| linked |= person.as_deref() == Some(key),
    )?;
    if !linked {
        let next = match config.identity.directory.provider {
            DirectoryProvider::Scim => "Check SCIM provisioning and the source account mapping.",
            DirectoryProvider::None => "Check the source account and its verified email.",
            DirectoryProvider::Keycloak | DirectoryProvider::Snapshot => {
                "Check the source account, email and directory link. After fixing the directory run `fyrr writer sync --directory`."
            }
        };
        return Ok(("account_not_linked", next));
    }
    let tokens = apply::SourceTokens::new(config, &hasher, source);
    if readers.is_empty() {
        return Ok(("unknown", "Check section readers at the source."));
    }
    let mut unmatched = readers;
    for group in members.groups {
        unmatched.remove(&tokens.token(&format!("grp:{}", group.id))?);
        if unmatched.is_empty() {
            return Ok((
                "not_in_group",
                "Check group membership, then run `fyrr writer sync --kind members` and `fyrr writer commit`.",
            ));
        }
    }
    Ok((
        "unknown",
        "Check direct, section and container permissions at the source.",
    ))
}

// Follow only the history the cursor confirms, newest first. A missing or
// damaged link cannot prove anything about older documents.
async fn absent(config: &Config, head: &ServingHead, source: &str, id: &str) -> Result<Answer> {
    if !config.sources.iter().any(|s| s.id == source) {
        return Ok((
            "unknown",
            "Check the configured source IDs with `writer_status` or `fyrr writer status --sources`.",
        ));
    }
    let kind = SyncKind::Content;
    let taken = commit::taken(config, head).await?;
    let end = taken.watermark(source, kind);
    let cursor = match crate::sync_lease::CursorLease::peek(config, source, kind).await {
        Ok(cursor) => cursor,
        Err(WriterError::CursorInvalid) => return Ok(UNKNOWN),
        Err(error) => return Err(error),
    };
    if end.is_none()
        && cursor
            .as_ref()
            .is_none_or(|c| c.last.is_none() && c.updated_at == chrono::DateTime::UNIX_EPOCH)
    {
        return Ok((
            "not_read_yet",
            "No completed content read is recorded. Run `fyrr writer sync --kind content` and `fyrr writer commit`.",
        ));
    }
    let (store, root) = namespace_store(config)?;
    let digest = fyrr_core::limits::digest(id.as_bytes());
    let mut next = cursor.and_then(|c| c.last).map(|last| last.id);
    let mut reached = end.is_none();
    let mut answer = None;
    while let Some(link) = next {
        if end.is_some_and(|e| e.id == link) {
            reached = true;
            if let Some(answer) = answer {
                return Ok(answer);
            }
        }
        let envelope = match io::stored_link(store.as_ref(), &root, &link).await {
            Ok(Some(e))
                if e.source_id == source
                    && e.namespace == config.namespace.name
                    && e.lease_generation > 0 =>
            {
                e
            }
            Ok(_) | Err(WriterError::PublicationInvalid) => return Ok(UNKNOWN),
            Err(error) => return Err(error),
        };
        let EnvelopePayload::Content(content) = envelope.payload else {
            return Ok(UNKNOWN);
        };
        if answer.is_none() {
            if let Some(doc) = content.documents.iter().find(|d| d.root_id == id) {
                answer = Some(
                    if doc.intent == DocumentIntent::Replace && !taken.contains(&link) {
                        (
                            "not_published",
                            "Check `fyrr writer status` and run `fyrr writer commit`.",
                        )
                    } else {
                        UNKNOWN
                    },
                );
            } else if content.quarantined.iter().any(|q| q.root_digest == digest) {
                answer = Some((
                    "quarantined",
                    "Check `fyrr writer status --sources` and retry `fyrr writer sync`.",
                ));
            }
        }
        if reached && let Some(answer) = answer {
            return Ok(answer);
        }
        next = envelope.previous;
    }
    Ok(UNKNOWN)
}

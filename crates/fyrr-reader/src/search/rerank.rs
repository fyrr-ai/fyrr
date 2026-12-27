//! Authorize and select the text to rerank, then combine the returned scores.
use super::{PreparedReader, ids, strings};
use crate::auth::RequestGrant;
use crate::error::*;
use crate::provider::rerank::MAX_TEXT_BYTES;
use crate::retrieval::Candidate;
use arrow_array::Array;
use futures::{StreamExt, TryStreamExt, stream};
use fyrr_core::attributes::AttributeType;
use fyrr_core::config::RerankConfig;
use fyrr_core::mcp::{RerankChoice, Telemetry};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::time::Instant;

const MAX_IN_FLIGHT: usize = 4;

// A refused grant must fail the whole request even if reranking is optional.
fn check_grant(grant: Option<&RequestGrant>, refused: &AtomicBool) -> Result<()> {
    if let Some(grant) = grant {
        grant
            .verify()
            .inspect_err(|_| refused.store(true, Ordering::Release))?;
    }
    Ok(())
}

/// Re-checks the request's grant (token expiry and held API-key grant, 0
/// storage reads) and the namespace serving head right before candidate text
/// is emitted to a reranker.
#[allow(clippy::too_many_arguments)]
async fn verify_rerank_authorization(
    store: &Arc<dyn object_store::ObjectStore>,
    root: &object_store::path::Path,
    admitted: &fyrr_core::publication::ServingHead,
    heads: &crate::head_cache::HeadCache,
    namespace: &str,
    public: bool,
    publication_id: &str,
    request_grant: Option<&RequestGrant>,
    refused_guard: &AtomicBool,
) -> Result<()> {
    #[cfg(feature = "test-store")]
    fyrr_storage::test_store::boundary::request_boundary("RERANK", "body-authorization")
        .await
        .map_err(|_| StorageUnavailable)?;
    check_grant(request_grant, refused_guard)?;
    let current = if public {
        heads.read_fresh(store.as_ref(), root).await?
    } else {
        heads.read(store, root).await?
    };
    // A changed grant snapshot drops the entire candidate payload:
    // no text from the old admission is sent, including revoked rows. A
    // namespace deleted and created again may name the same policy and
    // identity pointers; only its incarnation tells it apart. Public queries
    // carry no principal grant and must recheck the live publication too so
    // cached content or a closed write API never extends public access.
    let changed = current.namespace != namespace
        || current.incarnation != admitted.incarnation
        || current.policy != admitted.policy
        || if public {
            current.content.as_ref().map(|p| p.publication_id.as_str()) != Some(publication_id)
        } else {
            current.identity != admitted.identity
        };
    if changed {
        refused_guard.store(true, Ordering::Release);
        return Err(AuthorizationUnavailable);
    }
    check_grant(request_grant, refused_guard)
}

/// Lowercase alphanumeric terms, excluding underscores, shorter than 40 bytes,
/// sorted and without duplicates.
fn terms(text: &str) -> Vec<String> {
    let terms: std::collections::BTreeSet<_> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|term| !term.is_empty() && term.len() < 40)
        .map(str::to_lowercase)
        .collect();
    terms.into_iter().collect()
}

/// The place of `piece` in `wanted`, the [`terms`] of a query, if it is one of them.
fn term_of(piece: &str, wanted: &[String]) -> Option<usize> {
    if piece.len() >= 40 {
        return None;
    }
    if piece.is_ascii() {
        let lower = piece.bytes().map(|byte| byte.to_ascii_lowercase());
        return wanted
            .binary_search_by(|term| term.bytes().cmp(lower.clone()))
            .ok();
    }
    wanted.binary_search(&piece.to_lowercase()).ok()
}

/// With a bound, the `chars`-character window holding the most distinct terms
/// of `wanted`, stepping by a third of the bound; the earliest window wins
/// ties. A window holds the [`terms`] of its own text, so a word it cuts counts
/// by the part inside it. Records within the bound, or without one, are sent
/// whole.
fn window<'a>(text: &'a str, wanted: &[String], chars: Option<usize>) -> &'a str {
    let Some(chars) = chars else {
        return text;
    };
    // ASCII text needs no codepoint-to-byte map.
    let ascii = text.is_ascii();
    let bounds: Vec<usize> = if ascii {
        Vec::new()
    } else {
        text.char_indices()
            .map(|(offset, _)| offset)
            .chain(std::iter::once(text.len()))
            .collect()
    };
    let count = if ascii { text.len() } else { bounds.len() - 1 };
    if count <= chars {
        return text;
    }
    let byte = |cp: usize| if ascii { cp } else { bounds[cp] };
    // Each word of the text, in codepoints, with the term it is whole.
    let mut words = Vec::new();
    let mut start = None;
    for (at, c) in text.chars().chain(std::iter::once(' ')).enumerate() {
        match (start, c.is_alphanumeric()) {
            (None, true) => start = Some(at),
            (Some(from), false) => {
                words.push((from, at, term_of(&text[byte(from)..byte(at)], wanted)));
                start = None;
            }
            _ => {}
        }
    }
    let mut found = vec![false; wanted.len()];
    let mut best = (0, 0);
    for start in (0..count - chars)
        .step_by((chars / 3).max(1))
        .chain(std::iter::once(count - chars))
    {
        let end = start + chars;
        found.fill(false);
        let first = words.partition_point(|(_, to, _)| *to <= start);
        for (from, to, term) in words[first..].iter().take_while(|(from, _, _)| *from < end) {
            let term = if *from >= start && *to <= end {
                *term
            } else {
                term_of(
                    &text[byte((*from).max(start))..byte((*to).min(end))],
                    wanted,
                )
            };
            if let Some(term) = term {
                found[term] = true;
            }
        }
        let found = found.iter().filter(|found| **found).count();
        if found > best.0 {
            best = (found, start);
        }
    }
    &text[byte(best.1)..byte(best.1 + chars)]
}

/// Logistic normalization of population z scores. Scaling
/// first keeps the arithmetic finite even for extreme valid provider scores.
fn normalized(scores: &[f64]) -> Vec<f64> {
    let scale = scores
        .iter()
        .map(|score| score.abs())
        .fold(0.0_f64, f64::max)
        .max(1.0);
    let mean = scores.iter().map(|score| score / scale).sum::<f64>() / scores.len() as f64;
    let sd = (scores
        .iter()
        .map(|score| (score / scale - mean).powi(2))
        .sum::<f64>()
        / scores.len() as f64)
        .sqrt();
    scores
        .iter()
        .map(|score| {
            if sd == 0.0 {
                0.5
            } else {
                1.0 / (1.0 + (-((score / scale - mean) / sd).clamp(-60.0, 60.0)).exp())
            }
        })
        .collect()
}

fn blend(rows: &mut [Candidate], scores: &[f64], weight: f64) {
    if weight == 0.0 {
        return;
    }
    let blended = if weight == 1.0 {
        scores.to_vec()
    } else {
        let fusion = normalized(&rows.iter().map(|row| row.score).collect::<Vec<_>>());
        normalized(scores)
            .into_iter()
            .zip(fusion)
            .map(|(rerank, fusion)| weight * rerank + (1.0 - weight) * fusion)
            .collect()
    };
    let mut order: Vec<_> = (0..rows.len()).collect();
    order.sort_by(|a, b| {
        if blended[*a] == blended[*b] {
            a.cmp(b)
        } else {
            blended[*b].total_cmp(&blended[*a])
        }
    });
    let original = rows.to_vec();
    for (row, index) in rows.iter_mut().zip(order) {
        *row = original[index].clone();
    }
}

/// The reranker that contributes to ranking for this request.
pub(super) fn configured<'a>(
    reader: &'a PreparedReader,
    choice: Option<&RerankChoice>,
) -> Option<&'a RerankConfig> {
    reader
        .published()
        .rerank()
        .filter(|r| r.settings.weight > 0.0 && choice.is_none_or(RerankChoice::on))
}

/// The column the reranker scores: the text of the record, or the string
/// attribute a request names. A request that asks for a reranker the namespace
/// lacks, or for an attribute it cannot score, is invalid.
pub(super) fn scored_column(
    reader: &PreparedReader,
    choice: Option<&RerankChoice>,
) -> Result<String> {
    const TEXT: &str = "searchable_text";
    let Some(choice) = choice.filter(|choice| choice.on()) else {
        return Ok(TEXT.into());
    };
    if reader.published().rerank().is_none() {
        return Err(InvalidArgument);
    }
    match choice.attribute.as_deref() {
        None => Ok(TEXT.into()),
        Some(name)
            if reader
                .published()
                .settings()
                .write_api
                .as_ref()
                .is_some_and(|api| api.text_attribute == name) =>
        {
            Ok(TEXT.into())
        }
        Some(name)
            if reader.manifest.settings.namespace.attributes.get(name)
                == Some(&AttributeType::String) =>
        {
            Ok(name.into())
        }
        Some(_) => Err(InvalidArgument),
    }
}

pub(super) async fn apply(
    reader: &mut PreparedReader,
    queries: &[&str],
    ranked: &mut [Vec<Candidate>],
    choice: Option<&RerankChoice>,
    telemetry: &mut Telemetry,
) -> Result<bool> {
    let Some(config) = configured(reader, choice).cloned() else {
        return Ok(false);
    };
    let column = scored_column(reader, choice)?;
    if let Some(path) = &mut telemetry.diagnostics {
        path.rerank = true;
    }
    let override_queries = choice
        .and_then(|r| r.query.as_deref())
        .map(|text| vec![text; queries.len()]);
    let queries = override_queries.as_deref().unwrap_or(queries);
    let start = Instant::now();
    let deadline = start + config.deadline.as_duration();
    let refused_admission = Arc::new(AtomicBool::new(false));
    let result = tokio::time::timeout_at(
        deadline,
        rerank_inner(
            reader,
            queries,
            ranked,
            &config,
            &column,
            deadline,
            &refused_admission,
        ),
    )
    .await;
    // The provider calls gave the native slot up; what follows needs it back.
    let reacquired = match &reader.current.execution_slot {
        Some(slot) => slot.reacquire().await,
        None => Ok(()),
    };
    telemetry.rerank_us = Some(crate::telemetry::micros(start.elapsed()));
    if refused_admission.load(Ordering::Acquire) {
        // A known stale admission cannot proceed to hydration, even if the
        // deadline interrupts another call. Preserve the final authorization
        // refusal rather than returning documents from the old grant snapshot.
        ranked.iter_mut().for_each(Vec::clear);
        return Err(AuthorizationUnavailable);
    }
    reacquired?;
    match result {
        Ok(result) => result,
        Err(_) => {
            crate::telemetry::emit(format_args!(
                "telemetry rerank=degraded reason=rerank_deadline"
            ));
            Ok(true)
        }
    }
}

async fn rerank_inner(
    reader: &mut PreparedReader,
    queries: &[&str],
    ranked: &mut [Vec<Candidate>],
    config: &RerankConfig,
    column: &str,
    deadline: Instant,
    refused_admission: &Arc<AtomicBool>,
) -> Result<bool> {
    let Some(reranker) = reader.providers().reranker.clone() else {
        return Err(StorageUnavailable);
    };
    // A vector-only sub-query has no scoring text unless the caller
    // supplied an override. Its rows keep their original order.
    let scored = ranked
        .iter()
        .zip(queries)
        .filter(|(rows, query)| !rows.is_empty() && !query.is_empty())
        .count();
    if scored == 0 {
        return Ok(false);
    }
    // Account decoded text, escaped JSON and provider scratch through the serving pool.
    let scratch = scored * MAX_TEXT_BYTES * 8;
    let claim = reader.namespace.budget.try_claim(scratch as u64);
    let Some(_claim) = claim else {
        // Optional payload preparation cannot consume unreserved serving memory.
        crate::telemetry::emit(format_args!(
            "telemetry rerank=degraded reason=rerank_payload_limit"
        ));
        return Ok(true);
    };
    check_grant(reader.current.grant.as_ref(), refused_admission)?;
    if reader.refresh_authorization().await? {
        return Err(AuthorizationUnavailable);
    }
    let documents = prepare_rerank_documents(reader, queries, ranked, config, column).await?;
    check_grant(reader.current.grant.as_ref(), refused_admission)?;
    if reader.refresh_authorization().await? {
        return Err(AuthorizationUnavailable);
    }
    // The provider calls run nothing native: another request may use the
    // slot until `rerank` takes it back, as an embedding wait does.
    if let Some(slot) = &reader.current.execution_slot {
        slot.release();
    }
    let reader = &*reader;
    let results: Vec<_> = stream::iter(documents.into_iter().enumerate())
        .map(|(index, documents)| {
            // Reserve in query order; authorization is rechecked by the body
            // stream after connection setup, not before the HTTP dispatch.
            let store = reader.control_store.clone();
            let root = reader.namespace.control_root.clone();
            let admitted = reader.head.clone();
            let heads = reader.namespace.head_cache.clone();
            let config_snapshot = reader.namespace.config.clone();
            let public = reader.current.public;
            let publication_id = reader.manifest.publication_id.clone();
            let grant = reader.current.grant.clone();
            let refused = refused_admission.clone();
            let refused_guard = refused.clone();
            let authorization = async move {
                verify_rerank_authorization(
                    &store,
                    &root,
                    &admitted,
                    &heads,
                    &config_snapshot.namespace.name,
                    public,
                    &publication_id,
                    grant.as_ref(),
                    &refused_guard,
                )
                .await
            };
            let work = reader
                .authorization()
                .map_err(|_| {
                    refused.store(true, Ordering::Release);
                    RerankProviderFailed
                })
                .and(documents)
                .map(|documents| {
                    reranker.scores(config, queries[index], documents, deadline, authorization)
                });
            async move {
                let scores = match work {
                    Ok(work) => work.await,
                    Err(code) => Err(code),
                };
                if refused.load(Ordering::Acquire) {
                    return Err(AuthorizationUnavailable);
                }
                Ok::<_, ReaderError>((index, scores))
            }
        })
        .buffer_unordered(MAX_IN_FLIGHT)
        .try_collect()
        .await?;
    let mut degraded = false;
    for (index, scores) in results {
        match scores {
            Ok(scores) if !scores.is_empty() => {
                let count = scores.len();
                blend(&mut ranked[index][..count], &scores, config.settings.weight);
            }
            Ok(_) => {}
            Err(code) => {
                degraded = true;
                // Fixed reason only: never the query, document, endpoint or HTTP body.
                crate::telemetry::emit(format_args!("telemetry rerank=degraded reason={code}"));
            }
        }
    }
    Ok(degraded)
}

async fn prepare_rerank_documents(
    reader: &PreparedReader,
    queries: &[&str],
    ranked: &[Vec<Candidate>],
    config: &RerankConfig,
    column: &str,
) -> Result<Vec<Result<Vec<String>>>> {
    let mut documents = Vec::with_capacity(ranked.len());
    for (rows, &query) in ranked.iter().zip(queries) {
        let head = &rows[..rows.len().min(config.settings.candidates)];
        if head.is_empty() || query.is_empty() {
            documents.push(Ok(Vec::new()));
            continue;
        }
        if head
            .iter()
            .any(|row| !reader.selected_rows().selected(row.row_id))
        {
            return Err(AuthorizationUnavailable);
        }
        let row_ids: Vec<_> = head.iter().map(|row| row.row_id).collect();
        let batch = reader
            .rows_by_id(
                &row_ids,
                &["source_id", "root_id", "record_id", column],
                PublicationInvalid,
            )
            .await?;
        let ids = ids(&batch)?;
        let text = strings(&batch, column)?;
        let mut texts = Vec::new();
        let wanted = terms(query);
        let mut bytes = query.len();
        let mut oversized = false;
        for row in head {
            let index = ids
                .values()
                .iter()
                .position(|id| *id == row.row_id)
                .ok_or(StorageUnavailable)?;
            if row.source != strings(&batch, "source_id")?.value(index)
                || row.root != strings(&batch, "root_id")?.value(index)
                || row.record.as_deref() != Some(strings(&batch, "record_id")?.value(index))
            {
                return Err(StorageUnavailable);
            }
            // An attribute the document does not set has no text to score.
            let body = window(
                if text.is_null(index) {
                    ""
                } else {
                    text.value(index)
                },
                &wanted,
                config.settings.text_chars,
            );
            bytes += body.len();
            if bytes > MAX_TEXT_BYTES {
                oversized = true;
                break;
            }
            texts.push(body.to_owned());
        }
        documents.push(if oversized {
            Err(RerankPayloadLimit)
        } else {
            Ok(texts)
        });
    }

    Ok(documents)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod api_key_tests {
    use super::*;
    use crate::provider::rerank::Reranker;
    use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use fyrr_core::config::ApiKeyRole;
    use fyrr_core::identity::{API_KEYS_CONTRACT_VERSION, ApiKeyGrant, ApiKeysArtifact};
    use fyrr_core::publication::ContentManifest;
    use fyrr_core::write_contract;
    use lance::Dataset;
    use lance::dataset::scanner::{RowAddrMask, RowAddrTreeMap};
    use object_store::{ObjectStore, ObjectStoreExt, path::Path};
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Revoking or narrowing an API key in `api-keys.json` (with an unchanged
    /// namespace `head.json`) through the real `rerank` -> `rerank_inner` ->
    /// `verify_rerank_authorization` path aborts the rerank body stream before
    /// sending any candidate document text, with zero extra `api-keys.json`
    /// reads; and pre-dispatch revocation refuses before opening any connection.
    /// So do a namespace created again with the same policy and identity (only
    /// its incarnation differs) and a token that expires during the dispatch.
    #[tokio::test]
    async fn rerank_inner_rejects_narrowed_api_key_without_sending_text() {
        let scratch = crate::test_support::TempDir::lance_pin("rerank-api-key");
        let manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new("record_id", DataType::Utf8, false),
            Field::new("searchable_text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["src"])),
                Arc::new(StringArray::from(vec!["root-1"])),
                Arc::new(StringArray::from(vec!["rec-1"])),
                Arc::new(StringArray::from(vec!["secret candidate text"])),
            ],
        )
        .unwrap();
        let dataset = Arc::new(
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch)], schema),
                &format!("memory://rerank-api-key-{}", std::process::id()),
                None,
            )
            .await
            .unwrap(),
        );
        let mut reader =
            crate::search::synthetic_reader(&scratch, dataset, Arc::default(), manifest, 1).await;
        Arc::make_mut(&mut reader.head).namespace = reader.published().name().to_owned();
        reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([0])));
        reader.fixture_publication().providers.reranker = Some(Arc::new(Reranker::new().unwrap()));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/rerank", listener.local_addr().unwrap());
        let rerank_config: RerankConfig = serde_json::from_value(serde_json::json!({
            "endpoint": endpoint,
            "model": "test",
            "candidates": 1,
            "weight": 1.0,
            "deadline": "10s",
            "spend_limit_microusd": 100,
            "max_call_cost_microusd": 10
        }))
        .unwrap();
        reader.configure_publication(|config| config.namespace.rerank = Some(rerank_config));

        let remote = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("namespace");
        remote
            .put(
                &root.clone().join("head.json"),
                write_contract(reader.head.as_ref()).into(),
            )
            .await
            .unwrap();

        let head_reads = Arc::new(AtomicUsize::new(0));
        let api_keys_reads = Arc::new(AtomicUsize::new(0));
        let pause_on_head = Arc::new(AtomicUsize::new(0));
        let paused = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let hooked = fyrr_storage::hooked::Hooked::new(remote.clone()).on_get({
            let (head_reads, api_keys_reads, pause_on_head, paused, release) = (
                head_reads.clone(),
                api_keys_reads.clone(),
                pause_on_head.clone(),
                paused.clone(),
                release.clone(),
            );
            move |inner, location, options| {
                let (head_reads, api_keys_reads, pause_on_head, paused, release) = (
                    head_reads.clone(),
                    api_keys_reads.clone(),
                    pause_on_head.clone(),
                    paused.clone(),
                    release.clone(),
                );
                async move {
                    if location.as_ref().ends_with("api-keys.json") {
                        api_keys_reads.fetch_add(1, Ordering::SeqCst);
                    } else if location.as_ref().ends_with("head.json") {
                        let nth = head_reads.fetch_add(1, Ordering::SeqCst) + 1;
                        let target = pause_on_head.load(Ordering::SeqCst);
                        if target != 0 && nth == target {
                            paused.notify_one();
                            release.notified().await;
                        }
                    }
                    inner.get_opts(&location, options).await
                }
            }
        });
        let store: Arc<dyn ObjectStore> = Arc::new(hooked);
        reader.control_store = store.clone();
        let namespace = Arc::get_mut(&mut reader.namespace).unwrap();
        namespace.control_root = root.clone();
        namespace.head_cache =
            crate::head_cache::HeadCache::with_interval(std::time::Duration::ZERO);

        let hash = format!("key:{}", "3".repeat(64));
        let api_keys = crate::head_cache::HeadCache::<ApiKeysArtifact>::with_file(
            std::time::Duration::from_secs(60),
            fyrr_storage::API_KEYS_FILE,
        );
        let keys_root = Path::from("");
        let publish_keys = |roles: &[ApiKeyRole]| {
            let bytes = write_contract(&ApiKeysArtifact {
                limited_keys: Vec::new(),
                schema_version: API_KEYS_CONTRACT_VERSION,
                keys: vec![ApiKeyGrant {
                    subject: hash.clone(),
                    roles: roles.to_vec(),
                    namespace_prefix: None,
                }],
            });
            let remote = remote.clone();
            async move {
                remote
                    .put(&Path::from("api-keys.json"), bytes.into())
                    .await
                    .unwrap();
            }
        };
        publish_keys(&[ApiKeyRole::Read]).await;
        api_keys
            .read_fresh(store.as_ref(), &keys_root)
            .await
            .unwrap();

        let namespace = reader.published().name().to_owned();
        let grant = |expires: i64| crate::auth::RequestGrant {
            expires,
            api_key: Some(
                crate::auth::ApiKeyGrantCheck::new(
                    api_keys.clone(),
                    hash.clone(),
                    &[ApiKeyRole::Read],
                    &[],
                    namespace.clone(),
                )
                .unwrap(),
            ),
        };
        reader.current.grant = Some(grant(i64::MAX));

        let candidate = || Candidate {
            row_id: 0,
            source: "src".into(),
            root: "root-1".into(),
            record: Some("rec-1".into()),
            score: 0.5,
            lexical: None,
            distance: None,
        };

        // 1. Positive control: valid API key sends candidate text and scores normally.
        let server_once = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let mut total = Vec::new();
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                total.extend_from_slice(&buf[..n]);
                if String::from_utf8_lossy(&total).contains("secret candidate text") {
                    break;
                }
            }
            let body = r#"{"data":[{"index":0,"relevance_score":0.9}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
            (listener, String::from_utf8_lossy(&total).into_owned())
        });
        let mut ranked = vec![vec![candidate()]];
        let mut telemetry = Telemetry::default();
        assert!(
            !apply(&mut reader, &["needle"], &mut ranked, None, &mut telemetry)
                .await
                .unwrap()
        );
        let (listener, first_payload) = server_once.await.unwrap();
        assert!(first_payload.contains("secret candidate text"));

        // 2. Late revocation inside `verify_rerank_authorization` (after TCP
        // connect, before any body bytes are emitted, with unchanged `head.json`):
        // pause on the 3rd head read of this call (calls 1 & 2 are the two
        // `refresh_authorization` reads in `rerank_inner`; call 3 is inside
        // `verify_rerank_authorization` in the body stream).
        let target_head = head_reads.load(Ordering::SeqCst) + 3;
        pause_on_head.store(target_head, Ordering::SeqCst);
        let server_revoked = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut received = Vec::new();
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                socket.read_to_end(&mut received),
            )
            .await;
            (listener, String::from_utf8_lossy(&received).into_owned())
        });
        let mut ranked = vec![vec![candidate()]];
        let mut telemetry = Telemetry::default();
        let (outcome, reads_after_refresh) = tokio::join!(
            apply(&mut reader, &["needle"], &mut ranked, None, &mut telemetry),
            async {
                tokio::time::timeout(std::time::Duration::from_secs(5), paused.notified())
                    .await
                    .expect("rerank pauses inside verify_rerank_authorization");
                publish_keys(&[ApiKeyRole::Write]).await;
                api_keys
                    .read_fresh(store.as_ref(), &keys_root)
                    .await
                    .unwrap();
                let count = api_keys_reads.load(Ordering::SeqCst);
                release.notify_one();
                count
            }
        );
        assert_eq!(outcome, Err(AuthorizationUnavailable));
        assert!(
            ranked[0].is_empty(),
            "refused rerank must clear candidate rows"
        );
        assert_eq!(
            api_keys_reads.load(Ordering::SeqCst),
            reads_after_refresh,
            "body-stream API-key re-check must not read api-keys.json from storage"
        );
        let (listener, revoked_payload) = server_revoked.await.unwrap();
        assert!(
            !revoked_payload.contains("secret candidate text"),
            "narrowed API key text must never leave the reader: {revoked_payload:?}"
        );
        assert!(
            !revoked_payload.contains("needle"),
            "narrowed API key query must never leave the reader: {revoked_payload:?}"
        );

        // 3. Pre-dispatch revocation: already-narrowed key fails before any
        // `head.json` read or TCP connection.
        pause_on_head.store(0, Ordering::SeqCst);
        let heads_before = head_reads.load(Ordering::SeqCst);
        let keys_before = api_keys_reads.load(Ordering::SeqCst);
        let mut ranked = vec![vec![candidate()]];
        let mut telemetry = Telemetry::default();
        assert_eq!(
            apply(&mut reader, &["needle"], &mut ranked, None, &mut telemetry).await,
            Err(AuthorizationUnavailable)
        );
        assert_eq!(head_reads.load(Ordering::SeqCst), heads_before);
        assert_eq!(api_keys_reads.load(Ordering::SeqCst), keys_before);

        // 4 and 5. The key is granted again; while the body stream re-checks
        // (the 3rd head read), the namespace is created again with the same
        // pointers, or the token expires: no text leaves the reader.
        publish_keys(&[ApiKeyRole::Read]).await;
        api_keys
            .read_fresh(store.as_ref(), &keys_root)
            .await
            .unwrap();
        let admitted = reader.head.clone();
        let mut listener = listener;
        for case in ["recreated", "expired"] {
            let expires = if case == "expired" {
                fyrr_core::clock::now().timestamp() + 2
            } else {
                i64::MAX
            };
            reader.current.grant = Some(grant(expires));
            pause_on_head.store(head_reads.load(Ordering::SeqCst) + 3, Ordering::SeqCst);
            let server = tokio::spawn(async move {
                let accepted =
                    tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
                        .await;
                let mut received = Vec::new();
                if let Ok(Ok((mut socket, _))) = accepted {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        socket.read_to_end(&mut received),
                    )
                    .await;
                }
                (listener, String::from_utf8_lossy(&received).into_owned())
            });
            let mut ranked = vec![vec![candidate()]];
            let mut telemetry = Telemetry::default();
            let (outcome, ()) = tokio::join!(
                apply(&mut reader, &["needle"], &mut ranked, None, &mut telemetry),
                async {
                    tokio::time::timeout(std::time::Duration::from_secs(5), paused.notified())
                        .await
                        .expect("rerank pauses inside verify_rerank_authorization");
                    if case == "recreated" {
                        let mut recreated = admitted.as_ref().clone();
                        recreated.incarnation = format!("{}-again", admitted.incarnation);
                        remote
                            .put(
                                &root.clone().join("head.json"),
                                write_contract(&recreated).into(),
                            )
                            .await
                            .unwrap();
                    } else {
                        while fyrr_core::clock::now().timestamp() <= expires {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                    }
                    release.notify_one();
                }
            );
            assert_eq!(outcome, Err(AuthorizationUnavailable), "{case}");
            assert!(ranked[0].is_empty(), "{case}");
            let (returned, payload) = server.await.unwrap();
            listener = returned;
            assert!(
                !payload.contains("secret candidate text") && !payload.contains("needle"),
                "{case}: text left the reader: {payload:?}"
            );
            pause_on_head.store(0, Ordering::SeqCst);
            remote
                .put(
                    &root.clone().join("head.json"),
                    write_contract(admitted.as_ref()).into(),
                )
                .await
                .unwrap();
        }

        // 6. Public query reranking:
        //    (a) an identity-only update advances `reader.head` and populates
        //        `identity_cache` so public reranking and `/readyz` stay healthy;
        //    (b) late content retraction and late policy closure during body
        //        emission bypass the 60 s head cache (`read_fresh`) and abort
        //        before candidate text leaves the reader.
        let open_api: fyrr_core::config::WriteApiSettings =
            serde_json::from_value(serde_json::json!({"open": true})).unwrap();
        let http_public: fyrr_core::config::HttpConfig =
            serde_json::from_value(serde_json::json!({
                "listen": "127.0.0.1:0",
                "public_url": "https://reader.invalid/mcp",
                "public_read": true
            }))
            .unwrap();
        let namespace = Arc::get_mut(&mut reader.namespace).unwrap();
        Arc::make_mut(&mut namespace.config).reader.http = Some(http_public);
        let manifest = Arc::make_mut(&mut reader.manifest);
        manifest.chains.clear();
        manifest.settings.namespace.write_api = Some(open_api.clone());
        let publication_id = manifest.publication_id.clone();
        let policy = Arc::make_mut(&mut reader.policy);
        policy.fixed_grants.clear();
        policy.retired_sources.clear();
        policy.row_acl_sequence = None;
        policy.settings.namespace.write_api = Some(open_api);
        Arc::make_mut(&mut reader.head).content = Some(fyrr_core::publication::ContentPointer {
            publication_id: publication_id.clone(),
            sequence: reader.manifest.sequence,
            lance_version: reader.manifest.lance_version,
            manifest: format!("publications/{publication_id}.json"),
            committed_at: fyrr_core::clock::now(),
        });
        Arc::get_mut(&mut reader.namespace).unwrap().head_cache =
            crate::head_cache::HeadCache::with_interval(std::time::Duration::from_secs(60));
        reader.current.public = true;
        reader.current.grant = None;

        // (a) Identity-only update on an open public namespace.
        let mut next_identity: fyrr_core::identity::IdentityArtifact = serde_json::from_str(
            include_str!("../../../../fixtures/contracts/identity-artifact/artifact.json"),
        )
        .unwrap();
        next_identity.namespace = reader.published().name().to_owned();
        next_identity.generation = reader.head.identity.generation + 1;
        let next_identity_bytes = write_contract(&next_identity);
        let next_identity_digest = fyrr_core::limits::digest(&next_identity_bytes);
        let next_identity_path = format!(
            "identity/{}-{}.json",
            next_identity.generation,
            &next_identity_digest["sha256:".len()..]
        );
        remote
            .put(
                &Path::from(format!("{root}/{next_identity_path}")),
                next_identity_bytes.into(),
            )
            .await
            .unwrap();
        let mut head_with_new_identity = reader.head.as_ref().clone();
        head_with_new_identity.identity = fyrr_core::publication::GenerationPointer {
            generation: next_identity.generation,
            object: next_identity_path,
            digest: next_identity_digest,
        };
        remote
            .put(
                &root.clone().join("head.json"),
                write_contract(&head_with_new_identity).into(),
            )
            .await
            .unwrap();
        let server_public_ok = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let mut total = Vec::new();
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                total.extend_from_slice(&buf[..n]);
                if String::from_utf8_lossy(&total).contains("secret candidate text") {
                    break;
                }
            }
            let body = r#"{"data":[{"index":0,"relevance_score":0.9}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
            (listener, String::from_utf8_lossy(&total).into_owned())
        });
        let mut ranked = vec![vec![candidate()]];
        let mut telemetry = Telemetry::default();
        assert!(
            !apply(&mut reader, &["needle"], &mut ranked, None, &mut telemetry)
                .await
                .unwrap()
        );
        let (mut listener, public_payload) = server_public_ok.await.unwrap();
        assert!(public_payload.contains("secret candidate text"));
        assert_eq!(reader.head.identity, head_with_new_identity.identity);
        assert!(
            reader
                .namespace
                .identity_cache
                .held(&reader.head.identity)
                .is_some(),
            "public identity-only update must populate identity_cache for /readyz"
        );

        // (b) Late content retraction and late policy closure inside
        // `verify_rerank_authorization` with a warm 60 s head cache.
        let public_base = reader.head.clone();
        for case in ["public-retracted", "public-closed"] {
            pause_on_head.store(head_reads.load(Ordering::SeqCst) + 3, Ordering::SeqCst);
            let server = tokio::spawn(async move {
                let accepted =
                    tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
                        .await;
                let mut received = Vec::new();
                if let Ok(Ok((mut socket, _))) = accepted {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        socket.read_to_end(&mut received),
                    )
                    .await;
                }
                (listener, String::from_utf8_lossy(&received).into_owned())
            });
            let mut ranked = vec![vec![candidate()]];
            let mut telemetry = Telemetry::default();
            let (outcome, ()) = tokio::join!(
                apply(&mut reader, &["needle"], &mut ranked, None, &mut telemetry),
                async {
                    tokio::time::timeout(std::time::Duration::from_secs(5), paused.notified())
                        .await
                        .expect("public rerank pauses inside verify_rerank_authorization");
                    let mut updated = public_base.as_ref().clone();
                    if case == "public-retracted" {
                        updated.content.as_mut().unwrap().publication_id =
                            "pub-retracted-000000000000000000".into();
                    } else {
                        updated.policy.generation += 1;
                    }
                    remote
                        .put(
                            &root.clone().join("head.json"),
                            write_contract(&updated).into(),
                        )
                        .await
                        .unwrap();
                    release.notify_one();
                }
            );
            assert_eq!(outcome, Err(AuthorizationUnavailable), "{case}");
            assert!(ranked[0].is_empty(), "{case}");
            let (returned, payload) = server.await.unwrap();
            listener = returned;
            assert!(
                !payload.contains("secret candidate text") && !payload.contains("needle"),
                "{case}: text left the reader: {payload:?}"
            );
            pause_on_head.store(0, Ordering::SeqCst);
            remote
                .put(
                    &root.clone().join("head.json"),
                    write_contract(public_base.as_ref()).into(),
                )
                .await
                .unwrap();
        }
        drop(listener);
    }
}

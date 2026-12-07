//! A reader's mirror, held open or held at a head.
use super::*;

pub(super) const KEPT: &str = "kept ledger entry of both incarnations";

pub(super) const EXTRA: &str = "extra ledger entry that advances the first sequence";

/// Replaces the source files and syncs them; `commit` publishes them.
pub(super) fn sync_texts(config: &Path, root: &FixtureRoot, texts: &[(&str, &str)]) {
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    for (name, text) in texts {
        std::fs::write(sources.join(name), text).unwrap();
        let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
        root.embedding.insert_both(text, vector);
    }
    let sync = run(config, &["writer", "sync"]);
    assert!(sync.status.success(), "{}", report(&sync));
}

/// One search on the running reader: its publication and hits, or the
/// refusal code.
pub(super) fn served(client: &mut super::mcp::Mcp) -> Result<(String, String), String> {
    let result = client.call("search", json!({"query":"ledger"}));
    if result["isError"] == true {
        return Err(result["structuredContent"]["code"]
            .as_str()
            .unwrap_or_default()
            .to_owned());
    }
    let content = &result["structuredContent"];
    Ok((
        content["metadata"]["publication_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        content["hits"].to_string(),
    ))
}

/// Holds the first read of the head at `sequence`, after storage answered.
pub(super) fn held_head(
    sequence: u64,
) -> (super::boundary::RequestGate, super::boundary::BoundaryHook) {
    super::boundary::RequestGate::new(move |request, body, after| {
        if !after || !request.starts_with("GET ") || !request.contains("/head.json ") {
            return false;
        }
        let Some(split) = body.windows(4).position(|w| w == b"\r\n\r\n") else {
            return false;
        };
        serde_json::from_slice::<Value>(&body[split + 4..])
            .is_ok_and(|head| head["content"]["sequence"] == sequence)
    })
}

/// Holds the first request for the dataset of `namespace`: a reader that opens
/// it has read its head, manifest, policy and identity by then, and no row.
pub(super) fn held_open(
    namespace: &str,
) -> (super::boundary::RequestGate, super::boundary::BoundaryHook) {
    let dataset = format!("/namespaces/{namespace}/dataset.lance/");
    super::boundary::RequestGate::new(move |request, _, after| !after && request.contains(&dataset))
}

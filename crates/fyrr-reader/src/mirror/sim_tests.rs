//! Deterministic model-based simulation tests for `MirrorStore` pinning and
//! eviction (`MirrorLease` + `MirrorRequest` + `evict_unpinned`): active
//! in-flight requests retain their blobs across retire/expire/evict, expired
//! leases refuse new requests, and unpinned blobs are reclaimed on drain.

use super::*;
use fyrr_core::envelope::FileRef;
use fyrr_core::publication::ContentManifest;
use fyrr_test_support::sim::{Choice, Config, Failure, Model, Tape, replay, run};
use object_store::memory::InMemory;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const GENS: u8 = 3;
static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum MirrorAction {
    OpenGen { generation: u8 },
    StartRequest { generation: u8 },
    FinishRequest { generation: u8 },
    Retire { generation: u8 },
    Expire { generation: u8 },
    Evict,
}

struct GenSlot {
    lease: Arc<MirrorLease>,
    requests: Vec<MirrorRequest>,
    blob_path: PathBuf,
    was_cached: bool,
    expected_bytes: Vec<u8>,
}

struct MirrorHarness {
    bug: Option<String>,
    dir: PathBuf,
    mirror: Arc<MirrorStore>,
    backing: Arc<InMemory>,
    gens: BTreeMap<u8, GenSlot>,
}

impl Drop for MirrorHarness {
    fn drop(&mut self) {
        self.gens.clear();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl MirrorHarness {
    fn make_manifest(generation: u8, bytes: &[u8]) -> (ContentManifest, Path, String) {
        let rel = format!("data/gen-{generation}.lance");
        let full = Path::from(format!("ns/dataset.lance/{rel}"));
        let file_digest = crate::file_digest::page_tree(&mut &bytes[..]).unwrap();
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        manifest.namespace = "sim-mirror".into();
        manifest.publication_id = format!("pub-{generation:06}");
        manifest.sequence = u64::from(generation) + 1;
        manifest.lance_version = u64::from(generation) + 1;
        manifest.files = vec![FileRef {
            path: rel,
            size_bytes: bytes.len() as u64,
            digest: file_digest,
        }];
        let blob_name = format!(
            "{}.blob",
            &digest(format!("s3$bucket:ns/dataset.lance/data/gen-{generation}.lance").as_bytes())
                [7..]
        );
        (manifest, full, blob_name)
    }
}

struct MirrorModel;

impl Model for MirrorModel {
    type Action = MirrorAction;
    type Harness = MirrorHarness;

    async fn open(&self, seed: u64, bug: Option<&str>) -> MirrorHarness {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "fyrr-mirror-sim-{}-{}-{seq}",
            std::process::id(),
            seed & 0xffff
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mirror = Arc::new(MirrorStore::new(dir.clone(), 256).unwrap());
        mirror.bind_dataset("s3://bucket/ns/dataset.lance").unwrap();
        let backing = Arc::new(InMemory::new());
        MirrorHarness {
            bug: bug.map(str::to_owned),
            dir,
            mirror,
            backing,
            gens: BTreeMap::new(),
        }
    }

    fn choices(&self, h: &MirrorHarness) -> Vec<Choice<MirrorAction>> {
        let mut out = Vec::new();
        for generation in 0..GENS {
            match h.gens.get(&generation) {
                None => {
                    out.push(Choice::weighted(MirrorAction::OpenGen { generation }, 4));
                }
                Some(slot) => {
                    out.push(Choice::weighted(
                        MirrorAction::StartRequest { generation },
                        3,
                    ));
                    if !slot.requests.is_empty() {
                        out.push(Choice::weighted(
                            MirrorAction::FinishRequest { generation },
                            3,
                        ));
                    }
                    if !slot.lease.retired() {
                        out.push(Choice::weighted(MirrorAction::Retire { generation }, 3));
                    }
                    if !slot.lease.expired() {
                        out.push(Choice::weighted(MirrorAction::Expire { generation }, 2));
                    }
                }
            }
        }
        out.push(Choice::weighted(MirrorAction::Evict, 3));
        out
    }

    async fn step(&self, h: &mut MirrorHarness, action: &MirrorAction) -> Result<(), Failure> {
        match *action {
            MirrorAction::OpenGen { generation } => {
                if h.gens.contains_key(&generation) {
                    return Ok(());
                }
                let bytes = vec![b'A' + generation; 128];
                let (manifest, full_path, blob_name) =
                    MirrorHarness::make_manifest(generation, &bytes);
                h.backing
                    .put(&full_path, bytes.clone().into())
                    .await
                    .unwrap();
                let bound = Arc::new(h.mirror.for_publication(&manifest));
                let lease = bound.pin().await.map_err(|e| {
                    Failure::new(
                        "pin-failed",
                        format!("mirror pin failed for gen {generation}: {e}"),
                    )
                })?;
                let wrapped = bound.wrap("s3$bucket", h.backing.clone());
                let got = wrapped
                    .get(&full_path)
                    .await
                    .map_err(|e| Failure::new("mirror-get-failed", format!("get failed: {e}")))?
                    .bytes()
                    .await
                    .map_err(|e| {
                        Failure::new("mirror-bytes-failed", format!("bytes failed: {e}"))
                    })?;
                if got.as_ref() != bytes.as_slice() {
                    return Err(Failure::new(
                        "mirror-data-integrity",
                        format!("mirror returned corrupted bytes for gen {generation}"),
                    ));
                }
                let blob_path = h.dir.join(blob_name);
                let was_cached = blob_path.exists();
                h.gens.insert(
                    generation,
                    GenSlot {
                        lease,
                        requests: Vec::new(),
                        blob_path,
                        was_cached,
                        expected_bytes: bytes,
                    },
                );
            }
            MirrorAction::StartRequest { generation } => {
                let Some(slot) = h.gens.get_mut(&generation) else {
                    return Ok(());
                };
                let was_expired = slot.lease.expired();
                let req = slot.lease.request();
                if was_expired {
                    let allowed = if h.bug.as_deref() == Some("allow-request-after-expire") {
                        true
                    } else {
                        req.is_ok()
                    };
                    if allowed {
                        return Err(Failure::new(
                            "expired-lease-refuses-requests",
                            format!("expired lease for gen {generation} admitted a new request"),
                        ));
                    }
                } else {
                    let req = req.map_err(|e| {
                        Failure::new(
                            "live-lease-admits-request",
                            format!("live lease for gen {generation} refused request: {e:?}"),
                        )
                    })?;
                    slot.requests.push(req);
                }
            }
            MirrorAction::FinishRequest { generation } => {
                if let Some(slot) = h.gens.get_mut(&generation) {
                    slot.requests.pop();
                }
            }
            MirrorAction::Retire { generation } => {
                if let Some(slot) = h.gens.get(&generation) {
                    slot.lease.retire();
                }
            }
            MirrorAction::Expire { generation } => {
                if let Some(slot) = h.gens.get(&generation) {
                    slot.lease
                        .expire(Duration::from_secs(10), Duration::from_secs(10));
                }
            }
            MirrorAction::Evict => {
                if h.bug.as_deref() == Some("evict-pinned-blob") {
                    if let Some(slot) = h
                        .gens
                        .values()
                        .find(|s| s.was_cached && !s.requests.is_empty())
                    {
                        let _ = std::fs::remove_file(&slot.blob_path);
                    }
                } else if h.bug.as_deref() != Some("skip-unpinned-eviction") {
                    h.mirror.evict_unpinned().await.map_err(|e| {
                        Failure::new("evict-failed", format!("evict_unpinned failed: {e}"))
                    })?;
                }
            }
        }
        Ok(())
    }

    async fn check(&self, h: &MirrorHarness) -> Result<(), Failure> {
        for (&generation, slot) in &h.gens {
            if !slot.lease.expired() && slot.lease.request_count() != slot.requests.len() {
                return Err(Failure::new(
                    "request-count-accurate",
                    format!(
                        "gen {generation} request_count {} != tracked {}",
                        slot.lease.request_count(),
                        slot.requests.len()
                    ),
                ));
            }
            if slot.was_cached && (!slot.requests.is_empty() || !slot.lease.expired()) {
                let on_disk = std::fs::read(&slot.blob_path).map_err(|e| {
                    Failure::new(
                        "pinned-blob-survives-eviction",
                        format!(
                            "gen {generation} blob missing while pinned (requests={}, expired={}): {e}",
                            slot.requests.len(),
                            slot.lease.expired()
                        ),
                    )
                })?;
                if on_disk != slot.expected_bytes {
                    return Err(Failure::new(
                        "pinned-blob-survives-eviction",
                        format!("gen {generation} blob contents corrupted on disk"),
                    ));
                }
            }
        }
        Ok(())
    }

    async fn check_healed(&self, h: &mut MirrorHarness) -> Result<(), Failure> {
        let blob_paths: Vec<(u8, PathBuf, Vec<u8>)> = h
            .gens
            .iter()
            .filter(|(_, s)| s.was_cached)
            .map(|(&g, s)| (g, s.blob_path.clone(), s.expected_bytes.clone()))
            .collect();
        for slot in h.gens.values_mut() {
            slot.requests.clear();
            slot.lease.retire();
            slot.lease
                .expire(Duration::from_secs(10), Duration::from_secs(10));
        }
        h.gens.clear();
        tokio::task::yield_now().await;
        h.mirror
            .evict_unpinned()
            .await
            .map_err(|e| Failure::new("mirror-heal-evict", format!("heal evict failed: {e}")))?;
        if h.bug.as_deref() == Some("skip-unpinned-eviction") {
            // Planted bug: simulate unpinned blobs left behind after eviction.
            for (_, path, bytes) in &blob_paths {
                let _ = std::fs::write(path, bytes);
            }
        }
        for (generation, path, _) in blob_paths {
            if path.exists() {
                return Err(Failure::new(
                    "unpinned-blobs-evicted",
                    format!("gen {generation} unpinned blob survived drain & evict_unpinned"),
                ));
            }
        }
        Ok(())
    }

    fn action_tag(&self, action: &MirrorAction) -> Option<u8> {
        Some(match action {
            MirrorAction::OpenGen { .. } => 0,
            MirrorAction::StartRequest { .. } => 1,
            MirrorAction::FinishRequest { .. } => 2,
            MirrorAction::Retire { .. } => 3,
            MirrorAction::Expire { .. } => 4,
            MirrorAction::Evict => 5,
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn mirror_pin_and_eviction_simulation_passes() {
    let cfg = Config::new(0x1112_0001).runs(40).max_steps(20).from_env();
    run(&MirrorModel, &cfg).await.assert_passed();
}

#[tokio::test(flavor = "current_thread")]
async fn mirror_simulation_catches_and_shrinks_planted_bugs() {
    let cases = [
        ("evict-pinned-blob", "pinned-blob-survives-eviction", 3),
        (
            "allow-request-after-expire",
            "expired-lease-refuses-requests",
            4,
        ),
        ("skip-unpinned-eviction", "unpinned-blobs-evicted", 1),
    ];
    for (bug, expected_id, max_steps) in cases {
        let cfg = Config::new(0x1112_BAD1)
            .runs(60)
            .max_steps(18)
            .drain_ratio(if bug == "skip-unpinned-eviction" {
                1.0
            } else {
                0.35
            })
            .plant_bug(bug);
        let outcome = run(&MirrorModel, &cfg).await;
        let ce = outcome
            .counterexample()
            .unwrap_or_else(|| panic!("planted bug `{bug}` was not caught"));
        assert_eq!(
            ce.failure.id, expected_id,
            "unexpected id for `{bug}`:\n{ce}"
        );
        assert!(
            ce.tape.total_steps() <= max_steps,
            "expected `{bug}` <= {max_steps} steps, got {}:\n{ce}",
            ce.tape.total_steps()
        );
        let decoded = Tape::<MirrorAction>::decode_token(&ce.token).unwrap();
        assert_eq!(
            replay(&MirrorModel, &decoded, Some(bug))
                .await
                .unwrap_err()
                .failure
                .id,
            expected_id
        );
        replay(&MirrorModel, &decoded, None)
            .await
            .unwrap_or_else(|e| panic!("real code failed shrunk tape for `{bug}`: {e:?}"));
    }
}

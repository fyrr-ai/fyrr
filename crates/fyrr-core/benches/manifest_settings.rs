//! Run with cargo bench -p fyrr-core --bench manifest_settings.
use std::hint::black_box;
use std::time::Instant;

use fyrr_core::attributes::AttributeType;
use fyrr_core::parse_contract;
use fyrr_core::publication::ContentManifest;

#[allow(clippy::print_stdout)] // Print one result per benchmark case.
fn main() {
    let fixture = include_bytes!("../../../fixtures/contracts/content-manifest/manifest.json");
    let mut manifest = parse_contract::<ContentManifest>(fixture).expect("valid manifest fixture");
    manifest.chains.clear();
    for count in [2, 64, 128] {
        let attributes = &mut manifest.settings.namespace.attributes;
        while attributes.len() < count {
            attributes.insert(format!("field_{}", attributes.len()), AttributeType::Int);
        }
        let policy = manifest.settings.clone();
        let mut changed = policy.clone();
        changed
            .namespace
            .attributes
            .insert("created".into(), AttributeType::Int);
        let mut pending_index = policy.clone();
        pending_index
            .namespace
            .attribute_indexes
            .entry("priority".into())
            .or_default()
            .index = fyrr_core::attributes::FilterIndex::Enabled(false);
        for (case, settings, expected) in [
            ("equal", &policy, true),
            ("different attribute type", &changed, false),
            ("different index options", &pending_index, true),
        ] {
            const ITERATIONS: u128 = 10_000;
            let compare = || black_box(&manifest).built_with(black_box(settings));
            assert_eq!(compare(), expected);
            let mut timings = [0; 9];
            for sample in &mut timings {
                let start = Instant::now();
                for _ in 0..ITERATIONS {
                    black_box(compare());
                }
                *sample = start.elapsed().as_nanos() / ITERATIONS;
            }
            timings.sort_unstable();
            println!(
                "{count} attributes, {case}: {} ns/comparison (median)",
                timings[timings.len() / 2]
            );
        }
    }
}

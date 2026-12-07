//! Errors that the real executable names on its way out, each caused by the
//! least that causes it.
use super::namespaces::storage_of;
use super::*;

fn refuses(config: &Path, args: &[&str], code: &str) {
    let output = run(config, args);
    assert!(
        !output.status.success(),
        "{args:?} {code}: {}",
        report(&output)
    );
    assert!(
        report(&output).contains(code),
        "{args:?} {code}: {}",
        report(&output)
    );
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn writer_commands_name_a_missing_namespace_or_source_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    // Nothing was created yet.
    refuses(&config, &["writer", "status"], "namespace_unavailable");
    success(&config, &["writer", "namespace", "create"]);
    // A source the configuration does not name, and an ID that is not one.
    refuses(
        &config,
        &["writer", "sync", "no-such-source"],
        "source_invalid",
    );
    refuses(
        &config,
        &["writer", "source", "retire", " padded "],
        "source_invalid",
    );
    refuses(
        &config,
        &["writer", "source", "retire", "no-such-source"],
        "source_unknown",
    );
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

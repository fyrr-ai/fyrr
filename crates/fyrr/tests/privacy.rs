//! Privacy tests: every CLI path that exists
//! runs with unique markers planted in secrets, document text, titles,
//! authors, reader tokens and query-like input, and no marker may appear in
//! stdout, stderr or anything the run writes. Runs in both builds; the
//! provider paths need the full build.
//!
//! Conditional head-write storage errors are also guarded on real S3 by
//! `dense_path::head_diagnostics`, and refused tool arguments and JSON bodies
//! on the real HTTP reader by `dense_path::http_json`, using this shared
//! sentinel harness.

use crate::common;

use common::{ReplaceExactly, Sandbox, Sentinels, assert_clean, config_with};

/// The example's secret variables.
const SECRET_VARS: [&str; 5] = [
    "FYRR_S3_ACCESS_KEY_ID",
    "FYRR_S3_SECRET_ACCESS_KEY",
    "FYRR_EMBEDDING_API_KEY",
    "FYRR_GOOGLE_DIRECTORY_CREDENTIALS",
    "FYRR_JIRA_API_TOKEN",
];

#[cfg(feature = "writer")]
#[test]
fn init_binds_private_state_to_the_repository_and_worktree() {
    use std::fs;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::path::Path;
    use std::process::{Command, Stdio};

    let sandbox = Sandbox::new("init");
    let mut sentinels = Sentinels::new();
    let secret = sentinels.mark("project-secret");
    let home = sandbox.output().join("home");
    let repo = home.join("můj projekt");
    let subdir = repo.join(sentinels.mark("subdir"));
    let bin = sandbox.output().join("bin");
    fs::create_dir_all(&subdir).unwrap();
    fs::create_dir(&bin).unwrap();
    let git = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("git"))
        .find(|path| path.is_file())
        .unwrap();
    symlink(git, bin.join("git")).unwrap();
    let clock = sandbox.output().join("clock");
    fs::write(&clock, "0").unwrap();
    let run_git = |path: &Path, args: &[&str]| {
        let output = Command::new(bin.join("git"))
            .env_clear()
            .env("HOME", &home)
            .current_dir(path)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", common::text(&output));
        output
    };
    let command = |path: &Path| {
        let mut command = Command::new(common::binary());
        command
            .env_clear()
            .env("HOME", &home)
            .env("PATH", &bin)
            .env("FYRR_MCP_KEY", &secret)
            .env("FYRR_TEST_CLOCK_FILE", &clock)
            .current_dir(path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };
    let init = |path: &Path| {
        let mut cmd = command(path);
        cmd.arg("init");
        cmd
    };
    let projects = home.join(".local/state/fyrr/mcp/projects");
    let repositories = projects.with_file_name("repositories");
    run_git(&repo, &["init", "-q"]);
    let first = init(&subdir).spawn().unwrap();
    let second = init(&repo).output().unwrap();
    for output in [first.wait_with_output().unwrap(), second] {
        assert_clean(&sentinels, &output, &sandbox, "init");
        let (stdout, stderr) = common::text(&output);
        assert!(output.status.success(), "{stdout}{stderr}");
        assert!(
            stdout.starts_with("Private state is ready. No commit to index yet. Learning is off.")
        );
        assert!(stdout.contains("This command does not connect clients."));
        assert!(stdout.contains("Run `fyrr init` again"));
        assert!(!stdout.contains("fyrr search"));
    }
    let only_child = |path: &Path| {
        let mut entries = fs::read_dir(path).unwrap();
        let child = entries.next().unwrap().unwrap().path();
        assert!(entries.next().is_none());
        child
    };
    let state = only_child(&only_child(&projects));
    let shared = only_child(&only_child(&repositories));
    assert!(fyrr_storage::is_private_directory(
        &shared.symlink_metadata().unwrap()
    ));
    let metadata = state.symlink_metadata().unwrap();
    assert!(fyrr_storage::is_private_directory(&metadata));
    assert!(fs::read_dir(&state).unwrap().next().is_none());
    assert_eq!(fs::read_dir(&repo).unwrap().count(), 2);
    assert!(fs::read_dir(&subdir).unwrap().next().is_none());
    assert!(init(&repo).output().unwrap().status.success());
    assert_eq!(
        metadata.ino(),
        only_child(&only_child(&projects)).metadata().unwrap().ino()
    );

    let refused = |command: &mut Command| {
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(78),
            "{:?}",
            common::text(&output)
        );
        assert_clean(&sentinels, &output, &sandbox, "refused init");
    };
    refused(init(&repo).env("XDG_STATE_HOME", subdir.join("state")));
    assert!(fs::read_dir(&subdir).unwrap().next().is_none());
    fs::set_permissions(&state, fs::Permissions::from_mode(0o755)).unwrap();
    refused(&mut init(&repo));
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let source = repo.join("platby.rs");
    fs::write(
        &source,
        "// nákup\npub fn charge_once() {\n    /* čaj 🫖 apricot */\n}\n",
    )
    .unwrap();
    fs::write(
        repo.join("čaj.mts"),
        "// čaj 🫖\r\nconst cup = 'bergamot';\r\n// bergamot_čaj\r\n",
    )
    .unwrap();
    run_git(&repo, &["add", "platby.rs", "čaj.mts"]);
    let commit = |path: &Path| {
        run_git(
            path,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-qm",
                "snapshot",
            ],
        );
    };
    commit(&repo);
    let query = ["search", "apricot", "--json"];
    refused(command(&home).args(query));
    refused(command(&home).args(["search", "apricot", "--limit", "0"]));
    refused(command(&repo).args(["--config", "fyrr.toml"]).args(query));
    refused(command(&repo).args(query).args(["--config", "fyrr.toml"]));
    refused(
        command(&repo)
            .env("FYRR_CONFIG", "missing.toml")
            .args(query),
    );
    for name in ["FYRR_READER", "FYRR_NAMESPACE", "FYRR_API_KEY"] {
        refused(command(&repo).env(name, "").args(query));
    }
    refused(command(&repo).arg("reader").args(query));
    fs::write(repo.join("fyrr.toml"), "invalid").unwrap();
    refused(command(&repo).args(query));
    fs::remove_file(repo.join("fyrr.toml")).unwrap();
    assert!(fs::read_dir(&state).unwrap().next().is_none());

    let setup = init(&subdir).output().unwrap();
    assert_clean(&sentinels, &setup, &sandbox, "index current commit");
    assert!(setup.status.success(), "{:?}", common::text(&setup));
    let revision = common::text(&run_git(&repo, &["rev-parse", "HEAD"])).0;
    let summary = common::text(&setup).0;
    assert!(summary.starts_with("Indexed the current Git commit privately. Learning is off."));
    assert!(summary.contains(&format!("Commit {} (2 files).", revision.trim())));
    assert!(summary.contains("Only committed files from this worktree"));
    assert!(summary.contains("This command does not connect clients."));
    assert!(summary.contains("fyrr search charge_once"));
    assert!(state.join("index").is_dir());

    let check_hit = |output: std::process::Output, expected: &str| {
        assert_clean(&sentinels, &output, &sandbox, "local Git search");
        assert!(output.status.success(), "{:?}", common::text(&output));
        let answer: fyrr_core::mcp::SearchOutput = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(answer.hits.len(), 1);
        assert_eq!(answer.hits[0].root_id, expected);
        assert!(!answer.metadata.stale_version);
        let excerpt = answer.hits[0].excerpt.as_ref().unwrap();
        assert!(excerpt.text.contains("apricot"));
        assert!(excerpt.highlights.is_none());
        assert_eq!(answer.hits[0].title.as_deref(), Some(expected));
        answer.metadata.publication_id
    };
    let search = |path: &Path, expected: &str| {
        check_hit(command(path).args(query).output().unwrap(), expected)
    };
    let published = search(&subdir, "platby.rs");
    #[cfg(target_os = "linux")]
    let terminal = |term: &str| {
        // A pipe selects JSON. Exercise the default display on a terminal.
        let output = Command::new("script")
            .env_clear()
            .env("HOME", &home)
            .env("SHELL", "/bin/sh")
            .env("BIN", &bin)
            .env("FYRR", common::binary())
            .env("QUERY", term)
            .current_dir(&subdir)
            .args([
                "-qec",
                r#"PATH="$BIN" exec "$FYRR" search "$QUERY""#,
                "/dev/null",
            ])
            .output()
            .unwrap();
        assert_clean(&sentinels, &output, &sandbox, "local Git citation");
        assert!(output.status.success(), "{:?}", common::text(&output));
        common::text(&output).0
    };
    #[cfg(target_os = "linux")]
    for (term, expected) in [
        ("apricot", "1. platby.rs:3 (folder)"),
        ("bergamot", "1. čaj.mts:2 [text only, no grammar] (folder)"),
        (
            "bergamot_čaj",
            "1. čaj.mts:3 [text only, no grammar] (folder)",
        ),
    ] {
        let text = terminal(term);
        assert_eq!(text.lines().next(), Some(expected));
        assert!(!text.contains("Skipped"));
    }
    assert_eq!(search(&repo, "platby.rs"), published);
    // Only a receipt of this executable, tree and publication skips rendering.
    #[cfg(target_os = "linux")]
    {
        let receipt = state.join("snapshot.json");
        let valid = fs::read_to_string(&receipt).unwrap();
        let inode = receipt.metadata().unwrap().ino();
        assert_eq!(search(&repo, "platby.rs"), published);
        assert_eq!(receipt.metadata().unwrap().ino(), inode);
        let fields: serde_json::Value = serde_json::from_str(&valid).unwrap();
        let with = |field: &str, value: serde_json::Value| {
            let mut changed = fields.clone();
            changed[field] = value;
            changed.to_string()
        };
        for wrong in [
            "{".to_owned(),
            with("inputs", "another parser".into()),
            with("cursor", "another tree".into()),
            with("publication_id", "another publication".into()),
            with("rows", 1.into()),
            with("rows", 99.into()),
        ] {
            fs::write(&receipt, wrong).unwrap();
            assert_eq!(search(&repo, "platby.rs"), published);
            assert_eq!(fs::read_to_string(&receipt).unwrap(), valid);
        }
        // Stand in for a parser that now runs out of time. The published
        // sections still confirm the hit and its line.
        fs::write(&receipt, with("slow", serde_json::json!(["platby.rs"]))).unwrap();
        assert_eq!(search(&repo, "platby.rs"), published);
        assert!(terminal("apricot").starts_with("1. platby.rs:3 (folder)"));
        // Wrong lengths of its sections only cost a parse.
        let lengths = serde_json::json!({"platby.rs": [1, u64::MAX]});
        fs::write(&receipt, with("sections", lengths)).unwrap();
        assert_eq!(search(&repo, "platby.rs"), published);
        // Stand in for an index from a parser with different output. The one
        // that made it can search. Any other fails closed after a full scan.
        let cursor = state.join("index/namespaces/folder/cursors/folder-content.json");
        let confirmed = fs::read_to_string(&cursor).unwrap();
        let (_, digest) = fields["cursor"].as_str().unwrap().rsplit_once(':').unwrap();
        let other = "0".repeat(64);
        fs::write(&cursor, confirmed.replace(digest, &other)).unwrap();
        fs::write(&receipt, valid.replace(digest, &other)).unwrap();
        assert_eq!(search(&repo, "platby.rs"), published);
        fs::write(&receipt, with("inputs", "another parser".into())).unwrap();
        let stale = command(&repo).args(query).output().unwrap();
        assert!(!stale.status.success() && stale.stdout.is_empty());
        assert!(common::text(&stale).1.contains("changed_rows_invalid"));
        // Only a newer build can read its rendering, even with a receipt.
        fs::write(&cursor, confirmed.replace("git2:", "git3:")).unwrap();
        fs::write(&receipt, valid.replace("git2:", "git3:")).unwrap();
        let newer = command(&repo).args(query).output().unwrap();
        assert!(!newer.status.success() && newer.stdout.is_empty());
        assert!(common::text(&newer).1.contains("cursor_invalid"));
        fs::write(&cursor, confirmed).unwrap();
        assert_eq!(search(&repo, "platby.rs"), published);
        assert_eq!(fs::read_to_string(&receipt).unwrap(), valid);
    }
    // Losing access to any file is not an edit, even if nothing matches it.
    let unavailable = |term: &str| {
        let output = command(&repo).args(["search", term]).output().unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_clean(&sentinels, &output, &sandbox, "withdrawn Git file");
    };
    fs::set_permissions(&source, fs::Permissions::from_mode(0o000)).unwrap();
    unavailable("apricot");
    unavailable("bergamot");
    fs::set_permissions(&source, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(search(&repo, "platby.rs"), published);

    // A ref change preserves the original publication. A different commit
    // of identical bytes must still advance the revision in every citation.
    run_git(&repo, &["branch", "-m", "renamed"]);
    assert_eq!(search(&repo, "platby.rs"), published);
    run_git(&repo, &["checkout", "-q", "--detach"]);
    assert_eq!(search(&repo, "platby.rs"), published);
    let data = state.join("index/namespaces/folder/dataset.lance/data");
    // Any replaced file gets another inode or modification time.
    let stored_in = |state: &Path| {
        let mut files = std::collections::BTreeSet::new();
        let mut directories = vec![state.join("index")];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(directory).unwrap().map(Result::unwrap) {
                let meta = entry.metadata().unwrap();
                if meta.is_dir() {
                    directories.push(entry.path());
                } else {
                    files.insert((entry.path(), meta.ino(), meta.mtime(), meta.mtime_nsec()));
                }
            }
        }
        files
    };
    let stored = || stored_in(&state);
    let mut first = stored();
    first.retain(|(path, ..)| path.starts_with(&data));
    assert!(!first.is_empty());
    commit(&repo);
    let next = search(&repo, "platby.rs");
    assert_ne!(next, published);
    run_git(&repo, &["checkout", "-qb", "nová"]);
    assert_eq!(search(&repo, "platby.rs"), next);

    // A copy replaced over an hour ago goes with the next new commit, never
    // with a search of the same one. A link in the index keeps every copy.
    fs::write(&clock, "7200000").unwrap();
    let before = stored();
    assert_eq!(search(&repo, "platby.rs"), next);
    // Without its receipt the same commit is scanned in full, still read-only.
    let receipt = state.join("snapshot.json");
    let linux = cfg!(target_os = "linux");
    assert_eq!(fs::remove_file(&receipt).is_ok(), linux);
    assert_eq!(search(&repo, "platby.rs"), next);
    assert_eq!(receipt.is_file(), linux);
    assert_eq!(stored(), before);
    let link = data.join("link");
    symlink(&bin, &link).unwrap();
    run_git(&repo, &["mv", "platby.rs", "novy.rs"]);
    commit(&repo);
    assert_ne!(search(&repo, "novy.rs"), next);
    assert!(first.is_subset(&stored()));
    fs::remove_file(link).unwrap();
    commit(&repo);
    let current = search(&repo, "novy.rs");
    assert!(first.is_disjoint(&stored()));
    // Nor does the file that a commit staged its rows in stay behind.
    let versions = fs::read_dir(data.with_file_name("_versions")).unwrap();
    let versions: Vec<_> = versions
        .flat_map(|entry| fs::read(entry.unwrap().path()).unwrap())
        .collect();
    for entry in fs::read_dir(&data).unwrap() {
        let name = entry.unwrap().file_name().into_encoded_bytes();
        assert!(versions.windows(name.len()).any(|bytes| bytes == name));
    }
    assert_eq!(search(&repo, "novy.rs"), current);

    // A binary asset above the 8 MiB document limit is no document, even if
    // only its last byte shows that. It must still match its object ID.
    for (path, last) in [("nul.bin", 0), ("cut.bin", 0xe2)] {
        let mut asset = vec![b'a'; 8 << 20];
        asset.push(last);
        fs::write(repo.join(path), asset).unwrap();
        run_git(&repo, &["add", path]);
    }
    commit(&repo);
    let setup = init(&repo).output().unwrap();
    assert!(setup.status.success(), "{:?}", common::text(&setup));
    assert!(common::text(&setup).0.contains("(2 files)"));
    let current = search(&repo, "novy.rs");
    let object = |path: &str| {
        let id = common::text(&run_git(&repo, &["rev-parse", &format!("HEAD:{path}")])).0;
        let (directory, name) = id.trim().split_at(2);
        repo.join(".git/objects").join(directory).join(name)
    };
    let (asset, aside) = (object("cut.bin"), home.join("aside"));
    fs::rename(&asset, &aside).unwrap();
    fs::copy(object("nul.bin"), &asset).unwrap();
    unavailable("apricot");
    fs::rename(&aside, &asset).unwrap();
    assert_eq!(search(&repo, "novy.rs"), current);
    // Text of the same size still fails. Its characters cross read boundaries.
    fs::write(repo.join("large.txt"), "€".repeat(((8 << 20) + 1) / 3)).unwrap();
    run_git(&repo, &["add", "large.txt"]);
    commit(&repo);
    let mut find = command(&repo);
    find.args(query);
    for mut refused in [init(&repo), find] {
        let output = refused.output().unwrap();
        assert!(!output.status.success() && output.stdout.is_empty());
        assert!(common::text(&output).1.contains("envelope_bounds_invalid"));
    }
    run_git(&repo, &["rm", "-q", "nul.bin", "cut.bin", "large.txt"]);
    run_git(&repo, &["rm", "-q", "novy.rs", "čaj.mts"]);
    commit(&repo);
    let empty = command(&repo).args(query).output().unwrap();
    assert!(empty.status.success(), "{:?}", common::text(&empty));
    let answer: fyrr_core::mcp::SearchOutput = serde_json::from_slice(&empty.stdout).unwrap();
    assert!(answer.hits.is_empty());
    let setup = init(&repo).output().unwrap();
    assert!(setup.status.success(), "{:?}", common::text(&setup));
    let summary = common::text(&setup).0;
    assert!(summary.contains("(0 files)"));
    assert!(summary.contains("Commit an eligible text file"));
    assert!(!summary.contains("fyrr search"));

    // Search returns only the matching committed declaration, without its preamble
    // but with its Go documentation.
    let files = [
        ("čaj.py", "# 🍵", "def sip(): return 'cranberry'"),
        (
            "sip",
            "#!/usr/bin/env python3\r\n# 🍵",
            "def sip(): return 'cranberry'",
        ),
        ("cup.ts", "// 🍵", "function sip() { return 'cranberry' }"),
        (
            "view.tsx",
            "// 🍵",
            "function Sip() { return <b>cranberry</b> }",
        ),
        (
            "view.jsx",
            "// 🍵",
            "function Cup() { return <b>cranberry</b> }",
        ),
        ("cup.mjs", "// 🍵", "function* sip() { yield 'cranberry' }"),
        (
            "cup.go",
            "package tea\r\n",
            "// Sip drinks 🍵.\r\nfunc Sip() string { return \"cranberry\" }",
        ),
    ];
    for (path, comment, body) in files {
        fs::write(repo.join(path), format!("{comment}\r\n{body}\r\n")).unwrap();
        run_git(&repo, &["add", path]);
    }
    // More files than the 64 values a filter in a request may hold.
    let many = repo.join("many");
    fs::create_dir(&many).unwrap();
    for n in 0..65 {
        fs::write(many.join(format!("{n}.txt")), "filler\n").unwrap();
    }
    // The 4096-byte section limit falls inside the long word.
    let tea = "čaj ".repeat(818);
    let line = format!("{tea}orangenectarine apple {}kiwano\n", &tea[..500]);
    fs::write(many.join("64.txt"), line).unwrap();
    run_git(&repo, &["add", "many"]);
    commit(&repo);
    let output = command(&repo)
        .args(["search", "cranberry", "--json", "--output", "content"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", common::text(&output));
    let answer: fyrr_core::mcp::SearchOutput = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer.hits.len(), files.len());
    let revision = common::text(&run_git(&repo, &["rev-parse", "HEAD"])).0;
    let read = |command: &mut Command, input: serde_json::Value| {
        let input = sandbox.input("lookup.json", &input.to_string());
        let output = command
            .stdin(fs::File::open(input).unwrap())
            .output()
            .unwrap();
        assert_clean(&sentinels, &output, &sandbox, "local definition");
        output
    };
    let lookup = |uri: &str, name: &str| {
        let input = serde_json::json!({"file_uri":uri,"definition":name});
        let output = read(command(&subdir).args(["context", "read"]), input);
        assert!(output.status.success(), "{:?}", common::text(&output));
        let reply: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        reply["items"][0].clone()
    };
    let before = stored();
    for (path, comment, body) in files {
        let hit = answer.hits.iter().find(|h| h.root_id == path).unwrap();
        assert_eq!(hit.content.as_ref().unwrap(), &format!("{body}\r\n"));
        // The citation leads to the declaration itself, in bytes of the file.
        let declaration = body.lines().last().unwrap();
        let name = declaration.split_once('(').unwrap().0;
        let name = name.rsplit_once(' ').unwrap().1;
        let end = comment.len() + 2 + body.len();
        let start = end - declaration.len();
        let line = format!("{comment}\n{body}").lines().count();
        let item = lookup(&hit.source_uri, name);
        assert_eq!(item["status"], "ok", "{path}: {item}");
        assert_eq!(item["qualified_name"], name);
        assert_eq!(item["revision"], revision.trim());
        assert_eq!(
            item["source_span"],
            serde_json::json!({"start_byte":start,"end_byte":end,"start_line":line,"end_line":line})
        );
    }
    let cited = |path: &str| {
        let hit = answer.hits.iter().find(|h| h.root_id == path).unwrap();
        hit.source_uri.as_str()
    };
    let go = cited("cup.go");
    let text = go.replace("cup.go", "many/64.txt");
    let absent = go.replace("cup.go", "absent.go");
    let other = go.replace(revision.trim(), &"a".repeat(revision.trim().len()));
    let literal = cited("čaj.py").replace("%C4%8D", "č");
    for (uri, name, status) in [
        (go, "sip", "not_found_in_file"),
        (&text, "apple", "incomplete"),
        (&absent, "Sip", "unavailable"),
        (&other, "Sip", "unavailable"),
        (&literal, "sip", "unavailable"),
    ] {
        let expected = serde_json::json!({"status":status});
        assert_eq!(lookup(uri, name), expected, "{uri}");
    }
    // Any explicit reader configuration, even a broken one, rules it out.
    let input = serde_json::json!({"file_uri":go,"definition":"Sip"});
    let plain = ["context", "read"];
    let explicit = |change: &dyn Fn(&mut Command)| {
        let mut command = command(&repo);
        change(&mut command);
        let output = read(command.args(plain), input.clone());
        assert_eq!(output.status.code(), Some(78));
        assert!(output.stdout.is_empty());
    };
    explicit(&|command| _ = command.current_dir(&home));
    explicit(&|command| _ = command.args(["--config", "fyrr.toml"]));
    explicit(&|command| _ = command.env("FYRR_CONFIG", "fyrr.toml"));
    for name in ["FYRR_READER", "FYRR_NAMESPACE", "FYRR_API_KEY"] {
        explicit(&|command| _ = command.env(name, ""));
    }
    fs::write(repo.join("fyrr.toml"), "invalid").unwrap();
    explicit(&|_| ());
    fs::remove_file(repo.join("fyrr.toml")).unwrap();
    for (input, code) in [
        (serde_json::json!({"file_uri":go}), 78),
        (serde_json::json!({"uri":go}), 78),
        (serde_json::json!({"file_uri":go,"definition":"Sip."}), 2),
        (serde_json::json!({"file_uri":go,"name":"Sip"}), 78),
        (serde_json::json!(""), 78),
    ] {
        let output = read(command(&repo).args(plain), input);
        assert_eq!(output.status.code(), Some(code));
    }
    let empty = command(&repo).args(plain).stdin(Stdio::null()).output();
    assert_eq!(empty.unwrap().status.code(), Some(78));
    // A configured reader gets no local citation, and the index no lookup.
    let output = read(
        command(&repo)
            .args(plain)
            .env("FYRR_READER", "http://127.0.0.1:9")
            .env("FYRR_NAMESPACE", "notes")
            .env("FYRR_API_KEY", format!("fyrr_key_{:064}", 1)),
        input.clone(),
    );
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    // A terminal would never end the input.
    #[cfg(target_os = "linux")]
    {
        let output = Command::new("script")
            .env_clear()
            .env("HOME", &home)
            .env("SHELL", "/bin/sh")
            .env("BIN", &bin)
            .env("FYRR", common::binary())
            .current_dir(&repo)
            .stdin(Stdio::null())
            .args([
                "-qec",
                r#"PATH="$BIN" exec "$FYRR" context read"#,
                "/dev/null",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(78));
    }
    // Without its receipt the index is still confirmed, but nothing is written.
    let _ = fs::remove_file(&receipt);
    assert_eq!(lookup(go, "Sip")["status"], "ok");
    assert_eq!(stored(), before);
    // Only a search may replace what an older build rendered.
    let cursor = state.join("index/namespaces/folder/cursors/folder-content.json");
    let confirmed = fs::read_to_string(&cursor).unwrap();
    let older = confirmed.replace("git2:", "git1:");
    assert_ne!(older, confirmed);
    fs::write(&cursor, &older).unwrap();
    let outdated = stored();
    assert_eq!(lookup(go, "Sip")["status"], "unavailable");
    assert_eq!(stored(), outdated);
    fs::write(&cursor, &confirmed).unwrap();
    assert!(!receipt.exists());
    // A lookup never replaces a missing index or key, and trusts no link.
    let (index, moved) = (state.join("index"), home.join("moved"));
    let damaged = || read(command(&repo).args(plain), input.clone());
    let intact = stored();
    fs::rename(&index, &moved).unwrap();
    assert_eq!(lookup(go, "Sip")["status"], "unavailable");
    assert!(index.symlink_metadata().is_err());
    for target in [&moved, &home.join("absent")] {
        symlink(target, &index).unwrap();
        assert_eq!(damaged().status.code(), Some(78));
        fs::remove_file(&index).unwrap();
    }
    assert!(!home.join("absent").exists());
    fs::rename(&moved, &index).unwrap();
    fs::rename(state.join("key"), &moved).unwrap();
    let output = damaged();
    assert_eq!(output.status.code(), Some(78));
    assert!(output.stdout.is_empty() && !state.join("key").exists());
    fs::rename(&moved, state.join("key")).unwrap();
    assert!(stored() == intact);

    for (term, hits) in [("orangenectarine", 1), ("orange", 0), ("nectarine", 0)] {
        let output = command(&repo)
            .args(["search", term, "--json"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", common::text(&output));
        let answer: fyrr_core::mcp::SearchOutput = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(answer.hits.len(), hits, "{term}");
    }
    // The whole query is after the first 240 characters, one word of it before.
    #[cfg(target_os = "linux")]
    assert!(terminal("čaj kiwano").contains("čaj kiwano"));

    // Edited and deleted files leave the candidates before ranking, so the
    // next match takes the only place. Nothing new is published for an edit.
    let top = || {
        let output = command(&repo)
            .args(["search", "cranberry", "--limit", "1"])
            .output()
            .unwrap();
        assert_clean(&sentinels, &output, &sandbox, "partial Git search");
        assert!(output.status.success(), "{:?}", common::text(&output));
        let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let skipped = json.get("skipped_files").cloned();
        let answer: fyrr_core::mcp::SearchOutput = serde_json::from_value(json).unwrap();
        let hit = answer.hits.into_iter().next().map(|hit| hit.root_id);
        (hit, skipped, answer.metadata.publication_id)
    };
    let clean = top();
    assert_eq!(clean.1, None);
    let first = repo.join(clean.0.as_ref().unwrap());
    let original = fs::read_to_string(&first).unwrap();
    let edited = original.replace("🍵", "🫖");
    assert!(edited != original && edited.len() == original.len());
    let first_uri = cited(clean.0.as_ref().unwrap());
    fs::write(&first, &edited).unwrap();
    assert_eq!(lookup(first_uri, "sip")["status"], "unavailable");
    let partial = top();
    assert!(partial.0.is_some() && partial.0 != clean.0);
    assert_eq!((&partial.1, &partial.2), (&Some(1.into()), &clean.2));
    #[cfg(target_os = "linux")]
    assert!(
        terminal("cranberry")
            .trim_end()
            .ends_with("Skipped 1 file missing or changed since the commit.")
    );
    // A denied or replaced file fails, whether or not its text was edited.
    fs::set_permissions(&first, fs::Permissions::from_mode(0o000)).unwrap();
    unavailable("cranberry");
    let input = serde_json::json!({"file_uri":first_uri,"definition":"sip"});
    let denied = read(command(&repo).args(plain), input);
    assert_eq!(denied.status.code(), Some(1));
    assert!(denied.stdout.is_empty());
    fs::remove_file(&first).unwrap();
    assert_eq!(top(), partial);
    symlink(many.join("0.txt"), &first).unwrap();
    unavailable("cranberry");
    fs::remove_file(&first).unwrap();
    fs::remove_dir_all(&many).unwrap();
    for (path, _, _) in files {
        fs::write(repo.join(path), "cranberry").unwrap();
    }
    let skipped = (files.len() + 65).into();
    assert_eq!(top(), (None, Some(skipped), clean.2.clone()));
    run_git(&repo, &["restore", "."]);
    assert_eq!(top(), clean);

    run_git(&repo, &["checkout", "-q", "renamed"]);
    // Neither a citation of another commit nor one of this commit indexes it.
    let head = common::text(&run_git(&repo, &["rev-parse", "HEAD"])).0;
    let platby = go
        .replace(revision.trim(), head.trim())
        .replace("cup.go", "platby.rs");
    let before = (stored(), fs::read(&receipt).ok());
    for (uri, name) in [(go, "Sip"), (&platby, "charge_once")] {
        assert_eq!(lookup(uri, name)["status"], "unavailable");
    }
    assert_eq!((stored(), fs::read(&receipt).ok()), before);
    search(&repo, "platby.rs");
    assert_eq!(
        lookup(&platby, "charge_once")["source_span"]["start_byte"],
        10
    );

    let linked = home.join("linked");
    run_git(&repo, &["worktree", "add", "-q", "--detach", "../linked"]);
    run_git(&linked, &["mv", "platby.rs", "peer.rs"]);
    commit(&linked);
    // A worktree created after setup still needs explicit registration.
    refused(command(&linked).args(query));
    refused(init(&linked).env("XDG_STATE_HOME", repo.join("state")));
    assert!(!repo.join("state").exists());
    fs::write(repo.join("code"), "original").unwrap();
    fs::write(linked.join("code"), "different").unwrap();
    // First setup from the detached worktree also binds the primary checkout.
    // No repeat from a sibling may fill a removed or damaged path slot.
    let isolated = home.join("fresh-state");
    let setup = || {
        init(&linked)
            .env("XDG_STATE_HOME", &isolated)
            .output()
            .unwrap()
    };
    let output = setup();
    assert_clean(&sentinels, &output, &sandbox, "linked init");
    assert!(output.status.success());
    let slots = isolated.join("fyrr/mcp/projects");
    assert_eq!(fs::read_dir(&slots).unwrap().count(), 2);
    let primary = slots.join(state.parent().unwrap().file_name().unwrap());
    let reservation = only_child(&primary);
    assert_eq!(reservation.file_name(), state.file_name());
    assert!(fyrr_storage::is_private_directory(
        &reservation.symlink_metadata().unwrap()
    ));
    // Simulate interruption between the two mkdirs for the last peer.
    // Only explicit setup can finish publishing the repository.
    let repository = only_child(&slots.with_file_name("repositories"));
    let pending = repository.with_extension("pending");
    fs::rename(&repository, &pending).unwrap();
    // Even the first checkout's complete index cannot authorize a search
    // while the shared repository binding is unpublished.
    refused(
        command(&linked)
            .env("XDG_STATE_HOME", &isolated)
            .args(query),
    );
    fs::remove_dir(&reservation).unwrap();
    fs::rename(&primary, primary.with_extension("pending")).unwrap();
    assert!(setup().status.success());
    assert!(repository.is_dir() && !pending.exists());
    assert_eq!(only_child(&primary), reservation);

    // Only the detached checkout ran init. Its peer builds a distinct index
    // lazily and returns its own revision even during a simultaneous search.
    let output = read(
        command(&repo)
            .env("XDG_STATE_HOME", &isolated)
            .args(["context", "read"]),
        serde_json::json!({"file_uri":platby,"definition":"charge_once"}),
    );
    assert_eq!(
        common::text(&output).0,
        "{\"items\":[{\"status\":\"unavailable\"}]}\n"
    );
    assert!(fs::read_dir(&reservation).unwrap().next().is_none());
    let start = |path: &Path| {
        command(path)
            .env("XDG_STATE_HOME", &isolated)
            .args(query)
            .spawn()
            .unwrap()
    };
    let [main, peer] =
        [start(&subdir), start(&linked)].map(|child| child.wait_with_output().unwrap());
    check_hit(main, "platby.rs");
    check_hit(peer, "peer.rs");
    assert!(reservation.join("index").is_dir());
    fs::rename(&reservation, isolated.join("retired")).unwrap();
    refused(command(&repo).env("XDG_STATE_HOME", &isolated).args(query));
    assert!(setup().status.success());
    assert!(fs::read_dir(&primary).unwrap().next().is_none());
    fs::remove_dir(&primary).unwrap();
    assert!(setup().status.success());
    assert!(!primary.exists());
    fs::remove_dir(only_child(&repository)).unwrap();
    refused(init(&linked).env("XDG_STATE_HOME", &isolated));
    fs::remove_dir(&repository).unwrap();
    refused(init(&linked).env("XDG_STATE_HOME", &isolated));
    fs::set_permissions(&linked, fs::Permissions::from_mode(0o000)).unwrap();
    let missing = init(&repo)
        .env("XDG_STATE_HOME", &isolated)
        .output()
        .unwrap();
    fs::set_permissions(&linked, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(missing.status.code(), Some(78));
    refused(init(&repo).env("XDG_STATE_HOME", &isolated));
    assert!(!repository.exists() && !primary.exists());

    let first = init(&linked).spawn().unwrap();
    assert!(init(&repo).output().unwrap().status.success());
    assert!(first.wait_with_output().unwrap().status.success());
    assert_eq!(fs::read_dir(&projects).unwrap().count(), 2);
    assert_eq!(only_child(&only_child(&repositories)), shared);
    fs::write(shared.join("record"), "kept").unwrap();
    let copy = home.join("copy");
    fs::create_dir(&copy).unwrap();
    fs::copy(linked.join(".git"), copy.join(".git")).unwrap();
    refused(&mut init(&copy));
    fs::remove_file(linked.join("code")).unwrap();
    run_git(&repo, &["worktree", "remove", "../linked"]);
    assert!(init(&repo).output().unwrap().status.success());
    assert_eq!(fs::read_to_string(shared.join("record")).unwrap(), "kept");
    run_git(&repo, &["clone", "-q", "--local", ".", "../clone"]);
    let clone = home.join("clone");
    // The other repository can use its own root, but cannot take the
    // removed linked worktree's binding, even if the inode is recycled.
    run_git(&clone, &["worktree", "add", "-q", "--detach", "../linked"]);
    // Interrupted just before publishing the old sibling. Keep the
    // reservation intact, but let the new repository use its other trees.
    let old = only_child(&slots);
    let staged = old.with_extension("pending");
    fs::rename(&old, &staged).unwrap();
    let identity = only_child(&staged);
    // A real index is not an empty reservation. Reject it without deleting
    // it, then model the empty staging directory left before publication.
    refused(init(&clone).env("XDG_STATE_HOME", &isolated));
    assert!(identity.join("index").is_dir());
    fs::rename(&identity, isolated.join("retired-peer")).unwrap();
    fyrr_storage::private_directory(&identity).unwrap();
    let output = init(&clone)
        .env("XDG_STATE_HOME", &isolated)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", common::text(&output));
    refused(init(&linked).env("XDG_STATE_HOME", &isolated));
    assert_eq!(only_child(&staged), identity);
    assert!(!old.exists());
    fs::set_permissions(&linked, fs::Permissions::from_mode(0o000)).unwrap();
    let fresh = init(&clone).output().unwrap();
    fs::set_permissions(&linked, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(fresh.status.success(), "{:?}", common::text(&fresh));
    let repeat = init(&clone).output().unwrap();
    assert!(repeat.status.success(), "{:?}", common::text(&repeat));
    assert_eq!(repeat.stdout, fresh.stdout);
    refused(&mut init(&linked));
    run_git(&clone, &["worktree", "remove", "../linked"]);
    assert_eq!(fs::read_dir(&repositories).unwrap().count(), 2);
    // Even an ineligible sibling must stay outside the state directory.
    let raw = home.join(std::ffi::OsStr::from_bytes(b"other-\xff"));
    assert!(
        Command::new(bin.join("git"))
            .env_clear()
            .env("HOME", &home)
            .current_dir(&clone)
            .args(["worktree", "add", "-q", "--detach"])
            .arg(&raw)
            .status()
            .unwrap()
            .success()
    );
    assert!(init(&clone).output().unwrap().status.success());
    refused(init(&clone).env("XDG_STATE_HOME", raw.join("state")));
    assert!(!raw.join("state").exists());
    fs::write(clone.join(".git/HEAD"), format!("{}\n", "a".repeat(40))).unwrap();
    refused(&mut init(&clone));
    fs::remove_dir_all(&clone).unwrap();
    run_git(&repo, &["clone", "-q", "--local", ".", "../clone"]);
    refused(&mut init(&clone));
    assert_eq!(fs::read_to_string(shared.join("record")).unwrap(), "kept");
    fs::rename(&repo, home.join("original")).unwrap();
    fs::create_dir(&repo).unwrap();
    run_git(&repo, &["init", "-q"]);
    refused(&mut init(&repo));
    assert_eq!(fs::read_dir(&projects).unwrap().count(), 3);

    // Commits without an eligible text file publish nothing. Setup reports
    // that, search explains it, and repeating either writes nothing.
    let plain = home.join("plain");
    fs::create_dir(&plain).unwrap();
    run_git(&plain, &["init", "-q"]);
    let base = home.join("plain-state");
    let run = |args: &[&str]| {
        let mut command = command(&plain);
        let output = command.env("XDG_STATE_HOME", &base).args(args).output();
        let output = output.unwrap();
        assert_clean(&sentinels, &output, &sandbox, "commit without text");
        let (stdout, stderr) = common::text(&output);
        (output.status.code(), stdout, stderr)
    };
    let failed = |error: &str| (Some(1), String::new(), format!("error: {error}\n"));
    let no_text = "this commit has no eligible text file to search; commit one, then search again";
    for (path, data) in [
        ("", ""),
        ("empty.txt", ""),
        ("image.bin", "a\0b"),
        (".env", "apricot"),
    ] {
        if !path.is_empty() {
            fs::write(plain.join(path), data).unwrap();
            run_git(&plain, &["add", "-f", path]);
        }
        commit(&plain);
        let (code, summary, stderr) = run(&["init"]);
        assert_eq!(code, Some(0), "{path}: {stderr}");
        assert!(summary.contains("(0 files)"));
        assert!(summary.contains("Commit an eligible text file"));
        let state = only_child(&only_child(&base.join("fyrr/mcp/projects")));
        let before = stored_in(&state);
        assert_eq!(run(&query), failed(no_text));
        assert_eq!(run(&["init"]), (Some(0), summary, String::new()));
        assert_eq!(stored_in(&state), before);
        assert!(!state.join("snapshot.json").exists());
    }
    let state = only_child(&only_child(&base.join("fyrr/mcp/projects")));
    for limit in ["0", "76", "99999999999"] {
        let (code, _, stderr) = run(&["search", "apricot", "--limit", limit]);
        assert_eq!(code, Some(2));
        assert_eq!(stderr, "error: --limit must be from 1 to 75\n");
    }
    assert!(run(&["search", " "]).2.contains("pass a valid query"));
    // A receipt proves an earlier publication, so this one was lost.
    let receipt = state.join("snapshot.json");
    fs::write(&receipt, "{}").unwrap();
    for args in [&["init"][..], &query] {
        assert_eq!(run(args), failed("publication_unavailable"));
    }
    fs::remove_file(&receipt).unwrap();
    // The first text file is published, and so is the deletion of the last one.
    let hits = || {
        let (code, stdout, stderr) = run(&query);
        assert_eq!(code, Some(0), "{stderr}");
        let answer: fyrr_core::mcp::SearchOutput = serde_json::from_str(&stdout).unwrap();
        answer.hits.len()
    };
    fs::write(plain.join("first.txt"), "apricot").unwrap();
    run_git(&plain, &["add", "first.txt"]);
    commit(&plain);
    assert_eq!(hits(), 1);
    run_git(&plain, &["rm", "-q", "first.txt"]);
    commit(&plain);
    assert_eq!(hits(), 0);
    // Losing that publication is no return to an index without one.
    let head = state.join("index/namespaces/folder/head.json");
    let mut lost: serde_json::Value = serde_json::from_slice(&fs::read(&head).unwrap()).unwrap();
    lost["content"] = serde_json::Value::Null;
    fs::write(&head, lost.to_string()).unwrap();
    for _ in 0..2 {
        for args in [&["init"][..], &query] {
            let (code, stdout, stderr) = run(args);
            assert_eq!((code, stdout.as_str()), (Some(1), ""));
            assert!(!stderr.contains(no_text));
        }
        let _ = fs::remove_file(&receipt);
    }
    run_git(&home, &["init", "-q"]);
    refused(&mut init(&home));
    refused(&mut init(&home.join(".git")));
}

#[test]
fn response_truncation_counts_cannot_carry_private_values() {
    use fyrr_core::mcp::Truncation;
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-response-truncation");
    let marker = sentinels.mark("truncated-private-text");
    for value in [
        serde_json::json!({"text_dropped": marker, "hits_dropped": 0}),
        serde_json::json!({"text_dropped": 0, "hits_dropped": marker}),
        serde_json::json!({"text_dropped": 4294967296u64, "hits_dropped": 0}),
        serde_json::json!({"text_dropped": 0, "hits_dropped": -1}),
    ] {
        assert!(serde_json::from_value::<Truncation>(value).is_err());
    }
    let counts = Truncation {
        text_dropped: u32::MAX,
        hits_dropped: u32::MAX,
    };
    let output = std::process::Output {
        status: std::os::unix::process::ExitStatusExt::from_raw(0),
        stdout: serde_json::to_vec(&counts).unwrap(),
        stderr: vec![],
    };
    assert_clean(&sentinels, &output, &sandbox, "response truncation counts");
}

/// The real-S3 embedding cases also inspect logs after live and failed responses.
#[test]
fn live_embedding_configuration_and_startup_keep_values_private() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-live-embedding");
    let secret = sentinels.mark("embedding-api-key");
    let query = sentinels.mark("embedding-query");
    let config = sandbox.input("embedding.toml", "[namespace]\nname='privacy-embedding'\n[storage]\nuri='s3://privacy-embedding'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\nmodel='fixture-model'\ndimensions=512\nsend_dimensions=true\nreader_live=true\napi_key={env='EMBEDDING_SENTINEL_KEY'}\nspend={limit_microusd=100,max_call_microusd=10}\nroles={document={prefix='document:',input_type='document'},query={prefix='query:',input_type='query'}}\n");
    for args in [
        vec!["config", "check"],
        vec!["config", "show"],
        vec!["reader", "search", &query],
        #[cfg(feature = "writer")]
        vec!["writer", "sync"],
    ] {
        let mut command = vec!["--config", config.to_str().unwrap()];
        command.extend(args);
        let output = sandbox.run(command, &[("EMBEDDING_SENTINEL_KEY", &secret)]);
        assert_clean(&sentinels, &output, &sandbox, "live embedding startup");
    }
    let uncapped = sandbox.input(
        "uncapped.toml",
        &std::fs::read_to_string(&config).unwrap().replace_exactly(
            "spend={limit_microusd=100,max_call_microusd=10}",
            "",
            1,
        ),
    );
    let output = sandbox.run(
        ["--config", uncapped.to_str().unwrap(), "config", "check"],
        &[("EMBEDDING_SENTINEL_KEY", &secret)],
    );
    assert!(!output.status.success());
    assert_clean(
        &sentinels,
        &output,
        &sandbox,
        "live embedding without a cap",
    );
    let output = sandbox.run(
        [
            "--config",
            uncapped.to_str().unwrap(),
            "reader",
            "search",
            &query,
            "--json",
        ],
        &[("EMBEDDING_SENTINEL_KEY", &secret)],
    );
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("embedding_spend_limit_required"));
    assert_clean(&sentinels, &output, &sandbox, "named live-spend refusal");
}

/// Runtime payload privacy is also exercised by tools_rerank_* over real S3.
#[test]
fn reranker_configuration_and_startup_keep_values_private() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-reranker");
    let secret = sentinels.mark("rerank-secret");
    let query = sentinels.mark("rerank-query");
    let document = sentinels.mark("rerank-document");
    let config = sandbox.input("rerank.toml", "[namespace]\nname='privacy-rerank'\n[namespace.rerank]\nendpoint='http://127.0.0.1:9/rerank'\nmodel='test'\napi_key={env='RERANK_SENTINEL_KEY'}\ncandidates=5\nweight=0.5\ndeadline='100ms'\nspend_limit_microusd=10\nmax_call_cost_microusd=10\n[storage]\nuri='s3://privacy-rerank'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n[embedding]\nendpoint='http://127.0.0.1:9'\n");
    for args in [
        vec!["config", "check"],
        vec!["config", "show"],
        vec!["reader", "search", &query],
    ] {
        let mut command = vec!["--config", config.to_str().unwrap()];
        command.extend(args);
        let output = sandbox.run(command, &[("RERANK_SENTINEL_KEY", &secret)]);
        assert_clean(&sentinels, &output, &sandbox, "reranker startup");
    }
    let invalid = sandbox.input(
        "invalid-rerank.toml",
        &std::fs::read_to_string(&config).unwrap().replace_exactly(
            "api_key={env='RERANK_SENTINEL_KEY'}",
            &format!("api_key='{secret}{document}'"),
            1,
        ),
    );
    let output = sandbox.run(
        ["--config", invalid.to_str().unwrap(), "config", "check"],
        &[],
    );
    assert!(!output.status.success());
    assert_clean(
        &sentinels,
        &output,
        &sandbox,
        "reranker literal credential refusal",
    );
}

/// The real HTTP/JWKS/S3 test also scans serving logs after successful requests.
/// This sentinel covers HTTP configuration and startup errors in both builds.
#[test]
fn http_reader_configuration_and_startup_keep_identity_and_credentials_private() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-reader-http");
    let subject = sentinels.mark("http-subject");
    let operator = sentinels.mark("http-operator");
    let config = sandbox.input("http.toml", &format!("[namespace]\nname='privacy-http'\n[storage]\nuri='s3://privacy-http'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n[identity]\nstdio_user='{subject}'\nhashing_key={{env='HTTP_SENTINEL_KEY'}}\n[identity.oidc]\nissuer='http://127.0.0.1:9'\naudience='fyrr'\njwks_url='http://127.0.0.1:9/jwks'\n[reader.http]\nlisten='127.0.0.1:0'\npublic_url='http://127.0.0.1:9/mcp'\noperator_credential={{env='HTTP_SENTINEL_OPERATOR'}}\n"));
    let input = sandbox.input("audit.jsonl", &operator);
    for args in [
        vec!["config", "show"],
        vec!["reader", "serve"],
        vec!["reader", "check"],
        vec!["reader", "prewarm"],
        vec![
            "writer",
            "audit",
            "--document",
            &subject,
            input.to_str().unwrap(),
        ],
    ] {
        let output = sandbox.configured(
            &config,
            &args,
            &[
                ("HTTP_SENTINEL_KEY", &operator),
                ("HTTP_SENTINEL_OPERATOR", &operator),
            ],
        );
        assert_clean(&sentinels, &output, &sandbox, "HTTP reader diagnostics");
        if args.contains(&"audit") {
            if cfg!(feature = "writer") {
                assert!(String::from_utf8_lossy(&output.stderr).contains("audit.jsonl:1"));
            }
            assert_eq!(
                output.status.code(),
                Some(if cfg!(feature = "writer") { 1 } else { 69 })
            );
        }
    }

    // API keys: the secret, the name and the hashes derived from them stay out of
    // every output, for a valid file, a refused one and a started reader.
    // 32 characters of the secret's random part, beyond the marker.
    const TAIL: &str = "Zk9Qm3Xw7Vb1Nc5Hd2Fg8Jt4Ls6Pr0Ay";
    let secret = |sentinels: &mut Sentinels, category: &str| {
        let secret = format!("fyrr_key_{}-{TAIL}", sentinels.mark(category));
        assert!(fyrr_core::config::is_api_key_secret(&secret), "{secret}");
        sentinels.plant(&secret, category);
        secret
    };
    let shared = secret(&mut sentinels, "api-key-secret");
    sentinels.plant(TAIL, "api-key-secret-tail");
    let wrong = format!("fyrr_key_{}", sentinels.mark("api-key-malformed"));
    // `config show` prints the operator's own file, key names included, so the
    // names are checked everywhere else.
    let mut names = Sentinels::new();
    let mut name = |category: &str| {
        let name = names.mark(category).to_lowercase();
        names.plant(&name, category);
        name
    };
    let (one, two, three) = (
        name("key-name-one"),
        name("key-name-two"),
        name("key-name-three"),
    );
    let group = sentinels.mark("api-key-group");
    // The hashing key is the test process's own PATH, so that this process can
    // derive the hashes the reader would; nothing in this test is secret.
    let config = sandbox.input("api-keys.toml", &format!("[namespace]\nname='privacy-keys'\n[storage]\nuri='s3://privacy-keys'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n[identity]\nhashing_key={{env='PATH'}}\n[[identity.api_keys]]\nname='{one}'\nkey={{env='KEYS_SENTINEL_ONE'}}\nreaders=['grp:{group}']\n[[identity.api_keys]]\nname='{two}'\nkey={{env='KEYS_SENTINEL_TWO'}}\nreaders=['grp:{group}']\n[[identity.api_keys]]\nname='{three}'\nkey={{env='KEYS_SENTINEL_THREE'}}\nreaders=['grp:{group}']\n[reader.http]\nlisten='127.0.0.1:0'\npublic_url='http://127.0.0.1:9/mcp'\n"));
    let loaded = fyrr_core::config::load(&config).expect("the configuration parses");
    #[cfg(feature = "writer")]
    let hashes = [
        fyrr_storage::api_key_deployment_hash(&loaded.config, &shared).unwrap(),
        fyrr_storage::api_key_subject(&loaded.config, &shared).unwrap(),
        fyrr_storage::api_key_principal(&loaded.config, &one).unwrap(),
    ];
    #[cfg(not(feature = "writer"))]
    let hashes = [
        fyrr_storage::api_key_deployment_hash(&loaded.config, &shared).unwrap(),
        fyrr_storage::api_key_subject(&loaded.config, &shared).unwrap(),
    ];
    for hash in hashes {
        sentinels.plant(&hash, "api-key-hash");
        sentinels.plant(&hash["key:".len()..], "api-key-hash-digits");
        names.plant(&hash, "api-key-hash");
    }
    let environment = [
        ("KEYS_SENTINEL_ONE", shared.as_str()),
        // The same secret twice and a malformed one: refused without echo.
        ("KEYS_SENTINEL_TWO", shared.as_str()),
        ("KEYS_SENTINEL_THREE", wrong.as_str()),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];
    let commands = [
        vec!["config", "check"],
        vec!["config", "check", "--no-env"],
        vec!["config", "show"],
        vec!["reader", "serve"],
        vec!["reader", "check"],
    ];
    #[cfg(feature = "writer")]
    let commands = commands.into_iter().chain([
        vec!["writer", "status"],
        vec!["writer", "commit"],
        vec!["writer", "keys"],
    ]);
    for args in commands {
        let mut command = vec!["--config", config.to_str().expect("config path")];
        command.extend(args);
        let output = sandbox.run(command.clone(), &environment);
        assert_clean(&sentinels, &output, &sandbox, "API key diagnostics");
        if !command.contains(&"show") {
            assert_clean(&names, &output, &sandbox, "API key names");
        }
        if command == ["--config", config.to_str().unwrap(), "config", "check"] {
            assert!(
                !output.status.success(),
                "the shared and malformed secrets are refused"
            );
        }
    }
}

#[cfg(feature = "writer")]
#[test]
fn directory_snapshot_errors_never_echo_private_input() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-directory");
    let marker = sentinels.mark("directory-identity");
    let snapshot = sandbox.input(
        "snapshot.json",
        &format!("{{\"schema_version\":\"1.0\",\"users\":\"{marker}\"}}"),
    );
    let config = config_with(&format!(
        "[identity.directory]\nprovider = \"snapshot\"\nsnapshot_file = \"{}\"\n",
        snapshot.display()
    ));
    let storage = snapshot.with_file_name("storage");
    let config = sandbox.input(
        "fyrr.toml",
        &config.replace_exactly(
            "s3://fyrr-data/acme",
            &format!("file://{}", storage.display()),
            1,
        ),
    );
    let created = sandbox.configured(&config, ["writer", "namespace", "create"], &[]);
    assert!(created.status.success(), "{}", common::text(&created).1);
    let result = sandbox.configured(&config, ["writer", "sync", "--directory"], &[]);
    assert!(!result.status.success());
    assert!(
        common::text(&result)
            .1
            .contains("directory_snapshot_invalid")
    );
    assert_clean(
        &sentinels,
        &result,
        &sandbox,
        "directory snapshot diagnostics",
    );
    let account = sentinels.mark("account");
    let links = sandbox.input("links.json", &format!(r#"[{{"source":"s","account":"{account}","person":"{marker}@example.test","{marker}":1}}]"#));
    let settings = std::fs::read_to_string(&config).unwrap();
    let (base, _) = settings.split_once("[identity.directory]").unwrap();
    std::fs::write(&config,format!("{base}[identity.directory]\nprovider='scim'\nissuer='https://issuer.test'\ncredentials={{env='SCIM_TOKEN'}}\nverified_domains=['example.test']\nlinks_file='{}'\n",links.display())).unwrap();
    for (args, code) in [
        (
            &["writer", "sync", "--directory"][..],
            "directory_links_invalid",
        ),
        (&["writer", "unlinked-accounts"][..], "terminal"),
    ] {
        let result = sandbox.configured(&config, args.iter().copied(), &[]);
        assert_clean(&sentinels, &result, &sandbox, "account links");
        assert!(
            !result.status.success() && common::text(&result).1.contains(code),
            "{:?}",
            common::text(&result)
        );
    }
}

#[test]
fn dense_reader_and_namespace_paths_keep_identity_and_query_values_private() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-dense");
    let missing = sentinels.mark("missing-folder");
    let note = sandbox.run(
        [
            "writer",
            "note",
            "--url",
            "http://127.0.0.1:9/mcp",
            "1",
            &missing,
        ],
        &[("FYRR_NOTE_KEY", &missing)],
    );
    assert_clean(&sentinels, &note, &sandbox, "private note");
    assert_eq!(
        note.status.code(),
        Some(if cfg!(feature = "writer") { 1 } else { 69 })
    );
    let expected_exit = if cfg!(feature = "writer") { 78 } else { 2 };
    for folder in ["/", "..", "../home", &missing] {
        let output = sandbox.run(["mcp", folder], &[]);
        assert_eq!(output.status.code(), Some(expected_exit));
        assert_clean(&sentinels, &output, &sandbox, "refused MCP folder");
    }
    let output = sandbox.run(["mcp", "."], &[("FYRR_MCP_KEY", &missing)]);
    assert_clean(&sentinels, &output, &sandbox, "MCP key setup");
    let user = sentinels.mark("stdio-user");
    let token = sentinels.mark("stdio-reader");
    let query = sentinels.mark("query");
    let config=sandbox.input("fyrr.toml",&format!("[namespace]\nname='privacy'\n[storage]\nuri='s3://privacy'\nendpoint='http://127.0.0.1:9'\nallow_http=true\n[embedding]\nendpoint='https://cache.invalid'\n[identity]\nstdio_user='{user}'\nstdio_readers=['grp:{token}']\nhashing_key={{env='DENSE_PRIVACY_KEY'}}\n"));
    let config = config.to_str().expect("config path");
    for args in [
        vec!["config", "show"],
        vec!["reader", "serve"],
        vec!["reader", "check"],
        vec!["reader", "prewarm"],
        vec!["reader", "search", query.as_str()],
        vec!["writer", "sync"],
        vec!["writer", "sync", "--due"],
        vec!["writer", "status"],
        vec!["writer", "serve", "--jobs", query.as_str()],
        vec!["writer", "serve", "--timeout", "0s"],
        vec!["writer", "keys"],
        vec!["writer", "sync", "--directory"],
        vec![
            "writer",
            "credential",
            "--name",
            query.as_str(),
            "--from-env",
            query.as_str(),
        ],
        vec!["writer", "maintain"],
        vec!["writer", "verify"],
        vec!["writer", "restore", query.as_str()],
        vec![
            "writer",
            "document",
            "hide",
            "--source",
            "s",
            "--root-id",
            query.as_str(),
        ],
        vec!["writer", "document", "show", "--url", query.as_str()],
        vec!["writer", "document", "list"],
        vec!["writer", "source", "retire", query.as_str()],
        vec!["writer", "source", "purge", query.as_str()],
        vec!["writer", "source", "purge", query.as_str(), "--confirm"],
        vec!["writer", "commit"],
        vec!["writer", "commit", "--stage-timings"],
        vec!["writer", "commit", "--receipt", query.as_str()],
        vec!["writer", "namespace", "create"],
        vec!["writer", "namespace", "delete"],
        vec!["writer", "namespace", "read-only", "true"],
        vec!["writer", "namespace", "read-only", "false"],
    ] {
        let mut command = vec!["--config", config];
        command.extend(args);
        let result = sandbox.run(
            &command,
            &[
                ("DENSE_PRIVACY_KEY", "test-only-key"),
                ("AWS_EC2_METADATA_DISABLED", "true"),
            ],
        );
        assert_clean(&sentinels, &result, &sandbox, "public output paths");
    }
}

#[test]
fn connect_requires_readers_and_consent_before_sign_in() {
    let sandbox = Sandbox::new("privacy-connect");
    let mut markers = Sentinels::new();
    let reader = format!("grp:{}", markers.mark("reader"));
    let config = sandbox.input("connect.toml", &format!(
        "[namespace]\nname='notes'\n[storage]\nuri='file://{}/store'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n[identity]\nhashing_key={{env='FYRR_IDENTITY_KEY'}}\nencryption_key={{env='CONNECT_KEY'}}\n", sandbox.output().display()));
    let mut args = vec![
        "writer",
        "connect",
        "onedrive",
        "--client-id",
        "11111111-2222-3333-4444-555555555555",
        "--no-browser",
    ];
    for (extra, status, message) in [
        (vec![], 2, "--reader"),
        (vec!["--reader", &reader], 1, "Files.Read"),
    ] {
        args.extend(extra);
        let output = sandbox.configured(&config, &args, &[("CONNECT_KEY", &"ab".repeat(32))]);
        assert_clean(&markers, &output, &sandbox, "connect");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.stdout.is_empty() && !stderr.contains("/authorize"));
        let (status, message) = if cfg!(feature = "writer") {
            (status, message)
        } else {
            (69, "reader-only")
        };
        assert_eq!(output.status.code(), Some(status), "{stderr}");
        assert!(stderr.contains(message), "{stderr}");
    }
    assert!(!sandbox.output().join("store").exists());
}

#[test]
fn secrets_from_the_environment_are_never_printed() {
    let mut sentinels = Sentinels::new();
    let values: Vec<(String, String)> = SECRET_VARS
        .iter()
        .map(|name| ((*name).to_owned(), sentinels.mark("env-secret")))
        .collect();
    let env: Vec<(&str, &str)> = values
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let sandbox = Sandbox::new("privacy-env");
    let config = common::example_config();
    let config = config.to_str().expect("path");
    for args in [
        vec!["--config", config, "config", "check"],
        vec!["--config", config, "config", "show"],
        vec!["--config", config, "config", "schema"],
        vec!["--config", config, "writer", "providers"],
        vec!["--config", config, "writer", "sync", "--dry-run"],
        vec!["--config", config, "reader", "check"],
    ] {
        let output = sandbox.run(&args, &env);
        assert_clean(&sentinels, &output, &sandbox, &args.join(" "));
    }
}

/// Values misplaced in the file: inline secrets, the two redaction gaps
/// found in review (a quote inside a value; a secret-like key inside an
/// array that mixes tables and scalars), type errors and bad reader tokens.
#[test]
fn values_in_the_config_file_never_leave_through_errors() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-config");
    let source = |settings: String| {
        format!(
            "\n[[sources]]\nid = \"jira-eng\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\n{settings}\n"
        )
    };
    let cases = [
        // (config text, whether `config show` must also keep stdout private;
        // non-secret values are intentionally displayed by that command)
        (
            config_with(&source(format!(
                "api_token = \"{}\"",
                sentinels.mark("inline-secret")
            ))),
            true,
        ),
        (
            config_with("").replace_exactly(
                "[embedding]\n",
                &format!(
                    "[embedding]\ndimensions = \"a\\\"{} tail\"\n",
                    sentinels.mark("quoted-value")
                ),
                1,
            ),
            true,
        ),
        (
            config_with("").replace_exactly(
                "[embedding]\n",
                &format!(
                    "[embedding]\ndimensions = \"x`, expected {}\"\n",
                    sentinels.mark("expected-in-value")
                ),
                1,
            ),
            true,
        ),
        (
            config_with(&source(format!(
                "list = [{{ api_token = \"{}\" }}, 1]",
                sentinels.mark("mixed-array-secret")
            ))),
            true,
        ),
        (
            config_with(&source(format!(
                "nested = [[{{ password = \"{}\" }}]]",
                sentinels.mark("nested-array-secret")
            ))),
            true,
        ),
        (
            config_with(&format!(
                "[identity.directory]\nprovider = \"{}\"\n",
                sentinels.mark("enum-value")
            )),
            true,
        ),
        (
            config_with(&format!(
                "\n[[sources]]\nid = \"docs\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"bad-{}\"]\n",
                sentinels.mark("config-reader")
            )),
            false,
        ),
        (
            config_with("").replace_exactly(
                "name = \"acme\"",
                &format!("name = \"{}\"", sentinels.mark("namespace")),
                1,
            ),
            false,
        ),
    ];
    for (index, (text, private_show)) in cases.iter().enumerate() {
        let path = sandbox.input(&format!("case-{index}.toml"), text);
        let path = path.to_str().expect("path");
        let output = sandbox.run(["--config", path, "config", "check", "--no-env"], &[]);
        assert_eq!(output.status.code(), Some(78), "case {index} must fail");
        assert_clean(
            &sentinels,
            &output,
            &sandbox,
            &format!("config check, case {index}"),
        );
        let output = sandbox.run(["--config", path, "config", "show"], &[]);
        assert_eq!(output.status.code(), Some(78), "config show, case {index}");
        if *private_show {
            assert_clean(
                &sentinels,
                &output,
                &sandbox,
                &format!("config show, case {index}"),
            );
        } else {
            assert!(
                sentinels
                    .found_in(&String::from_utf8_lossy(&output.stderr))
                    .is_empty()
            );
        }
    }
}

#[test]
fn query_like_input_is_never_echoed() {
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-query");
    let query = format!("what did {} say", sentinels.mark("query"));
    let bare = sentinels.mark("query-token");
    let secret = format!("fyrr_key_{}-{}", sentinels.mark("key"), "x".repeat(43));
    for (args, body) in [
        (vec!["context"], serde_json::json!({"question":query})),
        (
            vec!["context", "read"],
            serde_json::json!({"uri":format!("test://{query}")}),
        ),
        (
            vec!["context", "read"],
            serde_json::json!({"file_uri":format!("test://{query}")}),
        ),
        #[cfg(feature = "writer")]
        (
            vec!["context", "read"],
            serde_json::json!({
                "file_uri":format!("https://github.com/team/project/blob/{}/{bare}.rs", "a".repeat(40)),
                "definition":bare
            }),
        ),
    ] {
        let input = sandbox.input("question.json", &body.to_string());
        let mut command = common::fyrr();
        command.stdin(std::fs::File::open(input).unwrap());
        let output = sandbox.run_command(
            command,
            args,
            &[
                ("FYRR_API_KEY", &secret),
                ("FYRR_NAMESPACE", "notes"),
                ("FYRR_READER", "http://127.0.0.1:9"),
            ],
        );
        assert_clean(&sentinels, &output, &sandbox, "context");
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stderr, b"{\"error\":\"reader_unavailable\"}\n");
    }
    let config = common::example_config();
    let config = config.to_str().expect("path");
    for args in [
        vec!["remember", "--id", &bare, "--replace", &secret],
        vec!["send", &bare, &secret],
        vec!["recall", &bare, &secret],
        vec!["recall", &bare, "--same-evidence"],
        vec!["reader", "search", query.as_str()],
        vec!["reader", "search", "--", query.as_str()],
        vec!["reader", "search", "--limit", query.as_str()],
        vec!["reader", "search", "--output", query.as_str()],
        vec!["--config", config, "writer", "sync", query.as_str()],
        vec![
            "--config",
            config,
            "writer",
            "sync",
            "--dry-run",
            query.as_str(),
        ],
        vec![
            "--config",
            config,
            "writer",
            "sync",
            "--dry-run",
            bare.as_str(),
        ],
        vec![
            "--config",
            config,
            "writer",
            "sync",
            "--dry-run",
            "--kind",
            bare.as_str(),
        ],
        vec![
            "--config",
            config,
            "writer",
            "sync",
            "--dry-run",
            "--timeout",
            bare.as_str(),
        ],
        vec![query.as_str()],
        vec![bare.as_str()],
        vec!["config", "check", &format!("--{bare}")],
    ] {
        let output = sandbox.run(&args, &[]);
        assert_ne!(output.status.code(), Some(0), "{args:?}");
        assert_clean(&sentinels, &output, &sandbox, &format!("{args:?}"));
    }
}

#[cfg(feature = "writer")]
mod providers {
    use super::*;
    use common::{provider_fixture, source};

    /// The bundled Notion source refuses inline integration credentials and
    /// redacts an environment credential through the real config commands.
    #[test]
    fn notion_credentials_never_leave_config_commands() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-notion");
        let secret = sentinels.mark("notion-integration-secret");
        for (name, token, valid) in [
            ("literal", format!("\"{secret}\""), false),
            (
                "reference",
                "{ env = \"NOTION_SENTINEL_TOKEN\" }".to_owned(),
                true,
            ),
        ] {
            let config = config_with(&format!(
                "\n[[sources]]\nid='notion'\ntype='notion'\npermissions='fixed'\n\
                 readers=['grp:fixture']\n[sources.settings]\ntoken={token}\n\
                 [sources.scope]\nroot_pages=['11111111-2222-3333-4444-555555555555']\n"
            ));
            let path = sandbox.input(&format!("{name}.toml"), &config);
            let path = path.to_str().expect("path");
            let mut server = crate::dense_path::mcp::Mcp::spawn(
                sandbox
                    .configured_command(path.as_ref(), ["writer", "mcp"])
                    .env("NOTION_SENTINEL_TOKEN", &secret),
                Some(&sandbox.output().join("mcp.stderr")),
            );
            let result = server.call("config_check", serde_json::json!({}));
            assert_eq!(result["isError"], !valid);
            assert!(sentinels.found_in(&result.to_string()).is_empty());
            for command in ["check", "show"] {
                let output = sandbox.run(
                    ["--config", path, "config", command],
                    &[("NOTION_SENTINEL_TOKEN", secret.as_str())],
                );
                assert_eq!(output.status.success(), valid, "notion config {command}");
                assert_clean(&sentinels, &output, &sandbox, "notion config");
            }
        }
    }

    /// A dry run over a provider whose documents carry markers in every
    /// field, for every sync kind.
    #[test]
    fn a_provider_dry_run_never_prints_document_values() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-dry-run");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = config_with(&format!(
            "\n[[sources]]\nid = \"docs\"\ntype = \"sentinel-docs\"\n[sources.intervals]\npermissions = \"30m\"\nmembers = \"30m\"\n[sources.scope]\nfixture = \"{}\"\n",
            fixture.display()
        ));
        let path = sandbox.input("fyrr.toml", &config);
        let output = sandbox.configured(&path, ["writer", "sync", "--dry-run"], &[]);
        let (stdout, stderr) = common::text(&output);
        assert!(output.status.success(), "{stdout}{stderr}");
        for kind in ["content", "permissions", "members", "reconcile"] {
            assert!(stdout.contains(&format!("  {kind}")), "{kind}: {stdout}");
        }
        assert_clean(&sentinels, &output, &sandbox, "dry run");
        let output = sandbox.configured(&path, ["writer", "check", "docs"], &[]);
        assert_eq!(output.status.code(), Some(1));
        assert!(common::text(&output).1.contains("writer sync --dry-run"));
        assert_clean(&sentinels, &output, &sandbox, "unsupported check");
    }

    /// Contract violations whose offending values are markers.
    #[test]
    fn contract_validation_errors_never_echo_values() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-contract");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let variants = [
            "readers",
            "attributes",
            "root-id",
            "null-text",
            "null-readers",
            "large-string",
            "duplicate",
            "cursor",
        ];
        let mut config = String::new();
        for variant in variants {
            config.push_str(&source(
                variant,
                "sentinel-invalid",
                &fixture,
                &format!("variant = \"{variant}\""),
            ));
        }
        let path = sandbox.input("fyrr.toml", &config_with(&config));
        let output = sandbox.configured(&path, ["writer", "sync", "--dry-run"], &[]);
        let (stdout, _) = common::text(&output);
        assert_eq!(output.status.code(), Some(1), "{stdout}");
        assert!(
            stdout.contains(&format!("0 source(s) passed, {} failed", variants.len())),
            "{stdout}"
        );
        assert_clean(&sentinels, &output, &sandbox, "contract violations");
    }

    /// Providers that raise, exit or abort with markers in their messages.
    #[test]
    fn failing_providers_never_echo_their_messages() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-failing");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let mut config = String::new();
        for mode in ["raise", "exit", "abort"] {
            config.push_str(&source(
                mode,
                "sentinel-failing",
                &fixture,
                &format!("mode = \"{mode}\""),
            ));
        }
        let path = sandbox.input("fyrr.toml", &config_with(&config));
        let output = sandbox.configured(&path, ["writer", "sync", "--dry-run"], &[]);
        let (stdout, _) = common::text(&output);
        assert!(stdout.contains("0 source(s) passed, 3 failed"), "{stdout}");
        assert!(stdout.contains("the provider failed"), "{stdout}");
        assert!(
            stdout.contains("source exit (provider sentinel-failing 1.0.0): FAILED"),
            "{stdout}"
        );
        assert_clean(&sentinels, &output, &sandbox, "failing providers");

        let storage = sandbox.output().join("storage");
        let local = format!(
            "[namespace]\nname='privacy'\n[storage]\nuri='file://{}'\n\
             [identity]\nhashing_key={{env='FYRR_IDENTITY_KEY'}}\n{config}",
            storage.display()
        );
        let path = sandbox.input("local.toml", &local);
        let run = |args: &[&str]| {
            let output = sandbox.configured(&path, args, &[]);
            assert_clean(&sentinels, &output, &sandbox, "source failure");
            output
        };
        let created = run(&["writer", "namespace", "create"]);
        assert!(created.status.success(), "{:?}", common::text(&created));
        let sync = run(&["writer", "sync", "raise"]);
        assert_eq!(sync.status.code(), Some(1), "{:?}", common::text(&sync));
        let status = run(&["writer", "status", "--sources"]);
        let report: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(
            report["sources"]["raise"]["last_failure"]["code"], "provider_failure",
            "{report}"
        );
        assert!(report["sources"]["exit"]["last_failure"].is_null());
    }

    /// GitHub App keys use only environment references; config commands never reveal them.
    #[test]
    fn github_app_keys_never_leave_config_commands() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-github");
        let secret = sentinels.mark("github-app-private-key");
        for (name, key, valid) in [
            ("literal", format!("\"{secret}\""), false),
            (
                "reference",
                "{ env = \"GITHUB_SENTINEL_KEY\" }".to_owned(),
                true,
            ),
        ] {
            let config = config_with(&format!(
                "\n[[sources]]\nid='github'\ntype='github'\npermissions='fixed'\n\
                 readers=['grp:fixture']\n[sources.settings]\napp_id=10\ninstallation_id=20\naccount_id=30\n\
                 private_key={key}\n[[sources.scope.repositories]]\nid=1\nbranch='main'\n"
            ));
            let path = sandbox.input(&format!("{name}.toml"), &config);
            for command in ["check", "show"] {
                let output = sandbox.run(
                    ["--config", path.to_str().unwrap(), "config", command],
                    &[("GITHUB_SENTINEL_KEY", secret.as_str())],
                );
                assert_eq!(output.status.success(), valid, "github config {command}");
                assert_clean(&sentinels, &output, &sandbox, "github config");
            }
        }
    }

    /// Slack user tokens use only environment references; config commands never reveal them.
    #[test]
    fn slack_user_tokens_never_leave_config_commands() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-slack");
        let secret = sentinels.mark("slack-user-token");
        for (name, key, valid) in [
            ("literal", format!("\"{secret}\""), false),
            (
                "reference",
                "{ env = \"SLACK_SENTINEL_TOKEN\" }".to_owned(),
                true,
            ),
        ] {
            let config = config_with(&format!(
                "\n[[sources]]\nid='slack'\ntype='slack'\npermissions='fixed'\n\
                 readers=['grp:fixture']\n[sources.settings]\nworkspace_id='T001'\ntoken={key}\n\
                 [sources.scope]\ninclude=['C001']\n"
            ));
            let path = sandbox.input(&format!("{name}.toml"), &config);
            for command in ["check", "show"] {
                let output = sandbox.run(
                    ["--config", path.to_str().unwrap(), "config", command],
                    &[("SLACK_SENTINEL_TOKEN", secret.as_str())],
                );
                assert_eq!(output.status.success(), valid, "slack config {command}");
                assert_clean(&sentinels, &output, &sandbox, "slack config");
            }
        }
    }

    /// The version the `sentinel-versioned` distribution reports instead of one.
    const VERSION_SENTINEL: &str = "SENTINEL-VERSION";

    /// A `PYTHONPATH` with the test providers and a `fyrr_test_metadata`
    /// module of `source`, which steers their metadata callables.
    fn metadata_controls(sandbox: &Sandbox, source: &str) -> String {
        let module = sandbox.input("fyrr_test_metadata.py", source);
        format!(
            "{}:{}",
            common::test_providers().display(),
            module.parent().unwrap().display()
        )
    }

    /// Invalid or raising provider metadata with markers in it.
    #[test]
    fn provider_listing_never_prints_metadata_values() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-metadata");
        let marker = sentinels.mark("metadata");
        let path = metadata_controls(&sandbox, &format!("MARKER = {marker:?}\n"));
        let env = [("PYTHONPATH", path.as_str())];
        let output = sandbox.run(["writer", "providers"], &env);
        let (stdout, _) = common::text(&output);
        assert_eq!(output.status.code(), Some(1), "{stdout}");
        assert!(stdout.contains("sentinel-bad-metadata"), "{stdout}");
        assert!(stdout.contains("its metadata callable failed"), "{stdout}");
        // A distribution whose version is not a version is listed as invalid,
        // and what it said is printed nowhere.
        assert!(stdout.contains("sentinel-versioned"), "{stdout}");
        assert!(stdout.contains("<invalid>"), "{stdout}");
        assert!(!stdout.contains(VERSION_SENTINEL), "{stdout}");
        assert_clean(&sentinels, &output, &sandbox, "providers");
        for args in [
            vec!["writer", "__worker", "discover"],
            vec![
                "writer",
                "__worker",
                "metadata",
                "--provider",
                "sentinel-bad-metadata",
            ],
        ] {
            let output = sandbox.run(&args, &env);
            assert_eq!(output.status.code(), Some(1));
            assert_clean(&sentinels, &output, &sandbox, "internal metadata worker");
        }

        let config = config_with(
            "\n[[sources]]\nid = \"bad\"\ntype = \"sentinel-bad-metadata\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n",
        );
        let path = sandbox.input("fyrr.toml", &config);
        let output = sandbox.configured(&path, ["config", "check", "--no-env"], &env);
        assert_eq!(output.status.code(), Some(78));
        assert_clean(
            &sentinels,
            &output,
            &sandbox,
            "config check with refused provider",
        );
        let (stdout, stderr) = common::text(&output);
        assert!(!format!("{stdout}{stderr}").contains(VERSION_SENTINEL));

        // A required property the provider's own schema names, which the
        // source leaves out: the diagnostic says that one is missing, not which.
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = config_with(&source("required", "sentinel-bad-required", &fixture, ""));
        let path = sandbox.input("required.toml", &config);
        let output = sandbox.configured(&path, ["config", "check", "--no-env"], &env);
        let (stdout, stderr) = common::text(&output);
        assert_eq!(output.status.code(), Some(78), "{stdout}{stderr}");
        assert!(
            stderr.contains("a field the provider requires is missing"),
            "{stderr}"
        );
        assert_clean(&sentinels, &output, &sandbox, "config check, required name");
    }

    /// A provider field marked secret (under a key fyrr's own heuristic does
    /// not recognize) refuses a literal without echoing it, and the secret
    /// the connector reads from the environment is never printed.
    #[test]
    fn provider_secret_fields_take_only_references() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-provider-secret");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let literal = config_with(&source(
            "secretive",
            "sentinel-secret",
            &fixture,
            &format!("access = \"{}\"", sentinels.mark("provider-secret")),
        ));
        let path = sandbox.input("literal.toml", &literal);
        let path = path.to_str().expect("path");
        let output = sandbox.run(["--config", path, "config", "check", "--no-env"], &[]);
        let (_, stderr) = common::text(&output);
        assert_eq!(output.status.code(), Some(78), "{stderr}");
        assert!(
            stderr.contains("sources[0].settings.access: a secret field holds"),
            "{stderr}"
        );
        assert_clean(&sentinels, &output, &sandbox, "config check");
        let output = sandbox.run(["--config", path, "config", "show"], &[]);
        assert_clean(&sentinels, &output, &sandbox, "config show");

        let reference = config_with(&source(
            "secretive",
            "sentinel-secret",
            &fixture,
            "access = { env = \"SENTINEL_ACCESS\" }",
        ));
        let path = sandbox.input("reference.toml", &reference);
        let secret = sentinels.mark("provider-env-secret");
        let env = [("SENTINEL_ACCESS", secret.as_str())];
        let path = path.to_str().expect("path");
        for args in [
            vec!["--config", path, "config", "check"],
            vec!["--config", path, "config", "show"],
            vec!["--config", path, "writer", "sync", "--dry-run"],
        ] {
            let output = sandbox.run(&args, &env);
            assert!(
                output.status.success(),
                "{args:?}: {:?}",
                common::text(&output)
            );
            assert_clean(&sentinels, &output, &sandbox, &args.join(" "));
        }
    }
    fn worker_report_case(mode: &str) {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-worker-report");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&format!(
                "[writer]\ndocument_max_bytes = \"1MiB\"\n[writer.commit]\ngroup_max_bytes = \"2MiB\"\n{}",
                source(
                    "review",
                    "sentinel-review",
                    &fixture,
                    &format!("mode = \"{mode}\"")
                )
            )),
        );
        let output = sandbox.configured(&config, ["writer", "sync", "--dry-run"], &[]);
        assert_clean(&sentinels, &output, &sandbox, mode);
        assert_eq!(
            output.status.code(),
            Some(if mode == "print" { 0 } else { 1 }),
            "{mode}: {:?}",
            common::text(&output)
        );
        // The worker result channel is a private anonymous socket pair moved to
        // a close-on-exec descriptor before the provider host starts, so a
        // hostile provider trying to spoof `FYRR_WORKER_RESULT` cannot reach it;
        // the provider fails and the worker's own closed diagnostic reaches the
        // supervisor with no sentinel leaked.
        if mode.starts_with("result-") {
            let (stdout, _) = common::text(&output);
            assert!(
                stdout.contains("error: the provider failed"),
                "{mode}: {stdout}"
            );
            assert!(!stdout.contains("the worker failed"), "{mode}: {stdout}");
        }
    }

    #[test]
    fn worker_report_cases() {
        for mode in [
            "print",
            "forge",
            "forge-error",
            "extra-name",
            "extra-huge",
            "text-huge",
            "allocate",
        ] {
            worker_report_case(mode);
        }
    }

    #[test]
    fn nested_secret_lists_are_redacted_and_validated() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-nested-secret");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let marker = sentinels.mark("nested-access");
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&source(
                "nested",
                "sentinel-nested",
                &fixture,
                &format!("accounts = [{{ access = \"{marker}\" }}]"),
            )),
        );
        for action in ["check", "show"] {
            let output = sandbox.configured(&config, ["config", action], &[]);
            assert_clean(&sentinels, &output, &sandbox, action);
            assert_eq!(
                output.status.code(),
                Some(78),
                "{action}: {:?}",
                common::text(&output)
            );
        }
        let config = sandbox.input(
            "valid.toml",
            &config_with(&source(
                "nested",
                "sentinel-nested",
                &fixture,
                "accounts = [{ access = { env = \"NESTED_ACCESS\" } }]",
            )),
        );
        for action in ["check", "show"] {
            let output = sandbox.configured(
                &config,
                ["config", action],
                &[("NESTED_ACCESS", marker.as_str())],
            );
            assert_clean(&sentinels, &output, &sandbox, action);
            assert!(
                output.status.success(),
                "{action}: {:?}",
                common::text(&output)
            );
        }
    }

    #[test]
    fn result_channel_rejects_empty_wrong_kind_and_free_text_reports() {
        for mode in ["result-empty", "result-kinds", "result-error"] {
            worker_report_case(mode);
        }
    }

    fn worker_descendants_case(detached: bool) {
        use std::os::unix::process::CommandExt;
        use std::time::{Duration, Instant};
        for mode in [
            "child-success",
            "child-error",
            "child-exit",
            "child-timeout",
            "child-memory",
            // The Linux fixture probes an abstract socket via /proc. On
            // Darwin make the worker fail while the host and child are live.
            #[cfg(target_os = "macos")]
            "child-kill-worker",
            #[cfg(not(target_os = "macos"))]
            "child-parent-error",
        ] {
            let mut sentinels = Sentinels::new();
            let sandbox = Sandbox::new("privacy-worker-child");
            let pid_file = sandbox.output().join("child.pid");
            let mut data: serde_json::Value =
                serde_json::from_str(&provider_fixture(&mut sentinels)).unwrap();
            data["pid_file"] = pid_file.to_str().unwrap().into();
            data["detached"] = detached.into();
            let fixture = sandbox.input("docs.json", &data.to_string());
            let mut source = source(
                "review",
                "sentinel-review",
                &fixture,
                &format!("mode = \"{mode}\""),
            );
            if mode == "child-memory" {
                source.push_str("\n[writer]\nworker_memory_max_bytes = '512MiB'\n");
            }
            let config = sandbox.input("fyrr.toml", &config_with(&source));
            // Watchdog also bounds the test when the old blocking reader regresses.
            let mut command = common::fyrr();
            command
                .args([
                    "--config",
                    config.to_str().unwrap(),
                    "writer",
                    "sync",
                    "--dry-run",
                    // Long enough for the Python host to start on a busy machine,
                    // which took more than 2 s; `child-timeout` waits it out.
                    "--timeout",
                    "5s",
                ])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .process_group(0);
            let mut child = command.spawn().unwrap();
            let started = Instant::now();
            let completed = loop {
                if child.try_wait().unwrap().is_some() {
                    break true;
                }
                if started.elapsed() > Duration::from_secs(15) {
                    break false;
                }
                std::thread::sleep(Duration::from_millis(20));
            };
            let pid = std::fs::read_to_string(&pid_file)
                .ok()
                .and_then(|p| p.parse::<u32>().ok());
            if !completed {
                let _ = std::process::Command::new("/bin/kill")
                    .args(["-KILL", "--", &format!("-{}", child.id())])
                    .status();
            }
            let output = child.wait_with_output().unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            #[cfg(target_os = "macos")]
            #[allow(unsafe_code)]
            // SAFETY: signal zero checks existence without sending a signal.
            let alive = |pid: u32| unsafe { libc::kill(pid as i32, 0) == 0 };
            #[cfg(not(target_os = "macos"))]
            let alive = |pid: u32| {
                std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    .ok()
                    .is_some_and(|stat| {
                        stat.rsplit_once(") ")
                            .is_some_and(|(_, tail)| !tail.starts_with(['Z', 'X']))
                    })
            };
            if let Some(pid) = pid {
                while alive(pid) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(20));
                }
                #[cfg(target_os = "macos")]
                let survived = alive(pid);
                #[cfg(not(target_os = "macos"))]
                let survived = std::path::Path::new(&format!("/proc/{pid}/stat")).exists();
                if survived {
                    let _ = std::process::Command::new("/bin/kill")
                        .args(["-KILL", &pid.to_string()])
                        .status();
                }
                assert!(
                    !survived,
                    "{mode} detached={detached}: descendant survived or was not reaped"
                );
            } else {
                panic!(
                    "{mode}: provider did not create child: {:?}",
                    common::text(&output)
                );
            }
            assert!(completed, "{mode}: CLI exceeded watchdog");
            if mode == "child-memory" {
                assert!(
                    !common::text(&output).0.contains("timed out"),
                    "memory limit missed"
                );
            }
            assert_eq!(
                output.status.code(),
                Some(if mode == "child-success" { 0 } else { 1 }),
                "{mode}: {:?}",
                common::text(&output)
            );
            assert_clean(&sentinels, &output, &sandbox, mode);
        }
    }

    #[test]
    fn unconfigured_aborting_metadata_does_not_disable_healthy_sources() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-isolated-metadata");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&source("healthy", "sentinel-docs", &fixture, "")),
        );
        let path = metadata_controls(&sandbox, "ABORT = True\n");
        let env = [("PYTHONPATH", path.as_str())];
        let output = sandbox.run(["writer", "providers"], &env);
        assert_eq!(output.status.code(), Some(1));
        let (stdout, _) = common::text(&output);
        assert!(
            stdout
                .lines()
                .any(|line| line.starts_with("sentinel-docs ") && line.ends_with("ok")),
            "{stdout}"
        );
        assert!(stdout.contains("sentinel-raising-metadata"), "{stdout}");
        assert_clean(&sentinels, &output, &sandbox, "metadata listing");
        // The listing above proves isolation between metadata workers. A sync
        // discovers only configured providers, so this half holds by construction:
        // the aborting provider's metadata never runs.
        let output = sandbox.configured(&config, ["writer", "sync", "--dry-run"], &env);
        assert!(output.status.success(), "{:?}", common::text(&output));
        assert_clean(&sentinels, &output, &sandbox, "isolated source");
    }

    #[test]
    fn oversized_text_intake_does_not_materialize_a_second_copy() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-intake-rss");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&format!(
                "[writer]\ndocument_max_bytes = \"1MiB\"\n[writer.commit]\ngroup_max_bytes = \"2MiB\"\n{}",
                source(
                    "review",
                    "sentinel-review",
                    &fixture,
                    "mode = \"text-huge\""
                )
            )),
        );
        let rss_file = sandbox.output().join("rss-kib.txt");
        let baseline_config = sandbox.input(
            "baseline.toml",
            &std::fs::read_to_string(&config)
                .unwrap()
                .replace_exactly("text-huge", "baseline", 1),
        );
        let baseline_rss = sandbox.output().join("baseline-rss-kib.txt");
        let base = common::fyrr();
        let mut peaks = Vec::new();
        for (config, rss_file, exit) in [
            (&baseline_config, &baseline_rss, 0),
            (&config, &rss_file, 1),
        ] {
            let mut command = std::process::Command::new("/usr/bin/time");
            command
                .args(["-f", "%M", "-o"])
                .arg(rss_file)
                .arg(base.get_program());
            for (name, value) in base.get_envs() {
                if let Some(value) = value {
                    command.env(name, value);
                } else {
                    command.env_remove(name);
                }
            }
            let output = command
                .args([
                    "--config",
                    config.to_str().unwrap(),
                    "writer",
                    "sync",
                    "--dry-run",
                ])
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(exit),
                "{:?}",
                common::text(&output)
            );
            peaks.push(
                std::fs::read_to_string(rss_file)
                    .unwrap()
                    .lines()
                    .last()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap(),
            );
            assert_clean(&sentinels, &output, &sandbox, "oversized intake RSS");
        }
        // The producer allocates a 64 MiB Python string and a 64 MiB Arrow buffer.
        // Subtract this executable's measured startup RSS so linked Lance code cannot
        // masquerade as a document copy. A third 64 MiB text copy exceeds this bound.
        assert!(
            peaks[1].saturating_sub(peaks[0]) < 160 * 1024,
            "oversized intake copied text: baseline/oversized peak RSS {peaks:?} KiB"
        );
    }
    #[test]
    fn config_show_refuses_unset_provider_secrets() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-unset-provider-secret");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&source(
                "nested",
                "sentinel-nested",
                &fixture,
                "accounts = [{ access = { env = \"FYRR_TEST_UNSET_NESTED_ACCESS\" } }]",
            )),
        );
        for action in ["check", "show"] {
            let output = sandbox.configured(&config, ["config", action], &[]);
            assert_eq!(
                output.status.code(),
                Some(78),
                "{action}: {:?}",
                common::text(&output)
            );
            assert_clean(&sentinels, &output, &sandbox, action);
        }
    }
    #[test]
    fn worker_groups_are_cleaned_on_every_exit_path() {
        worker_descendants_case(false);
    }

    #[test]
    fn detached_worker_descendants_are_killed_and_reaped_on_every_exit_path() {
        worker_descendants_case(true);
    }

    /// A supervisor killed without running its drop takes its worker's process
    /// group with it: the worker, its Python host and the provider's child.
    #[test]
    fn a_worker_group_ends_with_its_supervisor() {
        worker_group_ends_with_its_supervisor(false);
    }

    /// The same when a launcher started the supervisor with `SIGTERM` blocked,
    /// a mask its worker inherits: the worker's thread for the signal takes it.
    #[test]
    fn a_worker_group_ends_with_its_supervisor_with_sigterm_blocked() {
        worker_group_ends_with_its_supervisor(true);
    }

    /// A worker whose supervisor died before the worker set its parent-death
    /// signal ends at once: its parent is no longer the supervisor its result
    /// socket names.
    #[test]
    fn a_worker_of_a_dead_supervisor_ends_at_once() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::process::CommandExt;
        use std::time::{Duration, Instant};
        // A Python host that marks its start and never answers: only the
        // worker's own check ends the worker before it starts the host.
        let sandbox = Sandbox::new("privacy-worker-dead-supervisor");
        let python = sandbox.output().join("venv/bin/python");
        let started = sandbox.output().join("python.started");
        std::fs::create_dir_all(python.parent().unwrap()).unwrap();
        std::fs::write(
            &python,
            format!("#!/bin/sh\n: > '{}'\nexec sleep 30\n", started.display()),
        )
        .unwrap();
        std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut gone = std::process::Command::new("true").spawn().unwrap();
        let dead = gone.id();
        gone.wait().unwrap();
        let mut worker = common::fyrr()
            .args(["writer", "__worker", "discover"])
            .env("VIRTUAL_ENV", sandbox.output().join("venv"))
            .env("FYRR_WORKER_RESULT", format!("fyrr-worker-{dead}-0"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        // The bound is a watchdog: the worker ends or starts its host well
        // before it on any host.
        let deadline = Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(status) = worker.try_wait().unwrap() {
                break Some(status);
            }
            if started.exists() || Instant::now() >= deadline {
                break None;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        if status.is_none() {
            let _ = std::process::Command::new("/bin/kill")
                .args(["-KILL", "--", &format!("-{}", worker.id())])
                .status();
            let _ = worker.wait();
        }
        assert!(
            !started.exists(),
            "the worker of a dead supervisor started its Python host"
        );
        let status = status.expect("the worker outlived its dead supervisor by 60 s");
        assert!(!status.success(), "{status:?}");
    }

    /// The supervisor started with `SIGTERM` blocked when `blocked`.
    #[allow(unsafe_code)]
    fn worker_group_ends_with_its_supervisor(blocked: bool) {
        use std::os::unix::process::CommandExt;
        use std::time::{Duration, Instant};
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-worker-orphan");
        let pid_file = sandbox.output().join("child.pid");
        let mut data: serde_json::Value =
            serde_json::from_str(&provider_fixture(&mut sentinels)).unwrap();
        data["pid_file"] = pid_file.to_str().unwrap().into();
        let fixture = sandbox.input("docs.json", &data.to_string());
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&source(
                "review",
                "sentinel-review",
                &fixture,
                "mode = \"child-timeout\"",
            )),
        );
        let mut supervisor = common::fyrr();
        supervisor
            .args([
                "--config",
                config.to_str().unwrap(),
                "writer",
                "sync",
                "--dry-run",
                "--timeout",
                "120s",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .process_group(0);
        if blocked {
            // SAFETY: between fork and exec the closure only calls the
            // async-signal-safe `sigemptyset`, `sigaddset` and `sigprocmask`
            // on a set it owns; the mask survives `exec`.
            unsafe {
                supervisor.pre_exec(|| {
                    let mut set = std::mem::zeroed::<libc::sigset_t>();
                    libc::sigemptyset(&mut set);
                    libc::sigaddset(&mut set, libc::SIGTERM);
                    if libc::sigprocmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let mut supervisor = supervisor.spawn().unwrap();
        common::wait_until(
            "the provider starts its child",
            Duration::from_secs(30),
            Duration::from_millis(20),
            || pid_file.exists().then_some(()).ok_or("no pid file"),
        );
        // The worker is the supervisor's child, and leads its own process group.
        #[cfg(target_os = "macos")]
        let processes = |column: usize, id: u32| -> Vec<u32> {
            let ps = std::process::Command::new("ps")
                .args(["-axo", "pid=,ppid=,pgid="])
                .output()
                .unwrap();
            assert!(ps.status.success());
            String::from_utf8(ps.stdout)
                .unwrap()
                .lines()
                .filter_map(|line| {
                    let mut fields = line.split_whitespace();
                    let pid = fields.next()?.parse().ok()?;
                    (fields.nth(column)?.parse::<u32>().ok()? == id).then_some(pid)
                })
                .collect()
        };
        #[cfg(target_os = "macos")]
        let children = |pid| processes(0, pid);
        #[cfg(target_os = "linux")]
        let children = |pid: u32| -> Vec<u32> {
            std::fs::read_dir(format!("/proc/{pid}/task"))
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|task| std::fs::read_to_string(task.path().join("children")).ok())
                .flat_map(|text| {
                    text.split_whitespace()
                        .filter_map(|pid| pid.parse().ok())
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        let workers = children(supervisor.id());
        assert_eq!(workers.len(), 1, "{workers:?}");
        let group = workers[0];
        // Live members of the group: state and process group from `/proc/<pid>/stat`.
        #[cfg(target_os = "macos")]
        let members = || processes(1, group);
        #[cfg(target_os = "linux")]
        let members = || -> Vec<u32> {
            std::fs::read_dir("/proc")
                .unwrap()
                .flatten()
                .filter_map(|entry| {
                    let pid: u32 = entry.file_name().to_str()?.parse().ok()?;
                    let stat = std::fs::read_to_string(entry.path().join("stat")).ok()?;
                    let mut fields = stat.rsplit_once(") ")?.1.split(' ');
                    let state = fields.next()?;
                    let pgrp: u32 = fields.nth(1)?.parse().ok()?;
                    (pgrp == group && !matches!(state, "Z" | "X")).then_some(pid)
                })
                .collect()
        };
        assert!(members().len() >= 3, "{:?}", members());
        supervisor.kill().unwrap();
        supervisor.wait().unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !members().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let survivors = members();
        if !survivors.is_empty() {
            let _ = std::process::Command::new("/bin/kill")
                .args(["-KILL", "--", &format!("-{group}")])
                .status();
        }
        assert_eq!(
            survivors,
            [] as [u32; 0],
            "the worker group outlived its supervisor"
        );
    }

    #[test]
    fn scalar_secret_arrays_are_never_printed_as_aggregates() {
        let mut sentinels = Sentinels::new();
        let sandbox = Sandbox::new("privacy-scalar-secret-array");
        let fixture = sandbox.input("docs.json", &provider_fixture(&mut sentinels));
        let marker = sentinels.mark("scalar-secret");
        let config = sandbox.input(
            "fyrr.toml",
            &config_with(&source(
                "secrets",
                "sentinel-nested",
                &fixture,
                &format!("accounts = []\naccesses = [\"{marker}\"]"),
            )),
        );
        let output = sandbox.configured(&config, ["config", "show"], &[]);
        assert_clean(&sentinels, &output, &sandbox, "scalar secret aggregate");
        assert_eq!(
            output.status.code(),
            Some(78),
            "{:?}",
            common::text(&output)
        );
        let (stdout, _) = common::text(&output);
        assert!(
            stdout.contains("sources[0].settings.accesses = <redacted: secret field>"),
            "{stdout}"
        );
    }
}

/// Inspect the real durable objects, not just writer output. Both the connector
/// batches and assembled membership input must be encrypted, as must raw SCIM state.
#[cfg(feature = "writer")]
#[tokio::test]
#[ignore = "owned RustFS and real writer HTTP; scripts/ci"]
async fn identity_storage_inputs_credentials_missing_key_and_rotation_are_fail_closed() {
    use futures::TryStreamExt;
    use fyrr_core::Contract;
    use object_store::ObjectStoreExt;
    use serde_json::{Value, json};
    use std::process::{Command, Stdio};
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-encrypted-storage");
    let source_id = sentinels.mark("source-account");
    let email = format!("{}@example.test", sentinels.mark("email"));
    let group_id = sentinels.mark("group-account");
    let subject = sentinels.mark("subject");
    let issuer = format!("https://{}.example.test", sentinels.mark("issuer"));
    let credential = sentinels.mark("connector-secret");
    let provider_token = sentinels.mark("scim-secret");
    let password = sentinels.mark("scim-password");
    let operator_token = sentinels.mark("operator-secret");
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let bucket = std::env::var("FYRR_TEST_S3_BUCKET").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    };
    let (writer_metrics, reader_address, reader_metrics) = (free(), free(), free());
    let input=sandbox.input("members.json",&json!({"epoch":1,"members":[{"last":false,"users":[{"id":source_id,"email":email,"email_verification":"verified_corporate","active":true}]},{"last":true,"groups":[{"id":group_id,"members":[format!("usr:{source_id}")]}]}]}).to_string());
    let mut inputs: Value = serde_json::from_slice(&std::fs::read(&input).unwrap()).unwrap();
    let mut document = Sentinels::new();
    let private_text = document.mark("document-text");
    inputs["members"][0]["users"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":sentinels.mark("other-person"),"active":false}));
    inputs["content"] = json!([[{"id":"permission-only","revision":"r1","readers":[format!("usr:{source_id}")],"texts":[format!("storage canary document {private_text}")]}]]);
    inputs["permissions"] = json!([[{"id":"permission-only","revision":"p1","readers":[format!("usr:{source_id}"),format!("grp:{group_id}")]}]]);
    inputs["container_grants"] = json!([[{"container_id":"container-only","container_kind":"folder","permission_revision":"p1","readers":[format!("usr:{source_id}")]}]]);
    std::fs::write(&input, serde_json::to_vec(&inputs).unwrap()).unwrap();
    let config=sandbox.input("fyrr.toml",&format!("[namespace]\nname='privacy-storage'\n[storage]\nuri='s3://{bucket}/privacy-storage-{}-{}'\nendpoint='{endpoint}'\nallow_http=true\naccess_key_id={{env='FYRR_TEST_S3_ACCESS_KEY_ID'}}\nsecret_access_key={{env='FYRR_TEST_S3_SECRET_ACCESS_KEY'}}\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n[identity]\nhashing_key={{env='FYRR_TEST_S3_SECRET_ACCESS_KEY'}}\nencryption_key={{env='FYRR_TEST_ENCRYPTION_KEY'}}\nstdio_user='{email}'\n[identity.directory]\nprovider='scim'\nissuer='{issuer}'\nverified_domains=['example.test']\ncredentials={{env='SCIM_TOKEN'}}\n[writer.credentials]\nSTORED_PROVIDER_SECRET='provider-secret'\n[writer.commit]\ncoalescing_timer='1s'\n[writer.serve]\nmetrics_listen='{writer_metrics}'\n[writer.serve.admin]\nlisten='{address}'\noperator_token={{env='OP_TOKEN'}}\n[[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n[sources.scope]\nfixture='{}'\n[[sources]]\nid='secret-source'\ntype='sentinel-secret'\npermissions='fixed'\nreaders=['grp:fixture']\n[sources.settings]\naccess={{env='STORED_PROVIDER_SECRET'}}\n[sources.scope]\nfixture='{}'\n",std::process::id(),fyrr_core::clock::now().timestamp_micros(),input.display(),input.display()));
    let embedding = common::embedding::Provider::open().await;
    let text = common::embedding::configure(
        &std::fs::read_to_string(&config).unwrap(),
        &format!(
            "endpoint='{}'\napi_key={{env='FYRR_TEST_S3_SECRET_ACCESS_KEY'}}\nspend.limit_microusd=1000000\nspend.max_call_microusd=1",
            embedding.endpoint
        ),
    );
    std::fs::write(&config, text).unwrap();
    let args = |rest: Vec<&'static str>| {
        let mut v = vec!["--config", config.to_str().unwrap()];
        v.extend(rest);
        v
    };
    let result = sandbox.run(args(vec!["writer", "namespace", "create"]), &[]);
    assert!(result.status.success());
    assert_clean(&sentinels, &result, &sandbox, "namespace");
    let result = sandbox.run(
        args(vec![
            "writer",
            "credential",
            "--name",
            "provider-secret",
            "--from-env",
            "CREDENTIAL_INPUT",
        ]),
        &[("CREDENTIAL_INPUT", &credential)],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_clean(&sentinels, &result, &sandbox, "encrypted credential write");
    let result = sandbox.run(
        args(vec![
            "writer",
            "credential",
            "--name",
            "provider-secret",
            "--from-env",
            "CREDENTIAL_INPUT",
        ]),
        &[("CREDENTIAL_INPUT", &credential)],
    );
    assert!(result.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout).unwrap()["changed"],
        false
    );
    assert_clean(
        &sentinels,
        &result,
        &sandbox,
        "idempotent encrypted credential write",
    );
    // The connector reveals its Secret inside the isolated real Python worker.
    // STORED_PROVIDER_SECRET has no process-environment value.
    let result = sandbox.run(
        args(vec!["writer", "sync", "secret-source", "--kind", "content"]),
        &[],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_clean(
        &sentinels,
        &result,
        &sandbox,
        "encrypted connector credential reveal",
    );
    let result = sandbox.run(
        args(vec!["writer", "sync", "incremental", "--kind", "content"]),
        &[],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_clean(&sentinels, &result, &sandbox, "hashed content readers");
    let result = sandbox.run(
        args(vec!["writer", "sync", "incremental", "--kind", "members"]),
        &[],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_clean(&sentinels, &result, &sandbox, "multipart membership");
    let result = sandbox.run(
        args(vec![
            "writer",
            "sync",
            "incremental",
            "--kind",
            "permissions",
        ]),
        &[],
    );
    assert!(result.status.success());
    assert_clean(
        &sentinels,
        &result,
        &sandbox,
        "hashed permission and grant inputs",
    );
    let result = sandbox.run(args(vec!["writer", "commit"]), &[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_clean(&sentinels, &result, &sandbox, "assembled membership");
    let process = common::fyrr()
        .args(args(vec!["writer", "serve", "--jobs", "1"]))
        .env("SCIM_TOKEN", &provider_token)
        .env("OP_TOKEN", &operator_token)
        .stdout(std::fs::File::create(sandbox.output().join("http.stdout")).unwrap())
        .stderr(std::fs::File::create(sandbox.output().join("http.stderr")).unwrap())
        .spawn()
        .unwrap();
    // Own and reap the child even if an assertion fails.
    struct Owned(std::process::Child);
    impl Drop for Owned {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut process = Owned(process);
    let client = reqwest::Client::new();
    let url = format!("http://{address}/scim/v2/Users");
    common::wait_until_async(
        "the writer's SCIM endpoint answers",
        std::time::Duration::from_secs(5),
        std::time::Duration::from_millis(50),
        async || {
            assert!(process.0.try_wait().unwrap().is_none());
            client
                .get(&url)
                .bearer_auth(&provider_token)
                .send()
                .await
                .map(drop)
        },
    )
    .await;
    let response=client.post(&url).bearer_auth(&provider_token).json(&json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:User","urn:fyrr:params:scim:schemas:extension:identity:2.0:User"],"userName":email,"password":password,"active":true,"emails":[{"value":email,"primary":true}],"urn:fyrr:params:scim:schemas:extension:identity:2.0:User":{"subjects":[{"issuer":issuer,"subject":subject}]}})).send().await.unwrap();
    assert_eq!(response.status(), 201);
    assert!(!response.text().await.unwrap().contains(&password));
    // A commit round of the running service shows in its metrics.
    let (status, body) = common::wait_until_async(
        "the writer's metrics show a commit round",
        std::time::Duration::from_secs(10),
        std::time::Duration::from_millis(100),
        async || {
            let response = client
                .get(format!("http://{writer_metrics}/metrics"))
                .send()
                .await
                .unwrap();
            let status = response.status().as_u16();
            let body = response.text().await.unwrap();
            if body.contains("fyrr_writer_commit_rounds_total{outcome=") {
                Ok((status, body))
            } else {
                Err((status, body))
            }
        },
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(sentinels.found_in(&body).is_empty(), "{body}");
    assert!(!body.contains("privacy-storage"), "{body}");
    let _ = Command::new("kill")
        .args(["-TERM", &process.0.id().to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    process.0.wait().unwrap();
    // The directory user the SCIM call made is published: the reader can then
    // bind its stdio user, and its metrics listener is scraped after a query.
    let result = sandbox.run(args(vec!["writer", "commit"]), &[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_clean(&sentinels, &result, &sandbox, "published directory user");
    // Omit both sources. Their warning lists must name only source IDs.
    let text = std::fs::read_to_string(&config).unwrap();
    let omitted = sandbox.input("omitted.toml", text.split_once("[[sources]]").unwrap().0);
    {
        let mut server = crate::dense_path::mcp::Mcp::spawn(
            &mut sandbox.configured_command(&omitted, ["writer", "mcp"]),
            Some(&sandbox.output().join("mcp.stderr")),
        );
        let status = server.call("writer_status", json!({}));
        assert!(sentinels.found_in(&status.to_string()).is_empty());
        assert!(document.found_in(&status.to_string()).is_empty());
        assert_eq!(status["isError"], false);
        let report = &status["structuredContent"];
        assert_eq!(report["unsynced_sources"], json!(["incremental"]));
        assert_eq!(report["kept_reader_sources"], json!(["secret-source"]));
    }
    // The reader's metrics listener, scraped after a query by namespace path
    // with an API key, carries no namespace, query, key or document value.
    const TAIL: &str = "Zk9Qm3Xw7Vb1Nc5Hd2Fg8Jt4Ls6Pr0Ay";
    let api_key = format!("fyrr_key_{}-{TAIL}", sentinels.mark("metrics-api-key"));
    sentinels.plant(TAIL, "metrics-api-key-tail");
    let metrics_query = sentinels.mark("metrics-query");
    let key_name = sentinels.mark("metrics-key-name").to_lowercase();
    sentinels.plant(&key_name, "metrics-key-name");
    let reader_config = sandbox.input("reader.toml", &format!("{}\n[reader.http]\nlisten='{reader_address}'\npublic_url='http://{reader_address}/mcp'\nmetrics_listen='{reader_metrics}'\n[[identity.api_keys]]\nname='{key_name}'\nkey={{env='METRICS_PRIVACY_KEY'}}\nreaders=['grp:fixture']\n", std::fs::read_to_string(&config).unwrap()));
    // Bind the key in the identity and publish it, so that the reader serves it.
    for command in ["commit", "keys"] {
        let result = sandbox.configured(
            &reader_config,
            ["writer", command],
            &[("METRICS_PRIVACY_KEY", api_key.as_str())],
        );
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_clean(&sentinels, &result, &sandbox, "published API key");
    }
    let run = sandbox.output();
    let mut reader = common::fyrr()
        .args([
            "--config",
            reader_config.to_str().unwrap(),
            "reader",
            "serve",
        ])
        .env("METRICS_PRIVACY_KEY", &api_key)
        .env("SCIM_TOKEN", &provider_token)
        .env("OP_TOKEN", &operator_token)
        .env("HOME", run.join("home"))
        .env("TMPDIR", run.join("tmp"))
        .env("XDG_CACHE_HOME", run.join("home/.cache"))
        .current_dir(run.join("cwd"))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let metrics_url = format!("http://{reader_metrics}/metrics");
    let mut scraped = None;
    let mut queried = None;
    for _ in 0..600 {
        if reader.try_wait().unwrap().is_some() {
            break;
        }
        if client.get(&metrics_url).send().await.is_ok() {
            // The reader reads the published keys just after it starts.
            for _ in 0..100 {
                queried = client
                    .post(format!(
                        "http://{reader_address}/v1/namespaces/privacy-storage/query"
                    ))
                    .bearer_auth(&api_key)
                    .json(&json!({"query": metrics_query}))
                    .send()
                    .await
                    .ok();
                if queried.as_ref().is_some_and(|r| r.status() == 200) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            scraped = client.get(&metrics_url).send().await.ok();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let reader_metrics_text = match scraped {
        Some(response) => Some((response.status(), response.text().await.unwrap_or_default())),
        None => None,
    };
    let _ = reader.kill();
    let result = reader.wait_with_output().unwrap();
    let (status, body) = reader_metrics_text.unwrap_or_else(|| {
        panic!(
            "the reader's metrics listener did not answer: {}",
            String::from_utf8_lossy(&result.stderr)
        )
    });
    let queried = queried.expect("the query was sent");
    let query_status = queried.status();
    let query_body = queried.text().await.unwrap_or_default();
    assert_eq!(query_status, 200, "{query_body}");
    assert_eq!(status, 200, "{body}");
    assert!(
        body.contains(
            "fyrr_reader_http_request_duration_seconds_count{route=\"search\",code=\"200\"} 1"
        ),
        "{body}"
    );
    assert!(sentinels.found_in(&body).is_empty(), "{body}");
    for private in ["privacy-storage", "permission-only", "storage canary"] {
        assert!(!body.contains(private), "{private}\n{body}");
    }
    assert_clean(&sentinels, &result, &sandbox, "reader metrics listener");
    let explain = Sandbox::new("privacy-explain");
    let explain_command = || {
        explain.configured_command(
            &config,
            [
                "writer",
                "explain",
                "--person",
                &email,
                "--url",
                "test://permission-only",
            ],
        )
    };
    let mut result = explain_command().output().unwrap();
    assert_clean(&sentinels, &result, &explain, "writer explain");
    assert_clean(&document, &result, &explain, "writer explain");
    assert!(result.status.success());
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    for field in ["publication_id", "reason", "next"] {
        document.plant(report[field].as_str().unwrap(), field);
    }
    result.stdout.clear();
    assert_clean(&document, &result, &explain, "answer outside stdout");
    for result in [
        explain_command()
            .env_remove("FYRR_TEST_ENCRYPTION_KEY")
            .output()
            .unwrap(),
        explain_command()
            .env("FYRR_TEST_ENCRYPTION_KEY", "ff".repeat(32))
            .output()
            .unwrap(),
    ] {
        assert_clean(&sentinels, &result, &explain, "writer explain key");
        assert_clean(&document, &result, &explain, "writer explain key");
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("encryption_key"));
    }
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let before = fyrr_storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let objects = store
        .list(Some(&root))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut members = 0;
    let mut directory = 0;
    let mut credentials = 0;
    let mut permissions = 0;
    let mut grants = 0;
    for object in objects {
        let name = object.location.as_ref();
        if !name.contains("/members/")
            && !name.contains("/directory/")
            && !name.contains("/credentials/")
            && !name.contains("/envelopes/")
            && !name.contains("/grants/")
            && !name.contains("/identity/")
        {
            continue;
        }
        let bytes = store
            .get(&object.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            sentinels.found_in(&text).is_empty(),
            "plaintext identity in durable input"
        );
        if name.contains("/envelopes/") || name.contains("/grants/") {
            let prepared =
                fyrr_core::parse_contract::<fyrr_core::envelope::PreparedEnvelope>(&bytes).unwrap();
            if let fyrr_core::envelope::EnvelopePayload::Permissions(p) = prepared.payload {
                permissions += 1;
                if name.contains("/grants/") {
                    grants += 1;
                }
                for token in p
                    .documents
                    .iter()
                    .flat_map(|d| &d.readers)
                    .chain(p.container_grants.iter().flat_map(|g| &g.readers))
                {
                    assert!(token.starts_with("tok:") && token.len() == 68);
                }
            }
            continue;
        }
        if name.contains("/identity/") {
            continue;
        }
        let envelope =
            fyrr_core::parse_contract::<fyrr_core::secret::EncryptedSecret>(&bytes).unwrap();
        envelope.validate().unwrap();
        let mut another_version = envelope.clone();
        another_version.schema_version = fyrr_core::SchemaVersion::new(1, 1);
        assert!(
            fyrr_writer::secrets::open(&loaded.config, &object.location, &another_version).is_err()
        );
        let mut corrupted = envelope.clone();
        corrupted.ciphertext.replace_range(
            0..1,
            if corrupted.ciphertext.starts_with('0') {
                "1"
            } else {
                "0"
            },
        );
        assert!(fyrr_writer::secrets::open(&loaded.config, &object.location, &corrupted).is_err());
        let mut another_namespace = loaded.config.clone();
        another_namespace.namespace.name = "other-namespace".into();
        assert!(
            fyrr_writer::secrets::open(&another_namespace, &object.location, &envelope).is_err()
        );
        let plain =
            fyrr_writer::secrets::open(&loaded.config, &object.location, &envelope).unwrap();
        let plain = String::from_utf8_lossy(&plain);
        if name.contains("/members/") {
            members += 1;
        }
        if name.contains("/directory/") {
            assert!(!plain.contains(&password));
            directory += 1;
        }
        if name.contains("/credentials/") {
            credentials += 1;
            assert!(plain.contains(&credential));
        }
        assert!(
            fyrr_writer::secrets::open(
                &loaded.config,
                &object_store::path::Path::from(format!("{root}/wrong-object")),
                &envelope
            )
            .is_err()
        );
    }
    assert!(members >= 3, "original multipart and assembled inputs");
    assert!(
        directory >= 2,
        "hashed snapshot and raw SCIM resource state"
    );
    assert_eq!(credentials, 1);
    assert!(
        permissions >= 2 && grants >= 1,
        "permission envelope and grant snapshot scanned"
    );
    let dataset = fyrr_storage::open_version(
        &fyrr_storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        before.content.as_ref().unwrap().lance_version,
        None,
    )
    .await
    .unwrap();
    let batch = dataset
        .scan()
        .project(&["readers"])
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let readers = batch
        .column_by_name("readers")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    let values = readers
        .values()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert!(values.iter().next().is_some());
    for token in values.iter().flatten() {
        assert!(sentinels.found_in(token).is_empty());
        assert!(token.starts_with("tok:") && token.len() == 68);
    }
    // Keep major-version refusal at the encrypted contract boundary, rather than
    // trusting an otherwise authenticated envelope's inner representation.
    let source = before.identity.object.clone();
    let identity: fyrr_core::identity::IdentityArtifact = fyrr_storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{root}/{source}")),
    )
    .await
    .unwrap();
    let member = identity
        .inputs
        .iter()
        .flatten()
        .find(|i| {
            i.kind == fyrr_core::identity::IdentityInputKind::Source
                && !i.id.starts_with("permissions:")
        })
        .unwrap();
    let path = object_store::path::Path::from(format!("{root}/{}", member.object));
    let mut future: Value = serde_json::from_slice(
        &fyrr_writer::secrets::read_bytes(
            &loaded.config,
            store.as_ref(),
            &path,
            fyrr_writer::secrets::SEAL_MAX,
        )
        .await
        .unwrap(),
    )
    .unwrap();
    future["schema_version"] = json!("2.0");
    let future_path =
        object_store::path::Path::from(format!("{root}/members/future-major-refusal.json"));
    fyrr_writer::secrets::put(
        &loaded.config,
        store.as_ref(),
        &future_path,
        &future,
        fyrr_writer::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    assert!(
        fyrr_writer::secrets::read::<fyrr_core::connector::ConnectorBatch>(
            &loaded.config,
            store.as_ref(),
            &future_path,
            fyrr_writer::secrets::SEAL_MAX
        )
        .await
        .is_err()
    );

    for rotated in [
        None,
        Some("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00"),
    ] {
        let mut command = common::fyrr();
        command.args(args(vec!["writer", "commit"]));
        if let Some(key) = rotated {
            command.env("FYRR_TEST_ENCRYPTION_KEY", key);
        } else {
            command.env_remove("FYRR_TEST_ENCRYPTION_KEY");
        }
        let result = command.output().unwrap();
        assert!(!result.status.success());
        assert_clean(
            &sentinels,
            &result,
            &sandbox,
            "missing/rotated encryption key refuses membership rebuild",
        );
        let after = fyrr_storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.identity, before.identity);
        let mut command = common::fyrr();
        command
            .args(args(vec![
                "writer",
                "credential",
                "--name",
                "provider-secret",
                "--from-env",
                "CREDENTIAL_INPUT",
            ]))
            .env("CREDENTIAL_INPUT", &credential);
        if let Some(key) = rotated {
            command.env("FYRR_TEST_ENCRYPTION_KEY", key);
        } else {
            command.env_remove("FYRR_TEST_ENCRYPTION_KEY");
        }
        let result = command.output().unwrap();
        assert!(!result.status.success());
        assert_clean(
            &sentinels,
            &result,
            &sandbox,
            "missing/rotated key refuses credential replacement",
        );
    }
    let result = sandbox.run(args(vec!["writer", "status", "--sources", "--json"]), &[]);
    assert!(result.status.success());
    let status: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(status["directory"]["encrypted_inputs"], true);
    assert_clean(&sentinels, &result, &sandbox, "status and HTTP logs");
    assert_eq!(status["sources"]["incremental"]["unlinked_accounts"], 0);
}

/// The new local vector artifacts join the same stdout/stderr/file sentinel
/// as the CLI. Provider bodies and bearer credentials never enter the cache.
#[cfg(feature = "writer")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI worker, local fake embedding provider and owned RustFS; scripts/ci"]
async fn identity_storage_writer_embedding_cache_and_failures_keep_values_private() {
    use axum::response::IntoResponse;
    use serde_json::json;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-writer-embedding");
    let text = sentinels.mark("writer-document");
    let secret = sentinels.mark("writer-embedding-key");
    let provider_body = sentinels.mark("writer-provider-body");
    let reader = format!("grp:{}", sentinels.mark("writer-reader"));
    let file = sandbox.input("source.txt", &text);
    let calls = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(false));
    let app = axum::Router::new()
        .route(
            "/embeddings/models",
            axum::routing::get(|| async { axum::Json(json!({"data":[{"id":"BAAI/bge-m3"}]})) }),
        )
        .route(
            "/embeddings",
            axum::routing::post(
                |axum::extract::State((calls, fail, private)): axum::extract::State<(
                    Arc<AtomicUsize>,
                    Arc<AtomicBool>,
                    String,
                )>,
                 axum::Json(request): axum::Json<serde_json::Value>| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if fail.load(Ordering::SeqCst) {
                        return (axum::http::StatusCode::BAD_GATEWAY, private).into_response();
                    }
                    let count = request["input"].as_array().unwrap().len();
                    let data = (0..count)
                        .map(|index| json!({"index":index,"embedding":vec![0.125;512]}))
                        .collect::<Vec<_>>();
                    axum::Json(json!({"model":"BAAI/bge-m3","data":data})).into_response()
                },
            ),
        )
        .with_state((calls.clone(), fail.clone(), provider_body));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider_endpoint = format!("http://{}", socket.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(socket, app).await.unwrap();
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let bucket = std::env::var("FYRR_TEST_S3_BUCKET").unwrap();
    let config = sandbox.input("fyrr.toml", &format!("[namespace]\nname='privacy-writer'\n[storage]\nuri='s3://{bucket}/privacy-writer-{}-{}'\nendpoint='{endpoint}'\nallow_http=true\naccess_key_id={{env='FYRR_TEST_S3_ACCESS_KEY_ID'}}\nsecret_access_key={{env='FYRR_TEST_S3_SECRET_ACCESS_KEY'}}\n[embedding]\nendpoint='{provider_endpoint}'\ndimensions=512\nsend_dimensions=true\nbatch_size=2\ntimeout='1s'\nlocal_cache='{}'\napi_key={{env='WRITER_PRIVACY_KEY'}}\nspend={{limit_microusd=100,max_call_microusd=10}}\n[identity]\nhashing_key={{env='FYRR_TEST_S3_SECRET_ACCESS_KEY'}}\nencryption_key={{env='FYRR_TEST_ENCRYPTION_KEY'}}\n[[sources]]\nid='local'\ntype='local-files'\npermissions='fixed'\nreaders=['{reader}']\n[sources.scope]\npaths=['{}']\ninclude=['source.txt']\n", std::process::id(), fyrr_core::clock::now().timestamp_micros(), sandbox.output().join("writer-cache").display(), file.parent().unwrap().display()));
    let env = [("WRITER_PRIVACY_KEY", secret.as_str())];
    let created = sandbox.configured(&config, ["writer", "namespace", "create"], &env);
    assert_clean(&sentinels, &created, &sandbox, "writer embedding namespace");
    assert!(created.status.success());
    let synced = sandbox.configured(
        &config,
        ["writer", "sync", "local", "--kind", "content"],
        &env,
    );
    assert_clean(
        &sentinels,
        &synced,
        &sandbox,
        "writer live embedding and local cache",
    );
    assert!(synced.status.success());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        sandbox
            .written_files()
            .iter()
            .any(|file| file.starts_with(sandbox.output().join("writer-cache")))
    );
    fail.store(true, Ordering::SeqCst);
    std::fs::write(&file, sentinels.mark("writer-failed-document")).unwrap();
    let failed = sandbox.configured(
        &config,
        ["writer", "sync", "local", "--kind", "content", "--full"],
        &env,
    );
    assert_clean(
        &sentinels,
        &failed,
        &sandbox,
        "writer failed embedding and retained local cache",
    );
    assert!(!failed.status.success());
    // The first attempt and its three retries.
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert!(String::from_utf8_lossy(&failed.stdout).contains("embedding_provider_unavailable"));
    task.abort();
}

#[test]
fn object_store_diagnostics_hash_keys_and_keep_cli_inputs_private() {
    use std::io::{Read, Write};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;
    let mut sentinels = Sentinels::new();
    let sandbox = Sandbox::new("privacy-object-diagnostics");
    let key = sentinels.mark("object-key");
    let query = sentinels.mark("object-query");
    let secret = sentinels.mark("object-secret");
    let storage = sandbox.input("storage-path", "").with_file_name(&key);
    std::fs::create_dir(&storage).unwrap();
    std::fs::set_permissions(&storage, std::fs::Permissions::from_mode(0o700)).unwrap();
    let config = sandbox.input("fyrr.toml", &format!(
        "[namespace]\nname='private-diagnostics'\n[storage]\nuri='file://{}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\napi_key={{env='DIAGNOSTIC_SECRET'}}\n[identity]\nhashing_key={{env='DIAGNOSTIC_SECRET'}}\n", storage.display()
    ));
    let log = sandbox.output().join("object-store.jsonl");
    let args = ["reader", "search", &query];
    let disabled = sandbox.configured(&config, args, &[("DIAGNOSTIC_SECRET", &secret)]);
    assert_clean(&sentinels, &disabled, &sandbox, "diagnostics disabled");
    assert!(!log.exists());
    let enabled = sandbox.configured(
        &config,
        args,
        &[
            ("DIAGNOSTIC_SECRET", &secret),
            ("FYRR_OBJECT_STORE_DIAGNOSTICS", log.to_str().unwrap()),
        ],
    );
    assert_clean(&sentinels, &enabled, &sandbox, "diagnostics enabled");
    let text =
        std::fs::read_to_string(log).expect("the real ObjectStore boundary emits diagnostics");
    let records: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(!records.is_empty());
    assert!(
        records
            .iter()
            .any(|record| record["method"] == "GET" && record["error_code"] == "not_found")
    );

    // Exercise the configured S3 factory and its actual HTTP transport as well.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let body = sentinels.mark("remote-error-body");
    let server = std::thread::spawn(move || {
        while !stopped.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(2)))
                        .unwrap();
                    let mut request = Vec::new();
                    let mut buffer = [0; 4096];
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let count = stream.read(&mut buffer).unwrap();
                        if count == 0 || request.len() + count > 65536 {
                            return false;
                        }
                        request.extend_from_slice(&buffer[..count]);
                    }
                    write!(stream, "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
                    return true;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => return false,
            }
        }
        false
    });
    let remote_config = sandbox.input("remote.toml", &format!(
        "[namespace]\nname='private-diagnostics'\n[storage]\nuri='s3://private-diagnostics/{key}'\nendpoint='{endpoint}'\nallow_http=true\naccess_key_id={{env='DIAGNOSTIC_SECRET'}}\nsecret_access_key={{env='DIAGNOSTIC_SECRET'}}\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n[identity]\nhashing_key={{env='DIAGNOSTIC_SECRET'}}\n"
    ));
    let remote_log = sandbox.output().join("remote-object-store.jsonl");
    let remote = sandbox.configured(
        &remote_config,
        args,
        &[
            ("DIAGNOSTIC_SECRET", &secret),
            (
                "FYRR_OBJECT_STORE_DIAGNOSTICS",
                remote_log.to_str().unwrap(),
            ),
        ],
    );
    stop.store(true, Ordering::SeqCst);
    assert!(
        server.join().unwrap(),
        "the real CLI reached the loopback object store"
    );
    assert_clean(&sentinels, &remote, &sandbox, "S3 diagnostics enabled");
    let text = std::fs::read_to_string(remote_log).unwrap();
    let records: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(records.iter().any(|record| record["method"] == "GET"
        && record["error_code"] == "not_found"
        && record["http_status"] == 404
        && record["retry_count"] == 0));
}

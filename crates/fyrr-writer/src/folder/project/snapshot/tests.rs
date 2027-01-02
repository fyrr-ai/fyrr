use super::*;
use fyrr_test_support::temp::TempDir;
use std::fs;
use std::os::unix::fs::symlink;

#[test]
fn charges_documents_and_checks_the_file_behind_each_record() {
    let dir = TempDir::new("git-proof");
    let revision = "a".repeat(64);
    let mut project = Project {
        root: dir.join("root"),
        state: dir.join("state"),
        shared: dir.join("b".repeat(64)),
        worktree_id: "c".repeat(64),
        branch: Some("refs/heads/main".into()),
        revision: Some(revision.clone()),
    };
    let config = fyrr_core::config::parse(
        "[namespace]\nname='folder'\n[storage]\nuri='file:///x'\n\
         [[sources]]\nid='folder'\ntype='local-files'\npermissions='fixed'\nreaders=['usr:me']\n",
    )
    .unwrap()
    .config;
    let source = source(&config).unwrap();
    let path = "src/ž #%.txt";
    let file = project.root.join(path);
    let text = "čaj 🫖\r\nŽluť\nšálek\nčaj_šálek te\u{301}\n";
    let bytes = format!("{}\n{text}", "z".repeat(4095));
    let blob = hex::encode(
        ring::digest::digest(
            &ring::digest::SHA256,
            format!("blob {}\0{bytes}", bytes.len()).as_bytes(),
        )
        .as_ref(),
    );
    let make = |p: &Project| {
        document(
            p,
            &Origin {
                branch: p.branch.clone(),
                published: None,
                slow: BTreeSet::new(),
                sections: BTreeMap::new(),
            },
            &revision,
            path,
            &blob,
            bytes.as_bytes(),
        )
        .unwrap()
        .0
    };
    let doc = make(&project);
    let map = doc
        .metadata
        .as_ref()
        .unwrap()
        .connector_map
        .as_ref()
        .unwrap();
    assert_eq!(map["ref"], "refs/heads/main");
    assert_eq!(map["commit_sha"], revision);
    assert_eq!(map["revision"], revision);
    assert_eq!(doc.source_revision, Some(format!("git2:{revision}")));
    assert_eq!(map["worktree_id"], project.worktree_id);
    assert_eq!(doc.readers, ["usr:me"]);
    assert_eq!(doc.sections[1].text, text);
    let mut stage = Stage {
        changes: Vec::new(),
        bytes_left: try_json_len(&doc).unwrap() as u64 - 1,
        rows_left: 2,
    };
    assert_eq!(
        stage
            .push(&config, source, make(&project))
            .unwrap_err()
            .kind(),
        io::ErrorKind::FileTooLarge
    );
    assert!(stage.changes.is_empty());
    stage.bytes_left = try_json_len(&doc).unwrap() as u64;
    stage.rows_left = 2;
    stage.push(&config, source, make(&project)).unwrap();
    let tree = Snapshot {
        worktree: project.worktree_id.clone(),
        branch: project.branch.clone(),
        origin: Origin {
            branch: project.branch.clone(),
            published: None,
            slow: BTreeSet::new(),
            sections: BTreeMap::new(),
        },
        revision: revision.clone(),
        files: [(path.to_owned(), (blob.clone(), bytes.len()))].into(),
        skipped: BTreeSet::new(),
        unpublished: false,
    };
    let section = fyrr_reader::embedding::digest(
        json!([path, doc.sections[1].location])
            .to_string()
            .as_bytes(),
    );
    let id = format!("{section}:0");
    let hit: SearchHit = serde_json::from_value(json!({
        "root_id":path,"record_id":id,"source_id":"folder","source_type":"local-files",
        "source_uri":doc.metadata.unwrap().source_uri,"title":path,"labels":[],"score":1.0,
        "revision":record_revision("folder",path,&id,text),"content":text,
        "excerpt":{"start":4,"end":5,"text":"🫖"}
    }))
    .unwrap();
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, &bytes).unwrap();
    let verify = |h: &SearchHit| tree.verify(&project, h, "");
    assert_eq!(verify(&hit).unwrap(), None);
    let mut matched = hit.clone();
    let excerpt = matched.excerpt.as_mut().unwrap();
    excerpt.start = 7;
    excerpt.end = 17;
    excerpt.text = "Žluť\nšálek".into();
    excerpt.highlights = Some(vec![[12, 17]]);
    assert_eq!(
        verify(&matched).unwrap().unwrap(),
        format!("{path}:4 [text only, no grammar]")
    );
    // The whole query as written wins, but not inside a longer or a cut name.
    for (start, end, first, query, line) in [
        (0, 31, [0, 3], " čaj_šálek ", 5),
        (0, 31, [0, 3], "Čaj_šálek", 2),
        (0, 31, [0, 3], "čaj_šál", 2),
        (0, 31, [0, 3], "te", 2),
        (0, 25, [0, 3], "čaj_šál", 2),
        (8, 17, [12, 17], "luť", 4),
    ] {
        let mut named = hit.clone();
        let excerpt = named.excerpt.as_mut().unwrap();
        (excerpt.start, excerpt.end) = (start, end);
        excerpt.text = text
            .chars()
            .take(end as usize)
            .skip(start as usize)
            .collect();
        excerpt.highlights = Some(vec![first]);
        assert_eq!(
            tree.verify(&project, &named, query).unwrap().unwrap(),
            format!("{path}:{line} [text only, no grammar]"),
            "{query} in {start}..{end}"
        );
    }
    for range in [[6, 7], [12, 12], [12, 18]] {
        matched.excerpt.as_mut().unwrap().highlights = Some(vec![range]);
        assert!(verify(&matched).is_err());
    }
    for field in [
        "source_id",
        "source_type",
        "source_uri",
        "root_id",
        "title",
        "revision",
        "record_id",
        "content",
        "record_uri",
    ] {
        let mut modified = serde_json::to_value(&hit).unwrap();
        modified[field] = json!("changed");
        assert!(verify(&serde_json::from_value(modified).unwrap()).is_err());
    }
    let mut bad = hit.clone();
    bad.excerpt.as_mut().unwrap().text = "x".into();
    assert!(verify(&bad).is_err());
    fs::write(&file, bytes.replacen('z', "x", 1)).unwrap();
    assert!(verify(&hit).is_err());
    fs::remove_file(&file).unwrap();
    assert!(verify(&hit).is_err());
    fs::write(dir.join("other"), &bytes).unwrap();
    symlink(dir.join("other"), &file).unwrap();
    assert!(verify(&hit).is_err());
    fs::rename(project.root.join("src"), dir.join("moved")).unwrap();
    symlink(dir.join("moved"), project.root.join("src")).unwrap();
    assert!(readable(&project, path).is_err());
    project.branch = None;
    assert!(make(&project).metadata.unwrap().connector_map.unwrap()["ref"].is_null());
}

#[tokio::test]
async fn published_syntax_stays_when_parsing_takes_too_long() {
    let (_, dir) = crate::lease::tests::local_config("git-slow");
    let loaded = fyrr_core::config::parse(&format!(
        "[namespace]\nname='folder'\n[storage]\nuri='file://{}'\n\
         [identity]\nstdio_user='me'\nstdio_readers=['usr:me']\nhashing_key={{env='PATH'}}\n\
         [[sources]]\nid='folder'\ntype='local-files'\npermissions='fixed'\nreaders=['usr:me']\n",
        dir.display()
    ))
    .unwrap();
    let config = &loaded.config;
    crate::commit::create(config).await.unwrap();
    let revision = "a".repeat(40);
    let project = Project {
        root: dir.join("root"),
        state: dir.join("state"),
        shared: dir.join("b".repeat(64)),
        worktree_id: "c".repeat(64),
        branch: None,
        revision: Some(revision.clone()),
    };
    let origin = |published: Option<String>, slow: &[&str]| Origin {
        branch: None,
        published,
        slow: slow.iter().map(|&path| path.to_owned()).collect(),
        sections: BTreeMap::new(),
    };
    let text = "# 🍵\ndef sip(): pass\n";
    let blob = hex::encode(ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        format!("blob {}\0{text}", text.len()).as_bytes(),
    ));
    let render = |origin: &Origin, path: &str, text: &str| {
        document(&project, origin, &revision, path, &blob, text.as_bytes()).unwrap()
    };

    // What the older renderer published, before it knew scripts without a suffix.
    let old = crate::folder::project::Renderers(&[1]);
    let fast = origin(None, &[]);
    let late = origin(None, &["slow's.py", "sip"]);
    let changes = [
        render(&late, "slow's.py", text),
        render(&fast, "sip", text),
        render(&fast, "čaj.py", text),
        render(&fast, "broken.py", "def sip(\n"),
    ]
    .map(|(mut change, _)| {
        change.source_revision = Some(old.revision(&revision));
        change
    });
    crate::python::sync_git_snapshot(&loaded, old, &revision, changes.into())
        .await
        .unwrap();
    for (slow, expected) in [
        (&["slow's.py", "sip"][..], Ok(())),
        (&["čaj.py"], Err(WriterError::BatchInvalid)),
        (&["sip", "čaj.py"], Err(WriterError::BatchInvalid)),
        (&["broken.py"], Err(WriterError::BatchInvalid)),
        (&["unknown.py"], Err(WriterError::BatchInvalid)),
    ] {
        let mut origin = origin(Some(old.revision(&revision)), slow);
        let kept = keep_syntax(config, &mut origin, &revision, &mut []).await;
        assert_eq!(kept, expected, "{slow:?}");
    }
    // Without both a published tree and a slow file, nothing is read from storage.
    let missing =
        fyrr_core::config::parse("[namespace]\nname='folder'\n[storage]\nuri='file:///missing'\n")
            .unwrap()
            .config;
    for (published, slow) in [
        (Some(old.revision(&revision)), &[][..]),
        (None, &["čaj.py"]),
    ] {
        let mut origin = origin(published, slow);
        let kept = keep_syntax(&missing, &mut origin, &revision, &mut []).await;
        assert_eq!(kept, Ok(()));
    }

    // A file published as text stays text, even if it could be parsed by now.
    let python = "#!/usr/bin/env python3\n".to_owned() + text;
    let (parsed, timeout) = render(&fast, "sip", &python);
    assert!(!timeout && parsed.sections.len() == 2);
    let (kept, timeout) = render(&late, "sip", &python);
    assert!(timeout && kept.sections.len() == 1);
    assert_eq!(kept.sections[0].text, python);
    let map = kept.metadata.unwrap().connector_map.unwrap();
    assert_eq!(map["extraction_status"], "text_fallback");
    assert_eq!(map["reason"], "parse_limit");

    // A replay of a published tree must not depend on how fast it parses. The
    // metadata of a long file omits sections, so that one needs their lengths.
    let long: String = (0..200).map(|n| format!("def čaj_{n}(): pass\n")).collect();
    let files = [
        ("long.py", long.as_str()),
        ("sip", &python),
        ("čaj.py", text),
    ];
    let tree = |origin: &Origin| files.map(|(path, text)| render(origin, path, text).0);
    let lengths = |change: &DocumentChange| -> Vec<usize> {
        change.sections.iter().map(|s| s.text.len()).collect()
    };
    let first = tree(&late);
    assert!(first[0].sections.len() == 200 && first[2].sections.len() == 2);
    let sync = async |changes: &[DocumentChange]| {
        let sync = crate::python::sync_git_snapshot(&loaded, RENDERERS, &revision, changes.into());
        Box::pin(sync).await
    };
    let (cursor, _) = sync(&first).await.unwrap();
    let mut slow = origin(
        Some(RENDERERS.revision(&revision)),
        &["long.py", "sip", "čaj.py"],
    );
    let mut replay = tree(&slow);
    assert_eq!(sync(&replay).await, Err(WriterError::ChangedRowsInvalid));
    let refused = keep_syntax(config, &mut slow.clone(), &revision, &mut replay).await;
    assert_eq!(refused, Err(WriterError::ChangedRowsInvalid));
    slow.sections = [("long.py".to_owned(), lengths(&first[0]))].into();
    keep_syntax(config, &mut slow, &revision, &mut replay)
        .await
        .unwrap();
    assert_eq!(slow.slow, ["sip".to_owned()].into());
    assert_eq!(sync(&replay).await, Ok((cursor, false)));

    // Nor must a hit. Here `slow` stands for a parser that is now out of time.
    let path = "čaj.py";
    let published = &first[2];
    fs::create_dir_all(&project.root).unwrap();
    fs::write(project.root.join(path), text).unwrap();
    let known = lengths(published);
    let verify = |slow: &[&str], lengths: Option<&[usize]>, hit: &SearchHit| {
        let mut origin = origin(None, slow);
        origin.sections = lengths
            .map(|lengths| (path.to_owned(), lengths.to_vec()))
            .into_iter()
            .collect();
        let snapshot = Snapshot {
            worktree: project.worktree_id.clone(),
            branch: None,
            origin,
            revision: revision.clone(),
            files: [(path.to_owned(), (blob.clone(), text.len()))].into(),
            skipped: BTreeSet::new(),
            unpublished: false,
        };
        snapshot.verify(&project, hit, "sip")
    };
    let location = json!([path, published.sections[1].location]);
    let id = digest_json(&location, Json::Compact) + ":0";
    let body = published.sections[1].text.as_str();
    let hit: SearchHit = serde_json::from_value(json!({
        "root_id":path,"record_id":id,"source_id":"folder","source_type":"local-files",
        "source_uri":source_uri(&project.worktree_id, &revision, path).unwrap(),"title":path,
        "labels":[],"score":1.0,"revision":record_revision("folder",path,&id,body),"content":body,
        "excerpt":{"start":0,"end":10,"text":"def sip():","highlights":[[4,7]]}
    }))
    .unwrap();
    let cited = Some("čaj.py:2".to_owned());
    assert_eq!(verify(&[path], Some(&known), &hit).unwrap(), cited);
    assert!(verify(&[path], None, &hit).is_err());
    // Lengths are only a hint. Wrong ones cost a parse.
    for wrong in [
        &[][..],
        &[1],
        &[3, text.len() - 3],
        &[known[0], usize::MAX],
        &[known[0], known[1], 1],
        &[text.len()],
    ] {
        assert_eq!(verify(&[], Some(wrong), &hit).unwrap(), cited, "{wrong:?}");
        assert!(verify(&[path], Some(wrong), &hit).is_err(), "{wrong:?}");
    }
    for field in ["record_id", "revision", "content", "source_uri"] {
        let mut changed = serde_json::to_value(&hit).unwrap();
        changed[field] = json!("changed");
        let changed = serde_json::from_value(changed).unwrap();
        assert!(verify(&[path], Some(&known), &changed).is_err(), "{field}");
    }
    fs::write(project.root.join(path), text.replace("sip", "tea")).unwrap();
    assert!(verify(&[path], Some(&known), &hit).is_err());
}

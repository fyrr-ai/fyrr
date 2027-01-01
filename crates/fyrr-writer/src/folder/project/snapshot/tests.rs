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
                upgrade: false,
            },
            &revision,
            path,
            &blob,
            bytes.as_bytes(),
        )
        .unwrap()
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
    assert_eq!(doc.source_revision, Some(format!("git1:{revision}")));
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
            upgrade: false,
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

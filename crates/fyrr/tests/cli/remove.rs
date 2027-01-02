//! `fyrr init --remove`: deletes the data of one repository and nothing else.
use super::check::{Lab, pty};
use super::{EXIT_CONFIG, text};
use crate::dense_path::mcp::Mcp;
use serde_json::{Value, json};
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::{Child, Command, Stdio};

const REMOVE: [&str; 3] = ["init", "--remove", "--delete-data"];

impl Lab {
    fn save(&self, dir: &Path) -> String {
        let note = json!({"text":"kept","reason":"test","evidence_refs":["čaj/a b.txt"]});
        let file = self.input("note.json", &note.to_string());
        let mut command = self.fyrr(dir, &["remember"]);
        let output = command.stdin(fs::File::open(file).unwrap()).output();
        let output = output.unwrap();
        assert!(output.status.success(), "{:?}", text(&output));
        let saved: Value = serde_json::from_slice(&output.stdout).unwrap();
        saved["id"].as_str().unwrap().to_owned()
    }

    fn findings(&self, dir: &Path) -> usize {
        let list: Value = serde_json::from_str(&self.ok(dir, &["remember", "--list"])).unwrap();
        list["findings"].as_array().unwrap().len()
    }

    /// The exit code and everything printed, without a terminal.
    fn run(&self, dir: &Path, args: &[&str]) -> (Option<i32>, String) {
        let output = self.fyrr(dir, args).stdin(Stdio::null()).output().unwrap();
        let (stdout, stderr) = text(&output);
        (output.status.code(), stdout + &stderr)
    }

    /// Starts a command on a terminal and waits until it asks.
    fn asking(&self, dir: &Path, args: &[&str]) -> (fs::File, Child) {
        Self::asks(self.fyrr(dir, args))
    }

    pub(super) fn asks(mut command: Command) -> (fs::File, Child) {
        let (mut terminal, side) = pty();
        command.stdin(side.try_clone().unwrap());
        command.stdout(side.try_clone().unwrap()).stderr(side);
        let child = command.spawn().unwrap();
        let mut seen = Vec::new();
        while !seen.ends_with(b"[y/N] ") {
            let mut byte = [0];
            terminal.read_exact(&mut byte).unwrap();
            seen.push(byte[0]);
        }
        (terminal, child)
    }

    /// Answers the question and returns the exit code.
    fn reply((mut terminal, mut child): (fs::File, Child), answer: &[u8]) -> Option<i32> {
        terminal.write_all(answer).unwrap();
        // Linux reports EIO once the other side is closed.
        let _ = terminal.read_to_end(&mut Vec::new());
        child.wait().unwrap().code()
    }
}

#[test]
fn remove_deletes_the_data_of_one_repository_after_its_own_question() {
    let lab = Lab::new("remove");
    let (repo, clone) = (&lab.repo, lab.repo.with_file_name("clone"));
    // The data survives the worktree that saved it.
    lab.save(&lab.linked);
    lab.git(&["worktree", "remove", "--force", "../linked ž"]);
    assert_eq!(lab.findings(repo), 1);
    let other = lab.repo.with_file_name("other");
    lab.git(&["worktree", "add", "-q", "--detach", "../other"]);
    lab.ok(&other, &["init"]);
    lab.approve("waits", &["sh", "-c", "echo up; read -r x; exit 3"]);
    let mut session = Mcp::spawn(&mut lab.fyrr(repo, &["mcp"]), None);
    session.call("note_work", json!({"goal":"Sečti refundace"}));

    // Nobody can answer, and `--yes` is only about the clients.
    for args in [&["init", "--remove"][..], &["init", "--remove", "--yes"]] {
        let (code, shown) = lab.run(&other, args);
        assert_eq!(code, Some(2), "{shown}");
        for part in [
            "findings: 1\n",
            "notes of unfinished work: 1\n",
            "approved commands: 1\n",
            "/cwd\"",
            "/other\"",
            "--delete-data",
        ] {
            assert!(shown.contains(part), "{part}: {shown}");
        }
        assert!(!shown.contains("linked"), "{shown}");
    }
    // The default answer is no.
    assert_eq!(Lab::reply(lab.asking(repo, &REMOVE[..2]), b"\n"), Some(0));
    assert_eq!(lab.findings(repo), 1);

    lab.ok(&clone, &["init"]);
    lab.save(&clone);
    // A session and a check that run meanwhile fail and bring nothing back.
    let mut check = lab.fyrr(repo, &["check", "waits"]);
    check
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut check = check.spawn().unwrap();
    check
        .stdout
        .as_mut()
        .unwrap()
        .read_exact(&mut [0; 3])
        .unwrap();
    let (code, shown) = lab.run(&other, &REMOVE);
    assert_eq!(code, Some(0), "{shown}");
    let gone = |args: &[&str]| assert_eq!(lab.run(repo, args).0, Some(EXIT_CONFIG));
    gone(&["check"]);
    for (tool, arguments) in [
        ("list_findings", json!({})),
        ("note_work", json!({"goal":"late"})),
    ] {
        let reply = session.call(tool, arguments);
        assert_eq!(reply["structuredContent"]["code"], "configuration_invalid");
    }
    check.stdin.take().unwrap().write_all(b"\n").unwrap();
    let ended = check.wait_with_output().unwrap();
    assert_eq!(ended.status.code(), Some(3));
    assert!(text(&ended).1.contains("its result was not saved"));
    assert_eq!(lab.findings(&clone), 1);
    assert_eq!(fs::read_dir(lab.repositories()).unwrap().count(), 1);
    // There is nothing left to delete, and the exit code says that this is fine.
    for dir in [repo, &other] {
        let (code, shown) = lab.run(dir, &REMOVE);
        assert!(code == Some(0) && shown.contains("  none\n"), "{shown}");
    }

    lab.ok(&clone, &REMOVE);
    let fyrr = lab.repositories().ancestors().nth(2).unwrap().to_owned();
    assert!(!fyrr.exists());
    // It follows no link.
    lab.ok(repo, &["init"]);
    let slot = lab.data().ancestors().nth(2).unwrap().to_owned();
    let away = repo.with_file_name("away");
    fs::rename(&slot, &away).unwrap();
    symlink(&away, &slot).unwrap();
    gone(&REMOVE);
    assert_eq!(fs::read_dir(&away).unwrap().count(), 1);
}

#[test]
fn an_old_setup_cannot_reach_a_new_one() {
    let lab = Lab::new("remove-setup");
    let (repo, linked) = (&lab.repo, &lab.linked);
    lab.save(repo);
    lab.approve("old", &["true"]);
    let old = lab.data();
    let backup = repo.with_file_name("backup");
    fs::create_dir(&backup).unwrap();
    let stores = ["memory.sqlite", "memory.guard", "checks.sqlite"];
    for file in stores {
        fs::copy(old.join(file), backup.join(file)).unwrap();
    }

    // It deletes only what fyrr and SQLite created, and names anything else.
    let slot = old.ancestors().nth(2).unwrap();
    let names = |own: &Path, command: &[&str]| {
        let (code, shown) = lab.run(repo, command);
        assert_eq!(code, Some(EXIT_CONFIG), "{own:?}: {shown}");
        assert!(
            shown.contains(&format!("{own:?}")) && own.exists(),
            "{shown}"
        );
        fs::remove_file(own).unwrap();
    };
    for own in [
        old.join("personal.txt"),
        old.join("memory.sqlite.bak"),
        old.join("checks.sqlite-mjnotes"),
        slot.join("notes.txt"),
    ] {
        fs::write(&own, "mine").unwrap();
        names(&own, &REMOVE);
    }
    fs::write(old.join("memory.sqlite-mj0A1B2C9D3"), "").unwrap();

    // All of these wait for the person while the setup is replaced.
    let mut session = Mcp::spawn(&mut lab.fyrr(repo, &["mcp"]), None);
    let mut note = lab.fyrr(repo, &["remember"]);
    note.stdin(Stdio::piped()).stderr(Stdio::piped());
    let mut note = note.spawn().unwrap();
    let approval = lab.asking(repo, &["approve", "late", "--", "true"]);
    let removal = lab.asking(repo, &REMOVE[..2]);

    // A worktree that is away for the moment shares the data too.
    let away = linked.with_file_name("away");
    fs::rename(linked, &away).unwrap();
    let (_, shown) = lab.run(repo, &REMOVE);
    assert!(
        shown.contains("/linked ž\" (not reachable now)\n"),
        "{shown}"
    );
    fs::rename(away, linked).unwrap();
    for dir in [linked, repo] {
        lab.ok(dir, &["init"]);
    }
    let new = lab.save(repo);

    assert_eq!(Lab::reply(removal, b"Yes\n"), Some(1));
    assert_eq!(Lab::reply(approval, b"y\n"), Some(1));
    let text = json!({"text":"late","reason":"test","evidence_refs":["čaj/a b.txt"]});
    let mut stdin = note.stdin.take().unwrap();
    stdin.write_all(text.to_string().as_bytes()).unwrap();
    drop(stdin);
    assert_eq!(note.wait().unwrap().code(), Some(1));
    let reply = session.call("list_findings", json!({}));
    assert_eq!(reply["structuredContent"]["code"], "configuration_invalid");
    assert_eq!(lab.findings(repo), 1);
    assert_eq!(lab.run(repo, &["check", "late"]).0, Some(EXIT_CONFIG));

    // A worktree that the person did not see in the question stops it.
    let removal = lab.asking(repo, &REMOVE[..2]);
    lab.git(&["worktree", "add", "-q", "--detach", "../later"]);
    assert_eq!(Lab::reply(removal, b"y\n"), Some(1));
    assert!(lab.ok(repo, &["recall", &new]).contains("kept"));

    // Nor does a backup of any store bring anything back.
    let data = lab.data();
    for file in stores {
        fs::copy(backup.join(file), data.join(file)).unwrap();
    }
    assert_eq!(lab.findings(repo), 0);
    assert_eq!(lab.run(repo, &["check", "old"]).0, Some(1));

    // The next setup completes a removal that was interrupted after its one
    // step, and starts empty.
    let removed = slot.with_extension("removed");
    fs::rename(slot, &removed).unwrap();
    let own = removed.join("personal.txt");
    for command in [&["init"][..], &REMOVE] {
        fs::write(&own, "mine").unwrap();
        names(&own, command);
    }
    lab.ok(repo, &["init"]);
    assert!(!removed.exists() && lab.data() != data);
    assert_eq!(lab.findings(repo), 0);
    fyrr_storage::private_directory(&removed).unwrap();
    lab.ok(repo, &REMOVE);
    assert!(!lab.repositories().exists());
}

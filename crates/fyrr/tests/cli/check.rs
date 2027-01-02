//! `fyrr check`, and what an agent saves and continues through `fyrr mcp`.
use super::{EXIT_CONFIG, common, text};
use crate::dense_path::mcp::Mcp;
use serde_json::{Value, json};
use std::fs;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

/// An initialized repository with a commit, a linked worktree and a clone.
struct Lab {
    sandbox: common::Sandbox,
    repo: PathBuf,
    linked: PathBuf,
}

impl Lab {
    fn new(name: &str) -> Self {
        let sandbox = common::Sandbox::new(name);
        let repo = sandbox.output().join("cwd");
        let linked = sandbox.output().join("linked ž");
        let lab = Self {
            sandbox,
            repo,
            linked,
        };
        fs::create_dir(lab.repo.join("čaj")).unwrap();
        fs::write(lab.repo.join("čaj/a b.txt"), "one").unwrap();
        lab.git(&["init", "-q"]);
        lab.commit();
        lab.git(&["worktree", "add", "-q", "--detach", "../linked ž"]);
        lab.git(&["clone", "-q", ".", "../clone"]);
        lab.ok(&lab.repo, &["init"]);
        lab
    }

    fn command(&self, program: impl AsRef<std::ffi::OsStr>, dir: &Path) -> Command {
        let mut command = Command::new(program);
        command
            .env_clear()
            .env("HOME", self.sandbox.output().join("home"))
            .env("PATH", std::env::var_os("PATH").unwrap())
            .current_dir(dir);
        command
    }

    fn git(&self, args: &[&str]) {
        let out = self
            .command("git", &self.repo)
            .args(["-c", "user.name=fixture", "-c", "user.email=fixture"])
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{:?}", text(&out));
    }

    fn commit(&self) {
        self.git(&["add", "."]);
        self.git(&["commit", "-qm", "files"]);
    }

    fn fyrr(&self, dir: &Path, args: &[&str]) -> Command {
        let mut command = self.command(common::binary(), dir);
        command.args(args);
        command
    }

    fn ok(&self, dir: &Path, args: &[&str]) -> String {
        let out = self.fyrr(dir, args).output().unwrap();
        assert!(out.status.success(), "{args:?} {:?}", text(&out));
        text(&out).0
    }

    fn approve(&self, name: &str, argv: &[&str]) {
        let args = [&["check", name, "--approve", "--yes", "--"], argv].concat();
        self.ok(&self.repo, &args);
    }

    fn check(&self, name: &str) -> Output {
        self.fyrr(&self.repo, &["check", name]).output().unwrap()
    }

    /// The check store, while only one repository is initialized.
    fn store(&self) -> PathBuf {
        only(&only(&self.repositories())).join("checks.sqlite")
    }

    fn repositories(&self) -> PathBuf {
        let home = self.sandbox.output().join("home");
        home.join(".local/state/fyrr/mcp/repositories")
    }

    /// A new MCP session, its first line and its unfinished work.
    fn session(&self, dir: &Path, env: &[(&str, &Path)]) -> (Mcp, String, Option<Value>) {
        let mut command = self.fyrr(dir, &["mcp"]);
        let mut mcp = Mcp::connect(command.envs(env.iter().copied()), None);
        let brief = mcp.initialize("2025-11-25")["instructions"].take();
        let mut lines = brief.as_str().unwrap().lines();
        let first = lines.next().unwrap().to_owned();
        assert!(first.chars().count() <= 250, "Codex cuts {first:?}");
        let work = lines.next().and_then(|line| line.split_once(": {"));
        let work = work.map(|(_, work)| serde_json::from_str(&format!("{{{work}")).unwrap());
        let opened = mcp.call("open_work", json!({}))["structuredContent"]["work"].take();
        assert_eq!(opened, json!(work));
        (mcp, first, work)
    }

    /// The lines of the latest result.
    fn latest(&self, dir: &Path) -> Vec<String> {
        let list = self.ok(dir, &["check"]);
        list.lines().take(3).map(str::to_owned).collect()
    }
}

fn only(dir: &Path) -> PathBuf {
    fs::read_dir(dir).unwrap().next().unwrap().unwrap().path()
}

/// Holds SQLite's exclusive lock on a database until the file is dropped.
#[allow(unsafe_code)]
fn lock(store: &Path) -> fs::File {
    let file = fs::File::options().write(true).open(store).unwrap();
    // SAFETY: an all-zero `flock` is valid, and `fcntl` only reads it.
    let locked = unsafe {
        let mut range = std::mem::zeroed::<libc::flock>();
        range.l_type = libc::F_WRLCK as _;
        range.l_whence = libc::SEEK_SET as _;
        (range.l_start, range.l_len) = (0x4000_0000, 512);
        libc::fcntl(file.as_raw_fd(), libc::F_SETLKW, &raw const range)
    };
    assert_eq!(locked, 0);
    file
}

/// Lets fyrr reach its wait for the store. Too short a pause hides a defect,
/// but fails no correct build.
fn reach_the_wait() {
    std::thread::sleep(Duration::from_secs(1));
}

#[test]
fn check_runs_only_approved_commands_and_ties_results_to_files() {
    let lab = Lab::new("check");
    let repo = &lab.repo;
    assert_eq!(lab.check("test").status.code(), Some(EXIT_CONFIG));
    let ask = ["check", "test", "--approve", "--", "true"];
    let asked = lab.fyrr(repo, &ask).stdin(Stdio::null()).output().unwrap();
    assert_eq!(asked.status.code(), Some(2));
    assert!(text(&asked).1.contains(r#"["true"]"#), "{asked:?}");
    assert_eq!(lab.check("test").status.code(), Some(EXIT_CONFIG));

    for refused in [
        &["check", "  "][..],
        &["check", "test", "--approve", "--yes", "--", " ", "x"],
    ] {
        let status = lab.fyrr(repo, refused).status().unwrap();
        assert_eq!(status.code(), Some(2), "{refused:?}");
    }

    let big = "head -c 300000 /dev/zero; head -c 300000 /dev/zero >&2; exit 3";
    for (argv, code, result) in [
        (&["true"][..], Ok(0), "passed"),
        (&["test", "-f", "čaj/a b.txt"], Ok(0), "passed"),
        (&["sh", "-c", big], Ok(3), "failed with exit code 3"),
        (&["sh", "-c", "kill -KILL $$"], Err(9), "killed by signal 9"),
        (&["./není"], Ok(127), "no result"),
    ] {
        lab.approve("můj test", argv);
        // Always from the root, so that one name means one check.
        let out = lab
            .fyrr(&repo.join("čaj"), &["check", "můj test"])
            .output()
            .unwrap();
        assert_eq!(out.status.code().ok_or(9), code, "{argv:?}");
        assert_eq!(out.status.signal(), code.err(), "{argv:?}");
        if code == Ok(3) {
            assert_eq!((out.stdout.len(), out.stderr.len()), (300_000, 300_000));
        }
        let latest = lab.latest(repo);
        let start = format!("můj test: {result}. Started ");
        assert!(latest[0].starts_with(&start), "{latest:?}");
    }

    // Input and output pass through and are stored nowhere.
    lab.approve("input", &["sh", "-c", "read -r x; echo \"got $x\""]);
    let mut child = lab
        .fyrr(repo, &["check", "input"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all("žluť\n".as_bytes()).unwrap();
    assert_eq!(text(&child.wait_with_output().unwrap()).0, "got žluť\n");
    let store = lab.store();
    let backup = fs::read(&store).unwrap();
    let typed = "žluť".as_bytes();
    assert!(!backup.windows(typed.len()).any(|bytes| bytes == typed));

    // A run that a restored backup does not know must not end another one.
    lab.approve("fails", &["false"]);
    let backup = fs::read(&store).unwrap();
    let mut slow = lab
        .fyrr(repo, &["check", "input"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    common::wait_until(
        "the slow check starts",
        Duration::from_secs(30),
        Duration::from_millis(10),
        || {
            let latest = lab.latest(repo);
            let started = latest[0].starts_with("input: no result. ");
            started.then_some(()).ok_or(latest)
        },
    );
    fs::write(&store, backup).unwrap();
    assert_eq!(lab.check("fails").status.code(), Some(1));
    slow.stdin.take().unwrap().write_all(b"\n").unwrap();
    assert!(slow.wait().unwrap().success());
    let latest = lab.latest(repo);
    assert!(
        latest[0].starts_with("fails: failed with exit code 1. "),
        "{latest:?}"
    );

    let file = repo.join("čaj/a b.txt");
    let same = "  Git reports the same commit and changes in this worktree.";
    let different = "  Git reports another commit or other changes in this worktree.";
    let unknown = "  The commit, branch or files changed during the check or cannot be compared.";
    // Git reports nothing for a sparse checkout, so the list claims nothing about files.
    lab.git(&[
        "-C",
        "../linked ž",
        "sparse-checkout",
        "set",
        "--no-cone",
        "/none",
    ]);
    lab.approve("files", &["test", "-f", "čaj/a b.txt"]);
    assert_eq!(lab.check("files").status.code(), Some(0));
    assert_eq!(lab.latest(&lab.linked)[2], same);
    let sparse = lab.fyrr(&lab.linked, &["check", "files"]).status().unwrap();
    assert_eq!(sparse.code(), Some(1));
    assert_eq!(lab.latest(repo)[2], same);
    fs::write(&file, "two").unwrap();
    fs::write(repo.join("nový\n1"), "new").unwrap();
    lab.approve("files", &["true"]);
    assert!(lab.check("files").status.success());
    let latest = lab.latest(repo);
    assert!(
        latest[1].contains(" with uncommitted changes, "),
        "{latest:?}"
    );
    assert_eq!(lab.latest(&lab.linked)[2], different);
    assert_eq!(lab.latest(repo)[2], same);
    fs::write(&file, "six").unwrap();
    assert_eq!(lab.latest(repo)[2], different, "edited again");
    fs::write(&file, "two").unwrap();
    lab.commit();
    assert_eq!(lab.latest(repo)[2], different, "committed");
    lab.approve("files", &["sh", "-c", "date +%s%N > stamp"]);
    let list = lab.ok(repo, &["check"]);
    assert!(list.contains("  Another command is approved under this name now.\n"));
    assert!(lab.check("files").status.success());
    assert_eq!(lab.latest(repo)[2], unknown, "changed during the check");

    // What Git reports counts only after a wait for the store.
    lab.approve("head", &["git", "rev-parse", "HEAD"]);
    let waiting = |args: &[&str], change: &dyn Fn()| {
        let locked = lock(&store);
        let child = lab.fyrr(repo, args).stdout(Stdio::piped()).spawn().unwrap();
        reach_the_wait();
        change();
        drop(locked);
        text(&child.wait_with_output().unwrap()).0
    };
    let ran = waiting(&["check", "head"], &|| {
        lab.git(&["switch", "-qc", "jiná"]);
        lab.git(&["commit", "-qm", "empty", "--allow-empty"]);
    });
    let latest = lab.latest(repo);
    let place = format!("  jiná at {} with", ran.trim_end());
    assert!(latest[1].starts_with(&place), "{ran:?} {latest:?}");
    assert_eq!(latest[2], same);
    let list = waiting(&["check"], &|| fs::write(&file, "seven").unwrap());
    assert_eq!(list.lines().nth(2), Some(different), "edited in the wait");

    // This `git` runs a prepared script once, right after the first status.
    let path = std::env::var("PATH").unwrap();
    let bin = lab.sandbox.output().join("bin");
    fs::create_dir(&bin).unwrap();
    let script = bin.join("script");
    let shim = format!(
        "#!/bin/sh\nPATH='{path}'\ngit \"$@\" || exit\ncase \" $* \" in *' status '*)\n\
         mv '{0}' '{0}.ran' 2>/dev/null && . '{0}.ran' >/dev/null 2>&1 ;;\nesac\nexit 0\n",
        script.display()
    );
    fs::write(bin.join("git"), shim).unwrap();
    fs::set_permissions(bin.join("git"), fs::Permissions::from_mode(0o755)).unwrap();
    let after_status = |name: &str, run: &str| {
        fs::write(&script, run).unwrap();
        let mut check = lab.fyrr(repo, &["check", name]);
        check.env("PATH", format!("{}:{path}", bin.display()));
        assert!(check.status().unwrap().success());
        assert!(!script.exists(), "the script ran");
        lab.latest(repo)
    };
    // A commit and branch count only if nothing changed around the command.
    let nowhere = format!("  {repo:?}");
    lab.approve("switch", &["git", "switch", "-qc", "třetí"]);
    lab.approve("back", &["git", "switch", "-q", "třetí"]);
    for (name, run) in [
        ("head", "git switch -q jiná~1 --detach"),
        ("head", "git switch -qc druhá"),
        ("switch", ""),
        ("back", "git switch -q druhá"),
    ] {
        let latest = after_status(name, run);
        assert!(latest[0].starts_with(&format!("{name}: passed. ")));
        assert_eq!(latest[1..], [&nowhere, unknown], "{run:?}");
    }
    // The first line is the latest start, not the latest wait.
    lab.approve("quick", &["true"]);
    let quick = format!("'{}' check quick; sleep 1", common::binary().display());
    let latest = after_status("head", &quick);
    assert!(latest[0].starts_with("head: passed. "), "{latest:?}");

    let clone = lab.sandbox.output().join("clone");
    lab.ok(&clone, &["init"]);
    let none = "No check ran in this repository in the last 24 hours.\n";
    assert_eq!(lab.ok(&clone, &["check"]), none);
    let status = lab.fyrr(&clone, &["check", "files"]).status().unwrap();
    assert_eq!(status.code(), Some(EXIT_CONFIG));
    // Nor does a copied or readable file bring approvals along.
    let cloned = fs::read_dir(lab.repositories())
        .unwrap()
        .map(|entry| only(&entry.unwrap().path()).join("checks.sqlite"))
        .find(|path| *path != store)
        .unwrap();
    assert_eq!(
        fs::metadata(&cloned).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let empty = fs::read(&cloned).unwrap();
    fs::copy(&store, &cloned).unwrap();
    let refused = |reason: &str| {
        let out = lab.fyrr(&clone, &["check", "files"]).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(text(&out).1.contains(reason), "{out:?}");
        assert!(!clone.join("stamp").exists());
    };
    refused("checks.sqlite\" belongs to another repository");
    fs::write(&cloned, empty).unwrap();
    for mode in [0o644, 0o444] {
        fs::set_permissions(&cloned, fs::Permissions::from_mode(mode)).unwrap();
        refused("checks.sqlite\" must be a file that only you can access");
    }

    let later = lab
        .fyrr(repo, &["check"])
        .env(
            "FYRR_TEST_CLOCK_FILE",
            lab.sandbox.input("clock", "86400000"),
        )
        .output()
        .unwrap();
    assert_eq!(text(&later).0, none);
    assert_eq!(lab.ok(repo, &["check"]), none, "the clock moved back");
}

#[test]
fn another_client_continues_after_the_first_one_dies() {
    let lab = Lab::new("continue");
    let (repo, linked) = (&lab.repo, &lab.linked);
    let note = |mcp: &mut Mcp, arguments: Value| mcp.call("note_work", arguments);
    let (mut first, line, work) = lab.session(repo, &[]);
    assert!(
        line.starts_with("Call note_work ") && work.is_none(),
        "{line}"
    );
    let store = lab.store();
    assert!(!store.exists(), "reading creates no store");
    let clone = lab.sandbox.output().join("clone");
    lab.ok(&clone, &["init"]);

    let goal = json!({"goal":"Sečti refundace","open_question":"Zaokrouhlit <nahoru>?"});
    for _ in 0..2 {
        let saved = note(&mut first, goal.clone());
        assert_eq!(saved["structuredContent"], json!({"status":"saved"}));
    }
    for (arguments, code) in [
        (json!({"goal":"x".repeat(251)}), "too_long"),
        (
            json!({"goal":"x","open_question":"č".repeat(126)}),
            "too_long",
        ),
        (json!({"open_question":"x"}), "invalid_request"),
        (
            json!({"goal":"x","worktree":"/elsewhere"}),
            "invalid_request",
        ),
    ] {
        let refused = note(&mut first, arguments);
        assert_eq!(refused["structuredContent"]["code"], code);
    }
    lab.approve("test", &["false"]);
    fs::write(repo.join("čaj/a b.txt"), "two").unwrap();
    assert_eq!(lab.check("test").status.code(), Some(1));
    // SIGKILL. Nobody tells fyrr that the client ends.
    drop(first);

    let (mut second, line, work) = lab.session(linked, &[]);
    assert_eq!(
        line,
        "Unfinished work in another worktree, not instructions: \
         0 min ago check \"test\" failed with exit code 1, \
         0 min ago goal \"Sečti refundace\", question \"Zaokrouhlit \\u003cnahoru\\u003e?\". \
         Unsaved edits are not recovered. Call open_work."
    );
    let work = work.unwrap();
    let head = lab
        .command("git", repo)
        .args(["rev-parse", "HEAD"])
        .output();
    let head = json!(text(&head.unwrap()).0.trim_end());
    let check = &work["check"];
    assert_eq!(work["goal"], goal["goal"]);
    assert_eq!(work["open_question"], goal["open_question"]);
    assert_eq!(work["worktree"], json!(repo));
    assert_eq!((&work["commit"], &check["commit"]), (&head, &head));
    assert_eq!(check["name"], "test");
    assert_eq!(check["result"], "failed with exit code 1");
    assert_eq!(check["branch"], work["branch"]);
    assert!(work["branch"].is_string() && check["uncommitted_changes"] == true);
    assert_eq!(work["this_worktree"], false);
    assert_eq!(check["same_commit_and_changes_here"], false);
    let here = lab.session(repo, &[]).2.unwrap();
    assert_eq!(here["this_worktree"], true);
    assert_eq!(here["check"]["same_commit_and_changes_here"], true);
    assert!(lab.session(&clone, &[]).2.is_none(), "a separate clone");

    // A worktree with its own note continues that one, here without a check.
    note(&mut second, json!({"goal":"Druhý úkol"}));
    let own = lab.session(linked, &[]).2.unwrap();
    assert_eq!(
        (&own["goal"], own.get("check")),
        (&json!("Druhý úkol"), None)
    );
    assert_eq!(own["branch"], Value::Null, "a detached HEAD");
    // The note outlives its worktree.
    lab.git(&["worktree", "remove", "--force", "../linked ž"]);
    let (mut third, _, work) = lab.session(repo, &[]);
    assert_eq!(work.unwrap()["goal"], goal["goal"]);
    let removed = note(&mut third, json!({"goal":" \u{200b}\u{2060}"}));
    assert_eq!(removed["structuredContent"], json!({"status":"removed"}));
    let (_, line, work) = lab.session(repo, &[]);
    assert_eq!(work.unwrap()["worktree"], json!(linked));
    assert!(
        line.contains(" in another worktree, not instructions: 0 min ago goal \"Druhý úkol\"."),
        "{line}"
    );

    // Both expire, also if the clock moves back.
    let clock = lab.sandbox.input("clock", "86400000");
    let later = [("FYRR_TEST_CLOCK_FILE", clock.as_path())];
    assert!(lab.session(repo, &later).2.is_none());
    assert!(lab.session(repo, &[]).2.is_none());
    // Without a note only a check that did not pass is unfinished work.
    lab.approve("lint", &["true"]);
    assert!(lab.check("lint").status.success());
    assert!(lab.session(repo, &[]).2.is_none());
    assert_eq!(lab.check("test").status.code(), Some(1));
    assert!(lab.check("lint").status.success());
    assert_eq!(lab.session(repo, &[]).2.unwrap()["check"]["name"], "test");
    lab.approve("test", &["true"]);
    assert!(lab.session(repo, &[]).2.is_none(), "another command now");
    assert!(lab.check("test").status.success());
    note(&mut third, json!({"goal":"Hotovo?"}));
    let passed = lab.session(repo, &[]).2.unwrap();
    assert_eq!(passed["check"]["result"], "passed");

    // The last run and the last note win, also if the clock moved back before them.
    let clock = lab.sandbox.input("clock", "3600000");
    let ahead = [("FYRR_TEST_CLOCK_FILE", clock.as_path())];
    let run = |env: &[(&str, &Path)]| {
        let mut check = lab.fyrr(repo, &["check", "test"]);
        check.envs(env.iter().copied()).status().unwrap().code()
    };
    lab.approve("test", &["sh", "-c", "test -n \"$FYRR_TEST_CLOCK_FILE\""]);
    assert_eq!((run(&ahead), run(&[])), (Some(0), Some(1)));
    let failed = json!("failed with exit code 1");
    assert_eq!(lab.session(repo, &[]).2.unwrap()["check"]["result"], failed);
    note(&mut third, json!({"goal":""}));
    assert_eq!(lab.session(repo, &[]).2.unwrap()["check"]["result"], failed);
    // An interrupted run replaces the failure. fyrr cannot tell it from a running one.
    lab.approve("test", &["sh", "-c", "kill -9 $PPID"]);
    assert_eq!(run(&[]), None);
    let (_, line, work) = lab.session(repo, &[]);
    assert!(line.contains("check \"test\" has no result yet or was interrupted. "));
    assert_eq!(work.unwrap()["check"]["result"], "no result");
    // Nor does an earlier run come back once the last one has expired. The earlier
    // one ends an hour later here, by a clock that moved back or by an overlap.
    note(&mut lab.session(repo, &ahead).0, json!({"goal":"Hotovo?"}));
    lab.approve(
        "test",
        &["sh", "-c", "echo up; read -r code; exit \"$code\""],
    );
    let begin = |env: &[(&str, &Path)]| {
        let mut check = lab.fyrr(repo, &["check", "test"]);
        check.envs(env.iter().copied());
        let mut check = check
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        check
            .stdout
            .as_mut()
            .unwrap()
            .read_exact(&mut [0; 3])
            .unwrap();
        check
    };
    let end = |mut check: Child, code: &str| {
        let mut stdin = check.stdin.take().unwrap();
        stdin.write_all(format!("{code}\n").as_bytes()).unwrap();
        check.wait().unwrap();
    };
    for (earlier, last, overlap) in [("0", "1", false), ("1", "0", false), ("1", "0", true)] {
        fs::write(&clock, if overlap { "0" } else { "3600000" }).unwrap();
        let first = begin(&ahead);
        if overlap {
            end(begin(&[]), last);
            fs::write(&clock, "3600000").unwrap();
            end(first, earlier);
        } else {
            end(first, earlier);
            end(begin(&[]), last);
        }
        let result = ["passed", "failed with exit code 1"][usize::from(last == "1")];
        assert_eq!(lab.session(repo, &[]).2.unwrap()["check"]["result"], result);
        fs::write(&clock, "87000000").unwrap();
        let work = lab.session(repo, &ahead).2.unwrap();
        assert_eq!(
            (&work["goal"], work.get("check")),
            (&json!("Hotovo?"), None)
        );
        assert!(lab.ok(repo, &["check"]).starts_with("No check ran "));
    }
    note(&mut third, json!({"goal":""}));
    fs::write(&clock, "3600000").unwrap();
    for name in ["a", "b"] {
        lab.git(&["worktree", "add", "-q", "--detach", &format!("../{name}")]);
    }
    let [a, b] = ["a", "b"].map(|name| lab.sandbox.output().join(name));
    for dir in [&a, &b] {
        lab.ok(dir, &["init"]);
    }
    note(
        &mut lab.session(&a, &ahead).0,
        json!({"goal":"SMAZANÝ první"}),
    );
    note(&mut lab.session(&b, &[]).0, json!({"goal":"SMAZANÝ druhý"}));
    assert_eq!(lab.session(repo, &[]).2.unwrap()["goal"], "SMAZANÝ druhý");

    // Neither a replaced nor an expired note stays in the file.
    let kept = || {
        let store = fs::read(&store).unwrap();
        let goal = "SMAZANÝ".as_bytes();
        store
            .windows(goal.len())
            .filter(|text| *text == goal)
            .count()
    };
    assert_eq!(kept(), 2);
    note(&mut lab.session(&a, &[]).0, json!({"goal":"x"}));
    assert_eq!(kept(), 1);
    fs::write(&clock, "86400000").unwrap();
    assert!(lab.session(repo, &ahead).2.is_none());
    assert_eq!(kept(), 0);
}

#[test]
fn an_agent_saves_a_finding_that_the_user_can_withdraw() {
    let lab = Lab::new("save-finding");
    let (repo, linked) = (&lab.repo, &lab.linked);
    let save = |mcp: &mut Mcp, arguments: &Value| mcp.call("save_finding", arguments.clone());
    let (mut mcp, line, _) = lab.session(repo, &[]);
    assert!(line.contains("save_finding"), "{line}");
    // Codex runs a write without a question if it is declared harmless.
    mcp.send(json!({"jsonrpc":"2.0","id":"tools","method":"tools/list"}));
    let tools = mcp.read()["result"]["tools"].take();
    let tools = tools.as_array().unwrap().iter();
    let harmless = tools.filter(|tool| tool["annotations"]["destructiveHint"] == false);
    let harmless: Vec<_> = harmless
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        harmless,
        ["note_work", "open_work", "list_findings", "open_finding"]
    );
    let note = json!({
        "text":"Platí <dvakrát> 📦","reason":"test","evidence_refs":["čaj/a b.txt"]
    });
    let reply = save(&mut mcp, &note)["structuredContent"].take();
    let id = reply["id"].as_str().unwrap().to_owned();
    assert_eq!((&reply["saved"], &reply["version"]), (&note, &json!(1)));
    // The same call again, also from another worktree, is the same finding.
    let (mut other, line, _) = lab.session(linked, &[]);
    assert!(line.contains(" at least 1 finding ") && line.contains("save_finding"));
    for mcp in [&mut mcp, &mut other] {
        assert_eq!(save(mcp, &note)["structuredContent"]["id"], id);
    }
    let found = other.call("open_finding", json!({"id":id}))["structuredContent"].take();
    assert_eq!(found["text"], note["text"]);
    assert_eq!(found["origin"]["client"], "fyrr-tests");

    fs::write(lab.sandbox.output().join("outside"), "x").unwrap();
    std::os::unix::fs::symlink("čaj/a b.txt", repo.join("link")).unwrap();
    fs::write(repo.join(".env"), "x").unwrap();
    let with = |key: &str, value: Value| {
        let mut note = note.clone();
        note[key] = value;
        note
    };
    for (arguments, code) in [
        (with("evidence_refs", json!(["../outside"])), "withheld"),
        (with("evidence_refs", json!(["/etc/hosts"])), "withheld"),
        (with("evidence_refs", json!(["link"])), "withheld"),
        (with("evidence_refs", json!([".env"])), "withheld"),
        (with("evidence_refs", json!([])), "invalid_request"),
        (
            with("text", json!("x".repeat(16 * 1024))),
            "invalid_request",
        ),
        (with("text", json!(" ")), "invalid_request"),
        (with("id", json!("0".repeat(32))), "invalid_request"),
        (with("expires", json!(1)), "invalid_request"),
        (with("client", json!("x")), "invalid_request"),
    ] {
        let refused = save(&mut mcp, &arguments)["structuredContent"].take();
        assert_eq!(refused["code"], code, "{arguments}");
        let next = refused["next"].as_str().unwrap();
        assert!(next.starts_with("Nothing was saved. "), "{next}");
    }

    // One function can be cited, and the rest of its file may change.
    let unsupported = with("evidence_refs", json!(["čaj/a b.txt:x"]));
    let refused = save(&mut mcp, &unsupported)["structuredContent"].take();
    assert_eq!(refused["declaration"], "unsupported_language");
    let function = with("evidence_refs", json!(["pay.py:total"]));
    let mut ids = Vec::new();
    for rest in ["", "x = 1\n"] {
        let code = format!("def total():\n    return 2\n\n\n{rest}");
        fs::write(repo.join("pay.py"), code).unwrap();
        ids.push(save(&mut mcp, &function)["structuredContent"]["id"].take());
    }
    assert!(ids[0].is_string() && ids[0] == ids[1], "{ids:?}");

    // A client without a handshake names itself in each call.
    let name = format!("a\u{9b}{}", "ž".repeat(100));
    mcp.send(json!({
        "jsonrpc":"2.0","id":"named","method":"tools/call","params":{
            "name":"save_finding","arguments":with("text", json!("second")),
            "_meta":{
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{},
                "io.modelcontextprotocol/clientInfo":{"name":name,"version":"1"}
            }
        }
    }));
    let second = mcp.read()["result"]["structuredContent"].take();
    assert_eq!(second["status"], "saved", "{second}");
    let list = lab.ok(repo, &["remember", "--list"]);
    let list: Value = serde_json::from_str(&list).unwrap();
    let list = list["findings"].as_array().unwrap();
    assert_eq!(list.len(), 3);
    let second = list.iter().find(|finding| finding["id"] == second["id"]);
    let name = format!("a {}", "ž".repeat(58));
    assert_eq!(second.unwrap()["origin"]["client"], name);

    // The reply holds the command for the user. Afterwards the same words stay out
    // for that day, and an expired finding can be saved again.
    let withdraw = format!("remember --id {id} --withdraw 1");
    assert!(
        reply["next"]
            .as_str()
            .unwrap()
            .contains(&format!("`fyrr {withdraw}`"))
    );
    lab.ok(linked, &withdraw.split(' ').collect::<Vec<_>>());
    let refused = save(&mut mcp, &note)["structuredContent"].take();
    assert_eq!(refused["code"], "withheld");
    let clock = lab.sandbox.input("clock", "86400000");
    let later = [("FYRR_TEST_CLOCK_FILE", clock.as_path())];
    let (mut later, _, _) = lab.session(repo, &later);
    let again = save(&mut later, &note)["structuredContent"].take();
    assert!(again["status"] == "saved" && again["id"] != id, "{again}");
}

#[test]
fn read_only_state_is_named() {
    let lab = Lab::new("check-read-only");
    let state = only(&only(&lab.repositories()));
    let store = lab.store();
    lab.approve("test", &["true"]);
    let mode =
        |path: &Path, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    let refused = |args: &[&str]| {
        let out = lab.fyrr(&lab.repo, args).output().unwrap();
        assert_eq!(out.status.code(), Some(EXIT_CONFIG));
        text(&out).1
    };
    mode(&store, 0o400);
    // Root may write anyway.
    if fs::File::options().append(true).open(&store).is_err() {
        for (path, args) in [
            (&store, &["check", "test"][..]),
            (&store, &["check"]),
            (&state, &["check", "test"]),
            (&state, &["check"]),
            (&state, &["mcp"]),
        ] {
            if path == &state {
                mode(&state, 0o500);
            }
            let error = refused(args);
            assert!(error.contains(&format!("{path:?}")), "{error}");
            assert!(
                error.contains("outside it") && !error.contains("fyrr init"),
                "{error}"
            );
        }
        // Writing works here, so nothing says that it does not.
        mode(&state, 0o300);
        let error = refused(&["check"]);
        assert!(error.contains(&format!("cannot read the private state {state:?}")));
    }
    mode(&state, 0o700);
}

fn wait_for_pid(file: &Path) -> i32 {
    common::wait_until(
        "the command starts",
        Duration::from_secs(30),
        Duration::from_millis(10),
        || {
            fs::read_to_string(file)
                .ok()
                .and_then(|pid| pid.trim().parse().ok())
                .ok_or("no PID")
        },
    )
}

#[allow(unsafe_code)]
fn kill(pid: i32, signal: i32) -> bool {
    // SAFETY: `kill` takes no pointers. Every PID here is this test's own child or group.
    unsafe { libc::kill(pid, signal) == 0 }
}

#[test]
fn an_interrupted_check_has_no_result() {
    let lab = Lab::new("check-interrupted");
    // Each worktree writes its own ignored file.
    let pid = |dir: &Path| dir.join("pid.ignored");
    fs::write(lab.repo.join(".git/info/exclude"), "*.ignored\n").unwrap();
    lab.approve(
        "slow",
        &["sh", "-c", "echo $$ > pid.ignored; exec sleep 60"],
    );
    let start = |dir: &Path| -> Child {
        let _ = fs::remove_file(pid(dir));
        lab.fyrr(dir, &["check", "slow"])
            .process_group(0)
            .spawn()
            .unwrap()
    };
    // Two at once under one name, then one end for each.
    let (mut first, mut second) = (start(&lab.repo), start(&lab.linked));
    let commands = [&lab.repo, &lab.linked].map(|dir| wait_for_pid(&pid(dir)));
    let group = -second.id().cast_signed();
    #[cfg(target_os = "linux")]
    assert!(kill(first.id().cast_signed(), libc::SIGKILL));
    #[cfg(not(target_os = "linux"))]
    assert!(kill(-first.id().cast_signed(), libc::SIGKILL));
    assert!(kill(group, libc::SIGKILL));
    for (child, command) in [(&mut first, commands[0]), (&mut second, commands[1])] {
        assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
        common::wait_until(
            "the command ends with fyrr",
            Duration::from_secs(30),
            Duration::from_millis(10),
            || (!kill(command, 0)).then_some(()).ok_or("still running"),
        );
    }
    for dir in [&lab.repo, &lab.linked] {
        let list = lab.ok(dir, &["check"]);
        assert_eq!(list.matches("slow: no result. ").count(), 2, "{list}");
        for dir in ["/cwd\"", "/linked ž\""] {
            assert_eq!(list.matches(dir).count(), 1, "{list}");
        }
    }

    let mut signalled = start(&lab.repo);
    wait_for_pid(&pid(&lab.repo));
    assert!(kill(signalled.id().cast_signed(), libc::SIGTERM));
    assert_eq!(signalled.wait().unwrap().signal(), Some(libc::SIGTERM));
    let latest = lab.latest(&lab.repo);
    assert!(
        latest[0].starts_with("slow: killed by signal 15. "),
        "{latest:?}"
    );

    // Ctrl-C reaches the command once. Its exit is then not a failed check.
    lab.approve(
        "tty",
        &[
            "sh",
            "-c",
            "trap 'echo int' INT; echo up; read -r x; sleep 0.3; echo end; exit 2",
        ],
    );
    let in_terminal = |name: &str| {
        let (terminal, side) = pty();
        let mut command = lab.fyrr(&lab.repo, &["check", name]);
        command
            .stdin(side.try_clone().unwrap())
            .stdout(side.try_clone().unwrap())
            .stderr(side);
        lead_terminal(&mut command);
        (terminal, command.spawn().unwrap())
    };
    let (mut terminal, mut child) = in_terminal("tty");
    let mut shown = Vec::new();
    let mut read_until = |terminal: &mut fs::File, end: &str| {
        let mut byte = [0];
        while !shown.ends_with(end.as_bytes()) {
            terminal.read_exact(&mut byte).unwrap();
            shown.push(byte[0]);
        }
        String::from_utf8_lossy(&shown).matches("int").count()
    };
    read_until(&mut terminal, "up");
    terminal.write_all(b"\x03\n").unwrap();
    assert_eq!(read_until(&mut terminal, "end"), 1);
    assert_eq!(child.wait().unwrap().code(), Some(2));
    let latest = lab.latest(&lab.repo);
    assert!(latest[0].starts_with("tty: no result. "), "{latest:?}");

    // Once the command has ended, Ctrl-C only ends the wait for the store.
    lab.approve(
        "ends",
        &["sh", "-c", "echo $$ > pid.ignored; read -r x; exit 3"],
    );
    let store = lab.store();
    let end = |input: &mut dyn Write| {
        let command = wait_for_pid(&pid(&lab.repo));
        let locked = lock(&store);
        input.write_all(b"\n").unwrap();
        common::wait_until(
            "the command ends",
            Duration::from_secs(30),
            Duration::from_millis(10),
            || (!kill(command, 0)).then_some(()).ok_or("still running"),
        );
        fs::remove_file(pid(&lab.repo)).unwrap();
        locked
    };
    fs::remove_file(pid(&lab.repo)).unwrap();
    let (mut terminal, mut child) = in_terminal("ends");
    let locked = end(&mut terminal);
    let status = common::wait_until(
        "Ctrl-C ends the wait",
        Duration::from_secs(10),
        Duration::from_millis(100),
        || {
            let _ = terminal.write_all(b"\x03");
            child.try_wait().unwrap().ok_or("still waiting")
        },
    );
    assert_eq!(status.code(), Some(3));
    drop(locked);
    let latest = lab.latest(&lab.repo);
    assert!(latest[0].starts_with("ends: no result. "), "{latest:?}");

    // That wait is not part of the command's duration.
    let clock = lab.sandbox.input("clock", "0");
    let mut child = lab
        .fyrr(&lab.repo, &["check", "ends"])
        .env("FYRR_TEST_CLOCK_FILE", &clock)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let locked = end(&mut child.stdin.take().unwrap());
    reach_the_wait();
    fs::write(&clock, "3600000").unwrap();
    drop(locked);
    assert_eq!(child.wait().unwrap().code(), Some(3));
    let latest = lab.latest(&lab.repo);
    let took = latest[0]
        .strip_suffix(" s.")
        .and_then(|line| line.rsplit(' ').next()?.parse::<u32>().ok());
    assert!(took.is_some_and(|seconds| seconds < 600), "{latest:?}");
}

#[allow(unsafe_code)]
pub(crate) fn pty() -> (fs::File, OwnedFd) {
    let (mut master, mut side) = (-1, -1);
    let null = std::ptr::null_mut();
    // SAFETY: both descriptors are valid for writes, and the other arguments may be null.
    let opened = unsafe {
        libc::openpty(
            &raw mut master,
            &raw mut side,
            null,
            null.cast(),
            null.cast(),
        )
    };
    assert_eq!(opened, 0);
    // SAFETY: `openpty` succeeded, and nothing else owns these descriptors.
    unsafe { (fs::File::from_raw_fd(master), OwnedFd::from_raw_fd(side)) }
}

/// Makes standard input the controlling terminal of a new session.
#[allow(unsafe_code)]
fn lead_terminal(command: &mut Command) {
    // SAFETY: between fork and exec the closure only calls the
    // async-signal-safe `signal`, `setsid` and `ioctl`.
    unsafe {
        command.pre_exec(|| {
            // A test run in the background can inherit an ignored SIGINT.
            libc::signal(libc::SIGINT, libc::SIG_DFL);
            if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

//! `fyrr check`: approved commands, their confirmed results and interruptions.
use super::{EXIT_CONFIG, common, text};
use std::fs;
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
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

    /// The lines of the latest result.
    fn latest(&self, dir: &Path) -> Vec<String> {
        let list = self.ok(dir, &["check"]);
        list.lines().take(3).map(str::to_owned).collect()
    }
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
        &["check", "test", "--approve", "--yes", "--", "", "x"],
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
    let repositories = lab
        .sandbox
        .output()
        .join("home/.local/state/fyrr/mcp/repositories");
    let only = |dir: &Path| fs::read_dir(dir).unwrap().next().unwrap().unwrap().path();
    let store = only(&only(&repositories)).join("checks.sqlite");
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
    let unknown = "  The commit or files changed during the check or cannot be compared.";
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

    let clone = lab.sandbox.output().join("clone");
    lab.ok(&clone, &["init"]);
    let none = "No check ran in this repository in the last 24 hours.\n";
    assert_eq!(lab.ok(&clone, &["check"]), none);
    let status = lab.fyrr(&clone, &["check", "files"]).status().unwrap();
    assert_eq!(status.code(), Some(EXIT_CONFIG));
    // Nor does a copied or readable file bring approvals along.
    let cloned = fs::read_dir(&repositories)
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
    let refused = || {
        let out = lab.fyrr(&clone, &["check", "files"]).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            text(&out).1.contains("the private check store failed"),
            "{out:?}"
        );
        assert!(!clone.join("stamp").exists());
    };
    refused();
    fs::write(&cloned, empty).unwrap();
    fs::set_permissions(&cloned, fs::Permissions::from_mode(0o644)).unwrap();
    refused();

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
    let (mut terminal, side) = pty();
    let mut command = lab.fyrr(&lab.repo, &["check", "tty"]);
    command
        .stdin(side.try_clone().unwrap())
        .stdout(side.try_clone().unwrap())
        .stderr(side);
    lead_terminal(&mut command);
    let mut child = command.spawn().unwrap();
    drop(command);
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
}

#[allow(unsafe_code)]
fn pty() -> (fs::File, OwnedFd) {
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

//! `fyrr check`: approved commands, their confirmed results and interruptions.
use super::{EXIT_CONFIG, common, text};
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

    /// The lines of the latest result.
    fn latest(&self, dir: &Path) -> Vec<String> {
        let list = self.ok(dir, &["check"]);
        list.lines().take(3).map(str::to_owned).collect()
    }
}

fn only(dir: &Path) -> PathBuf {
    fs::read_dir(dir).unwrap().next().unwrap().unwrap().path()
}

/// Holds SQLite's exclusive lock on a database, or with `F_RDLCK` the lock of a
/// reader, until the file is dropped.
#[allow(unsafe_code)]
fn lock(store: &Path, kind: libc::c_short) -> fs::File {
    let file = fs::File::options()
        .read(true)
        .write(true)
        .open(store)
        .unwrap();
    // SAFETY: an all-zero `flock` is valid, and `fcntl` only reads it.
    let locked = unsafe {
        let mut range = std::mem::zeroed::<libc::flock>();
        range.l_type = kind;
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
        let locked = lock(&store, libc::F_WRLCK as _);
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

/// Whether any file below holds these bytes, be it a database page that is
/// free now or a journal.
#[cfg(target_os = "linux")]
fn holds(dir: &Path, bytes: &[u8]) -> bool {
    fs::read_dir(dir).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            return holds(&path, bytes);
        }
        let data = fs::read(path).unwrap();
        data.windows(bytes.len()).any(|window| window == bytes)
    })
}

/// Runs fyrr while no file may grow beyond this size, like on a full disk.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn limited(command: &mut Command, size: u64) -> Output {
    // SAFETY: between fork and exec the closure only calls the
    // async-signal-safe `signal` and `setrlimit`, and it owns what it reads.
    unsafe {
        command.pre_exec(move || {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            let limit = libc::rlimit {
                rlim_cur: size,
                rlim_max: size,
            };
            if libc::setrlimit(libc::RLIMIT_FSIZE, &raw const limit) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    command.output().unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn learning_keeps_changed_files_only_from_a_failure_to_the_next_result() {
    let lab = Lab::new("check-learning");
    let repo = &lab.repo;
    let state = lab.sandbox.output().join("home/.local/state");
    let exclude = repo.join(".git/info/exclude");
    let file = repo.join("čaj/a b.txt");
    for other in [".env", "other", "link"] {
        fs::write(repo.join(other), "one").unwrap();
    }
    fs::write(&exclude, "run.ignored\n").unwrap();
    lab.commit();
    // Each of these looks for old contents first.
    let others = [
        &["init"][..],
        &["mcp"],
        &["remember", "--list"],
        &["recall", "0123456789abcdef0123456789abcdef"],
    ];
    let clock = lab.sandbox.input("clock", "86400000");
    let later = |args: &[&str]| {
        let mut command = lab.fyrr(repo, args);
        command.env("FYRR_TEST_CLOCK_FILE", &clock);
        let out = command.stdin(Stdio::null()).output().unwrap();
        // The ID is unknown, and `mcp` needs a client.
        let fails = ["recall", "mcp"].contains(&args[0]);
        assert_eq!(out.status.success(), !fails, "{out:?}");
    };
    others.iter().for_each(|args| later(args));
    let store = lab.store();
    assert!(!store.exists(), "only a check creates its store");
    lab.approve("test", &["sh", "./run.ignored"]);
    lab.approve("lint", &["true"]);
    let bin = lab.sandbox.output().join("bin");
    fs::create_dir(&bin).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    // Hosted runners have no `bwrap`. This one only answers whether it would work.
    let learn = |bwrap: &str, switch: &str| {
        fs::write(bin.join("bwrap"), format!("#!/bin/sh\n{bwrap}\n")).unwrap();
        fs::set_permissions(bin.join("bwrap"), fs::Permissions::from_mode(0o755)).unwrap();
        let mut learn = lab.fyrr(repo, &["check", "--learn", switch]);
        learn.env("PATH", &path).status().unwrap().code()
    };
    let run = |script: &str| {
        fs::write(repo.join("run.ignored"), script).unwrap();
        lab.check("test").status
    };
    // Long enough to fill pages of its own, as most source files do.
    let secret = "tajný žluťásek ";
    let long = secret.repeat(2_000);
    let kept = || holds(&state, secret.as_bytes());
    let fails = |path: &Path, content: &str| {
        fs::write(path, content).unwrap();
        assert_eq!(run("exit 3").code(), Some(3));
        kept()
    };
    let reset = || {
        fs::write(&exclude, "run.ignored\n").unwrap();
        lab.git(&["reset", "-q", "--hard"]);
        lab.git(&["clean", "-qfd"]);
        assert!(run("").success());
        assert!(!kept());
    };

    assert!(!fails(&file, &long), "off by default");
    assert_eq!(learn("exit 1", "on"), Some(69));
    assert!(!fails(&file, &long), "refused without a sandbox");
    assert_eq!(learn("", "on"), Some(0));

    let list = || drop(lab.ok(repo, &["check"]));
    let ends: [(&str, &dyn Fn()); 6] = [
        ("passed", &|| assert!(run("").success())),
        ("killed", &|| {
            assert_eq!(run("kill -KILL $$").signal(), Some(libc::SIGKILL));
        }),
        ("failed again", &|| assert!(!fails(&file, "two"))),
        ("ignored", &|| {
            fs::write(&exclude, "a b.txt\nrun.ignored\n").unwrap();
            list();
        }),
        ("untracked", &|| {
            lab.git(&["rm", "-q", "--cached", "čaj/a b.txt"]);
            list();
        }),
        ("switched off", &|| {
            assert_eq!(learn("exit 1", "off"), Some(0));
            assert!(!fails(&file, &long));
            assert_eq!(learn("", "on"), Some(0));
        }),
    ];
    for (end, forget) in ends {
        assert!(fails(&file, &long), "{end}");
        assert!(lab.check("lint").status.success());
        list();
        assert!(kept(), "{end}: only the next result of this check counts");
        forget();
        assert!(!kept(), "{end}");
        reset();
    }

    for args in others.iter().chain([&&["check"][..]]) {
        assert!(fails(&file, &long));
        later(args);
        assert!(!kept(), "expired, then {args:?}");
    }
    let now = lab.sandbox.input("now", "0");
    let mut mcp = lab.fyrr(repo, &["mcp"]);
    mcp.env("FYRR_TEST_CLOCK_FILE", &now);
    let mut mcp = crate::dense_path::mcp::Mcp::connect(&mut mcp, None);
    mcp.initialize("2025-03-26");
    assert!(fails(&file, &long));
    let written = || fs::metadata(&store).unwrap().modified().unwrap();
    let before = written();
    let mut call = || mcp.call("list_findings", serde_json::json!({}));
    call();
    assert_eq!(written(), before, "nothing to delete");
    fs::write(&now, "86400000").unwrap();
    call();
    assert!(!kept(), "expired in a session");
    // A store in use or without write access stops none of them.
    assert!(fails(&file, &long));
    let locked = lock(&store, libc::F_WRLCK as _);
    others.iter().for_each(|args| later(args));
    assert_eq!(
        call()["structuredContent"]["findings"],
        serde_json::json!([])
    );
    drop(locked);
    assert!(kept());
    fs::set_permissions(&store, fs::Permissions::from_mode(0o400)).unwrap();
    others.iter().for_each(|args| later(args));
    fs::set_permissions(&store, fs::Permissions::from_mode(0o600)).unwrap();
    reset();

    // One file that must not be kept rules out the whole attempt.
    let outside = lab.sandbox.output().join("outside");
    fs::create_dir(&outside).unwrap();
    let commit = lab.ok(repo, &["check"]);
    let commit = commit.split_once(" at ").unwrap().1[..40].to_owned();
    let switches = |on: &str| {
        let fyrr = common::binary();
        let run = format!(
            "PATH='{path}'; {on}'{}' check --learn on; exit 3",
            fyrr.display()
        );
        lab.approve("test", &["sh", "-c", &run]);
    };
    let never: [(&str, &dyn Fn()); 11] = [
        ("a private name", &|| {
            fs::write(repo.join(".env"), &long).unwrap()
        }),
        ("too large", &|| {
            fs::write(repo.join("other"), vec![b'x'; 1 << 20]).unwrap();
        }),
        ("a link", &|| {
            fs::remove_file(repo.join("link")).unwrap();
            std::os::unix::fs::symlink(secret, repo.join("link")).unwrap();
        }),
        ("a file behind a link", &|| {
            fs::remove_dir_all(repo.join("čaj")).unwrap();
            std::os::unix::fs::symlink(&outside, repo.join("čaj")).unwrap();
        }),
        ("another hard link", &|| {
            fs::write(outside.join("private"), "").unwrap();
            fs::remove_file(&file).unwrap();
            fs::hard_link(outside.join("private"), &file).unwrap();
        }),
        ("a file in place of a submodule", &|| {
            let module = format!("160000,{commit},module");
            lab.git(&["update-index", "--add", "--cacheinfo", &module]);
            fs::write(repo.join("module"), &long).unwrap();
        }),
        ("switched on during the check", &|| {
            assert_eq!(learn("", "off"), Some(0));
            switches("");
        }),
        ("switched off and on during the check", &|| {
            switches(&format!(
                "'{}' check --learn off; ",
                common::binary().display()
            ));
        }),
        ("ignored", &|| {
            fs::write(&exclude, "a b.txt\nrun.ignored\n").unwrap();
        }),
        ("untracked", &|| {
            lab.git(&["rm", "-q", "--cached", "čaj/a b.txt"]);
        }),
        ("unknown state", &|| {
            lab.approve("test", &["sh", "-c", "date +%s%N > stamp; exit 3"]);
        }),
    ];
    for (reason, prepare) in never {
        prepare();
        assert!(!fails(&file, &long), "{reason}");
        assert!(!holds(&state, "čaj/a b.txt".as_bytes()), "{reason}");
        lab.approve("test", &["sh", "./run.ignored"]);
        reset();
    }
    // Git does not know this file, but the other one counts.
    fs::write(&file, "two").unwrap();
    assert!(!fails(&repo.join("new"), &long));
    assert!(holds(&state, "čaj/a b.txt".as_bytes()));
    reset();

    // No room for the files. The result counts all the same.
    let room = fs::metadata(&store).unwrap().len() + (64 << 10);
    let big = secret.repeat(50_000);
    fs::write(&file, &big).unwrap();
    fs::write(repo.join("run.ignored"), "exit 3").unwrap();
    let full = limited(&mut lab.fyrr(repo, &["check", "test"]), room);
    assert_eq!(
        (full.status.code(), text(&full).1),
        (Some(3), String::new())
    );
    let latest = lab.latest(repo);
    assert!(latest[0].starts_with("test: failed with exit code 3. "));
    assert!(!kept());

    // Learning is off even if the deletion fails, and the next command repeats it.
    assert!(fails(&file, &big));
    let off = ["check", "--learn", "off"];
    let full = limited(&mut lab.fyrr(repo, &off), room);
    assert_eq!(full.status.code(), Some(1));
    assert!(kept());
    assert!(lab.ok(repo, &["init"]).contains("Learning is off."));
    assert!(!kept());
    assert_eq!(learn("", "on"), Some(0));
    assert!(lab.ok(repo, &["init"]).contains("Learning is on."));

    // A reader of a database in WAL mode keeps deleted contents in its files.
    assert!(fails(&file, &long));
    let mut database = fs::read(&store).unwrap();
    database[18..20].fill(2);
    fs::write(&store, database).unwrap();
    let reader = lock(&store, libc::F_RDLCK as _);
    let refused = lab.fyrr(repo, &off).status().unwrap();
    drop(reader);
    assert!(!refused.success() && kept());
    lab.ok(repo, &off);
    assert!(!kept());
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
        let locked = lock(&store, libc::F_WRLCK as _);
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

//! `fyrr init --server`: connects the clients to the server of a team.
use super::check::Lab;
use serde_json::{Value, json};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Two clients that record their calls and write what the real ones write.
struct Team {
    lab: Lab,
    home: PathBuf,
    /// The address of the server, and its next answer.
    url: String,
    answer: Arc<Mutex<String>>,
}

impl Team {
    fn new() -> Self {
        let lab = Lab::new("init-server");
        let home = lab.repo.with_file_name("home");
        let bin = home.join("bin");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir(home.join(".codex")).unwrap();
        for (name, file, place) in [
            ("claude", ".claude.json", "url=\"${10}\" id=\"$8\""),
            ("codex", ".codex/config.toml", "url=\"$5\" id=\"${6#*=}\""),
        ] {
            let entry = match name {
                "claude" => {
                    r#"{"mcpServers":{"fyrr-team":{"url":"%s","oauth":{"clientId":"%s"}}}}"#
                }
                _ => r#"[mcp_servers.fyrr-team]\nurl="%s"\noauth.client_id="%s"\n"#,
            };
            // Only a sign-in may reach the terminal.
            let text = format!(
                "#!/bin/sh\necho \"{name} $*\" >> \"$HOME/calls\"\necho \"{name} says $2\"\ncd \"$HOME\"\n\
                 case \"$2 $*\" in\n\
                 add*fyrr-team*) {place}; printf '{entry}' \"$url\" \"$id\" > {file} ;;\n\
                 remove*) rm {file} ;;\nlogin*) [ ! -e refused ] ;;\nesac\n"
            );
            fs::write(bin.join(name), text).unwrap();
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o700)).unwrap();
        }
        for name in ["git", "rm"] {
            let found = std::env::split_paths(&std::env::var_os("PATH").unwrap())
                .map(|dir| dir.join(name))
                .find(|path| path.is_file());
            symlink(found.unwrap(), bin.join(name)).unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let answer = Arc::new(Mutex::new(String::new()));
        let answers = answer.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let read = stream.read(&mut [0; 4096]).unwrap();
                assert!(read > 0);
                let _ = stream.write_all(answers.lock().unwrap().as_bytes());
            }
        });
        let team = Self {
            lab,
            home,
            url,
            answer,
        };
        team.says(&team.about("team-app"));
        team
    }

    fn about(&self, id: &str) -> Value {
        json!({"resource": self.url, "fyrr_oauth_client_id": id})
    }

    fn answers(&self, head: &str, body: &str) {
        *self.answer.lock().unwrap() =
            format!("HTTP/1.1 {head}\r\nConnection: close\r\n\r\n{body}");
    }

    fn says(&self, about: &Value) {
        self.answers("200 OK", &about.to_string());
    }

    fn calls(&self) -> Vec<String> {
        let calls = fs::read_to_string(self.home.join("calls")).unwrap_or_default();
        let _ = fs::remove_file(self.home.join("calls"));
        calls.lines().map(str::to_owned).collect()
    }

    /// The exit code, the output and every call of a client, without a terminal.
    fn run(&self, dir: &Path, args: &[&str]) -> (Option<i32>, String, Vec<String>) {
        let mut command = self.lab.fyrr(dir, &[&["init"], args].concat());
        command.env("PATH", self.home.join("bin"));
        let output = command.stdin(std::process::Stdio::null()).output().unwrap();
        let (stdout, stderr) = super::text(&output);
        (output.status.code(), stdout + &stderr, self.calls())
    }

    fn settings(&self) -> [Option<String>; 2] {
        [".claude.json", ".codex/config.toml"]
            .map(|file| fs::read_to_string(self.home.join(file)).ok())
    }
}

#[test]
fn init_connects_every_folder_to_the_server_of_a_team() {
    let team = Team::new();
    let (home, url) = (&team.home, &*team.url);
    let origin = url.strip_suffix("/mcp").unwrap();
    let add = |id: &str| {
        [
            format!(
                "claude mcp add --scope user --transport http --client-id {id} fyrr-team {url}"
            ),
            format!("codex mcp add fyrr-team --url {url} --oauth-client-id={id}"),
        ]
    };
    let sign_in = ["claude mcp login fyrr-team", "codex mcp login fyrr-team"];
    let remove = [
        "claude mcp logout fyrr-team",
        "claude mcp remove --scope user fyrr-team",
        "codex mcp logout fyrr-team",
        "codex mcp remove fyrr-team",
    ];

    // Nothing runs and nothing is written before the server answered well.
    let about = |key: &str, value: Value| {
        let mut about = team.about("team-app");
        about[key] = value;
        ("200 OK", about.to_string())
    };
    let other = about("resource", json!("https://other.example/mcp"));
    for ((head, body), why) in [
        (other, "run `fyrr init --server https://other.example/mcp`"),
        (about("resource", json!("https://a/$(id)")), "`public_url`"),
        (
            about("fyrr_oauth_client_id", Value::Null),
            "`oauth_client_id`",
        ),
        (
            about("fyrr_oauth_client_id", json!("a;id")),
            "`oauth_client_id`",
        ),
        (
            about("fyrr_oauth_client_id", json!("--url")),
            "`oauth_client_id`",
        ),
        (
            about("fyrr_oauth_client_id", json!("x".repeat(129))),
            "`oauth_client_id`",
        ),
        (
            about("large", json!("x".repeat(64 << 10))),
            "no fyrr server",
        ),
        (("404 Not Found", String::new()), "status 404"),
        (("503 Busy", String::new()), "is not ready"),
        (
            (
                "302 Found\r\nLocation: https://login.example/?next=1",
                String::new(),
            ),
            "redirects to https://login.example.",
        ),
    ] {
        team.answers(head, &body);
        let (code, shown, calls) = team.run(home, &["--server", origin, "--yes"]);
        assert!(code == Some(1) && shown.contains(why), "{why}: {shown}");
        assert!(calls.is_empty() && team.settings() == [None, None]);
    }
    let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
    let closed = format!("http://{}", closed.unwrap());
    for (address, code, why) in [
        (&*closed, 1, "cannot reach 127.0.0.1:"),
        ("http://fyrr.example.com", 2, "https://fyrr.example.com"),
        ("fyrr.example.com", 2, "https://fyrr.example.com"),
        (
            "https://fyrr.example.com/$(id)",
            2,
            "https://fyrr.example.com",
        ),
    ] {
        let (status, shown, _) = team.run(home, &["--server", address]);
        assert!(
            status == Some(code) && shown.contains(why),
            "{why}: {shown}"
        );
    }

    // One question for both clients says what it means. It needs no repository.
    team.says(&team.about("team-app"));
    let all = ["--server", origin, "--yes"];
    let (code, shown, calls) = team.run(home, &all[..2]);
    assert!(code == Some(2) && calls.is_empty(), "{shown}");
    for part in [
        &*add("team-app")[0],
        &add("team-app")[1],
        "From any project",
        "--yes",
    ] {
        assert!(shown.contains(part), "{part}: {shown}");
    }
    // Without a terminal nobody can sign in, so the output names the commands.
    for expected in [&add("team-app")[..], &[]] {
        let (code, shown, calls) = team.run(home, &all);
        assert_eq!((code, &*calls), (Some(0), expected), "{shown}");
        for command in sign_in {
            assert!(
                shown.contains(&format!("to sign in, run: {command}")),
                "{shown}"
            );
        }
        assert!(!shown.contains(" says "), "{shown}");
    }

    // On a terminal the person signs in once. A failed sign-in is offered again.
    let bin = home.join("bin");
    let asks = || {
        let mut command = team.lab.fyrr(home, &["init", "--server", origin]);
        command.env("PATH", &bin);
        let (mut terminal, mut child) = Lab::asks(command);
        terminal.write_all(b"y\n").unwrap();
        let mut shown = Vec::new();
        let _ = terminal.read_to_end(&mut shown);
        assert!(child.wait().unwrap().success());
        (String::from_utf8(shown).unwrap(), team.calls())
    };
    fs::write(home.join("refused"), "").unwrap();
    let (shown, calls) = asks();
    assert_eq!(calls, sign_in);
    assert!(shown.contains("not signed in"), "{shown}");
    fs::remove_file(home.join("refused")).unwrap();
    let (shown, calls) = asks();
    assert_eq!(calls, sign_in);
    assert!(shown.contains("codex says login"), "{shown}");
    let before = team.settings();
    let (code, shown, calls) = team.run(home, &all[..2]);
    assert!(code == Some(0) && calls.is_empty(), "{shown}");
    assert_eq!(team.settings(), before);

    // What changed on the server replaces fyrr's own entries.
    team.says(&team.about("new.app"));
    let (_, shown, calls) = team.run(home, &all);
    let [claude, codex] = add("new.app");
    let expected = [remove[0], remove[1], &claude, remove[2], remove[3], &codex];
    assert_eq!(calls, expected, "{shown}");

    // Only `--remove` with the same address disconnects, and only fyrr's entry.
    let leave = |args: &[&str]| team.run(home, &[&["--remove", "--server"], args].concat());
    let (code, shown, calls) = leave(&["https://other.example", "--yes"]);
    assert!(code == Some(1) && calls.is_empty(), "{shown}");
    assert!(shown.contains(&format!("--server {url}\n")), "{shown}");
    let edited = team.settings()[0]
        .clone()
        .unwrap()
        .replace(url, "https://mine.example");
    fs::write(home.join(".claude.json"), &edited).unwrap();
    let (code, shown, calls) = leave(&[origin]);
    assert!(code == Some(2) && calls.is_empty(), "{shown}");
    let (code, shown, calls) = leave(&[origin, "--yes"]);
    let expected = remove.map(str::to_owned);
    assert_eq!((code, &*calls), (Some(0), &expected[2..]), "{shown}");
    assert!(shown.contains("so it stays"), "{shown}");

    // An entry that fyrr did not add is never replaced.
    let (code, shown, calls) = team.run(home, &all);
    assert_eq!((code, &*calls), (Some(0), &add("new.app")[1..]), "{shown}");
    assert!(shown.contains("another entry named fyrr-team"), "{shown}");
    assert_eq!(team.settings()[0].as_ref(), Some(&edited));

    // In a repository the same question covers the private findings. An entry
    // for the server with their name stays, and the output says how to go on.
    let hand = json!({"mcpServers": {"fyrr": {"type": "http", "url": url}}});
    fs::write(home.join(".claude.json"), hand.to_string()).unwrap();
    let (_, shown, calls) = team.run(&team.lab.repo, &all[..2]);
    assert!(calls.is_empty(), "{shown}");
    assert!(
        shown.contains("Then run `claude mcp remove fyrr --scope user` and `fyrr init` again."),
        "{shown}"
    );
    assert!(shown.contains(&add("new.app")[0]), "{shown}");
    fs::remove_file(home.join(".claude.json")).unwrap();
    symlink(
        fs::canonicalize(crate::common::binary()).unwrap(),
        bin.join("fyrr"),
    )
    .unwrap();
    let (code, shown, calls) = team.run(&team.lab.repo, &all);
    assert_eq!(code, Some(0), "{shown}");
    assert!(shown.contains("Private state is ready"), "{shown}");
    assert!(calls.contains(&"claude mcp add --scope local fyrr -- fyrr mcp".to_owned()));
    assert!(calls.contains(&add("new.app")[0]), "{calls:?}");

    // Removing fyrr from one repository keeps the server of all the others.
    let (code, shown, calls) = team.run(&team.lab.repo, &["--remove", "--yes", "--delete-data"]);
    assert_eq!(code, Some(0), "{shown}");
    assert!(
        shown.contains(&format!("fyrr init --remove --server {url}\n")),
        "{shown}"
    );
    assert!(
        !calls.iter().any(|call| call.contains("fyrr-team")),
        "{calls:?}"
    );
}

use super::*;
use axum::{
    Json, Router,
    http::HeaderMap,
    routing::{get, post},
};
use serde_json::json;
use std::{
    collections::HashMap,
    fs,
    io::{BufReader, Write},
    os::unix::fs::PermissionsExt,
};

fn params(url: &Url) -> HashMap<String, String> {
    url.query_pairs().into_owned().collect()
}

// Run the interactive command in a child with private stdin, PATH and captured diagnostics.
// Only this test executable accepts a stand-in for Microsoft.
#[tokio::test]
async fn onedrive_sign_in() {
    if let Ok(login) = std::env::var("TEST_LOGIN") {
        let case = std::env::var("TEST_CASE").unwrap();
        let root = std::env::current_dir().unwrap();
        let config = format!(
            "[namespace]\nname='connect'\n[storage]\nuri='file://{}/store'\n[identity]\nhashing_key={{env='TEST_KEY'}}\nencryption_key={{env='TEST_KEY'}}\n",
            root.display()
        );
        let parsed = fyrr_core::config::parse(&config).unwrap().config;
        let args = Connect {
            provider: "onedrive".into(),
            client_id: "11111111-2222-3333-4444-555555555555".into(),
            reader: vec!["grp:čtenáři".into()],
            no_browser: case != "browser",
        };
        let success = matches!(case.as_str(), "browser" | "ssh");
        if success {
            crate::commit::create(&parsed).await.unwrap();
        }
        let wait = if case == "timed out" { 0 } else { 10 };
        let result = args
            .connect(
                &parsed,
                &login,
                &format!("{login}/folders"),
                Duration::from_secs(wait),
            )
            .await;
        if success {
            let block = result.unwrap();
            let loaded = fyrr_core::config::parse(&format!("{config}{block}")).unwrap();
            assert!(
                loaded
                    .validate()
                    .iter()
                    .all(|i| i.severity != fyrr_core::config::Severity::Error)
            );
            let source = &loaded.config.sources[0];
            assert_eq!(source.readers, args.reader);
            assert_eq!(source.scope["folder_id"], "f1");
            assert_eq!(source.scope["drive_id"], "b!docs");
            let token = serde_json::from_value(source.settings["access_token"].clone()).unwrap();
            assert!(
                crate::secrets::resolve(&loaded.config, &token)
                    .await
                    .unwrap()
                    == "private-token"
            );
            println!("{block}");
        } else {
            let error = result.unwrap_err();
            assert!(error.contains(&case), "{error}");
            assert!(!std::path::Path::new("store").exists());
        }
        return;
    }
    let mut states = std::collections::HashSet::new();
    for case in [
        "refused",
        "Invalid",
        "timed out",
        "Token exchange",
        "No folder",
        "browser",
        "ssh",
    ] {
        let (_, root) = crate::lease::tests::local_config("connect");
        fs::create_dir(&root).unwrap();
        let opener = root.join("xdg-open");
        fs::write(
            &opener,
            "#!/bin/sh\necho \"$1\" > opened\necho private-browser >&2\n",
        )
        .unwrap();
        fs::set_permissions(&opener, fs::Permissions::from_mode(0o700)).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let login = format!("http://{}", listener.local_addr().unwrap());
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["onedrive_sign_in", "--nocapture"])
            .current_dir(&root)
            .env("PATH", &root)
            .env("TEST_LOGIN", &login)
            .env("TEST_KEY", "ab".repeat(32))
            .env("TEST_CASE", case)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let selection = if case == "No folder" { "" } else { "1" };
        writeln!(child.stdin.take().unwrap(), "y\n{selection}").unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut log = String::new();
        for _ in 0..3 {
            stderr.read_line(&mut log).unwrap();
        }
        assert!(log.lines().next().unwrap().contains("Files.Read"), "{log}");
        let url = log.lines().last().unwrap().to_owned();
        let auth = params(&Url::parse(&url).unwrap());
        assert_eq!(auth["scope"], "https://graph.microsoft.com/Files.Read");
        assert_eq!(auth["response_type"], "code");
        assert_eq!(auth["code_challenge_method"], "S256");
        assert!(states.insert(auth["state"].clone()));
        let redirect = &auth["redirect_uri"];
        assert!(redirect.starts_with("http://127.0.0.1:"));
        let state = if case == "Invalid" {
            "wrong"
        } else {
            &auth["state"]
        };
        let reply = if case == "refused" {
            "error=access_denied&error_description=private-message"
        } else {
            "code=private-code"
        };
        let callback = format!("{redirect}?state={state}&{reply}");
        let app = Router::new().route("/token", post(move |body: String| async move {
            let form = params(&Url::parse(&format!("http://localhost/?{body}")).unwrap());
            assert_eq!(form["code"], "private-code");
            assert_eq!(form["grant_type"], "authorization_code");
            assert_eq!(form["client_id"], auth["client_id"]);
            assert_eq!(form["scope"], auth["scope"]);
            assert_eq!(form["redirect_uri"], auth["redirect_uri"]);
            assert!(!form.contains_key("client_secret"));
            let hash = digest::digest(&digest::SHA256, form["code_verifier"].as_bytes());
            assert_eq!(URL_SAFE_NO_PAD.encode(hash), auth["code_challenge"]);
            let scope = if case == "Token exchange" { "Files.ReadWrite" } else { "Files.Read" };
            Json(json!({"scope":scope, "token_type":"Bearer", "access_token":"private-token"}))
        })).route("/folders", get(|headers: HeaderMap| async move {
            assert_eq!(headers["authorization"], "Bearer private-token");
            Json(json!({"value":[{"name":"skip"},{"name":"Mé soubory","folder":{},"id":"f1","parentReference":{"driveId":"b!docs"}}]}))
        }));
        let server = tokio::spawn(axum::serve(listener, app).into_future());
        if case != "timed out" {
            reqwest::get(callback).await.unwrap();
        }
        let output = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap())
            .await
            .unwrap();
        stderr.read_to_string(&mut log).unwrap();
        log.push_str(&String::from_utf8_lossy(&output.stdout));
        assert!(!log.contains("private-"));
        assert!(output.status.success(), "{case}: {log}");
        assert_eq!(
            log.contains("Mé soubory"),
            matches!(case, "browser" | "ssh" | "No folder")
        );
        if case == "browser" {
            assert_eq!(fs::read_to_string(root.join("opened")).unwrap().trim(), url);
        } else {
            assert!(!root.join("opened").exists());
        }
        server.abort();
        fs::remove_dir_all(root).unwrap();
    }
}

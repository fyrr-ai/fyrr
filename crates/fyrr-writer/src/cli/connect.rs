//! Interactive setup only. No namespace lease until the operator chooses to save.
#![allow(clippy::print_stderr, clippy::print_stdout)]

use std::io::{BufRead, Read};
use std::process::{Command, ExitCode, Stdio};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fyrr_core::config::Config;
use reqwest::{Client, Url};
use ring::{
    digest,
    rand::{SecureRandom, SystemRandom},
};
use serde::Deserialize;
use tokio::net::TcpListener;

const LOGIN: &str = "https://login.microsoftonline.com/organizations/oauth2/v2.0";
const FOLDERS: &str = "https://graph.microsoft.com/v1.0/me/drive/root/children";
const SCOPE: &str = "https://graph.microsoft.com/Files.Read";
const CALLBACK: &str = "Invalid sign-in callback. Start again.";
const DISCOVERY: &str = "Could not list OneDrive folders. Check Files.Read and try again.";
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Debug, Clone, PartialEq, Eq, clap::Args)]
pub struct Connect {
    #[arg(value_parser = ["onedrive"])]
    provider: String,
    /// Application (client) ID of your public Microsoft Entra app.
    #[arg(long)]
    client_id: String,
    /// Fixed reader (usr:ID or grp:ID). Repeat for each reader.
    #[arg(long, required = true)]
    reader: Vec<String>,
    /// Print the sign-in link without launching a browser.
    #[arg(long)]
    no_browser: bool,
}

fn answer() -> Result<String> {
    let mut line = String::new();
    std::io::stdin()
        .lock()
        .take(64)
        .read_line(&mut line)
        .map_err(|_| "Cannot read input.")?;
    if !line.ends_with('\n') {
        return Err("Cancelled.");
    }
    Ok(line.trim().to_owned())
}

fn random() -> Result<String> {
    let mut bytes = [0; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| "Randomness unavailable.")?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

async fn callback(listener: TcpListener, state: &str) -> Result<String> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let (mut stream, _) = listener.accept().await.map_err(|_| CALLBACK)?;
    let mut lines = BufReader::new((&mut stream).take(16 * 1024)).lines();
    let request = lines
        .next_line()
        .await
        .map_err(|_| CALLBACK)?
        .ok_or(CALLBACK)?;
    while !lines
        .next_line()
        .await
        .map_err(|_| CALLBACK)?
        .ok_or(CALLBACK)?
        .is_empty()
    {}
    let _ = stream
        .write_all(b"HTTP/1.1 200 OK\r\nCache-Control: no-store\r\n\
                     Referrer-Policy: no-referrer\r\nConnection: close\r\n\r\nReturn to the terminal.")
        .await;
    let query = request
        .strip_prefix("GET /callback?")
        .and_then(|s| s.strip_suffix(" HTTP/1.1"))
        .ok_or(CALLBACK)?;
    let url = Url::parse(&format!("http://127.0.0.1/?{query}")).map_err(|_| CALLBACK)?;
    let mut refused = false;
    let mut matched = false;
    let mut code = None;
    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "state" if !matched && value == state => matched = true,
            "code" if code.is_none() && !value.is_empty() => code = Some(value.into_owned()),
            "error" => refused = true,
            "state" | "code" => return Err(CALLBACK),
            _ => {}
        }
    }
    match (matched, refused) {
        (false, _) => Err(CALLBACK),
        (_, true) => Err("Sign-in refused. No credential saved."),
        _ => code.ok_or(CALLBACK),
    }
}

async fn json<T: serde::de::DeserializeOwned>(
    request: reqwest::RequestBuilder,
    error: &'static str,
) -> Result<T> {
    let mut response = request.send().await.map_err(|_| error)?;
    if !response.status().is_success() {
        return Err(error);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| error)? {
        if body.len() + chunk.len() > 2 * 1024 * 1024 {
            return Err(error);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| error)
}

#[derive(Deserialize)]
struct Token {
    access_token: String,
    scope: String,
    token_type: String,
}

#[derive(Deserialize)]
struct Page {
    value: Vec<serde_json::Value>,
    #[serde(rename = "@odata.nextLink")]
    next: Option<String>,
}

impl Connect {
    pub(super) async fn run(&self, config: &Config) -> ExitCode {
        match self
            .connect(config, LOGIN, FOLDERS, Duration::from_secs(300))
            .await
        {
            Ok(block) => {
                println!("{block}");
                ExitCode::SUCCESS
            }
            Err(message) => {
                eprintln!("error: {message}");
                if message == crate::WriterError::CommitterBusy.as_str() {
                    ExitCode::from(fyrr_core::exit::BUSY)
                } else {
                    ExitCode::FAILURE
                }
            }
        }
    }

    async fn connect(
        &self,
        config: &Config,
        login: &str,
        folders: &str,
        timeout: Duration,
    ) -> Result<String> {
        if self.reader.is_empty()
            || fyrr_core::connector::check_readers("readers", &self.reader).is_err()
        {
            return Err("Choose fixed readers with --reader usr:ID or --reader grp:ID.");
        }
        if fyrr_core::attributes::parse_uuid(&self.client_id).is_none() {
            return Err("Use the Application (client) ID of your Microsoft Entra app.");
        }
        crate::secrets::check_key(config).map_err(|e| e.as_str())?;
        eprintln!(
            "Files.Read allows reading all your OneDrive files. Every fixed reader gets every indexed file in the chosen folder. Sign in? [y/N]"
        );
        if !answer()?.eq_ignore_ascii_case("y") {
            return Err("Cancelled.");
        }
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|_| CALLBACK)?;
        let addr = listener.local_addr().map_err(|_| CALLBACK)?;
        let redirect = format!("http://{addr}/callback");
        let state = random()?;
        let verifier = random()?;
        let challenge =
            URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, verifier.as_bytes()));
        let mut url = Url::parse(&format!("{login}/authorize")).map_err(|_| CALLBACK)?;
        url.query_pairs_mut().extend_pairs([
            ("response_type", "code"),
            ("client_id", self.client_id.as_str()),
            ("redirect_uri", &redirect),
            ("scope", SCOPE),
            ("state", &state),
            ("code_challenge_method", "S256"),
            ("code_challenge", &challenge),
        ]);
        eprintln!(
            "Over SSH, first forward with ssh -N -L {addr}:{addr} HOST. Open within five minutes:\n{url}"
        );
        if !self.no_browser {
            let desktop = [
                "PATH",
                "HOME",
                "DISPLAY",
                "WAYLAND_DISPLAY",
                "XAUTHORITY",
                "XDG_CURRENT_DESKTOP",
                "XDG_RUNTIME_DIR",
                "DBUS_SESSION_BUS_ADDRESS",
            ];
            let _ = Command::new("xdg-open")
                .env_clear()
                .envs(
                    desktop
                        .into_iter()
                        .filter_map(|k| std::env::var_os(k).map(|v| (k, v))),
                )
                .arg(url.as_str())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
        let code = tokio::time::timeout(timeout, callback(listener, &state))
            .await
            .map_err(|_| "Sign-in timed out. Start again.")??;
        let token_error = "Token exchange failed. Check the public app and redirect URI.";
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| token_error)?;
        let token: Token = json(
            client.post(format!("{login}/token")).form(&[
                ("grant_type", "authorization_code"),
                ("client_id", &self.client_id),
                ("redirect_uri", &redirect),
                ("code", &code),
                ("code_verifier", &verifier),
                ("scope", SCOPE),
            ]),
            token_error,
        )
        .await?;
        if !token.token_type.eq_ignore_ascii_case("bearer")
            || token.access_token.is_empty()
            || !matches!(token.scope.as_str(), "Files.Read" | SCOPE)
        {
            return Err(token_error);
        }
        let (drive, folder) = choose_folder(&client, folders, &token.access_token).await?;
        let suffix = &fyrr_core::limits::digest(format!("{drive}/{folder}").as_bytes())[7..31];
        let name = format!("onedrive-{suffix}");
        let env = format!("FYRR_ONEDRIVE_{}", suffix.to_ascii_uppercase());
        crate::secrets::credential_put_from(config, &name, &env, &|_: &str| {
            Some(token.access_token.clone())
        })
        .await
        .map_err(|e| e.as_str())?;
        let readers = serde_json::json!(self.reader);
        Ok(format!(
            r#"[writer.credentials]
{env} = "{name}"

[[sources]]
id = "{name}"
type = "onedrive"
permissions = "fixed"
readers = {readers}

[sources.settings]
access_token = {{ env = "{env}" }}

[sources.scope]
drive_id = "{drive}"
folder_id = "{folder}""#
        ))
    }
}

async fn choose_folder(client: &Client, folders: &str, token: &str) -> Result<(String, String)> {
    let mut url = format!("{folders}?$select=id,name,folder,parentReference,remoteItem");
    let mut choices = Vec::new();
    for number in 1..=100 {
        let page: Page = json(client.get(&url).bearer_auth(token), DISCOVERY).await?;
        for item in page.value {
            if !item["folder"].is_object() || !item["remoteItem"].is_null() {
                continue;
            }
            let id = |v: &serde_json::Value| {
                v.as_str()
                    .filter(|s| {
                        (1..=512).contains(&s.len())
                            && !s.eq_ignore_ascii_case("root")
                            && s.bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"_!-".contains(&b))
                    })
                    .map(str::to_owned)
                    .ok_or(DISCOVERY)
            };
            let name = item["name"].as_str().ok_or(DISCOVERY)?;
            choices.push((id(&item["parentReference"]["driveId"])?, id(&item["id"])?));
            eprintln!("{}  {name:?}", choices.len());
        }
        let Some(next) = page.next else { break };
        if !next.starts_with(&format!("{folders}?")) || number == 100 {
            return Err(DISCOVERY);
        }
        url = next;
    }
    if choices.is_empty() {
        return Err("No top-level folders found. Create one and try again.");
    }
    eprintln!(
        "Choose a folder number to save or replace its encrypted credential (Enter cancels). Nothing will be indexed."
    );
    let selected = answer()?
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_sub(1))
        .filter(|&i| i < choices.len())
        .ok_or("No folder selected.")?;
    Ok(choices.swap_remove(selected))
}

#[cfg(test)]
mod tests;

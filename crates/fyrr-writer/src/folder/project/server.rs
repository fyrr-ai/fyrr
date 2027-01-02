//! The team server of `fyrr init --server`. fyrr asks it once how clients sign
//! in, and remembers which client settings hold an entry that fyrr added. It
//! sees no token, because each client signs in by itself.
use super::{directory, lock_directory, state_base};
use fyrr_core::config::secure_url;
use reqwest::{Client, Url, header::LOCATION, redirect, retry};
use serde_json::{Map, Value};
use std::error::Error;
use std::path::Path;
use std::time::Duration;
use std::{fs, io};

const MAX_REPLY: usize = 64 << 10;

/// All that the clients get to know about the server.
pub(super) struct Server {
    pub url: String,
    pub client_id: String,
}

/// The MCP address of a server. It reaches command lines that people copy.
pub fn server_address(text: &str) -> Result<String, String> {
    let plain = |c: char| c.is_ascii_alphanumeric() || "-._~:/[]%".contains(c);
    let mut url = secure_url(text)
        .filter(|url| url.as_str().chars().all(plain))
        .ok_or("use an address such as https://fyrr.example.com. Only 127.0.0.1 and [::1] work without https")?;
    let path = match url.path().trim_end_matches('/') {
        "" => "/mcp".to_owned(),
        path => path.to_owned(),
    };
    url.set_path(&path);
    Ok(url.into())
}

/// The public document that says how to sign in, which the clients read too.
async fn metadata(address: &Url) -> reqwest::Result<(u16, Option<Url>, Value)> {
    let mut url = address.clone();
    url.set_path(&format!(
        "/.well-known/oauth-protected-resource{}",
        address.path()
    ));
    let mut builder = Client::builder()
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .timeout(Duration::from_secs(15));
    if url.scheme() == "http" {
        builder = builder.no_proxy();
    }
    let mut reply = builder.build()?.get(url.clone()).send().await?;
    let target = reply.headers().get(LOCATION).and_then(|target| {
        let target = target.to_str().ok()?;
        url.join(target).ok()
    });
    let mut body = Vec::new();
    while let Some(part) = reply.chunk().await? {
        body.extend_from_slice(&part);
        if body.len() > MAX_REPLY {
            body.clear();
            break;
        }
    }
    let about = serde_json::from_slice(&body).unwrap_or_default();
    Ok((reply.status().as_u16(), target, about))
}

/// Ask the server how to sign in. Every error says what to do next.
pub(super) fn check(url: &str) -> Result<Server, String> {
    let address = Url::parse(url).map_err(|error| error.to_string())?;
    let host = address.authority();
    let reply = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(metadata(&address));
    let (status, target, about) = reply.map_err(|error| {
        let mut untrusted = false;
        let mut cause = Some(&error as &dyn Error);
        while let Some(error) = cause {
            untrusted |= error.to_string().contains("certificate");
            cause = error.source();
        }
        if untrusted {
            format!(
                "fyrr does not trust the certificate of {host}. If your company has its own \
                 certificate authority, set `SSL_CERT_FILE` to its file. Otherwise ask your \
                 administrator whether the certificate is valid"
            )
        } else {
            format!("cannot reach {host}. Check the address, your network and your VPN, then run this line again")
        }
    })?;
    if let Some(target) = target {
        return Err(format!(
            "{host} redirects to {}. fyrr does not follow it. Ask your administrator for the address of the fyrr server",
            target.origin().ascii_serialization()
        ));
    }
    if status >= 500 {
        return Err(format!(
            "{host} is not ready (status {status}). Try again in a minute, then ask your administrator"
        ));
    }
    let (200, Some(name)) = (status, about["resource"].as_str()) else {
        return Err(format!(
            "no fyrr server with company sign-in answers at {url} (status {status}). Check the \
             address with your administrator. The server needs v0.3.0 or newer and [identity.oidc]"
        ));
    };
    if name != url {
        // A sign-in is valid only for the address that the server gives itself.
        return Err(match server_address(name) {
            Ok(name) => format!(
                "this server has another address. If you trust it, run `fyrr init --server {name}`"
            ),
            Err(_) => format!(
                "{host} gives itself an address that does not work. Ask your administrator to correct `public_url` in [reader.http]"
            ),
        });
    }
    let plain = |c: char| c.is_ascii_alphanumeric() || "-._".contains(c);
    let id = about["fyrr_oauth_client_id"].as_str().filter(|id| {
        (1..=128).contains(&id.len()) && !id.starts_with('-') && id.chars().all(plain)
    });
    let Some(id) = id else {
        return Err(format!(
            "{host} does not say with which client ID Claude Code and Codex sign in. Ask your \
             administrator to set `oauth_client_id` in [reader.http], with letters, digits, `.`, `_` and `-`"
        ));
    };
    Ok(Server {
        url: url.to_owned(),
        client_id: id.to_owned(),
    })
}

/// What fyrr added to this settings file: the address, and whether the person
/// signed in there. Null for nothing.
pub(super) fn added(home: &Path, settings: &Path) -> Value {
    let all = fs::read(state_base(home).join("servers.json")).unwrap_or_default();
    let all: Value = serde_json::from_slice(&all).unwrap_or_default();
    all[settings.to_string_lossy().as_ref()].clone()
}

/// Null forgets it.
pub(super) fn record(home: &Path, settings: &Path, entry: Value) -> io::Result<()> {
    let base = state_base(home);
    directory(&base, true)?;
    let _lock = lock_directory(&base)?;
    let (file, new) = (base.join("servers.json"), base.join("servers.new"));
    let all = fs::read(&file).unwrap_or_default();
    let mut all: Map<String, Value> = serde_json::from_slice(&all).unwrap_or_default();
    all.insert(settings.to_string_lossy().into_owned(), entry);
    all.retain(|_, entry| !entry.is_null());
    if all.is_empty() {
        return match fs::remove_file(file) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        };
    }
    fs::write(&new, serde_json::to_vec(&all)?)?;
    fs::rename(new, file)
}

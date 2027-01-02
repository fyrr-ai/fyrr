//! Render once at startup. Only the public MCP address and OAuth client ID
//! enter the page, never a request, credential or namespace.
use axum::{
    body::Bytes,
    http::header,
    response::{Html, IntoResponse},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fmt::Write;

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn shell(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(super) fn page(
    public: &url::Url,
    login: bool,
    client_id: Option<&str>,
    dedicated: bool,
    serve_chatgpt_path: bool,
) -> impl IntoResponse + Clone + use<> {
    let url = public.as_str();
    let mut cursor = json!({"url":url});
    let mut vs_code = json!({"type":"http","url":url});
    let mut opencode = json!({"type":"remote","url":url});
    let mut claude = "claude mcp add --scope user --transport http".to_owned();
    let mut codex = format!("codex mcp add fyrr-team --url {}", shell(url));
    let sign_in;
    let claude_login;
    let other;
    if login {
        other = "Choose OAuth and sign in with your company account.";
        if let Some(id) = client_id {
            sign_in = format!(
                "Sign in with your company account. Copy this public OAuth client ID when asked. Leave the secret blank.<br><code>{}</code>",
                escape(id)
            );
            claude_login =
                "Choose <strong>Your own OAuth client</strong> and paste the client ID above.";
            let _ = write!(claude, " --client-id {}", shell(id));
            let _ = write!(codex, " --oauth-client-id={}", shell(id));
            cursor["auth"] = json!({"CLIENT_ID":id});
            vs_code["oauth"] = json!({"clientId":id});
            opencode["oauth"] = json!({"clientId":id});
        } else {
            sign_in = other.into();
            claude_login = "Choose OAuth.";
        }
    } else {
        sign_in = "Ask your administrator for an API key. Have your secret manager set <code>FYRR_API_KEY</code> before starting your client. Keep the references below as written.".into();
        claude_login = "With your team’s approval, choose <strong>API key → Authorization: Bearer</strong> and paste just the key.";
        other = "Send your API key as an Authorization header with the Bearer prefix.";
        codex.push_str(" --bearer-token-env-var FYRR_API_KEY");
        cursor["headers"] = json!({"Authorization":"Bearer ${env:FYRR_API_KEY}"});
        vs_code["headers"] = json!({"Authorization":"Bearer ${FYRR_API_KEY}"});
        vs_code["tools"] = json!(["*"]);
        opencode["oauth"] = json!(false);
        opencode["headers"] = json!({"Authorization":"Bearer {env:FYRR_API_KEY}"});
    }
    let _ = write!(claude, " fyrr-team {}", shell(url));
    if !login {
        claude.push_str(" --header 'Authorization: Bearer ${FYRR_API_KEY}'");
    }
    let (vs_file, vs_code) = if login {
        (".vscode/mcp.json", json!({"servers":{"fyrr-team":vs_code}}))
    } else {
        (".mcp.json", json!({"mcpServers":{"fyrr-team":vs_code}}))
    };
    let chatgpt = match (dedicated, login) {
        (true, true) => "Add a connector with the MCP address above, select OAuth and sign in.",
        (true, false) => {
            "Use the address above and your API key as the bearer token in the Responses API. The ChatGPT app needs company login."
        }
        (false, _) if !serve_chatgpt_path => {
            "Ask your administrator for the ChatGPT connector address."
        }
        (false, true) => {
            "For deep research and company knowledge, add <code>/chatgpt</code> to the MCP address above, select OAuth and sign in. Ask your administrator to check the token audience if sign-in fails."
        }
        (false, false) => {
            "For the Responses API, add <code>/chatgpt</code> to the MCP address above and use your API key as the bearer token. The ChatGPT app needs company login."
        }
    };
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("modal", "add-custom-connector")
        .append_pair("connectorName", "fyrr-team")
        .append_pair("connectorUrl", url)
        .finish();
    let style = include_str!("connect.css");
    let body = format!(
        include_str!("connect.html"),
        style = style,
        address = escape(url),
        sign_in = sign_in,
        query = escape(&query),
        claude_login = claude_login,
        claude = escape(&claude),
        codex = escape(&codex),
        cursor = escape(&json!({"mcpServers":{"fyrr-team":cursor}}).to_string()),
        vs_file = vs_file,
        vs_code = escape(&vs_code.to_string()),
        opencode_login = if login {
            "Run <code>opencode mcp auth fyrr-team</code> to sign in. "
        } else {
            ""
        },
        opencode = escape(&json!({"mcp":{"fyrr-team":opencode}}).to_string()),
        chatgpt = chatgpt,
        other = other,
        retry = if login {
            "Your account may still be syncing. Wait a minute and retry. If it persists, ask your administrator to check the user directory."
        } else {
            "Retry in a minute. If it persists, ask your administrator to check the published policy and identity."
        },
    );
    let hash = STANDARD.encode(Sha256::digest(style));
    let policy = format!(
        "default-src 'none'; style-src 'sha256-{hash}'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    );
    (
        [(header::CONTENT_SECURITY_POLICY, policy)],
        [
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::X_FRAME_OPTIONS, "DENY"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Html(Bytes::from(body)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn company_login_keeps_a_leading_hyphen_in_the_codex_id_and_prompts_opencode() {
        let url = "https://team.example/mcp".parse().unwrap();
        let body = page(&url, true, Some("-team"), false, true)
            .into_response()
            .into_body();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        let html = std::str::from_utf8(&bytes).unwrap();
        assert!(html.contains("codex mcp add fyrr-team --url &#39;https://team.example/mcp&#39; --oauth-client-id=&#39;-team&#39;"));
        assert!(html.contains("opencode mcp auth fyrr-team<"));
        // `fyrr init` owns the entry `fyrr`. Claude Code, Cursor, VS Code and
        // OpenCode must not reuse it.
        assert!(html.contains(" fyrr-team &#39;https://team.example/mcp&#39;</code>"));
        assert_eq!(html.matches("{&quot;fyrr-team&quot;:{").count(), 3);
    }
}

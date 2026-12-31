//! Stateless MCP for one private write-API namespace. Only the server builds rows.
use super::*;
use fyrr_core::config::NotesConfig;
use serde_json::json;

fn tools(limits: &NotesConfig) -> Value {
    let slot = json!({"type":"integer","minimum":1,"maximum":limits.max_notes});
    json!({"tools":[
        {"name":"put_note","description":format!("Save private UTF-8 text (up to {} bytes). Replaces your note in this slot. Confirm with the user first.",limits.max_bytes),
         "inputSchema":{"type":"object","additionalProperties":false,"required":["slot","text","client"],
             "properties":{"slot":slot,"text":{"type":"string","minLength":1,"maxLength":limits.max_bytes},
                 "client":{"type":"string","description":"Your application name","pattern":"^[a-zA-Z0-9._-]{1,64}$"}}}},
        {"name":"remove_note","description":"Delete your private note in this slot. Confirm with the user first.",
         "inputSchema":{"type":"object","additionalProperties":false,"required":["slot"],"properties":{"slot":slot}}}
    ]})
}

#[derive(Deserialize)]
#[serde(
    tag = "name",
    content = "arguments",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Call {
    PutNote {
        slot: u16,
        text: String,
        client: String,
    },
    RemoveNote {
        slot: u16,
    },
}

async fn apply(
    api: &WriteApi,
    config: &Config,
    limits: &NotesConfig,
    grant: fyrr_core::identity::ApiKeyGrant,
    reader: &str,
    params: Value,
) -> Result<&'static str, ApiError> {
    let invalid = ApiError(400, "invalid_arguments");
    if !params["arguments"].is_object() {
        return Err(invalid);
    }
    let call: Call = serde_json::from_value(params).map_err(|_| invalid)?;
    // A fixed set of IDs per person bounds concurrent writers without a
    // count-then-insert race, even across processes and key rotations.
    let slot = match &call {
        Call::PutNote { slot, .. } | Call::RemoveNote { slot } => *slot,
    };
    if slot == 0 || slot > limits.max_notes {
        return Err(ApiError(400, "note_limit"));
    }
    let added_by = fyrr_storage::hash_principal(config, "note", reader)?;
    let id = format!("{added_by}:{slot}");
    let (mut body, result) = match call {
        Call::RemoveNote { .. } => (json!({"deletes":[id]}), "removed"),
        Call::PutNote { text, client, .. } => {
            if text.len() > usize::from(limits.max_bytes) {
                return Err(ApiError::TEXT_TOO_LARGE);
            }
            if text.trim().is_empty()
                || text.contains('\0')
                || !(1..=64).contains(&client.len())
                || !client
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                return Err(invalid);
            }
            (
                json!({"upserts":[{"id":id,"text":text,"readers":[reader],"added_by":added_by,"client":client}]}),
                "saved",
            )
        }
    };
    // These are also checked against the served policy, including for deletes.
    body["settings"] = json!({"write_api":{"open":false,"text_attribute":"text"},"attributes":{"added_by":"string","client":"string"}});
    submit(api, config, Body::from(body.to_string()), grant, false).await?;
    Ok(result)
}

pub(crate) async fn handle(
    api: &WriteApi,
    config: &Config,
    request: Request,
) -> Result<Response, ApiError> {
    let limits = config
        .writer
        .serve
        .notes
        .as_ref()
        .ok_or(ApiError::NOT_FOUND)?;
    if request.headers().contains_key(header::ORIGIN) {
        return Err(ApiError::FORBIDDEN);
    }
    let grant = api
        .keys
        .check(
            config,
            request.headers(),
            &[ApiKeyRole::Write],
            Some(&config.namespace.name),
        )
        .await?;
    json_headers(request.headers())?;
    let (key, _, _) = crate::membership::usable_api_keys(config)?
        .into_iter()
        .find(|(_, _, subject)| *subject == grant.subject)
        .ok_or(ApiError::FORBIDDEN)?;
    let [reader] = &key.readers[..] else {
        return Err(ApiError::FORBIDDEN);
    };
    if !reader.starts_with("usr:") || !key.roles.contains(&ApiKeyRole::Write) {
        return Err(ApiError::FORBIDDEN);
    }
    let upload = api.uploads.try_acquire().map_err(|_| ApiError::BUSY)?;
    let bytes = crate::admin::read_body(
        request,
        128 << 10,
        ApiError::BODY_TOO_LARGE,
        ApiError::REQUEST_TIMEOUT,
    )
    .await?;
    let mut rpc = fyrr_core::mcp::parse_unique(&bytes).ok_or(ApiError::BODY_INVALID)?;
    drop(upload);
    if rpc["jsonrpc"] != "2.0" {
        return Err(ApiError::BODY_INVALID);
    }
    if !rpc["id"].is_string() && !rpc["id"].is_i64() {
        return if rpc["method"] == "notifications/initialized" && rpc.get("id").is_none() {
            Ok(StatusCode::ACCEPTED.into_response())
        } else {
            Err(ApiError::BODY_INVALID)
        };
    }
    let mut response = json!({"jsonrpc":"2.0","id":rpc["id"]});
    response["result"] = match rpc["method"].as_str() {
        Some("initialize") => {
            json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fyrr-notes","version":env!("CARGO_PKG_VERSION")}})
        }
        Some("ping") => json!({}),
        Some("tools/list") => tools(limits),
        Some("tools/call") => {
            let mut params = rpc["params"].take();
            if let Some(fields) = params.as_object_mut() {
                fields.remove("_meta");
            }
            let result = apply(api, config, limits, grant, reader, params).await;
            json!({"isError":result.is_err(),"content":[{"type":"text","text":result.unwrap_or_else(|e|e.1)}]})
        }
        _ => {
            response["error"] = json!({"code":-32601,"message":"Method not found"});
            return Ok(Json(response).into_response());
        }
    };
    Ok(Json(response).into_response())
}

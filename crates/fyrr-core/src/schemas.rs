//! Public configuration and filter schemas.

use schemars::generate::SchemaSettings;
use serde_json::{Value, json};

/// The configuration schema without connector providers; the full build's
/// `fyrr config schema` joins the installed providers' schemas into it.
pub fn config_schema() -> Value {
    let mut value = SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<crate::config::Config>()
        .to_value();
    // Only the configuration rejects unknown write API keys. Stored settings
    // must keep accepting additional fields from newer minor versions.
    value["$defs"]["WriteApiSettings"]["additionalProperties"] = false.into();
    value["x-fyrr-schema-version"] = crate::config::CONFIG_SCHEMA_VERSION.to_string().into();
    value
}

/// A comparison scalar in MCP and OpenAPI. Both publish byte limits alongside
/// JSON Schema's character counts.
pub fn filter_scalar() -> Value {
    use crate::limits::schema::MAX_VALUE_BYTES;
    json!({"anyOf":[
        {"type":"string","maxLength":MAX_VALUE_BYTES, "x-maxUtf8Bytes":MAX_VALUE_BYTES},
        {"type":"boolean"}, {"type":"number"}, {"type":"integer"}, {"type":"null"}
    ]})
}

/// A comparison takes a scalar or a bounded list. OpenAPI passes a reference
/// to the scalar schema and MCP inlines it.
pub fn filter_value(scalar: &Value) -> Value {
    use crate::limits::mcp::MAX_FILTER_VALUES;
    json!({"anyOf":[scalar, {
        "type":"array", "minItems":1, "maxItems":MAX_FILTER_VALUES, "items":scalar
    }]})
}

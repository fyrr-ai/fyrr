//! Installed connector providers: validation of what the Python
//! worker discovered, the `fyrr writer providers` listing, provider checks in
//! `fyrr config check` and the effective configuration schema.
//!
//! Every provider is validated here, in Rust: its metadata as the
//! `connector-provider` contract, its config schemas as compilable JSON
//! Schemas, and its SDK requirement against the installed SDK, whose series
//! must be the one this build loads. A provider that fails any check is
//! refused fail-closed, with a reason that names fields, never values.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::LazyLock;

use fyrr_core::config::{
    Config, DirectoryProvider, Issue, PROVIDER_PATTERN, PermissionsMode, SourceConfig,
    is_provider_name,
};
use fyrr_core::connector::SyncKind;
use fyrr_core::parse_contract;
use fyrr_core::provider::{
    ProviderInfo, SDK_DISTRIBUTION, SDK_SERIES, SECRET_MARK, SdkVersion, check_sdk,
};
use jsonschema::Validator;
use jsonschema::paths::LocationSegment;
use serde::Deserialize;
use serde_json::{Map, Value};

/// `pattern`, which is a constant known to compile.
fn compiled(pattern: &str) -> regex::Regex {
    regex::Regex::new(pattern).unwrap_or_else(|error| unreachable!("valid pattern: {error}"))
}

// Standard and DNS zone endpoints in the public Azure cloud.
static AZURE_BLOB_ORIGIN: LazyLock<regex::Regex> = LazyLock::new(|| {
    compiled(
        r"^https://[a-z0-9]{3,24}\.(?:blob\.core\.windows|z(?:[1-9]|[1-4][0-9]|50)\.blob\.storage\.azure)\.net$",
    )
});

// My Domain, including partitioned orgs such as sandboxes.
static SALESFORCE_ORIGIN: LazyLock<regex::Regex> = LazyLock::new(|| {
    compiled(
        r"^https://[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[a-z]{1,63})?\.my\.salesforce\.com$",
    )
});

static SERVICENOW_ORIGIN: LazyLock<regex::Regex> = LazyLock::new(|| {
    compiled(r"^https://[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.service-now\.com$")
});

/// Distribution names shown in listings.
static DISPLAYABLE: LazyLock<regex::Regex> =
    LazyLock::new(|| compiled(r"^[A-Za-z0-9][A-Za-z0-9._+!-]{0,99}$"));
/// A version of a Python distribution that fyrr will show: a release of one to
/// four dot-separated integers, then at most three of the PEP 440 pre, post and
/// dev suffixes (`a`, `b`, `rc`, `post`, `dev`, each with digits). Integers
/// are at most six digits long, so a version is at most 57 characters. Epochs
/// and local segments are not shown.
static VERSION: LazyLock<regex::Regex> = LazyLock::new(|| {
    compiled(r"^[0-9]{1,6}(\.[0-9]{1,6}){0,3}(\.?(a|b|rc|post|dev)[0-9]{1,6}){0,3}$")
});

/// Shown where a name or version is absent.
pub(crate) const NO_VALUE: &str = "-";
/// Shown in place of a name or version that is not what it should look like.
pub(crate) const INVALID_VALUE: &str = "<invalid>";

/// A version string the Python side supplied, as the text fyrr may show:
/// the string itself when it is made of verified numeric parts and a closed
/// set of suffixes (see [`VERSION`]), else [`INVALID_VALUE`]. Every version of
/// the peer enters through here.
pub(crate) fn version_text(version: &str) -> String {
    if VERSION.is_match(version) {
        version.to_owned()
    } else {
        INVALID_VALUE.to_owned()
    }
}

#[derive(Debug, Deserialize)]
struct RawDiscovery {
    sdk_version: String,
    providers: Vec<RawEntry>,
}

#[derive(Debug, Deserialize)]
struct RawEntry {
    entry_point: String,
    distribution: Option<String>,
    version: Option<String>,
    #[serde(default)]
    info: Option<Value>,
    #[serde(default)]
    error: Option<Value>,
}

/// What the worker found, validated.
#[derive(Debug)]
pub(crate) struct Discovery {
    /// The installed SDK version as the distribution reports it.
    pub sdk_version: String,
    pub providers: Vec<Provider>,
}

/// One installed provider entry point.
#[derive(Debug)]
pub(crate) struct Provider {
    /// The entry point name; shown only if it is a valid provider name.
    pub name: String,
    pub distribution: Option<String>,
    pub version: Option<String>,
    /// The metadata when it parsed as the contract, even if refused later.
    pub info: Option<ProviderInfo>,
    pub status: Result<Schemas, String>,
}

/// The compiled config schemas of an accepted provider.
#[derive(Debug)]
pub(crate) struct Schemas {
    settings: Validator,
    scope: Validator,
}

impl Provider {
    pub(crate) fn display_name(&self) -> &str {
        if is_provider_name(&self.name) {
            &self.name
        } else {
            "<invalid name>"
        }
    }

    pub(crate) fn is_compatible(&self) -> bool {
        self.status.is_ok()
    }
}

fn displayable(value: Option<&str>) -> &str {
    match value {
        Some(value) if DISPLAYABLE.is_match(value) => value,
        Some(_) => INVALID_VALUE,
        None => NO_VALUE,
    }
}

/// Validates the worker's discovery output (`fyrr_connectors.runtime.discover`).
pub(crate) fn parse_discovery(json: &[u8]) -> Result<Discovery, String> {
    let raw: RawDiscovery = serde_json::from_slice(json)
        .map_err(|_| "the Python worker's provider list is unreadable".to_owned())?;
    let installed = match SdkVersion::parse_installed(&raw.sdk_version) {
        Ok(version) if version.series() == SDK_SERIES => Ok(version),
        Ok(version) => Err(format!(
            "the installed {SDK_DISTRIBUTION} {version} is SDK series {}; this fyrr build loads SDK series {SDK_SERIES}",
            version.series()
        )),
        Err(_) => Err(format!(
            "the installed {SDK_DISTRIBUTION} version is unreadable"
        )),
    };
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in &raw.providers {
        *counts.entry(entry.entry_point.as_str()).or_default() += 1;
    }
    let duplicated: Vec<String> = counts
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .map(|(name, _)| name.to_owned())
        .collect();
    let providers = raw
        .providers
        .into_iter()
        .map(|entry| {
            let duplicate = duplicated.contains(&entry.entry_point);
            validate(entry, &installed, duplicate)
        })
        .collect();
    Ok(Discovery {
        sdk_version: version_text(&raw.sdk_version),
        providers,
    })
}

fn validate(entry: RawEntry, installed: &Result<SdkVersion, String>, duplicate: bool) -> Provider {
    let mut provider = Provider {
        name: entry.entry_point,
        distribution: entry.distribution,
        version: entry.version.as_deref().map(version_text),
        info: None,
        status: Err(String::new()),
    };
    provider.status = (|| {
        if !is_provider_name(&provider.name) {
            return Err(format!(
                "the entry point name does not match {PROVIDER_PATTERN}"
            ));
        }
        if duplicate {
            return Err("more than one installed distribution registers this name".into());
        }
        if entry.error.is_some() {
            return Err("its metadata callable failed".into());
        }
        let info = entry.info.ok_or("its metadata callable returned nothing")?;
        let bytes = serde_json::to_vec(&info).map_err(|_| "its metadata is not JSON")?;
        let info: ProviderInfo =
            parse_contract(&bytes).map_err(|error| format!("invalid metadata: {error}"))?;
        provider.info = Some(info.clone());
        if info.name != provider.name {
            return Err("the metadata name differs from the entry point name".into());
        }
        let installed = installed.clone()?;
        let minimum: SdkVersion = info
            .min_sdk_version
            .parse()
            .map_err(|_| "min_sdk_version is malformed")?;
        check_sdk(minimum, installed).map_err(|error| error.to_string())?;
        Ok(Schemas {
            settings: compile("settings", &info.config_schema.settings)?,
            scope: compile("scope", &info.config_schema.scope)?,
        })
    })();
    provider
}

fn compile(part: &str, schema: &Map<String, Value>) -> Result<Validator, String> {
    jsonschema::draft202012::new(&Value::Object(schema.clone()))
        .map_err(|_| format!("config_schema.{part} is not a valid draft 2020-12 JSON Schema"))
}

impl Discovery {
    pub(crate) fn find(&self, name: &str) -> Option<&Provider> {
        self.providers.iter().find(|provider| provider.name == name)
    }

    pub(crate) fn refused(&self) -> usize {
        self.providers
            .iter()
            .filter(|provider| !provider.is_compatible())
            .count()
    }

    /// The `fyrr writer providers` table.
    pub(crate) fn render(&self) -> String {
        let mut rows = vec![[
            "PROVIDER".to_owned(),
            "DISTRIBUTION".to_owned(),
            "VERSION".to_owned(),
            "REQUIRES SDK".to_owned(),
            "CONNECTIONS".to_owned(),
            "SYNC KINDS".to_owned(),
            "STATUS".to_owned(),
        ]];
        for provider in &self.providers {
            let info = provider.info.as_ref();
            rows.push([
                provider.display_name().to_owned(),
                displayable(provider.distribution.as_deref()).to_owned(),
                provider
                    .version
                    .clone()
                    .unwrap_or_else(|| NO_VALUE.to_owned()),
                info.map_or_else(
                    || NO_VALUE.to_owned(),
                    |info| format!(">={}", info.min_sdk_version),
                ),
                info.map_or_else(
                    || NO_VALUE.to_owned(),
                    |info| {
                        join(
                            info.connection_types
                                .iter()
                                .map(|mode| permissions_str(*mode)),
                        )
                    },
                ),
                info.map_or_else(
                    || NO_VALUE.to_owned(),
                    |info| join(info.sync_kinds.iter().map(|kind| kind.as_str())),
                ),
                match &provider.status {
                    Ok(_) => "ok".to_owned(),
                    Err(reason) => format!("refused: {reason}"),
                },
            ]);
        }
        let widths: Vec<usize> = (0..6)
            .map(|column| rows.iter().map(|row| row[column].len()).max().unwrap_or(0))
            .collect();
        let mut out = format!(
            "{SDK_DISTRIBUTION} SDK {} (this fyrr build loads SDK series {SDK_SERIES}); {} provider(s), {} refused\n",
            self.sdk_version,
            self.providers.len(),
            self.refused()
        );
        for row in rows {
            for (column, width) in widths.iter().enumerate() {
                let _ = write!(out, "{:<width$}  ", row[column]);
            }
            out.push_str(&row[6]);
            out.push('\n');
        }
        out
    }
}

fn join<'a>(values: impl Iterator<Item = &'a str>) -> String {
    values.collect::<Vec<_>>().join(",")
}

pub(crate) const fn permissions_str(mode: PermissionsMode) -> &'static str {
    match mode {
        PermissionsMode::Sync => "sync",
        PermissionsMode::Fixed => "fixed",
    }
}

/// Checks every source against its provider: installed and compatible, the
/// connection type supported, `settings` and `scope` valid under the
/// provider's schemas, and secret fields only environment references.
pub(crate) fn check_sources(config: &Config, discovery: &Discovery) -> Vec<Issue> {
    let mut issues = Vec::new();
    for (index, source) in config.sources.iter().enumerate() {
        issues.extend(check_source(index, source, discovery));
    }
    issues
}

pub(crate) fn google_endpoint(provider: &str) -> Option<&'static str> {
    match provider {
        "gmail" => Some("https://gmail.googleapis.com"),
        "google-calendar" => Some("https://www.googleapis.com"),
        "google-chat" => Some("https://chat.googleapis.com"),
        "gcs" => Some("https://storage.googleapis.com"),
        _ => None,
    }
}

fn calendar_window(scope: &Map<String, Value>) -> bool {
    let date = |key: &str| {
        let raw = scope.get(key)?.as_str()?;
        // Python dates start at year 1.
        raw.parse::<chrono::NaiveDate>()
            .ok()
            .filter(|_| !raw.starts_with("0000"))
    };
    date("start_date")
        .zip(date("end_date"))
        .is_some_and(|(start, end)| (1..=366).contains(&(end - start).num_days()))
}

/// What only `fyrr config check` reports: a source that its connector refuses
/// at every sync, and one whose people nobody, or only one person, in the
/// directory can match. A sync does not ask, so one such source does not stop
/// the others.
pub(crate) fn check_use(config: &Config, discovery: &Discovery) -> Vec<Issue> {
    let mut issues = Vec::new();
    for (index, source) in config.sources.iter().enumerate() {
        let at = |field: &str| format!("sources[{index}].{field}");
        let sync = source.permissions == PermissionsMode::Sync;
        let graph = matches!(
            source.provider.as_str(),
            "sharepoint" | "onedrive" | "teams" | "outlook" | "outlook-calendar"
        );
        if source.provider == "s3" {
            let settings = &source.settings;
            let role = settings.get("role");
            let key = settings.contains_key("access_key_id");
            let secret = settings.contains_key("secret_access_key");
            if role.is_some() && (key || secret || settings.contains_key("session_token"))
                || role.is_none() && !(key && secret)
            {
                issues.push(Issue::error(
                    at("settings"),
                    "set either role or access_key_id and secret_access_key",
                ));
            }
            let region = settings
                .get("region")
                .and_then(Value::as_str)
                .unwrap_or("us-east-1");
            if role.is_some()
                && settings
                    .get("api_endpoint")
                    .and_then(Value::as_str)
                    .is_some_and(|url| url != format!("https://s3.{region}.amazonaws.com"))
            {
                issues.push(Issue::error(
                    at("settings.api_endpoint"),
                    "use the default AWS endpoint with role",
                ));
            }
            let profiles = settings.get("profiles").and_then(Value::as_array);
            let mut seen = std::collections::BTreeSet::new();
            let primary = role.and_then(Value::as_object).unwrap_or(settings);
            if std::iter::once(primary)
                .chain(profiles.into_iter().flatten().filter_map(Value::as_object))
                .flat_map(Map::values)
                .filter_map(|v| v.get("env")?.as_str())
                .any(|name| !seen.insert(name))
            {
                issues.push(Issue::error(
                    at("settings.profiles"),
                    "use dedicated credentials for each account",
                ));
            }
        }
        if graph
            || matches!(
                source.provider.as_str(),
                "azure-blob"
                    | "azure-devops"
                    | "box"
                    | "dropbox"
                    | "salesforce"
                    | "servicenow"
                    | "zoom"
            )
        {
            if source.provider == "teams" && sync && !source.scope.contains_key("channel_id") {
                issues.push(Issue::error(
                    at("scope.channel_id"),
                    "required with permissions = \"sync\"",
                ));
            }
            let app = source.settings.contains_key("app");
            let token = if source.provider == "azure-devops" {
                "personal_access_token"
            } else {
                "access_token"
            };
            if app == source.settings.contains_key(token) {
                issues.push(Issue::error(
                    at("settings"),
                    format!("set exactly one of {token} or app"),
                ));
            }
            let calendar = source.provider == "outlook-calendar";
            let outlook = source.provider == "outlook" || calendar;
            let team = outlook && source.scope.contains_key("group_id");
            if outlook {
                if calendar {
                    let fields = ["owner_id", "calendar_id", "start_date", "end_date"];
                    if fields
                        .iter()
                        .any(|key| source.scope.contains_key(*key) == team)
                    {
                        issues.push(Issue::error(
                            at("scope"),
                            "set group_id or all of owner_id, calendar_id, start_date and end_date",
                        ));
                    } else if !team && !calendar_window(&source.scope) {
                        issues.push(Issue::error(
                            at("scope"),
                            "expected a range of 1 to 366 UTC days",
                        ));
                    }
                } else if team == source.scope.contains_key("mailbox_id") {
                    issues.push(Issue::error(
                        at("scope"),
                        "set exactly one of mailbox_id or group_id",
                    ));
                }
                if team {
                    if !app {
                        issues.push(Issue::error(at("settings.app"), "required with group_id"));
                    }
                    if !sync {
                        let reason = if calendar {
                            "team calendars require sync"
                        } else {
                            "team mail requires sync"
                        };
                        issues.push(Issue::error(at("permissions"), reason));
                    }
                } else if source.scope.contains_key("since_days") {
                    issues.push(Issue::error(at("scope.since_days"), "requires group_id"));
                }
            }
            let team_drives =
                source.provider == "onedrive" && source.scope.contains_key("group_id");
            if team_drives {
                if !app {
                    issues.push(Issue::error(at("settings.app"), "required with group_id"));
                }
                if !sync {
                    issues.push(Issue::error(at("permissions"), "team drives require sync"));
                }
            }
            if graph && app && sync && !team && !team_drives {
                issues.push(Issue::error(
                    at("settings.app"),
                    "works only with permissions = \"fixed\"",
                ));
            }
            let profiles = source.settings.get("profiles").and_then(Value::as_array);
            if graph && app && profiles.is_some_and(|p| !p.is_empty()) {
                issues.push(Issue::error(
                    at("settings.profiles"),
                    "cannot be used with app",
                ));
            }
            if matches!(source.provider.as_str(), "salesforce" | "servicenow")
                && let Some(secret) = source
                    .settings
                    .get("app")
                    .and_then(|a| a.get("client_secret"))
                && profiles.is_some_and(|p| p.iter().any(|r| r.get("access_token") == Some(secret)))
            {
                issues.push(Issue::error(
                    at("settings.profiles"),
                    "use a dedicated token for each account",
                ));
            }
            let origin = match source.provider.as_str() {
                "azure-blob" => Some((&AZURE_BLOB_ORIGIN, "an Azure Blob account")),
                "salesforce" => Some((&SALESFORCE_ORIGIN, "a Salesforce My Domain")),
                "servicenow" => Some((&SERVICENOW_ORIGIN, "a ServiceNow instance")),
                _ => None,
            };
            if app && let Some((pattern, name)) = origin {
                let endpoint = source.settings.get("api_endpoint").and_then(Value::as_str);
                if endpoint.is_some_and(|url| !pattern.is_match(url)) {
                    issues.push(Issue::error(
                        at("settings.api_endpoint"),
                        format!("use {name} endpoint with app"),
                    ));
                }
            } else if app {
                let (default, name) = match source.provider.as_str() {
                    "azure-devops" => ("https://dev.azure.com", "Azure DevOps"),
                    "box" => ("https://api.box.com", "Box"),
                    "dropbox" => ("https://api.dropboxapi.com", "Dropbox"),
                    "zoom" => ("https://api.zoom.us", "Zoom"),
                    _ => ("https://graph.microsoft.com", "Graph"),
                };
                let mut check_endpoint = |field: &str, expected: &str| {
                    let endpoint = source.settings.get(field).and_then(Value::as_str);
                    if endpoint.is_some_and(|url| url != expected) {
                        issues.push(Issue::error(
                            at(&format!("settings.{field}")),
                            format!("use the default {name} endpoint with app"),
                        ));
                    }
                };
                check_endpoint("api_endpoint", default);
                if source.provider == "dropbox" {
                    check_endpoint("content_endpoint", "https://content.dropboxapi.com");
                }
            }
        }
        if let Some(default) = google_endpoint(&source.provider) {
            let account = source.settings.contains_key("service_account");
            if account == source.settings.contains_key("access_token") {
                issues.push(Issue::error(
                    at("settings"),
                    "set exactly one of access_token or service_account",
                ));
            }
            let endpoint = source.settings.get("api_endpoint").and_then(Value::as_str);
            if account && endpoint.is_some_and(|url| url != default) {
                issues.push(Issue::error(
                    at("settings.api_endpoint"),
                    "use the default API with service_account",
                ));
            }
            let group_scope = match source.provider.as_str() {
                "gmail" => Some(("account", "team mail")),
                "google-calendar" => Some(("calendar_id", "a calendar group")),
                _ => None,
            };
            if let Some((single, name)) = group_scope {
                let team = source.scope.contains_key("group");
                if team == source.scope.contains_key(single) {
                    issues.push(Issue::error(
                        at("scope"),
                        format!("set exactly one of {single} or group"),
                    ));
                }
                if team {
                    if !source.scope.contains_key("admin") {
                        issues.push(Issue::error(at("scope.admin"), "required with group"));
                    }
                    if !sync {
                        issues.push(Issue::error(
                            at("permissions"),
                            format!("{name} requires sync"),
                        ));
                    }
                    let profiles = source.settings.get("profiles").and_then(Value::as_array);
                    if !account || profiles.is_some_and(|p| !p.is_empty()) {
                        issues.push(Issue::error(
                            at("settings"),
                            format!("{name} requires service_account without profiles"),
                        ));
                    }
                } else if source.scope.contains_key("admin")
                    || source.scope.contains_key("since_days")
                {
                    issues.push(Issue::error(
                        at("scope"),
                        "admin and since_days require group",
                    ));
                }
            }
            if account
                && source.provider == "google-chat"
                && !source.settings.contains_key("subject")
            {
                issues.push(Issue::error(
                    at("settings.subject"),
                    "required with service_account",
                ));
            }
        }
        if source.provider == "confluence"
            && let Some(names) = source.scope.get("space_names").and_then(Value::as_array)
        {
            let spaces = source.scope.get("spaces").and_then(Value::as_array);
            let mut seen = std::collections::BTreeSet::new();
            if names.iter().any(|entry| {
                let id = &entry["id"];
                !id.as_i64().is_some_and(|n| n > 0 && seen.insert(n))
                    || !spaces.is_some_and(|ids| ids.contains(id))
                    || entry["name"].as_str().is_none_or(|name| {
                        name.trim().is_empty()
                            || name.len() > fyrr_core::limits::mcp::MAX_ATTRIBUTE_FILTER_VALUE_BYTES
                    })
            }) {
                issues.push(Issue::error(
                    at("scope.space_names"),
                    "expected one name per selected space ID",
                ));
            }
        }
        if source.provider == "google-drive" {
            // Mirror GoogleDrive._connect and feed discovery.
            let admin = source.settings.get("admin_email").and_then(Value::as_str);
            if sync && admin.is_none_or(|email| email.trim().is_empty()) {
                issues.push(Issue::error(
                    at("settings.admin_email"),
                    "required with permissions = \"sync\": reading the directory needs domain-wide delegation",
                ));
            }
            if source
                .scope
                .get("owners")
                .and_then(Value::as_array)
                .is_some_and(|owners| {
                    owners
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|owner| owner.trim().is_empty())
                })
            {
                issues.push(Issue::error(
                    at("scope.owners"),
                    "owner addresses cannot be blank",
                ));
            }
            if sync && source.scope.get("shared_with_me") == Some(&Value::Bool(true)) {
                issues.push(Issue::error(
                    at("scope.shared_with_me"),
                    "works only with permissions = \"fixed\"",
                ));
            }
        }
        let info = discovery
            .find(&source.provider)
            .and_then(|provider| provider.info.as_ref());
        if sync && info.is_some_and(|info| !info.sync_kinds.contains(&SyncKind::Permissions)) {
            issues.push(Issue::warning(
                at("permissions"),
                "its connector reads no permissions: if the source was \"fixed\" before, its last published readers keep reading it until it is purged",
            ));
        }
        if sync
            && source.intervals.members.is_none()
            && config.identity.directory.provider != DirectoryProvider::None
            && info.is_some_and(|info| info.sync_kinds.contains(&SyncKind::Members))
        {
            issues.push(Issue::warning(
                at("intervals.members"),
                "not set: people who are linked through the directory find nothing in this source",
            ));
        }
        if sync && source.provider == "zendesk" && source.scope.contains_key("tickets") {
            issues.push(Issue::error(
                at("scope.tickets"),
                "requires permissions = \"fixed\"",
            ));
            continue;
        }
        // The connectors that read as an anonymous visitor (`_delegated.py`).
        let public = match source.provider.as_str() {
            "web" | "rss" | "mediawiki" | "discourse" => true,
            "zendesk" => source.scope.get("ticket_ids").is_none(),
            _ => false,
        };
        if sync && public && config.identity.oidc.is_some() {
            issues.push(Issue::warning(
                at("permissions"),
                format!(
                    "people who sign in cannot share its only account, \"usr:public:{}\", which a directory links to one person: use \"fixed\" for them",
                    source.id
                ),
            ));
        }
    }
    issues
}

/// The issues of one source (`index` locates it in the file).
pub(crate) fn check_source(
    index: usize,
    source: &SourceConfig,
    discovery: &Discovery,
) -> Vec<Issue> {
    let at = |field: &str| format!("sources[{index}].{field}");
    let Some(provider) = discovery.find(&source.provider) else {
        return vec![Issue::error(
            at("type"),
            "no installed connector provider has this name; `fyrr writer providers` lists them",
        )];
    };
    let schemas = match &provider.status {
        Ok(schemas) => schemas,
        Err(reason) => {
            return vec![Issue::error(
                at("type"),
                format!("its connector provider is refused: {reason}"),
            )];
        }
    };
    let info = provider
        .info
        .as_ref()
        .unwrap_or_else(|| unreachable!("an accepted provider has metadata"));
    let mut issues = Vec::new();
    if !info.connection_types.contains(&source.permissions) {
        issues.push(Issue::error(
            at("permissions"),
            format!(
                "the provider supports only these connection types: {}",
                join(
                    info.connection_types
                        .iter()
                        .map(|mode| permissions_str(*mode))
                )
            ),
        ));
    }
    for (part, value, validator, schema) in [
        (
            "settings",
            &source.settings,
            &schemas.settings,
            &info.config_schema.settings,
        ),
        (
            "scope",
            &source.scope,
            &schemas.scope,
            &info.config_schema.scope,
        ),
    ] {
        let instance = Value::Object(value.clone());
        for error in validator.iter_errors(&instance) {
            let mut path = at(part);
            for segment in error.instance_path().segments() {
                match segment {
                    LocationSegment::Property(key) => {
                        path.push('.');
                        path.push_str(&key);
                    }
                    LocationSegment::Index(position) => {
                        let _ = write!(path, "[{position}]");
                    }
                }
            }
            issues.push(Issue::error(path, schema_message(error.kind())));
        }
        let root = Value::Object(schema.clone());
        let mut secrets = Vec::new();
        if secret_values(&root, &root, &instance, &at(part), 0, &mut secrets).is_err() {
            issues.push(Issue::error(
                at(part),
                "provider secret schema traversal is unsupported",
            ));
        }
        for (path, found) in secrets {
            if !is_env_reference(found) && !found.is_null() {
                issues.push(Issue::error(
                    path,
                    "a secret field holds { env = \"VAR_NAME\" }, never the secret itself",
                ));
            }
        }
    }
    issues
}

/// See [`crate::config_show_redactions`].
pub(crate) fn show_redactions(
    config: &Config,
    discovery: Option<&Discovery>,
) -> Vec<(String, &'static str)> {
    let mut rules = Vec::new();
    for (index, source) in config.sources.iter().enumerate() {
        let accepted = discovery
            .and_then(|discovery| discovery.find(&source.provider))
            .filter(|provider| provider.is_compatible())
            .and_then(|provider| provider.info.as_ref());
        match accepted {
            Some(info) => {
                for (part, schema) in [
                    ("settings", &info.config_schema.settings),
                    ("scope", &info.config_schema.scope),
                ] {
                    let root = Value::Object(schema.clone());
                    let value = Value::Object(if part == "settings" {
                        source.settings.clone()
                    } else {
                        source.scope.clone()
                    });
                    let prefix = format!("sources[{index}].{part}");
                    let mut secrets = Vec::new();
                    if secret_values(&root, &root, &value, &prefix, 0, &mut secrets).is_err() {
                        rules.push((prefix, "<redacted: unsupported provider schema>"));
                    } else {
                        rules.extend(
                            secrets
                                .into_iter()
                                .map(|(path, _)| (path, "<redacted: secret field>")),
                        );
                    }
                }
            }
            None => {
                for part in ["settings", "scope"] {
                    rules.push((
                        format!("sources[{index}].{part}"),
                        "<redacted: no provider schema>",
                    ));
                }
            }
        }
    }
    rules
}

/// A value-free description of a schema violation.
fn schema_message(kind: &jsonschema::error::ValidationErrorKind) -> String {
    use jsonschema::error::ValidationErrorKind as Kind;
    match kind {
        Kind::AdditionalProperties { unexpected } => {
            format!(
                "unknown field(s) for this provider: {}",
                unexpected.join(", ")
            )
        }
        // The property name comes from the provider's own schema, which may
        // carry anything: it is shown only when it is a plain identifier.
        Kind::Required { property } => match property.as_str() {
            Some(name)
                if name.len() <= 64
                    && !name.is_empty()
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')) =>
            {
                format!("missing field `{name}` required by the provider")
            }
            _ => "a field the provider requires is missing".to_owned(),
        },
        other => format!(
            "does not match the provider's config schema ({})",
            other.keyword()
        ),
    }
}

const MAX_SECRET_VISITS: usize = 4096;
const MAX_VISITS_PER_NODE: usize = 16;

/// Traverse schema and actual values together, retaining array indices.
/// Unsupported schema applicators fail closed instead of missing a secret.
fn secret_values<'a>(
    root: &Value,
    schema: &Value,
    value: &'a Value,
    path: &str,
    depth: usize,
    out: &mut Vec<(String, &'a Value)>,
) -> Result<(), ()> {
    let mut remaining = MAX_SECRET_VISITS
        .saturating_add(json_node_count(value).saturating_mul(MAX_VISITS_PER_NODE));
    secret_values_in(root, schema, value, path, depth, &mut remaining, out)
}

fn secret_values_in<'a>(
    root: &Value,
    schema: &Value,
    value: &'a Value,
    path: &str,
    depth: usize,
    remaining: &mut usize,
    out: &mut Vec<(String, &'a Value)>,
) -> Result<(), ()> {
    if depth > 64 {
        return Err(());
    }
    let Some(next) = remaining.checked_sub(1) else {
        return Err(());
    };
    *remaining = next;
    // Schemas with no secret annotations need no secret traversal.
    if depth == 0 && !contains_secret(schema) {
        return Ok(());
    }
    // Any nested `$id` changes JSON Schema `$ref` base resolution relative to
    // `root.pointer`, including when a `$ref` jumps through an ancestor carrying `$id`.
    if depth == 0 && has_nested_id(root, true) {
        return Err(());
    }
    let Some(schema) = schema.as_object() else {
        return if schema.is_boolean() { Ok(()) } else { Err(()) };
    };
    if schema.get(SECRET_MARK) == Some(&Value::Bool(true)) {
        out.push((path.to_owned(), value));
        return Ok(());
    }
    if let Some(reference) = schema.get("$ref") {
        // `Value::pointer` does not percent-decode URI fragment escapes.
        let pointer = reference
            .as_str()
            .and_then(|r| r.strip_prefix('#'))
            .filter(|p| !p.contains('%'))
            .ok_or(())?;
        let target = root.pointer(pointer).ok_or(())?;
        secret_values_in(root, target, value, path, depth + 1, remaining, out)?;
    }
    for keyword in [
        "allOf",
        "oneOf",
        "not",
        "if",
        "then",
        "else",
        "dependentSchemas",
        "patternProperties",
        "prefixItems",
        "contains",
        "$dynamicRef",
        "$anchor",
        "$dynamicAnchor",
    ] {
        if schema.contains_key(keyword) {
            return Err(());
        }
    }
    for keyword in [
        "additionalProperties",
        "unevaluatedProperties",
        "unevaluatedItems",
    ] {
        if schema.get(keyword).is_some_and(Value::is_object) {
            return Err(());
        }
    }
    if let Some(any_of) = schema.get("anyOf") {
        let branch = nullable_any_of(any_of).ok_or(())?;
        secret_values_in(root, branch, value, path, depth + 1, remaining, out)?;
    }
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        for (key, child) in properties {
            if let Some(value) = value.get(key) {
                secret_values_in(
                    root,
                    child,
                    value,
                    &format!("{path}.{key}"),
                    depth + 1,
                    remaining,
                    out,
                )?;
            }
        }
    }
    if let Some(items) = schema.get("items")
        && let Some(values) = value.as_array()
    {
        for (index, value) in values.iter().enumerate() {
            secret_values_in(
                root,
                items,
                value,
                &format!("{path}[{index}]"),
                depth + 1,
                remaining,
                out,
            )?;
        }
    }
    Ok(())
}

fn has_nested_id(schema: &Value, is_root: bool) -> bool {
    match schema {
        Value::Object(object) => {
            (!is_root && object.contains_key("$id"))
                || object.values().any(|value| has_nested_id(value, false))
        }
        Value::Array(values) => values.iter().any(|value| has_nested_id(value, false)),
        _ => false,
    }
}

fn json_node_count(value: &Value) -> usize {
    match value {
        Value::Object(object) => object
            .values()
            .fold(1usize, |acc, v| acc.saturating_add(json_node_count(v))),
        Value::Array(values) => values
            .iter()
            .fold(1usize, |acc, v| acc.saturating_add(json_node_count(v))),
        _ => 1,
    }
}

/// Unwraps a nullable `anyOf` (`[T, {"type": "null"}]` in either order) to `T`.
/// Any other `anyOf` fails closed so traversal never skips a branch.
fn nullable_any_of(any_of: &Value) -> Option<&Value> {
    let [first, second] = any_of.as_array()?.as_slice() else {
        return None;
    };
    match (is_null_schema(first), is_null_schema(second)) {
        (true, false) => Some(second),
        (false, true) => Some(first),
        _ => None,
    }
}

fn is_null_schema(schema: &Value) -> bool {
    schema.as_object().is_some_and(|object| {
        object.len() == 1 && object.get("type").and_then(Value::as_str) == Some("null")
    })
}

fn contains_secret(schema: &Value) -> bool {
    match schema {
        Value::Object(object) => {
            object.get(SECRET_MARK) == Some(&Value::Bool(true))
                || object.values().any(contains_secret)
        }
        Value::Array(values) => values.iter().any(contains_secret),
        _ => false,
    }
}

fn is_env_reference(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(fyrr_core::config::is_secret_ref_object)
}

/// The configuration schema with the installed, compatible providers joined
/// in: a source's `type` must name one of them, and its `settings`
/// and `scope` follow that provider's schemas. Each provider schema is
/// embedded as its own resource (`$id`), so its internal references resolve.
pub(crate) fn extend_config_schema(schema: &mut Value, discovery: &Discovery) {
    let mut names = Vec::new();
    let mut rules = Vec::new();
    let mut definitions = Map::new();
    for provider in discovery.providers.iter().filter(|p| p.is_compatible()) {
        let Some(info) = &provider.info else { continue };
        names.push(Value::from(info.name.clone()));
        let mut then = Map::new();
        for (part, part_schema) in [
            ("settings", &info.config_schema.settings),
            ("scope", &info.config_schema.scope),
        ] {
            let id = format!("urn:fyrr:provider:{}:{part}", info.name);
            let mut embedded = part_schema.clone();
            embedded.insert("$id".into(), Value::from(id.clone()));
            definitions.insert(
                format!("provider-{}-{part}", info.name),
                Value::Object(embedded),
            );
            then.insert(part.into(), serde_json::json!({ "$ref": id }));
        }
        rules.push(serde_json::json!({
            "if": { "properties": { "type": { "const": info.name } }, "required": ["type"] },
            "then": { "properties": then }
        }));
    }
    let Some(root) = schema.as_object_mut() else {
        return;
    };
    let defs = root
        .entry("$defs")
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(defs) = defs.as_object_mut() else {
        return;
    };
    let Some(source) = defs.get_mut("SourceConfig").and_then(Value::as_object_mut) else {
        return;
    };
    if let Some(kind) = source
        .get_mut("properties")
        .and_then(|properties| properties.get_mut("type"))
        .and_then(Value::as_object_mut)
    {
        kind.insert("enum".into(), Value::Array(names));
        kind.insert(
            "description".into(),
            Value::from("Connector provider name: one of the installed, compatible providers."),
        );
    }
    source.insert("allOf".into(), Value::Array(rules));
    defs.extend(definitions);
}

/// The sync kinds a source runs by default: what the provider implements,
/// without permission and member reads on a fixed connection, whose readers
/// come from the configuration.
pub(crate) fn default_kinds(info: &ProviderInfo, source: &SourceConfig) -> Vec<SyncKind> {
    info.sync_kinds
        .iter()
        .copied()
        .filter(|kind| {
            (source.permissions == PermissionsMode::Sync
                || !matches!(kind, SyncKind::Permissions | SyncKind::Members))
                && (*kind != SyncKind::Members || source.intervals.members.is_some())
        })
        .collect()
}

pub(crate) fn select_kinds(
    defaults: Vec<fyrr_core::connector::SyncKind>,
    requested: &[fyrr_core::connector::SyncKind],
) -> (
    Vec<fyrr_core::connector::SyncKind>,
    Vec<fyrr_core::connector::SyncKind>,
) {
    if requested.is_empty() {
        (defaults, Vec::new())
    } else {
        requested
            .iter()
            .copied()
            .partition(|kind| defaults.contains(kind))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SENTINEL: &str = "SENTINEL-prov-5a0d";

    fn info(name: &str, min_sdk: &str) -> Value {
        let mut info: Value = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/connector-provider/provider.json"
        ))
        .expect("fixture");
        info["name"] = json!(name);
        info["min_sdk_version"] = json!(min_sdk);
        info
    }

    fn discovery(sdk: &str, entries: Vec<Value>) -> Discovery {
        let raw = json!({ "sdk_version": sdk, "providers": entries });
        parse_discovery(raw.to_string().as_bytes()).expect("discovery")
    }

    fn entry(name: &str, info: Value) -> Value {
        json!({ "entry_point": name, "distribution": "fyrr-provider-test", "version": "0.1.0", "info": info })
    }

    fn status(discovery: &Discovery, index: usize) -> String {
        match &discovery.providers[index].status {
            Ok(_) => "ok".to_owned(),
            Err(reason) => reason.clone(),
        }
    }

    #[test]
    fn versions_the_python_side_reports_are_shown_only_when_built_from_verified_parts() {
        for good in [
            "0.1.2",
            "1.0.0rc1",
            "1.0.post1.dev2",
            "1.2.3.4",
            "1.0a2",
            "2024.11",
            "9",
            "123456.0",
        ] {
            assert_eq!(version_text(good), good);
        }
        for bad in [
            "",
            "0.1 2",
            "0.1.2\nSENTINEL",
            "<script>",
            "SENTINEL",
            "1.0.SENTINEL",
            "1.0rcSENTINEL",
            "1.0final",
            "1.0.dev",
            "v1.0",
            "1.2.3.4.5",
            "1234567",
            "1..2",
            "2!1.0",
            "1.0+local.7",
            "1.0.post1.post2.post3.post4",
            "1_0",
            "é1",
            &"1".repeat(65),
        ] {
            assert_eq!(version_text(bad), INVALID_VALUE, "{bad:?}");
        }
        let mut entries = vec![entry("markdown-dir", info("markdown-dir", "0.1.0"))];
        entries[0]["version"] = json!(format!("1.0 {SENTINEL}"));
        let found = discovery("0.1.2", entries);
        assert_eq!(found.providers[0].version.as_deref(), Some(INVALID_VALUE));
        let table = found.render();
        assert!(!table.contains(SENTINEL), "{table}");
        let raw = json!({"sdk_version": format!("0.1.2 {SENTINEL}"), "providers": []});
        let found = parse_discovery(raw.to_string().as_bytes()).expect("discovery");
        assert_eq!(found.sdk_version, INVALID_VALUE);
        assert!(!found.render().contains(SENTINEL));
    }

    #[test]
    fn compatible_providers_are_accepted_and_others_refused() {
        let mut no_content = info("no-content", "0.1.0");
        no_content["sync_kinds"] = json!(["reconcile"]);
        let mut bad_schema = info("bad-schema", "0.1.0");
        bad_schema["config_schema"]["settings"] =
            json!({ "type": "object", "properties": { "x": { "type": 17 } } });
        let found = discovery(
            "0.1.2",
            vec![
                entry("markdown-dir", info("markdown-dir", "0.1.0")),
                entry("future", info("future", "0.2.0")),
                entry("stable", info("stable", "1.0.0")),
                entry("newer", info("newer", "0.1.3")),
                entry("renamed", info("other-name", "0.1.0")),
                entry("no-content", no_content),
                entry("bad-schema", bad_schema),
                json!({ "entry_point": "crashes", "distribution": "d", "version": "1", "error": { "type": "builtins.ValueError", "frames": ["p.py:3 in info"] } }),
                entry(&format!("Bad {SENTINEL}"), info("x", "0.1.0")),
            ],
        );
        let expected = [
            "ok",
            "requires SDK series 0.2 (min_sdk_version 0.2.0); this fyrr build loads SDK series 0.1",
            "requires SDK series 1 (min_sdk_version 1.0.0)",
            "requires fyrr-connectors >= 0.1.3; the installed SDK is 0.1.2",
            "the metadata name differs",
            "sync_kinds must include content",
            "config_schema.settings is not a valid",
            "its metadata callable failed",
            "the entry point name does not match",
        ];
        for (index, wanted) in expected.iter().enumerate() {
            assert!(
                status(&found, index).contains(wanted),
                "{index}: {}",
                status(&found, index)
            );
        }
        let table = found.render();
        assert!(!table.contains(SENTINEL), "{table}");
        assert!(table.contains("9 provider(s), 8 refused"), "{table}");
        assert!(table.contains("<invalid name>"), "{table}");
    }

    #[test]
    fn duplicates_and_other_installed_sdk_series_are_refused() {
        let found = discovery(
            "0.1.0",
            vec![
                entry("dup", info("dup", "0.1.0")),
                entry("dup", info("dup", "0.1.0")),
            ],
        );
        assert!(status(&found, 0).contains("more than one"));
        let found = discovery(
            "1.0.0",
            vec![entry("markdown-dir", info("markdown-dir", "0.1.0"))],
        );
        assert!(
            status(&found, 0).contains(
                "fyrr-connectors 1.0.0 is SDK series 1; this fyrr build loads SDK series 0.1"
            ),
            "{}",
            status(&found, 0)
        );
    }

    fn source(settings: Value, scope: Value, permissions: &str) -> Config {
        let text = format!(
            "[namespace]\nname = \"acme\"\n[storage]\nuri = \"s3://bucket/acme\"\n[embedding]\nendpoint = \"https://e.example/v1\"\n[[sources]]\nid = \"docs\"\ntype = \"markdown-dir\"\npermissions = \"{permissions}\"\nreaders = [\"grp:eng\"]\n"
        );
        let mut config = fyrr_core::config::parse(&text).expect("config").config;
        config.sources[0].settings = settings.as_object().expect("object").clone();
        config.sources[0].scope = scope.as_object().expect("object").clone();
        config
    }

    #[test]
    fn sources_are_checked_against_their_provider_without_values() {
        let found = discovery(
            "0.1.0",
            vec![entry("markdown-dir", info("markdown-dir", "0.1.0"))],
        );
        let valid = source(
            json!({ "webhook_token": { "env": "HOOK" } }),
            json!({ "root": "/docs" }),
            "fixed",
        );
        assert_eq!(check_sources(&valid, &found), Vec::new());
        let invalid = source(
            json!({ "webhook_token": SENTINEL, "max_file_bytes": SENTINEL, "extra": SENTINEL }),
            json!({}),
            "sync",
        );
        let issues: Vec<String> = check_sources(&invalid, &found)
            .iter()
            .map(ToString::to_string)
            .collect();
        let all = issues.join("\n");
        assert!(!all.contains(SENTINEL), "{all}");
        for wanted in [
            "sources[0].permissions: the provider supports only these connection types: fixed",
            "sources[0].settings.webhook_token: a secret field holds",
            "sources[0].settings.max_file_bytes: does not match the provider's config schema (type)",
            "sources[0].settings: unknown field(s) for this provider: extra",
            "sources[0].scope: missing field `root` required by the provider",
        ] {
            assert!(all.contains(wanted), "{wanted} missing from:\n{all}");
        }
        let app = json!({"app": {"client_secret": {"env": "KEY"}}});
        let token = json!({"access_token": {"env": "TOKEN"}});
        let group = json!({"group_id": "id", "since_days": 90});
        let single = json!({
            "owner_id": "id", "calendar_id": "cal",
            "start_date": "2026-03-01", "end_date": "2026-04-01"
        });
        let check_calendar = |auth: &Value, scope: &Value, mode, valid| {
            let mut config = source(auth.clone(), scope.clone(), mode);
            config.sources[0].provider = "outlook-calendar".into();
            let issues = check_use(&config, &found);
            let error = issues
                .iter()
                .any(|i| i.severity == fyrr_core::config::Severity::Error);
            assert_eq!(!error, valid, "{scope} {mode} {issues:?}");
        };
        check_calendar(&app, &group, "sync", true);
        check_calendar(&app, &group, "fixed", false);
        check_calendar(&token, &group, "sync", false);
        check_calendar(&app, &single, "fixed", true);
        check_calendar(&token, &single, "sync", true);
        check_calendar(&app, &single, "sync", false);
        for key in ["owner_id", "calendar_id", "start_date", "end_date"] {
            let mut mixed = group.clone();
            mixed[key] = single[key].clone();
            check_calendar(&app, &mixed, "sync", false);
            let mut incomplete = single.clone();
            incomplete.as_object_mut().unwrap().remove(key);
            check_calendar(&token, &incomplete, "sync", false);
        }
        for end in ["2026-03-01", "2026-03-32", "2027-03-03"] {
            let mut invalid = single.clone();
            invalid["end_date"] = json!(end);
            check_calendar(&token, &invalid, "sync", false);
        }
        let mut window = single;
        window["since_days"] = json!(7);
        check_calendar(&token, &window, "sync", false);

        let mut unknown = valid.clone();
        unknown.sources[0].provider = "jira".into();
        assert!(
            check_sources(&unknown, &found)[0]
                .message
                .contains("no installed connector provider")
        );

        let drive_group = json!({"group_id": "id"});
        for (settings, scope, mode, accepted) in [
            (&app, &drive_group, "sync", true),
            (&app, &drive_group, "fixed", false),
            (&token, &drive_group, "sync", false),
            (
                &app,
                &json!({"drive_id": "drive", "folder_id": "dir"}),
                "sync",
                false,
            ),
        ] {
            let mut config = source(settings.clone(), scope.clone(), mode);
            config.sources[0].provider = "onedrive".into();
            let issues = check_use(&config, &found);
            let error = issues
                .iter()
                .any(|i| i.severity == fyrr_core::config::Severity::Error);
            assert_eq!(!error, accepted, "{scope} {mode} {issues:?}");
        }

        let key = json!({"service_account": {"env": "KEY"}});
        let google_single = json!({"calendar_id": "team@example.org"});
        let google_group = json!({"group": "team@example.org", "admin": "admin@example.org"});
        let mut profiles = key.clone();
        profiles["profiles"] = json!([{"user_id": "reader", "access_token": {"env": "TOKEN"}}]);
        let mut both = google_group.clone();
        both["calendar_id"] = google_single["calendar_id"].clone();
        let mut google_window = google_single.clone();
        google_window["since_days"] = json!(7);
        let mut admin = google_single.clone();
        admin["admin"] = google_group["admin"].clone();
        for (settings, scope, mode, accepted) in [
            (&token, &google_single, "fixed", true),
            (&key, &google_group, "sync", true),
            (&key, &json!({}), "sync", false),
            (&key, &google_group, "fixed", false),
            (&key, &json!({"group": "team@example.org"}), "sync", false),
            (&key, &both, "sync", false),
            (&token, &google_group, "sync", false),
            (&profiles, &google_group, "sync", false),
            (&key, &google_window, "sync", false),
            (&key, &admin, "sync", false),
        ] {
            let mut config = source(settings.clone(), scope.clone(), mode);
            config.sources[0].provider = "google-calendar".into();
            let issues = check_use(&config, &found);
            let error = issues
                .iter()
                .any(|i| i.severity == fyrr_core::config::Severity::Error);
            assert_eq!(!error, accepted, "{scope} {mode} {issues:?}");
        }
    }

    #[test]
    fn the_effective_schema_joins_provider_schemas() {
        let found = discovery(
            "0.1.0",
            vec![
                entry("markdown-dir", info("markdown-dir", "0.1.0")),
                entry("future", info("future", "0.2.0")),
            ],
        );
        let mut schema = fyrr_core::schemas::config_schema();
        extend_config_schema(&mut schema, &found);
        let validator = jsonschema::draft202012::new(&schema).expect("valid schema");
        let config = |settings: Value| {
            let mut value =
                serde_json::to_value(source(settings, json!({ "root": "/d" }), "fixed"))
                    .expect("json");
            value["sources"][0]["type"] = json!("markdown-dir");
            value
        };
        assert!(validator.is_valid(&config(json!({ "webhook_token": { "env": "HOOK" } }))));
        assert!(!validator.is_valid(&config(json!({ "webhook_token": "literal" }))));
        let mut future = config(json!({}));
        future["sources"][0]["type"] = json!("future");
        assert!(
            !validator.is_valid(&future),
            "a refused provider is not a valid type"
        );
    }
    /// The cases shared with the connector SDK's testkit (`test_sdk_contracts.py`): each states
    /// what this walk answers for its value, and what the testkit's schema-only walk answers.
    #[test]
    fn secret_traversal_answers_the_cases_shared_with_the_testkit() {
        let cases: Value = serde_json::from_str(include_str!("secret_schema_cases.json")).unwrap();
        for case in cases["cases"].as_array().unwrap() {
            let (name, schema) = (&case["name"], &case["schema"]);
            let mut found = Vec::new();
            let walked = secret_values(schema, schema, &case["value"], "settings", 0, &mut found);
            match case["writer"].as_str().unwrap() {
                "accept" => {
                    assert!(walked.is_ok(), "{name}");
                    assert_eq!(Some(found.len() as u64), case["found"].as_u64(), "{name}");
                }
                _ => assert!(walked.is_err(), "{name}"),
            }
        }
    }

    #[test]
    fn secret_traversal_resolves_array_references_and_fails_closed() {
        let root = json!({"type": "object", "$defs": {"account": {"type": "object", "properties": {"access": {"x-fyrr-secret": true}}}},
            "properties": {"accounts": {"type": "array", "items": {"$ref": "#/$defs/account"}}}});
        let value =
            json!({"accounts": [{"access": "PRIVATE-access"}, {"access": {"env": "ACCESS"}}]});
        let mut found = Vec::new();
        secret_values(&root, &root, &value, "settings", 0, &mut found).unwrap();
        assert_eq!(
            found.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>(),
            ["settings.accounts[0].access", "settings.accounts[1].access"]
        );
        assert!(!is_env_reference(found[0].1));
        assert!(is_env_reference(found[1].1));
        let nested_and_coexisting = json!({
            "type": "object",
            "properties": {
                "nested": {
                    "anyOf": [
                        {"type": "null"},
                        {"anyOf": [{"type": "string"}, {"type": "null"}]}
                    ],
                    "properties": {"extra": {"x-fyrr-secret": true}}
                }
            }
        });
        let nested_value = json!({"nested": {"extra": "PRIVATE-extra"}});
        let mut found = Vec::new();
        secret_values(
            &nested_and_coexisting,
            &nested_and_coexisting,
            &nested_value,
            "settings",
            0,
            &mut found,
        )
        .unwrap();
        assert_eq!(
            found.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>(),
            ["settings.nested.extra"]
        );

        let mut deep = json!({"x-fyrr-secret": true});
        for _ in 0..65 {
            deep = json!({"anyOf": [deep, {"type": "null"}]});
        }
        assert!(
            secret_values(&deep, &deep, &json!("x"), "settings", 0, &mut Vec::new()).is_err(),
            "deeply nested nullable anyOf must respect the depth bound"
        );

        for (label, bad_prop) in [
            ("single-branch anyOf", json!({"anyOf": [root]})),
            (
                "non-nullable anyOf",
                json!({"anyOf": [{"type": "string"}, {"type": "integer"}]}),
            ),
            (
                "three-branch anyOf",
                json!({"anyOf": [{"type": "string"}, {"type": "integer"}, {"type": "null"}]}),
            ),
            (
                "both-null anyOf",
                json!({"anyOf": [{"type": "null"}, {"type": "null"}]}),
            ),
            ("non-array anyOf", json!({"anyOf": {"type": "null"}})),
            (
                "null branch with secret mark",
                json!({"anyOf": [{"type": "string"}, {"type": "null", "x-fyrr-secret": true}]}),
            ),
            (
                "null branch with ref",
                json!({"anyOf": [{"type": "string"}, {"type": "null", "$ref": "#/$defs/account"}]}),
            ),
            (
                "null branch with properties",
                json!({"anyOf": [{"type": "string"}, {"type": "null", "properties": {}}]}),
            ),
            (
                "oneOf",
                json!({"oneOf": [{"type": "string"}, {"type": "null"}]}),
            ),
            ("allOf", json!({"allOf": [{"type": "string"}]})),
        ] {
            let schema = json!({
                "type": "object",
                "$defs": {"account": {"type": "object", "properties": {"access": {"x-fyrr-secret": true}}}},
                "properties": {"field": bad_prop}
            });
            assert!(
                secret_values(
                    &schema,
                    &schema,
                    &json!({"field": "x"}),
                    "settings",
                    0,
                    &mut Vec::new()
                )
                .is_err(),
                "{label} must fail closed"
            );
        }
    }

    #[test]
    fn nullable_any_of_schemas_validate_and_redact_secrets() {
        let secret_ref = json!({
            "type": "object",
            "properties": {"env": {"type": "string", "pattern": "^[A-Z_][A-Z0-9_]*$"}},
            "required": ["env"],
            "additionalProperties": false
        });
        let mut inner_secret = secret_ref.clone();
        inner_secret["x-fyrr-secret"] = json!(true);

        let mut provider = info("markdown-dir", "0.1.0");
        provider["config_schema"]["settings"]["$defs"] = json!({
            "Auth": {
                "type": "object",
                "properties": {"token": inner_secret},
                "required": ["token"],
                "additionalProperties": false
            }
        });
        let props = provider["config_schema"]["settings"]["properties"]
            .as_object_mut()
            .expect("properties");
        props.insert(
            "label".into(),
            json!({"anyOf": [{"type": "string"}, {"type": "null"}]}),
        );
        props.insert(
            "retries".into(),
            json!({"anyOf": [{"type": "null"}, {"type": "integer"}]}),
        );
        props.insert(
            "auth".into(),
            json!({"anyOf": [{"$ref": "#/$defs/Auth"}, {"type": "null"}]}),
        );
        props.insert(
            "inner_secret".into(),
            json!({"anyOf": [{"type": "null"}, inner_secret]}),
        );
        props.insert(
            "outer_secret".into(),
            json!({"x-fyrr-secret": true, "anyOf": [secret_ref, {"type": "null"}]}),
        );
        let found = discovery("0.1.0", vec![entry("markdown-dir", provider)]);

        let opt_fields = source(
            json!({
                "webhook_token": {"env": "HOOK"},
                "label": "prod",
                "retries": 3
            }),
            json!({"root": "/docs"}),
            "fixed",
        );
        assert_eq!(check_sources(&opt_fields, &found), Vec::new());
        assert_eq!(
            show_redactions(&opt_fields, Some(&found)),
            vec![(
                "sources[0].settings.webhook_token".to_owned(),
                "<redacted: secret field>"
            )]
        );

        let nulls = source(
            json!({
                "webhook_token": {"env": "HOOK"},
                "label": null,
                "auth": null,
                "inner_secret": null,
                "outer_secret": null
            }),
            json!({"root": "/docs"}),
            "fixed",
        );
        assert_eq!(check_sources(&nulls, &found), Vec::new());
        let null_redactions = show_redactions(&nulls, Some(&found));
        assert!(
            !null_redactions
                .iter()
                .any(|(_, msg)| *msg == "<redacted: unsupported provider schema>"),
            "{null_redactions:?}"
        );
        assert!(
            !null_redactions
                .iter()
                .any(|(path, _)| path.ends_with(".auth") || path.ends_with(".label")),
            "{null_redactions:?}"
        );
        for path in [
            "sources[0].settings.inner_secret",
            "sources[0].settings.outer_secret",
        ] {
            assert!(
                null_redactions.contains(&(path.to_owned(), "<redacted: secret field>")),
                "{path} missing from {null_redactions:?}"
            );
        }

        let env_secrets = source(
            json!({
                "webhook_token": {"env": "HOOK"},
                "auth": {"token": {"env": "AUTH_TOK"}},
                "inner_secret": {"env": "INNER_TOK"},
                "outer_secret": {"env": "OUTER_TOK"}
            }),
            json!({"root": "/docs"}),
            "fixed",
        );
        assert_eq!(check_sources(&env_secrets, &found), Vec::new());

        let plaintext = source(
            json!({
                "webhook_token": {"env": "HOOK"},
                "auth": {"token": SENTINEL},
                "inner_secret": SENTINEL,
                "outer_secret": SENTINEL
            }),
            json!({"root": "/docs"}),
            "fixed",
        );
        let issues: Vec<String> = check_sources(&plaintext, &found)
            .iter()
            .map(ToString::to_string)
            .collect();
        let all = issues.join("\n");
        assert!(!all.contains(SENTINEL), "{all}");
        for path in [
            "sources[0].settings.auth.token",
            "sources[0].settings.inner_secret",
            "sources[0].settings.outer_secret",
        ] {
            assert!(
                all.contains(&format!("{path}: a secret field holds")),
                "{path} missing from:\n{all}"
            );
        }
        let redactions = show_redactions(&plaintext, Some(&found));
        for path in [
            "sources[0].settings.webhook_token",
            "sources[0].settings.auth.token",
            "sources[0].settings.inner_secret",
            "sources[0].settings.outer_secret",
        ] {
            assert!(
                redactions.contains(&(path.to_owned(), "<redacted: secret field>")),
                "{path} missing from {redactions:?}"
            );
        }

        // An unused $defs secret still triggers traversal, which must accept nullable anyOf.
        let mut unused_def = info("markdown-dir", "0.1.0");
        unused_def["config_schema"]["settings"] = json!({
            "type": "object",
            "$defs": {"Unused": {"type": "object", "properties": {"s": {"x-fyrr-secret": true}}}},
            "properties": {"label": {"anyOf": [{"type": "string"}, {"type": "null"}]}},
            "additionalProperties": false
        });
        let unused_found = discovery("0.1.0", vec![entry("markdown-dir", unused_def)]);
        let unused_cfg = source(json!({"label": "prod"}), json!({"root": "/docs"}), "fixed");
        assert_eq!(check_sources(&unused_cfg, &unused_found), Vec::new());
        assert_eq!(
            show_redactions(&unused_cfg, Some(&unused_found)),
            Vec::new()
        );

        // Non-nullable anyOf still fails closed in both validation and redaction.
        let mut union_provider = info("markdown-dir", "0.1.0");
        union_provider["config_schema"]["settings"]["properties"]["mixed"] =
            json!({"anyOf": [{"type": "string"}, {"type": "integer"}]});
        let union_found = discovery("0.1.0", vec![entry("markdown-dir", union_provider)]);
        let union_cfg = source(
            json!({"webhook_token": {"env": "HOOK"}, "mixed": "x"}),
            json!({"root": "/docs"}),
            "fixed",
        );
        let union_issues = check_sources(&union_cfg, &union_found);
        assert!(
            union_issues
                .iter()
                .any(|issue| issue.message.contains("traversal is unsupported")),
            "{union_issues:?}"
        );
        assert_eq!(
            show_redactions(&union_cfg, Some(&union_found)),
            vec![(
                "sources[0].settings".to_owned(),
                "<redacted: unsupported provider schema>"
            )]
        );

        // Nested `$id` inside a nullable branch, percent-encoded `$ref` fragments,
        // and exponential `$ref` + nullable `anyOf` DAGs must fail closed.
        let nested_id = json!({
            "type": "object",
            "$defs": {"Token": {"type": "string"}},
            "properties": {
                "tok": {
                    "anyOf": [
                        {
                            "$id": "https://example.test/sub.json",
                            "$defs": {"Token": {"type": "string", "x-fyrr-secret": true}},
                            "$ref": "#/$defs/Token"
                        },
                        {"type": "null"}
                    ]
                }
            }
        });
        assert!(
            secret_values(
                &nested_id,
                &nested_id,
                &json!({"tok": "x"}),
                "settings",
                0,
                &mut Vec::new()
            )
            .is_err(),
            "nested $id must fail closed"
        );
        // A `$ref` pointer jumping through an ancestor carrying `$id` must also fail closed.
        let bypassed_id = json!({
            "type": "object",
            "$defs": {
                "Z": {"type": "string"},
                "Sub": {
                    "$id": "https://example.test/sub.json",
                    "$defs": {
                        "Z": {"type": "string", "x-fyrr-secret": true},
                        "Y": {"type": "object", "properties": {"tok": {"$ref": "#/$defs/Z"}}}
                    }
                }
            },
            "properties": {"a": {"$ref": "#/$defs/Sub/$defs/Y"}}
        });
        assert!(
            secret_values(
                &bypassed_id,
                &bypassed_id,
                &json!({"a": {"tok": "plaintext"}}),
                "settings",
                0,
                &mut Vec::new()
            )
            .is_err(),
            "$ref bypassing ancestor $id must fail closed"
        );
        // A root `$id` with finite recursion via `$ref: "#"` must still succeed and find secrets.
        let root_id_rec = json!({
            "$id": "https://example.test/root.json",
            "type": "object",
            "properties": {
                "tok": {"type": "string", "x-fyrr-secret": true},
                "child": {"anyOf": [{"$ref": "#"}, {"type": "null"}]}
            }
        });
        let rec_val = json!({"tok": "a", "child": {"tok": "b", "child": null}});
        let mut rec_found = Vec::new();
        secret_values(
            &root_id_rec,
            &root_id_rec,
            &rec_val,
            "settings",
            0,
            &mut rec_found,
        )
        .unwrap();
        assert_eq!(rec_found.len(), 2, "{rec_found:?}");
        // Large legitimate arrays (> MAX_SECRET_VISITS items) scale with instance size.
        let large_schema = json!({
            "type": "object",
            "$defs": {"Item": {"type": "string"}},
            "properties": {
                "tok": {"type": "string", "x-fyrr-secret": true},
                "paths": {"type": "array", "items": {"$ref": "#/$defs/Item"}}
            }
        });
        let large_val = json!({
            "tok": "secret",
            "paths": vec!["a"; 5000]
        });
        let mut large_found = Vec::new();
        secret_values(
            &large_schema,
            &large_schema,
            &large_val,
            "settings",
            0,
            &mut large_found,
        )
        .unwrap();
        assert_eq!(large_found.len(), 1, "{large_found:?}");
        let pct_ref = json!({
            "type": "object",
            "$defs": {"My Token": {"type": "string", "x-fyrr-secret": true}},
            "properties": {"tok": {"$ref": "#/$defs/My%20Token"}}
        });
        assert!(
            secret_values(
                &pct_ref,
                &pct_ref,
                &json!({"tok": "x"}),
                "settings",
                0,
                &mut Vec::new()
            )
            .is_err(),
            "percent-encoded $ref must fail closed"
        );
        let mut dag_defs = serde_json::Map::new();
        dag_defs.insert(
            "N13".into(),
            json!({"type": "string", "x-fyrr-secret": true}),
        );
        for i in (0..13).rev() {
            let next = format!("#/$defs/N{}", i + 1);
            dag_defs.insert(
                format!("N{i}"),
                json!({
                    "$ref": next,
                    "anyOf": [{"$ref": next}, {"type": "null"}]
                }),
            );
        }
        let dag = json!({
            "type": "object",
            "$defs": dag_defs,
            "properties": {"x": {"$ref": "#/$defs/N0"}}
        });
        assert!(
            secret_values(
                &dag,
                &dag,
                &json!({"x": "secret"}),
                "settings",
                0,
                &mut Vec::new()
            )
            .is_err(),
            "exponential $ref + anyOf DAG must hit MAX_SECRET_VISITS and fail closed"
        );
    }
}

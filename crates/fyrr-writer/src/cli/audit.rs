//! Join HTTP login hashes to the writer's current directory, without replaying queries.
use crate::{Result, WriterError};
use chrono::{DateTime, Utc};
use fyrr_core::config::{Config, DirectoryProvider};
use fyrr_core::mcp::DocumentKey;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, Clone, PartialEq, Eq, clap::Args)]
pub struct Audit {
    /// Reader audit files, in output order.
    #[arg(required = true)]
    files: Vec<PathBuf>,
    /// Canonical person or API key name.
    #[arg(
        long,
        required_unless_present = "document",
        conflicts_with = "document"
    )]
    person: Option<String>,
    /// Returned root ID.
    #[arg(long)]
    document: Option<String>,
    /// Limit a root ID to one source.
    #[arg(long, requires = "document", conflicts_with = "person")]
    source: Option<String>,
    /// Directory export with one canonical person per line.
    #[arg(long, requires = "document", conflicts_with = "person")]
    people: Option<PathBuf>,
    /// Include events at or after this RFC 3339 instant.
    #[arg(long)]
    since: Option<DateTime<Utc>>,
    /// Exclude events at or after this RFC 3339 instant.
    #[arg(long)]
    until: Option<DateTime<Utc>>,
}

#[derive(serde::Deserialize)]
struct Event {
    time: DateTime<Utc>,
    namespace: Option<String>,
    principal: Option<String>,
    documents: Vec<DocumentKey>,
}

impl Audit {
    async fn names(&self, config: &Config, export: &str) -> Result<HashMap<String, String>> {
        let mut names = HashMap::new();
        for (key, _, hash) in crate::membership::usable_api_keys(config)? {
            names.insert(hash, key.name.clone());
        }
        if config.identity.directory.provider == DirectoryProvider::None {
            return Ok(names);
        }
        let head = fyrr_storage::optional_head(config)
            .await?
            .ok_or(WriterError::NamespaceUnavailable)?;
        let identity = crate::io::identity(config, &head).await?;
        let hasher = fyrr_storage::Hasher::new(config);
        let mut people = HashMap::new();
        let mut add = |name: &str| -> Result<()> {
            let name = name.trim().to_lowercase();
            people.insert(hasher.principal("key", &name)?, name);
            Ok(())
        };
        if let Some(person) = &self.person {
            add(person)?;
        }
        for name in export.lines() {
            add(name)?;
        }
        if self.document.is_some() && config.identity.directory.provider == DirectoryProvider::Scim
        {
            let snapshot = crate::directory_pull::stored(config, &identity).await?;
            let state = crate::scim::ScimState::load(config, snapshot.as_ref())
                .await
                .map_err(|_| WriterError::DirectorySnapshotUnavailable)?;
            for user in state.users.values() {
                if let Ok(name) = crate::scim::email(user) {
                    add(&name)?;
                }
            }
        }
        for binding in &identity.subjects {
            if let Some(name) = people.get(&binding.principal) {
                names.insert(binding.subject.clone(), name.clone());
            }
        }
        Ok(names)
    }

    fn report(&self, config: &Config, names: &HashMap<String, String>) -> Result<(), String> {
        let person = self.person.as_ref().map(|p| p.trim().to_lowercase());
        if let Some(person) = &person
            && (person.is_empty() || !names.values().any(|name| name == person))
        {
            return Err(
                "person or API key not found in the current directory or configuration".into(),
            );
        }
        let mut out = std::io::stdout().lock();
        for path in &self.files {
            let file = std::fs::File::open(path)
                .map_err(|_| format!("cannot open audit file {}", path.display()))?;
            for (index, line) in BufReader::new(file).split(b'\n').enumerate() {
                let location = || format!("{}:{}", path.display(), index + 1);
                let bytes = line.map_err(|_| format!("cannot read audit file {}", location()))?;
                let event: Event = serde_json::from_slice(&bytes)
                    .map_err(|_| format!("invalid audit JSONL at {}", location()))?;
                let name = event.principal.as_ref().and_then(|hash| names.get(hash));
                if event.namespace.as_ref() != Some(&config.namespace.name)
                    || self.since.is_some_and(|t| event.time < t)
                    || self.until.is_some_and(|t| event.time >= t)
                    || person.as_ref().is_some_and(|p| Some(p) != name)
                    || self.document.as_ref().is_some_and(|id| {
                        !event.documents.iter().any(|d| {
                            d.root_id == *id
                                && self.source.as_ref().is_none_or(|s| s == &d.source_id)
                        })
                    })
                {
                    continue;
                }
                let row = serde_json::json!({"time":event.time,"person":name,"principal":event.principal,"documents":event.documents});
                writeln!(out, "{row}").map_err(|_| "cannot write audit report")?;
            }
        }
        Ok(())
    }

    #[allow(clippy::print_stderr)]
    pub(super) async fn run(&self, config: &Config) -> ExitCode {
        let mut export = String::new();
        if let Some(path) = &self.people {
            let Ok(text) = std::fs::read_to_string(path) else {
                eprintln!("error: cannot read --people file as UTF-8");
                return ExitCode::FAILURE;
            };
            export = text;
        }
        match self.names(config, &export).await {
            Err(error) => super::report_error(&error),
            Ok(names) => match self.report(config, &names) {
                Ok(()) => return ExitCode::SUCCESS,
                Err(message) => eprintln!("error: {message}"),
            },
        }
        ExitCode::FAILURE
    }
}

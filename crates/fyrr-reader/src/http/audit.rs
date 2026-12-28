//! HTTP only. Keep the queue independent of response buffers and admission slots.
use super::{HttpState, McpFormat, StatusCode, ToolOutcome};
use crate::metrics::{Metric, add};
use fyrr_core::mcp::DocumentKey;
use std::io::{self, Write};
use std::sync::mpsc::{SyncSender, sync_channel};

static DROPPED: Metric = Metric::counter(
    "fyrr_reader_audit_dropped_total",
    "Audit lines lost to queue pressure or output errors.",
);

pub(super) type Sender = SyncSender<Entry>;

pub(super) fn start(path: String) -> Sender {
    let (send, receive) = sync_channel::<Entry>(32);
    add(&DROPPED, &[], 0);
    // Even opening a file can block. A failed spawn disconnects the channel.
    let _ = std::thread::Builder::new().spawn(move || {
        if path != "stdout" && open(&path).is_err() {
            crate::telemetry::emit(format_args!(
                "warning: cannot open reader audit log, check ownership and permissions"
            ));
        }
        for line in receive {
            if line.write(&path).is_err() {
                add(&DROPPED, &[], 1);
            }
        }
    });
    send
}

fn open(path: &str) -> io::Result<std::fs::File> {
    use rustix::fs::{Mode, OFlags};
    use std::os::unix::fs::MetadataExt;
    let flags = OFlags::CREATE
        | OFlags::WRONLY
        | OFlags::APPEND
        | OFlags::NOFOLLOW
        | OFlags::CLOEXEC
        | OFlags::NONBLOCK
        | OFlags::NOCTTY;
    let file = std::fs::File::from(rustix::fs::open(path, flags, Mode::RUSR | Mode::WUSR)?);
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
        || meta.nlink() != 1
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(file)
}

#[derive(Default, serde::Serialize)]
pub(super) struct Entry {
    time: chrono::DateTime<chrono::Utc>,
    client: &'static str,
    tool: &'static str,
    status: u16,
    result: &'static str,
    duration_ms: u128,
    pub principal: Option<String>,
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub queries: Vec<String>,
    pub documents: Vec<DocumentKey>,
    hits: usize,
    sources: std::collections::BTreeSet<String>,
}

impl Entry {
    fn write(mut self, path: &str) -> io::Result<()> {
        self.hits = self.documents.len();
        self.sources = self.documents.iter().map(|d| d.source_id.clone()).collect();
        let mut bytes = serde_json::to_vec(&self)?;
        bytes.push(b'\n');
        if path == "stdout" {
            return io::stdout().write_all(&bytes);
        }
        let mut file = open(path)?;
        // Serialize cooperating appenders so rollback cannot remove another reader's line.
        file.lock()?;
        let start = file.metadata()?.len();
        // Retrying a short write at RLIMIT_FSIZE would signal the entire reader.
        if rustix::process::getrlimit(rustix::process::Resource::Fsize)
            .current
            .is_some_and(|limit| limit.saturating_sub(start) < bytes.len() as u64)
        {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        file.write_all(&bytes).inspect_err(|_| {
            let _ = file.set_len(start);
        })
    }

    pub(super) fn finish(
        mut self,
        state: &HttpState,
        route: &str,
        metric: &super::ToolMetric,
        status: StatusCode,
        elapsed: std::time::Duration,
    ) {
        let Some(sender) = &state.audit else { return };
        self.tool = match metric.tool {
            Some(tool @ ("search" | "fetch")) => tool,
            None if route == "mcp" && status.is_client_error() => "unknown",
            _ => return,
        };
        self.client = match (route, state.service.mcp_format) {
            ("mcp", McpFormat::Chatgpt) => "chatgpt",
            ("mcp", _) => "mcp",
            _ => "json",
        };
        self.result = match metric.outcome {
            _ if status.is_client_error() => "refused",
            _ if !status.is_success() => "error",
            ToolOutcome::Complete(_) => "ok",
            ToolOutcome::Incomplete => "incomplete",
            ToolOutcome::Refused => "refused",
            ToolOutcome::Failed => "error",
        };
        if matches!(self.result, "error" | "refused") {
            self.documents.clear();
        }
        self.time = fyrr_core::clock::now();
        self.status = status.as_u16();
        self.duration_ms = elapsed.as_millis();
        if sender.try_send(self).is_err() {
            add(&DROPPED, &[], 1);
        }
    }
}

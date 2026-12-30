use serde_json::{Value, json};
use std::io::Read;
use std::process::ExitCode;

#[derive(Debug, Clone, PartialEq, Eq, clap::Args)]
pub struct Note {
    /// Writer MCP URL. Use HTTPS or loopback HTTP.
    #[arg(long)]
    url: String,
    /// Personal slot, starting at 1. Saving replaces its contents.
    slot: u16,
    /// Local UTF-8 text file.
    #[arg(required_unless_present = "remove")]
    file: Option<std::path::PathBuf>,
    /// Delete the note.
    #[arg(long, conflicts_with = "file")]
    remove: bool,
}

impl Note {
    #[allow(clippy::print_stderr, clippy::print_stdout)]
    #[tokio::main(flavor = "current_thread")]
    pub(super) async fn run(&self) -> ExitCode {
        match self.send().await {
            Ok(()) => {
                println!("{}", if self.remove { "removed" } else { "saved" });
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("writer note: {error}");
                ExitCode::FAILURE
            }
        }
    }

    async fn send(&self) -> Result<(), &'static str> {
        let url = fyrr_core::config::secure_url(&self.url).ok_or("use HTTPS or loopback HTTP")?;
        let key = std::env::var("FYRR_NOTE_KEY")
            .ok()
            .filter(|s| fyrr_core::config::is_api_key_secret(s))
            .ok_or("set FYRR_NOTE_KEY to a personal write key")?;
        let params = if let Some(file) = &self.file {
            let mut text = String::new();
            std::fs::File::open(file)
                .map_err(|_| "cannot open file")?
                .take(crate::chunk::MAX_BYTES as u64 + 1)
                .read_to_string(&mut text)
                .map_err(|_| "expected UTF-8 text up to 16 KiB")?;
            if text.len() > crate::chunk::MAX_BYTES {
                return Err("file exceeds 16 KiB");
            }
            json!({"name":"put_note","arguments":{"slot":self.slot,"client":"fyrr-cli","text":text}})
        } else {
            json!({"name":"remove_note","arguments":{"slot":self.slot}})
        };
        let failed = "check the writer URL and key, then verify the slot before retrying";
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(620));
        if url.scheme() == "http" {
            builder = builder.no_proxy();
        }
        let mut reply = builder
            .build()
            .map_err(|_| failed)?
            .post(url)
            .bearer_auth(key)
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2025-11-25")
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":params}))
            .send()
            .await
            .map_err(|_| failed)?
            .error_for_status()
            .map_err(|_| failed)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = reply.chunk().await.map_err(|_| failed)? {
            if bytes.len() + chunk.len() > 4096 {
                return Err(failed);
            }
            bytes.extend_from_slice(&chunk);
        }
        let rpc: Value = serde_json::from_slice(&bytes).map_err(|_| failed)?;
        if rpc["id"] == 1 && rpc["result"]["isError"] == false {
            Ok(())
        } else {
            Err("check the slot number, text and writer limits")
        }
    }
}

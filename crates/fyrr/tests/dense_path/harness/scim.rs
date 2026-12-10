//! A writer that serves SCIM, and the users an identity provider sends it.
use super::*;
use reqwest::{Client, Method};
use std::time::{Duration, Instant};
pub(super) const USER: &str = "urn:ietf:params:scim:schemas:core:2.0:User";
pub(super) const SCIM_TOKEN: &str = "owned-fixture-scim-token-only";
pub(super) const OP_TOKEN: &str = "owned-fixture-operator-token-only";

pub(super) struct Service {
    child: std::process::Child,
    pub(super) endpoint: String,
    pub(super) client: Client,
    /// The service's storage requests (`FYRR_OBJECT_STORE_DIAGNOSTICS`).
    pub(super) log: PathBuf,
}
impl Drop for Service {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let until = Instant::now() + Duration::from_secs(15);
        while Instant::now() < until {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Service {
    pub(super) async fn start(config: &Path, root: &Path) -> Self {
        let text = std::fs::read_to_string(config).unwrap();
        // Started again: as configured the first time.
        let address = match text.split_once("[writer.serve.admin]\nlisten='") {
            Some((_, rest)) => rest.split('\'').next().unwrap().to_owned(),
            None => Self::configure(config),
        };
        Self::spawn(config, root, &address).await
    }
    fn configure(config: &Path) -> String {
        let address = free_address();
        // The case advances the clock by days: a worker that this made due would write
        // envelopes, which the maintenance beside it publishes instead of going on
        // with what it deletes.
        let text = std::fs::read_to_string(config)
            .unwrap()
            .replace_exactly(
                "\"]\n[sources.scope]",
                "\"]\n[sources.intervals]\ncontent='90d'\nreconcile='90d'\n[sources.scope]",
                2,
            )
            .replace_exactly(
                "permissions='5m'\nmembers='5m'",
                "content='90d'\nreconcile='90d'\npermissions='90d'\nmembers='90d'",
                1,
            );
        assert_eq!(text.matches("content='90d'").count(), 3);
        std::fs::write(config, format!("{text}\n[identity.directory]\nprovider='scim'\nissuer='https://issuer.one'\nverified_domains=['example.test']\ncredentials={{env='SCIM_TOKEN'}}\nsync_interval='5m'\n[writer.commit]\ncoalescing_timer='10m'\n[writer.serve.admin]\nlisten='{address}'\noperator_token={{env='OP_TOKEN'}}\n")).unwrap();
        address.to_string()
    }
    pub(super) async fn spawn(config: &Path, root: &Path, address: &str) -> Self {
        Self::spawn_with(config, root, address, &[]).await
    }
    /// [`Self::spawn`], with `env` set too.
    pub(super) async fn spawn_with(
        config: &Path,
        root: &Path,
        address: &str,
        env: &[(&str, &str)],
    ) -> Self {
        let log = root.join("service-storage.jsonl");
        let child = super::hosts::worker_command(config)
            .args(["writer", "serve", "--jobs", "1"])
            .envs(env.iter().copied())
            .env("SCIM_TOKEN", SCIM_TOKEN)
            .env("OP_TOKEN", OP_TOKEN)
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
            .stdout(std::fs::File::create(root.join("service.stdout")).unwrap())
            .stderr(std::fs::File::create(root.join("service.stderr")).unwrap())
            .spawn()
            .unwrap();
        let mut service = Self {
            child,
            log,
            endpoint: format!("http://{address}"),
            client: Client::builder()
                .timeout(Duration::from_secs(40))
                .build()
                .unwrap(),
        };
        wait_until_async(
            "the writer answers SCIM",
            Duration::from_secs(5),
            Duration::from_millis(50),
            async || {
                let status = ready_request(
                    &mut service.child,
                    &root.join("service.stderr"),
                    service
                        .client
                        .get(format!(
                            "{}/scim/v2/ServiceProviderConfig",
                            service.endpoint
                        ))
                        .bearer_auth(SCIM_TOKEN),
                )
                .await;
                status.filter(|status| status.is_success()).ok_or(status)
            },
        )
        .await;
        service
    }
    pub(super) async fn request(
        &self,
        method: Method,
        path: &str,
        body: Value,
        version: Option<&str>,
        status: u16,
    ) -> Value {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.endpoint))
            .bearer_auth(SCIM_TOKEN);
        if let Some(version) = version {
            request = request.header("If-Match", version);
        }
        if !body.is_null() {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let actual = response.status().as_u16();
        let bytes = response.bytes().await.unwrap();
        assert_eq!(actual, status, "{}", String::from_utf8_lossy(&bytes));
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        }
    }
}
pub(super) fn user(email: &str) -> Value {
    json!({"schemas":[USER],"userName":email,"active":true,"emails":[{"value":email,"primary":true,"type":"work"}]})
}

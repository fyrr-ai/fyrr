//! API keys of the HTTP reader.
use super::hosts::host_command;
use super::*;

/// A secret that is distinct per `n` and has the shape `openssl rand -hex 32`
/// makes: `fyrr_key_` and 64 characters.
pub(super) fn secret(n: usize) -> String {
    let secret = format!("fyrr_key_{n:064}");
    assert!(fyrr_core::config::is_api_key_secret(&secret), "{secret}");
    secret
}

pub(super) struct Key {
    pub(super) name: &'static str,
    pub(super) variable: &'static str,
    pub(super) secret: String,
    pub(super) readers: &'static str,
    /// More lines of the key's table, such as `roles`.
    pub(super) extra: String,
}

impl Key {
    pub(super) fn new(
        name: &'static str,
        variable: &'static str,
        n: usize,
        readers: &'static str,
    ) -> Self {
        Self {
            name,
            variable,
            secret: secret(n),
            readers,
            extra: String::new(),
        }
    }
    pub(super) fn table(&self) -> String {
        let readers = if self.readers.is_empty() {
            String::new()
        } else {
            format!("readers=['{}']\n", self.readers)
        };
        format!(
            "\n[[identity.api_keys]]\nname='{}'\nkey={{env='{}'}}\n{readers}{}\n",
            self.name, self.variable, self.extra
        )
    }
}

/// Only the writer holds the secrets.
pub(super) fn writer(config: &Path, keys: &[&Key]) -> Command {
    let mut command = host_command(config);
    for key in keys {
        command.env(key.variable, &key.secret);
    }
    command
}

/// The identity generation the serving head names, and the identity.
pub(super) async fn identity(config: &Path) -> (u64, fyrr_core::identity::IdentityArtifact) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .expect("namespace head");
    let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let identity = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{root}/{}", head.identity.object)),
    )
    .await
    .unwrap();
    (head.identity.generation, identity)
}

/// The reader's HTTP table for a deployment without OIDC.
pub(super) fn key_http(address: &std::net::SocketAddr, base: &str) -> String {
    format!(
        "\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\noperator_credential={{env='FYRR_HTTP_OPERATOR'}}\nuser_requests_per_minute=1000\ngroup_requests_per_minute=1000\n"
    )
}

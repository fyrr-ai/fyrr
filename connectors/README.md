# fyrr-connectors

The Python connector SDK and bundled providers for
[fyrr](https://github.com/fyrr-ai/fyrr), permission-aware retrieval for AI
agents over MCP. A provider registers a `provider_info()` callable under the
`fyrr.connectors` entry point group. Its `Connector` subclass yields batches
for content, permissions, members and reconciliation; content uses
contract-exact Arrow batches built with `document_changes(...)`.

The bundled providers are `local-files`, `jsonl` (needs v0.3.0), `google-drive`, `notion`, `github`,
`slack`, `jira`, `jira-dc`, `asana`, `azure-blob`, `azure-devops`, `airtable`, `bookstack`, `box`, `onedrive`, `onenote`, `teams`, `sharepoint`, `shortcut` (needs v0.3.0), `outlook-calendar`, `outlook`, `clickup`, `trello`, `coda`, `dropbox`, `nextcloud`, `gcs`, `gitbook`, `google-calendar`, `google-chat`, `bitbucket`, `granola` (needs v0.3.0), `guru`, `miro`, `zoom`, `servicenow`, `snowflake`, `zendesk`, `postgresql`, `s3`, `smb`, `salesforce`, `dynamics-365`, `discord`, `discourse`, `mattermost` (needs v0.3.0), `paperless-ngx` (needs v0.3.0), `mediawiki`, `rss`, `web`, `zulip`, `intercom`, `hubspot`, `gmail`, `imap`, `linear`, `monday`,
`youtrack`, `confluence`, `confluence-dc`, `outline`, `gitlab`, `gitea` (needs v0.3.0) and `forgejo` (needs v0.3.0).
The `mediawiki` extra also installs support for `mediawiki-bot` (needs v0.3.0).
IMAP uses the standard library. Other remote providers need
their optional extras of the same names (`fyrr-connectors[google-drive]`, …). The
`testkit` extra validates a provider's metadata, configuration and batches
against the schemas bundled in the wheel.

The `fyrr` binary contains no connectors and no Python: it starts a Python
provider host from the environment this package is installed in (set
`VIRTUAL_ENV` to it, or have its `python3` next to `fyrr` or on `PATH`). The
package needs Python 3.11 or newer; it is tested on 3.11, 3.12, 3.13 and 3.14.

The package version is declared in `pyproject.toml`; read the installed
version with `importlib.metadata.version("fyrr-connectors")`. The SDK series
(`0.y` for `0.y.z`, `x` for `x.y.z` with `x > 0`) is the compatibility promise
for providers.

- [Writing a connector provider](https://github.com/fyrr-ai/fyrr/blob/main/docs/connectors/authoring.md)
- [Bundled connectors: setup, permissions and limits](https://github.com/fyrr-ai/fyrr/blob/main/docs/connectors/README.md)
- [Example provider](https://github.com/fyrr-ai/fyrr/tree/main/examples/markdown-provider)

From a repository checkout, `scripts/ci` verifies the SDK and the providers.

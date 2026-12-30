"""Test scopes shared by live probes and the credential-free report."""

from pathlib import Path

# Providers without a free account that can prove revocation. See live_simulated/__init__.py.
SIMULATED = tuple(
    sorted(
        path.stem.replace("_", "-")
        for path in Path(__file__).with_name("live_simulated").glob("[!_]*.py")
    )
)
GROUPS = {
    "storage": ("imap", "local-files", "nextcloud", "postgresql", "rss", "s3", "smb", "web"),
    "knowledge": ("bookstack", "mediawiki", "mediawiki-bot", "outline"),
    "gitlab": ("gitlab",),
    "gitea-forgejo": ("gitea", "forgejo"),
    "mattermost": ("mattermost",),
    "paperless-ngx": ("paperless-ngx",),
    "discourse": ("discourse", "discourse-api"),
    "zulip": ("zulip",),
    "youtrack": ("youtrack",),
    "confluence-dc": ("confluence-dc",),
    "jira-dc": ("jira-dc",),
    "simulated": SIMULATED,
}
ISOLATED = tuple(name for group in GROUPS.values() for name in group)
# Starting these servers accepts the vendor's terms.
TERMS = {
    "confluence-dc": "FYRR_ACCEPT_ATLASSIAN_DC_TERMS",
    "jira-dc": "FYRR_ACCEPT_ATLASSIAN_DC_TERMS",
    "youtrack": "FYRR_ACCEPT_YOUTRACK_TERMS",
}
PUBLIC = {
    "web": "https://fyrr.dev",
    "zendesk": "https://support.zendesk.com",
    "mediawiki": "https://en.wikipedia.org",
    "rss": "https://blog.python.org",
    "discourse": "https://meta.discourse.org",
}
# Map SDK secret fields to the dedicated test account credentials.
FIELDS = {
    "airtable": "token",
    "gitbook": "access_token",
    "google-drive": "service_account",
    "servicenow": "access_token",
    "youtrack": "token",
    "zulip": "api_key",
}
# Hosted test accounts with a separate reader. Each module in live_accounts removes
# and restores that reader's access to one record. Values name the credentials it needs.
SYNCED = {
    "asana": ("token", "reader_token"),
    "bitbucket": ("client_id", "client_secret", "admin_token", "reader_token"),
    "box": ("client_id", "client_secret"),
    "clickup": ("token", "reader_token"),
    "coda": ("token", "sharing_token", "reader_token"),
    "confluence": (
        "sync_client_id",
        "sync_client_secret",
        "reader_client_id",
        "reader_client_secret",
    ),
    "discord": ("token",),
    "dropbox": (
        "app_key",
        "app_secret",
        "refresh_token",
        "sharing_refresh_token",
        "reader_refresh_token",
    ),
    "github": ("private_key",),
    "google-calendar": ("service_account", "reader_service_account"),
    "hubspot": ("service_key", "client_id", "client_secret", "refresh_token"),
    "jira": ("sync_client_id", "sync_client_secret"),
    "linear": ("api_key", "reader_api_key"),
    "monday": ("token", "reader_token"),
    "notion": ("token", "writer_token", "reader_token"),
    "salesforce": (
        "consumer_key",
        "consumer_secret",
        "reader_consumer_key",
        "reader_private_key",
    ),
    "trello": ("api_key", "token", "admin_token", "reader_api_key", "reader_token"),
}

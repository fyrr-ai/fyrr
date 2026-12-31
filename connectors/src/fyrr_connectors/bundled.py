"""The bundled providers: the v1 connectors register under the same
entry point group and SDK as any external provider.

Local files read text, PDF and Office files; Google Drive exports Docs, Sheets and
Slides; Notion reads pages and database rows; GitHub reads conversations and
branch files; Slack reads channel windows and threads; Jira reads issues with
separate comment audiences. Asana reads project tasks. Confluence Cloud and Data Center read pages.
Airtable reads selected record fields. Outline reads published documents.
BookStack reads published pages. Box and OneDrive read files in one folder.
OneNote reads pages in one section.
SharePoint reads published pages and an optional library folder.
Outlook Calendar reads events in one calendar window.
Outlook reads messages in one mail folder.
HubSpot reads selected deal or company properties.
Microsoft Teams reads posts and replies in one channel.
Trello reads visible board cards.
Coda reads visible canvas pages.
Dropbox and Nextcloud read files directly inside one folder.
Google Cloud Storage reads objects under one prefix.
GitBook reads pages at the active space revision.
Google Chat reads messages in a named space with history enabled.
Gmail reads messages carrying one label in one mailbox.
GitLab reads issues, merge requests and repository files.
Azure Blob Storage reads files under one container prefix.
Google Calendar reads events on one calendar.
Azure DevOps reads selected work items, wiki pages or Git files.
Bitbucket reads pull requests and comments.
Guru reads collection cards.
Miro reads text from board items.
Zoom reads cloud recording transcripts.
ServiceNow reads knowledge articles, incidents and comments.
Snowflake reads selected columns of one view.
Zendesk reads public Help Center articles or tickets and public replies.
PostgreSQL reads selected columns from one table or view.
JSON Lines reads one export with fixed readers.
S3 reads files under one bucket prefix.
SMB reads files in one encrypted share folder.
Salesforce reads selected records and fields.
Dynamics 365 reads selected active Dataverse accounts.
Discord reads guild text channel messages.
Discourse reads public posts in selected topics.
Web reads selected public HTML pages.
RSS reads the current items of one RSS or Atom feed.
MediaWiki reads pages anonymously or with a bot password.
Zulip reads channel messages.
IMAP reads messages from one mailbox.
Intercom reads public Help Center articles.
ClickUp reads List or Space tasks. Linear reads team issues. monday.com reads board items.
YouTrack reads unrestricted project issues. Jira Data Center skips issues with security levels.
"""

from __future__ import annotations

from typing import Any

from .jsonl import Jsonl
from .local_files import LocalFiles
from .provider import provider_info


def jsonl() -> dict[str, Any]:
    from importlib.util import find_spec

    if find_spec("idna") is None:
        raise ImportError("the jsonl provider needs the fyrr-connectors[jsonl] extra")
    return provider_info(
        name="jsonl",
        connector=Jsonl,
        min_sdk_version="0.1.5",
        connection_types=("fixed",),
        description="Documents from one JSON Lines export",
        revision_orders=False,
    )


def local_files() -> dict[str, Any]:
    return provider_info(
        name="local-files",
        connector=LocalFiles,
        min_sdk_version="0.1.0",
        connection_types=("fixed", "sync"),
        description="Local UTF-8 text files and optional documents",
        revision_orders=False,
    )


def _cloud_info(
    name,
    class_name,
    description,
    *,
    fixed_first=False,
    dependencies=("requests",),
    orders=False,
    module=None,
):
    # Configuration modules depend only on the SDK and standard library. Package
    # exports resolve the real connector only when a worker opens the source.
    from importlib import import_module
    from importlib.util import find_spec

    from .versions import PROVIDER_CONTRACT_VERSION

    module = module or name.replace("-", "_")
    try:
        if any(find_spec(dependency) is None for dependency in dependencies):
            raise ModuleNotFoundError
        import_module("." + module, __package__)
        config = import_module("." + module + ".config", __package__)
    except ModuleNotFoundError as error:
        raise ImportError(f"the {name} provider needs the fyrr-connectors[{name}] extra") from error
    return {
        "schema_version": PROVIDER_CONTRACT_VERSION,
        "name": name,
        "description": description,
        "min_sdk_version": "0.1.0",
        "connection_types": ["fixed", "sync"] if fixed_first else ["sync", "fixed"],
        "sync_kinds": ["content", "permissions", "members", "reconcile"],
        "revision_orders": orders,
        "connector": f"fyrr_connectors.{module}.connector:{class_name}",
        "config_schema": {
            "settings": config.Settings.json_schema(),
            "scope": config.Scope.json_schema(),
        },
    }


def airtable() -> dict[str, Any]:
    return _cloud_info(
        "airtable", "Airtable", "Selected fields of Airtable records", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def asana() -> dict[str, Any]:
    return _cloud_info("asana", "Asana", "Asana project tasks") | {
        "min_sdk_version": "0.1.4",
        "connection_types": ["fixed", "sync"],
    }


def azure_blob() -> dict[str, Any]:
    return _cloud_info(
        "azure-blob",
        "AzureBlob",
        "Text and optional documents under one Azure Blob prefix",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def azure_devops() -> dict[str, Any]:
    return _cloud_info(
        "azure-devops",
        "AzureDevOps",
        "Azure DevOps work items, wiki pages or Git files",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def bitbucket() -> dict[str, Any]:
    return _cloud_info(
        "bitbucket", "Bitbucket", "Bitbucket Cloud pull requests and comments", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def bookstack() -> dict[str, Any]:
    return _cloud_info(
        "bookstack",
        "BookStack",
        "Published pages in selected or all visible BookStack books",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def box() -> dict[str, Any]:
    return _cloud_info(
        "box", "Box", "Text and optional documents in one Box folder", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def clickup() -> dict[str, Any]:
    return _cloud_info(
        "clickup", "ClickUp", "ClickUp tasks in one List or selected Spaces", fixed_first=True
    ) | {
        "min_sdk_version": "0.1.4",
    }


def coda() -> dict[str, Any]:
    return _cloud_info(
        "coda", "Coda", "Visible canvas pages in one Coda document", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def confluence() -> dict[str, Any]:
    return _cloud_info(
        "confluence", "Confluence", "Confluence Cloud pages in selected spaces", fixed_first=True
    ) | {
        "min_sdk_version": "0.1.4",
    }


def confluence_dc() -> dict[str, Any]:
    return _cloud_info(
        "confluence-dc",
        "ConfluenceDC",
        "Confluence Data Center pages in global spaces",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def discord() -> dict[str, Any]:
    return _cloud_info("discord", "Discord", "Messages in one Discord guild text channel") | {
        "min_sdk_version": "0.1.4",
    }


def discourse() -> dict[str, Any]:
    return _cloud_info(
        "discourse", "Discourse", "Public posts in selected Discourse topics", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def dropbox() -> dict[str, Any]:
    return _cloud_info(
        "dropbox", "Dropbox", "Text and optional documents in one Dropbox folder", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def dynamics_365() -> dict[str, Any]:
    return _cloud_info(
        "dynamics-365", "Dynamics365", "Selected active Dataverse accounts", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def gcs() -> dict[str, Any]:
    return _cloud_info(
        "gcs", "GCS", "Google Cloud Storage objects under one prefix", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def gitbook() -> dict[str, Any]:
    return _cloud_info(
        "gitbook", "GitBook", "Pages in one GitBook space at its active revision", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def gitlab() -> dict[str, Any]:
    return _cloud_info("gitlab", "GitLab", "GitLab issues, merge requests and repository files") | {
        "min_sdk_version": "0.1.4",
    }


def gmail() -> dict[str, Any]:
    return _cloud_info(
        "gmail",
        "Gmail",
        "One Gmail label in a mailbox or the mailboxes of a Workspace group",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def google_calendar() -> dict[str, Any]:
    return _cloud_info(
        "google-calendar", "GoogleCalendar", "Events on one Google calendar", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def google_chat() -> dict[str, Any]:
    return _cloud_info(
        "google-chat",
        "GoogleChat",
        "Text messages in one named space with history enabled",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def guru() -> dict[str, Any]:
    return _cloud_info(
        "guru", "Guru", "Published cards in selected Guru collections", fixed_first=True
    ) | {
        "min_sdk_version": "0.1.4",
    }


def hubspot() -> dict[str, Any]:
    return _cloud_info(
        "hubspot", "HubSpot", "Selected properties of HubSpot deals or companies", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def imap() -> dict[str, Any]:
    return _cloud_info(
        "imap", "IMAP", "Messages in selected IMAP folders", fixed_first=True, dependencies=()
    ) | {"min_sdk_version": "0.1.4"}


def intercom() -> dict[str, Any]:
    return _cloud_info(
        "intercom", "Intercom", "Public Intercom Help Center articles", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def jira() -> dict[str, Any]:
    return _cloud_info(
        "jira", "Jira", "Jira Cloud issues and comments with project and security policy groups"
    )


def jira_dc() -> dict[str, Any]:
    return _cloud_info(
        "jira-dc", "JiraDC", "Jira Data Center issues without security levels", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def linear() -> dict[str, Any]:
    return _cloud_info("linear", "Linear", "Linear team issues", fixed_first=True) | {
        "min_sdk_version": "0.1.4",
    }


def mediawiki() -> dict[str, Any]:
    return _cloud_info(
        "mediawiki", "MediaWiki", "Selected public MediaWiki pages", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def mediawiki_bot() -> dict[str, Any]:
    # Settings schemas cannot see the source's permissions mode.
    from .mediawiki.config import BotSettings, Scope

    return _cloud_info(
        "mediawiki-bot", "MediaWikiBot", "MediaWiki pages with a bot password", module="mediawiki"
    ) | {
        "min_sdk_version": "0.1.5",
        "connection_types": ["fixed"],
        "sync_kinds": ["content", "reconcile"],
        "config_schema": {"settings": BotSettings.json_schema(), "scope": Scope.json_schema()},
    }


def miro() -> dict[str, Any]:
    return _cloud_info("miro", "Miro", "Text from items on one Miro board", fixed_first=True) | {
        "min_sdk_version": "0.1.4",
    }


def monday() -> dict[str, Any]:
    return _cloud_info("monday", "Monday", "monday.com board items", fixed_first=True) | {
        "min_sdk_version": "0.1.4",
    }


def onedrive() -> dict[str, Any]:
    return _cloud_info(
        "onedrive",
        "OneDrive",
        "Files in a folder, a tree or the drives of an Entra group",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def onenote() -> dict[str, Any]:
    return _cloud_info("onenote", "OneNote", "Pages in one OneNote section", fixed_first=True) | {
        "min_sdk_version": "0.1.4",
    }


def outline() -> dict[str, Any]:
    return _cloud_info("outline", "Outline", "Published Outline documents") | {
        "min_sdk_version": "0.1.4",
    }


def postgresql() -> dict[str, Any]:
    return _cloud_info(
        "postgresql",
        "PostgreSQL",
        "Selected columns from one PostgreSQL table or view",
        fixed_first=True,
        dependencies=("psycopg",),
    ) | {"min_sdk_version": "0.1.4"}


def outlook() -> dict[str, Any]:
    return _cloud_info(
        "outlook", "Outlook", "Messages in one Outlook mail folder", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def outlook_calendar() -> dict[str, Any]:
    return _cloud_info(
        "outlook-calendar",
        "OutlookCalendar",
        "Events in one Outlook calendar or the default calendars of an Entra group",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def rss() -> dict[str, Any]:
    return _cloud_info(
        "rss", "RSS", "Current items in a public RSS or Atom feed", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def s3() -> dict[str, Any]:
    return _cloud_info(
        "s3",
        "S3",
        "Text and optional documents under one S3 bucket prefix",
        fixed_first=True,
        dependencies=("requests", "botocore"),
    ) | {"min_sdk_version": "0.1.4"}


def sharepoint() -> dict[str, Any]:
    return _cloud_info(
        "sharepoint",
        "SharePoint",
        "Published pages and an optional library folder on one SharePoint site",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def smb() -> dict[str, Any]:
    return _cloud_info(
        "smb",
        "SMB",
        "Text and optional documents in one encrypted SMB share folder",
        fixed_first=True,
        dependencies=("smbprotocol",),
    ) | {"min_sdk_version": "0.1.4"}


def salesforce() -> dict[str, Any]:
    return _cloud_info(
        "salesforce", "Salesforce", "Selected Salesforce records and fields", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def servicenow() -> dict[str, Any]:
    return _cloud_info(
        "servicenow", "ServiceNow", "Knowledge articles, incidents and comments", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def snowflake() -> dict[str, Any]:
    return _cloud_info(
        "snowflake", "Snowflake", "Selected columns of one Snowflake view", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def teams() -> dict[str, Any]:
    return _cloud_info(
        "teams",
        "Teams",
        "Threads in one Microsoft Teams channel or all standard channels",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def trello() -> dict[str, Any]:
    return _cloud_info(
        "trello", "Trello", "Visible cards on one Trello board", fixed_first=True
    ) | {
        "min_sdk_version": "0.1.4",
    }


def web() -> dict[str, Any]:
    return _cloud_info("web", "Web", "Selected public HTML pages on one site", fixed_first=True) | {
        "min_sdk_version": "0.1.4"
    }


def youtrack() -> dict[str, Any]:
    return _cloud_info(
        "youtrack", "YouTrack", "Unrestricted YouTrack project issues", fixed_first=True
    ) | {
        "min_sdk_version": "0.1.4",
    }


def zendesk() -> dict[str, Any]:
    return _cloud_info(
        "zendesk",
        "Zendesk",
        "Public Help Center articles or tickets and public replies",
        fixed_first=True,
    ) | {"min_sdk_version": "0.1.4"}


def zoom() -> dict[str, Any]:
    return _cloud_info("zoom", "Zoom", "Zoom cloud recording transcripts", fixed_first=True) | {
        "min_sdk_version": "0.1.4",
    }


def zulip() -> dict[str, Any]:
    return _cloud_info("zulip", "Zulip", "Messages in one Zulip channel") | {
        "min_sdk_version": "0.1.4",
    }


def slack() -> dict[str, Any]:
    return _cloud_info(
        "slack", "Slack", "Slack channel windows and threads with workspace and channel permissions"
    )


def google_drive() -> dict[str, Any]:
    return _cloud_info(
        "google-drive",
        "GoogleDrive",
        "Google Docs, Sheets and Slides exported to text",
        dependencies=("requests", "google.auth", "openpyxl"),
        orders=True,
    )


def github() -> dict[str, Any]:
    return _cloud_info(
        "github",
        "GitHub",
        "GitHub issues, PRs and branch prose; code opt-in, private synced permissions",
        dependencies=("requests", "jwt"),
    )


def nextcloud() -> dict[str, Any]:
    return _cloud_info(
        "nextcloud", "Nextcloud", "Files in one Nextcloud WebDAV folder", fixed_first=True
    ) | {"min_sdk_version": "0.1.4"}


def notion() -> dict[str, Any]:
    return _cloud_info(
        "notion",
        "Notion",
        "Notion pages and database rows under the configured root pages",
        fixed_first=True,
    )

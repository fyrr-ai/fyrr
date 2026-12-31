"""Bundled connector providers registered under the `fyrr.connectors` entry point group."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from importlib import import_module
from importlib.util import find_spec
from typing import Any

from .jsonl import Jsonl
from .local_files import LocalFiles
from .provider import provider_info
from .versions import PROVIDER_CONTRACT_VERSION

_SYNC_FIXED = ("sync", "fixed")
_FIXED_SYNC = ("fixed", "sync")
_FIXED_ONLY = ("fixed",)
_ALL_KINDS = ("content", "permissions", "members", "reconcile")
_FIXED_KINDS = ("content", "reconcile")


@dataclass(frozen=True, slots=True)
class _Spec:
    name: str
    class_name: str
    description: str
    min_sdk: str = "0.1.4"
    conn: tuple[str, ...] = _FIXED_SYNC
    kinds: tuple[str, ...] = _ALL_KINDS
    deps: tuple[str, ...] = ("requests",)
    orders: bool = False
    module: str | None = None
    settings: str = "Settings"


# Declarative registry of all bundled cloud/network providers.
_SPECS: tuple[_Spec, ...] = (
    _Spec("airtable", "Airtable", "Selected fields of Airtable records"),
    _Spec("asana", "Asana", "Asana project tasks"),
    _Spec("azure-blob", "AzureBlob", "Text and optional documents under one Azure Blob prefix"),
    _Spec("azure-devops", "AzureDevOps", "Azure DevOps work items, wiki pages or Git files"),
    _Spec("bitbucket", "Bitbucket", "Bitbucket Cloud pull requests and comments"),
    _Spec("bookstack", "BookStack", "Published pages in selected or all visible BookStack books"),
    _Spec("box", "Box", "Text and optional documents in one Box folder"),
    _Spec("clickup", "ClickUp", "ClickUp tasks in one List or selected Spaces"),
    _Spec("coda", "Coda", "Visible canvas pages in one Coda document"),
    _Spec("confluence", "Confluence", "Confluence Cloud pages in selected spaces"),
    _Spec("confluence-dc", "ConfluenceDC", "Confluence Data Center pages in global spaces"),
    _Spec("discord", "Discord", "Messages in one Discord guild text channel", conn=_SYNC_FIXED),
    _Spec("discourse", "Discourse", "Public posts in selected Discourse topics"),
    _Spec(
        "discourse-api",
        "DiscourseApi",
        "Discourse posts read with a single user's API key",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec("dropbox", "Dropbox", "Text and optional documents in one Dropbox folder"),
    _Spec("dynamics-365", "Dynamics365", "Selected active Dataverse accounts"),
    _Spec(
        "forgejo",
        "Forgejo",
        "Forgejo issues, pull requests and repository files with fixed readers",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec("gcs", "GCS", "Google Cloud Storage objects under one prefix"),
    _Spec("gitbook", "GitBook", "Pages in one GitBook space at its active revision"),
    _Spec(
        "gitea",
        "Gitea",
        "Gitea issues, pull requests and repository files with fixed readers",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec(
        "github",
        "GitHub",
        "GitHub issues, PRs and branch prose; code opt-in, private synced permissions",
        min_sdk="0.1.0",
        conn=_SYNC_FIXED,
        deps=("requests", "jwt"),
    ),
    _Spec(
        "gitlab",
        "GitLab",
        "GitLab issues, merge requests and repository files",
        conn=_SYNC_FIXED,
    ),
    _Spec(
        "gmail",
        "Gmail",
        "One Gmail label in a mailbox or the mailboxes of a Workspace group",
    ),
    _Spec("google-calendar", "GoogleCalendar", "Events on one Google calendar"),
    _Spec(
        "google-chat",
        "GoogleChat",
        "Text messages in one named space with history enabled",
    ),
    _Spec(
        "google-drive",
        "GoogleDrive",
        "Google Docs, Sheets and Slides exported to text",
        min_sdk="0.1.0",
        conn=_SYNC_FIXED,
        deps=("requests", "google.auth", "openpyxl"),
        orders=True,
    ),
    _Spec(
        "granola",
        "Granola",
        "Granola meeting summaries and transcripts",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec("guru", "Guru", "Published cards in selected Guru collections"),
    _Spec("hubspot", "HubSpot", "Selected properties of HubSpot deals or companies"),
    _Spec("imap", "IMAP", "Messages in selected IMAP folders", deps=()),
    _Spec("intercom", "Intercom", "Public Intercom Help Center articles"),
    _Spec(
        "jira",
        "Jira",
        "Jira Cloud issues and comments with project and security policy groups",
        min_sdk="0.1.0",
        conn=_SYNC_FIXED,
    ),
    _Spec("jira-dc", "JiraDC", "Jira Data Center issues without security levels"),
    _Spec("linear", "Linear", "Linear team issues"),
    _Spec(
        "mattermost",
        "Mattermost",
        "Threads and conversations in Mattermost channels",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec("mediawiki", "MediaWiki", "Selected public MediaWiki pages"),
    _Spec(
        "mediawiki-bot",
        "MediaWikiBot",
        "MediaWiki pages with a bot password",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
        module="mediawiki",
        settings="BotSettings",
    ),
    _Spec("miro", "Miro", "Text from items on one Miro board"),
    _Spec("monday", "Monday", "monday.com board items"),
    _Spec("nextcloud", "Nextcloud", "Files in one Nextcloud WebDAV folder"),
    _Spec(
        "notion",
        "Notion",
        "Notion pages and database rows under the configured root pages",
        min_sdk="0.1.0",
    ),
    _Spec("onedrive", "OneDrive", "Files in a folder, a tree or the drives of an Entra group"),
    _Spec("onenote", "OneNote", "Pages in one OneNote section"),
    _Spec("outline", "Outline", "Published Outline documents", conn=_SYNC_FIXED),
    _Spec("outlook", "Outlook", "Messages in one Outlook mail folder"),
    _Spec(
        "outlook-calendar",
        "OutlookCalendar",
        "Events in one Outlook calendar or the default calendars of an Entra group",
    ),
    _Spec(
        "paperless-ngx",
        "Paperless",
        "Paperless-ngx documents and OCR text",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec(
        "postgresql",
        "PostgreSQL",
        "Selected columns from one PostgreSQL table or view",
        deps=("psycopg",),
    ),
    _Spec("rss", "RSS", "Current items in a public RSS or Atom feed"),
    _Spec(
        "s3",
        "S3",
        "Text and optional documents under one S3 bucket prefix",
        deps=("requests", "botocore"),
    ),
    _Spec("salesforce", "Salesforce", "Selected Salesforce records and fields"),
    _Spec("servicenow", "ServiceNow", "Knowledge articles, incidents and comments"),
    _Spec(
        "sharepoint",
        "SharePoint",
        "Published pages and an optional library folder on one SharePoint site",
    ),
    _Spec(
        "shortcut",
        "Shortcut",
        "Shortcut stories and epics with comments",
        min_sdk="0.1.5",
        conn=_FIXED_ONLY,
        kinds=_FIXED_KINDS,
    ),
    _Spec(
        "slack",
        "Slack",
        "Slack channel windows and threads with workspace and channel permissions",
        min_sdk="0.1.0",
        conn=_SYNC_FIXED,
    ),
    _Spec(
        "smb",
        "SMB",
        "Text and optional documents in one encrypted SMB share folder",
        deps=("smbprotocol",),
    ),
    _Spec("snowflake", "Snowflake", "Selected columns of one Snowflake view"),
    _Spec("teams", "Teams", "Threads in one Microsoft Teams channel or all standard channels"),
    _Spec("trello", "Trello", "Visible cards on one Trello board"),
    _Spec("web", "Web", "Selected public HTML pages on one site"),
    _Spec("youtrack", "YouTrack", "Unrestricted YouTrack project issues"),
    _Spec("zendesk", "Zendesk", "Public Help Center articles or tickets and public replies"),
    _Spec("zoom", "Zoom", "Zoom cloud recording transcripts"),
    _Spec("zulip", "Zulip", "Messages in one Zulip channel", conn=_SYNC_FIXED),
)

_BY_ATTR: dict[str, _Spec] = {spec.name.replace("-", "_"): spec for spec in _SPECS}


def _lazy_connector(package: str) -> Callable[[str], Any]:
    """Expose the connector on its package without loading its client during discovery."""
    spec = _BY_ATTR[package.rsplit(".", 1)[-1]]

    def resolve(name: str) -> Any:
        if name != spec.class_name:
            raise AttributeError(name)
        return getattr(import_module(".connector", package), name)

    return resolve


def _cloud_info(spec: _Spec) -> dict[str, Any]:
    # Configuration modules depend only on the SDK and standard library. Package
    # exports resolve the real connector only when a worker opens the source.
    module = spec.module or spec.name.replace("-", "_")
    try:
        if any(find_spec(dep) is None for dep in spec.deps):
            raise ModuleNotFoundError
        import_module("." + module, __package__)
        config = import_module("." + module + ".config", __package__)
    except ModuleNotFoundError as error:
        raise ImportError(
            f"the {spec.name} provider needs the fyrr-connectors[{spec.name}] extra"
        ) from error
    return {
        "schema_version": PROVIDER_CONTRACT_VERSION,
        "name": spec.name,
        "description": spec.description,
        "min_sdk_version": spec.min_sdk,
        "connection_types": list(spec.conn),
        "sync_kinds": list(spec.kinds),
        "revision_orders": spec.orders,
        "connector": f"fyrr_connectors.{module}.connector:{spec.class_name}",
        "config_schema": {
            "settings": getattr(config, spec.settings).json_schema(),
            "scope": config.Scope.json_schema(),
        },
    }


def jsonl() -> dict[str, Any]:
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


def __getattr__(name: str) -> Callable[[], dict[str, Any]]:
    spec = _BY_ATTR.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return lambda spec=spec: _cloud_info(spec)  # type: ignore[misc]

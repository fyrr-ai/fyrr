"""`failure_codes.txt`: the codes of the bundled connectors that fyrr may show."""

import ast
import re
from importlib.resources import files
from pathlib import Path

import fyrr_connectors
from fyrr_connectors import host

CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")
SOURCES = Path(fyrr_connectors.__file__).parent
#: The errors of these modules put a prefix before the code they are given.
PREFIXES = {
    "google_drive/client.py": "drive_api_0_",
    "jira/client.py": "jira_",
    "notion/client.py": "notion_api_0_",
    "slack/client.py": "slack_",
}
#: What `_http.json_response` tells the error it is given.
SHARED = ("http_failure", "rate_header_invalid", "rate_limited", "response_invalid")
#: Codes that are put together when they are raised.
COMPOSED = {
    *host.CHECK_CONFIG_CODES.values(),
    "source_config_invalid",
    *(f"{p}_group_{c}" for p in ("gmail", "google_calendar") for c in ("changed", "invalid")),
    "miro_token_refused",  # Miro relabels the HTTP error in place to keep its status.
    *(
        f"{provider}_token_{reason}"
        for provider in (
            "azure_blob",
            "azure_devops",
            "box",
            "dropbox",
            "graph",
            "salesforce",
            "servicenow",
            "zoom",
        )
        for reason in ("invalid", "refused")
    ),
    *(prefix + code for prefix in ("", "jira_", "slack_") for code in SHARED),
    *(prefix + "response_limit" for prefix in ("jira_", "slack_")),
    *("transient_failure", "jira_transient_failure", "jira_auth_failure"),
    *("drive_api_206_incomplete_download", "notion_api_200_body"),
    *(
        f"github_http_{status}"
        for status in (400, 401, 403, 404, 409, 410, 422, 429, 451, 500, 502, 503, 504)
    ),
    *(
        f"notion_api_{status}_{code}"
        for status, codes in {
            400: (
                "invalid_json",
                "invalid_request",
                "invalid_request_url",
                "missing_version",
                "validation_error",
            ),
            401: ("unauthorized",),
            403: ("restricted_resource",),
            404: ("object_not_found",),
            409: ("conflict_error",),
            429: ("rate_limited",),
            500: ("internal_server_error",),
            502: ("bad_gateway",),
            503: ("database_connection_unavailable", "service_unavailable"),
            504: ("gateway_timeout",),
        }.items()
        for code in codes
    ),
    *(
        f"{provider}_{code}"
        for provider in ("azure_blob", "nextcloud", "rss", "s3", "web")
        for code in ("doctype", "xml_invalid", "xml_limit")
    ),
    *(
        f"{provider}_{code}"
        for provider in ("forgejo", "gitea")
        for code in (
            "blob_invalid",
            "branch_invalid",
            "branch_unstable",
            "identity_invalid",
            "paging_invalid",
            "parent_mismatch",
            "response_invalid",
            "timestamp_invalid",
            "tree_incomplete",
            "tree_invalid",
        )
    ),
    *(
        f"servicenow_{table}_invalid"
        for table in ("article", "incident", "sys_journal_field", "sys_user")
    ),
    *(f"zendesk_{items}_invalid" for items in ("articles", "comments")),
}


def raised(source: Path) -> set[str]:
    """The codes that a module gives an error, or the `error` of an SDK helper."""
    prefix = PREFIXES.get(source.relative_to(SOURCES).as_posix(), "")
    found = set()
    for node in ast.walk(ast.parse(source.read_text())):
        if isinstance(node, ast.arguments):
            named = zip(node.kwonlyargs, node.kw_defaults, strict=True)
            given = [(value, "") for name, value in named if name.arg == "error"]
        elif isinstance(node, ast.Call):
            name = getattr(node.func, "id", getattr(node.func, "attr", ""))
            given = [(word.value, "") for word in node.keywords if word.arg == "error"]
            if name.endswith(("Error", "Limit", "__init__")) and name != "ConfigError":
                own = prefix if name == "ApiError" else ""
                given += [(argument, own) for argument in node.args]
        else:
            continue
        for value, before in given:
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                code = before + value.value
                if CODE.fullmatch(code):
                    found.add(code)
    return found


def test_the_list_holds_exactly_the_codes_that_bundled_connectors_raise() -> None:
    listed = files(fyrr_connectors).joinpath("failure_codes.txt").read_text().splitlines()
    assert listed == sorted(set(listed)), "sorted, each code once"
    assert all(CODE.fullmatch(code) for code in listed)
    codes = COMPOSED.union(*(raised(source) for source in SOURCES.rglob("*.py")))
    assert set(listed) == codes

"""Azure DevOps Wiki, Work Item Tracking and Git selections."""

from base64 import b64encode
from collections.abc import Iterator
from functools import cached_property, partial
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import quote, urlencode

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import OAuthToken, client
from .config import Scope, Settings


def _complete(data: dict) -> bool:
    return (
        not data.keys() & {"error", "errors", "continuationToken", "nextLink"}
        and data.get("partial", False) is False
        and data.get("truncated", False) is False
    )


def _get(api, endpoint: str, **params):
    data, headers = api.get_with_headers(endpoint, params={**params, "api-version": "7.1"})
    if "path" in params and not isinstance(data, dict) and "x-ms-continuationtoken" not in headers:
        raise ValueError("azure_devops_content_invalid")
    if not isinstance(data, dict) or "x-ms-continuationtoken" in headers or not _complete(data):
        raise ValueError("azure_devops_response_invalid")
    return data


def _work_items(api, base: str, scope: Scope, ids: list[int]) -> Iterator[Document]:
    data = _get(
        api,
        base + "/_apis/wit/workitems",
        ids=",".join(map(str, ids)),
        fields="System.TeamProject,System.Title,System.State,System.Description",
        errorPolicy="omit",
    )
    error = ValueError("azure_devops_work_item_invalid")
    rows = entries(data.get("value"), error, dict | None)
    if (
        data.keys() != {"count", "value"}
        or type(data.get("count")) is not int
        or data["count"] != len(rows)
        or len(rows) > len(ids)
    ):
        raise error
    # Omit can return a shorter list or null slots. Match by ID, never by position.
    items = {}
    for row in rows:
        if row is None:
            continue
        identity = row.get("id")
        if (
            not _complete(row)
            or type(identity) is not int
            or identity not in ids
            or identity in items
        ):
            raise error
        items[identity] = row.get("fields")
    for identity in ids:
        fields = items.get(identity)
        fields = fields if isinstance(fields, dict) else {}
        title, state = fields.get("System.Title"), fields.get("System.State")
        body = fields.get("System.Description", "")
        if (
            fields.get("System.TeamProject") != scope.project
            or not isinstance(title, str)
            or not title.strip()
            or not isinstance(state, str)
            or not state.strip()
            or not isinstance(body, str)
        ):
            title, body, state = "", "\0", None
        body = text(body)
        yield Document(
            f"azure-devops:{scope.organization}:work-item:{identity}",
            "azure-devops-work-item",
            f"{api.origin}{base}/_workitems/edit/{identity}",
            title,
            body,
            project=scope.project,
            status=state,
        )


class AzureDevOps(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    @cached_property
    def _client(self):
        settings = self.context.settings
        headers = {"Accept": "application/json"}
        if app := settings.app:
            token = OAuthToken(
                "azure_devops",
                f"https://login.microsoftonline.com/{app.tenant_id}/oauth2/v2.0/token",
                grant_type="client_credentials",
                client_id=app.client_id,
                client_secret=app.client_secret,
                scope="499b84ac-1321-427f-aa17-267ca6975798/.default",
            )
            return partial(client, settings.api_endpoint, headers, token=token)
        assert settings.personal_access_token
        pat = settings.personal_access_token.reveal()
        if not pat.isascii() or not pat.isprintable() or " " in pat:
            raise ValueError("azure_devops_token_invalid")
        basic = b64encode(f":{pat}".encode()).decode("ascii")
        headers["Authorization"] = f"Basic {basic}"
        return partial(client, settings.api_endpoint, headers)

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        name = quote(scope.project, safe="")
        base = f"/{scope.organization}/{name}"
        with self._client() as api:
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            if scope.work_item_ids is not None:
                readable = False
                for doc in _work_items(api, base, scope, scope.work_item_ids):
                    readable = readable or self._readable(doc)
                    yield doc
                if not readable and not hasattr(self, "_known"):
                    raise ValueError("azure_devops_work_item_invalid")
                return
            assert scope.paths is not None
            resource = scope.wiki_id or scope.repository_id
            assert resource is not None
            # A UUID can identify a resource across projects in the organization.
            if scope.wiki_id:
                endpoint = f"{base}/_apis/wiki/wikis/{resource}"
                project = _get(api, f"/{scope.organization}/_apis/projects/{name}")
                wiki = _get(api, endpoint)
                if (
                    project.get("name") != scope.project
                    or not isinstance(project.get("id"), str)
                    or not project["id"].strip()
                    or wiki.get("projectId") != project["id"]
                    or wiki.get("id") != resource
                ):
                    raise ValueError("azure_devops_project_mismatch")
            else:
                endpoint = f"{base}/_apis/git/repositories/{resource}"
                repo = _get(api, endpoint)
                project = repo.get("project")
                if (
                    repo.get("id") != resource
                    or not isinstance(project, dict)
                    or project.get("name") != scope.project
                ):
                    raise ValueError("azure_devops_project_mismatch")
            kind = "wiki" if scope.wiki_id else "file"
            if scope.wiki_id:
                endpoint += "/pages"
                link = f"{base}/_wiki/wikis/{resource}?"
                params = {}
            else:
                endpoint += "/items"
                link = f"{base}/_git/{resource}?"
                params = {"includeContentMetadata": "true"}
            readable = False
            failure = ValueError("azure_devops_content_invalid")
            for path in scope.paths:
                try:
                    data = _get(api, endpoint, path=path, includeContent="true", **params)
                    if not scope.wiki_id:
                        metadata = data.get("contentMetadata")
                        if (
                            data.get("gitObjectType") != "blob"
                            or data.get("isFolder", False) is not False
                            or not isinstance(metadata, dict)
                            or metadata.get("isBinary", False) is not False
                        ):
                            raise ValueError("azure_devops_file_invalid")
                    body = data.get("content")
                    if data.get("path") != path or not isinstance(body, str) or "\0" in body:
                        raise ValueError("azure_devops_content_invalid")
                except ValueError as exc:
                    status = getattr(exc, "status", None)
                    if status not in (301, 302, 303, 307, 308, 403, 404, 410) and str(exc) not in (
                        "azure_devops_file_invalid",
                        "azure_devops_content_invalid",
                        "response_invalid",
                        "response_limit",
                    ):
                        raise
                    failure = exc
                    body = "\0"
                doc = Document(
                    f"azure-devops:{kind}:{resource}:{path}",
                    f"azure-devops-{kind}",
                    api.origin + link + urlencode({"pagePath" if scope.wiki_id else "path": path}),
                    path,
                    body,
                    project=scope.project,
                )
                readable = readable or self._readable(doc)
                yield doc
            # A permissions pass must still revoke every unproved revision.
            if not readable and not hasattr(self, "_known"):
                raise failure

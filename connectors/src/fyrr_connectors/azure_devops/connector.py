"""Azure DevOps Wiki, Work Item Tracking and Git selections."""

from base64 import b64encode
from collections.abc import Iterator
from urllib.parse import quote, urlencode

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings


def _complete(data: dict) -> bool:
    return (
        not data.keys() & {"error", "errors", "continuationToken", "nextLink"}
        and data.get("partial", False) is False
        and data.get("truncated", False) is False
    )


def _get(api, endpoint: str, **params):
    data, headers = api.get_with_headers(endpoint, params={**params, "api-version": "7.1"})
    if not isinstance(data, dict) or "x-ms-continuationtoken" in headers or not _complete(data):
        raise ValueError("azure_devops_response_invalid")
    return data


def _work_items(api, base: str, scope: Scope, ids: list[int]) -> Iterator[Document]:
    data = _get(
        api,
        base + "/_apis/wit/workitems",
        ids=",".join(map(str, ids)),
        fields="System.TeamProject,System.Title,System.State,System.Description",
        errorPolicy="fail",
    )
    error = ValueError("azure_devops_work_item_invalid")
    rows = entries(data.get("value"), error)
    if (
        data.keys() != {"count", "value"}
        or type(data.get("count")) is not int
        or data["count"] != len(rows)
        or len(rows) != len(ids)
    ):
        raise error
    remaining = set(ids)
    for row in rows:
        identity, fields = row.get("id"), row.get("fields")
        if (
            not _complete(row)
            or type(identity) is not int
            or identity not in remaining
            or not isinstance(fields, dict)
        ):
            raise error
        remaining.remove(identity)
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
            raise error
        yield Document(
            f"azure-devops:{scope.organization}:work-item:{identity}",
            "azure-devops-work-item",
            f"{api.origin}{base}/_workitems/edit/{identity}",
            title,
            text(body),
            project=scope.project,
            status=state,
        )


class AzureDevOps(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        name = quote(scope.project, safe="")
        base = f"/{scope.organization}/{name}"
        settings = self.context.settings
        pat = settings.personal_access_token.reveal()
        if not pat.isascii() or not pat.isprintable() or " " in pat:
            raise ValueError("azure_devops_token_invalid")
        basic = b64encode(f":{pat}".encode()).decode("ascii")
        headers = {"Authorization": f"Basic {basic}", "Accept": "application/json"}
        with client(settings.api_endpoint, headers) as api:
            if scope.work_item_ids is not None:
                yield from _work_items(api, base, scope, scope.work_item_ids)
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
            for path in scope.paths:
                if scope.wiki_id:
                    data = _get(
                        api,
                        endpoint + "/pages",
                        path=path,
                        includeContent="true",
                    )
                    kind = "wiki"
                    link = f"{base}/_wiki/wikis/{resource}?" + urlencode({"pagePath": path})
                else:
                    data = _get(
                        api,
                        endpoint + "/items",
                        path=path,
                        includeContent="true",
                        includeContentMetadata="true",
                    )
                    kind = "file"
                    link = f"{base}/_git/{resource}?" + urlencode({"path": path})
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
                yield Document(
                    f"azure-devops:{kind}:{resource}:{path}",
                    f"azure-devops-{kind}",
                    api.origin + link,
                    path,
                    body,
                    project=scope.project,
                )

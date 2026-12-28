"""Bitbucket Cloud pull requests and their published comments."""

from collections.abc import Iterator
from datetime import datetime
from urllib.parse import parse_qs

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

_STATES = ["OPEN", "MERGED", "DECLINED", "SUPERSEDED"]


def _items(api, path: str, **filters: list[str]) -> Iterator[dict]:
    error = ValueError("bitbucket_pagination_invalid")
    params = {**filters, "pagelen": ["50"]}
    page = 1
    total = None
    seen: set[int] = set()
    while True:
        data = api.get(path, params=params)
        if not isinstance(data, dict) or "error" in data:
            raise error
        values = entries(data.get("values"), error)
        size = data.get("size")
        if (
            type(data.get("page")) is not int
            or data["page"] != page
            or type(data.get("pagelen")) is not int
            or data["pagelen"] != 50
            or type(size) is not int
            or size < 0
            or (total is not None and size != total)
            or len(values) != min(50, size - len(seen))
        ):
            raise error
        if size > MAX_ENTRIES:
            raise ValueError("document_limit")
        total = size
        for item in values:
            identity = item.get("id")
            if type(identity) is not int or not 0 < identity < 1 << 63 or identity in seen:
                raise error
            seen.add(identity)
        link = data.get("next")
        if len(seen) == size:
            if link is not None:
                raise error
            yield from values
            return
        # Verify the next page, then send the token only to our configured path.
        page += 1
        params["page"] = [str(page)]
        if not isinstance(link, str):
            raise error
        base, _, query = link.partition("?")
        if base != api.origin + path or parse_qs(query, keep_blank_values=True) != params:
            raise error
        yield from values


def _raw(item, key: str) -> str:
    field = item.get(key)
    if not isinstance(field, dict) or not isinstance(field.get("raw"), str):
        raise ValueError("bitbucket_text_invalid")
    return field["raw"]


def _updated(item) -> datetime:
    try:
        updated = datetime.fromisoformat(item.get("updated_on"))
    except (TypeError, ValueError):
        raise ValueError("bitbucket_timestamp_invalid") from None
    if updated.tzinfo is None:
        raise ValueError("bitbucket_timestamp_invalid")
    return updated


class Bitbucket(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        slug = f"{scope.workspace}/{scope.repository}"
        path = f"/2.0/repositories/{slug}/pullrequests"
        settings = self.context.settings
        token = settings.access_token.reveal()
        with client(settings.api_endpoint, {"Authorization": f"Bearer {token}"}) as api:
            for pr in _items(api, path, state=_STATES):
                dest = pr.get("destination")
                repo = dest.get("repository") if isinstance(dest, dict) else None
                if not isinstance(repo, dict) or repo.get("full_name") != slug:
                    raise ValueError("bitbucket_repository_mismatch")
                if type(pr.get("draft")) is not bool:
                    raise ValueError("bitbucket_draft_invalid")
                if pr["draft"]:
                    continue
                title, state, number = pr.get("title"), pr.get("state"), pr["id"]
                if not isinstance(title, str) or not title.strip() or state not in _STATES:
                    raise ValueError("bitbucket_pull_request_invalid")
                root = f"bitbucket:{slug}:pr:{number}"
                uri = f"https://bitbucket.org/{slug}/pull-requests/{number}"
                yield Document(
                    root,
                    "bitbucket-pull-request",
                    uri,
                    title,
                    _raw(pr, "summary"),
                    project=slug,
                    status=state,
                    updated_at=_updated(pr),
                )
                # Bitbucket limits requests per hour. Only an explicit zero saves this one.
                count = pr.get("comment_count")
                if type(count) is int and count == 0:
                    continue
                for comment in _items(api, f"{path}/{number}/comments"):
                    parent = comment.get("pullrequest")
                    if (
                        not isinstance(parent, dict)
                        or type(parent.get("id")) is not int
                        or parent["id"] != number
                    ):
                        raise ValueError("bitbucket_parent_mismatch")
                    if comment.get("deleted") is True or comment.get("pending") is True:
                        continue
                    if comment.get("deleted") is not False or comment.get("pending") is not False:
                        raise ValueError("bitbucket_visibility_invalid")
                    identity = comment["id"]
                    suffix = "/_/diff" if comment.get("inline") else ""
                    yield Document(
                        f"{root}:comment:{identity}",
                        "bitbucket-comment",
                        f"{uri}{suffix}#comment-{identity}",
                        title,
                        _raw(comment, "content"),
                        project=slug,
                        status=state,
                        updated_at=_updated(comment),
                    )

"""ClickUp tasks and subtasks in a home List or selected Spaces."""

import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Self

from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._http import entries
from .._profiles import Principal
from .._snapshot import Document, Grant
from .._snapshot_http import client
from .config import ID, Scope, Settings


def _reset_wait(headers) -> float:
    reset = headers.get("X-RateLimit-Reset", "")
    if not re.fullmatch(r"[0-9]{1,10}", reset):
        raise ValueError("rate_header_invalid")
    return max(0.0, int(reset) - time.time())


def _check_page(response, **kwargs):
    if response.status_code == 200 and (
        "Content-Range" in response.headers or "Link" in response.headers
    ):
        response.close()
        raise ValueError("clickup_page_invalid")


def _home_list(task: dict, spaces: set[str]) -> str | None:
    match task:
        case {"space": {"id": str(space)}, "list": {"access": bool(access)} as home} if (
            ID.fullmatch(space)
        ):
            # ClickUp can share a task without granting access to its home List.
            if not access:
                return None
        case _:
            raise ValueError("clickup_task_invalid")
    list_id = home.get("id")
    if (
        not isinstance(list_id, str)
        or not ID.fullmatch(list_id)
        or not isinstance(task.get("archived", False), bool)
    ):
        raise ValueError("clickup_task_invalid")
    if (
        space not in spaces
        or task.get("archived")
        or task.get("list_id", list_id) != list_id
        or home.get("space_id", space) != space
    ):
        return None
    return list_id


def _task(task, list_id: str) -> Document:
    match task:
        case {
            "id": str(identity),
            "name": str(title),
            "status": {"status": str(status)},
            "date_updated": str(updated),
        }:
            description = task.get("description")
            markdown = task.get("markdown_description")
            if (description is not None and not isinstance(description, str)) or (
                markdown is not None and not isinstance(markdown, str)
            ):
                raise ValueError("clickup_task_invalid")
            body = (description or "") if markdown is None else markdown
        case _:
            raise ValueError("clickup_task_invalid")
    if (
        not re.fullmatch(r"[a-zA-Z0-9_-]+", identity)
        or not title.strip()
        or not status.strip()
        or not re.fullmatch(r"[0-9]{1,13}", updated)
    ):
        raise ValueError("clickup_task_invalid")
    return Document(
        root_id=f"clickup:task:{identity}",
        source_type="clickup-task",
        source_uri=f"https://app.clickup.com/t/{identity}",
        title=title,
        text=body,
        project=list_id,
        status=status,
        updated_at=datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=int(updated)),
    )


class ClickUp(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _strict = True
    _scan_failures = FILE_SCAN_FAILURES | {
        "http_failure",
        "response_invalid",
        "clickup_page_invalid",
        "clickup_scope_mismatch",
        "clickup_spaces_invalid",
        "clickup_task_invalid",
    }

    def _delegate(self, profile: Principal) -> Self:
        reader = super()._delegate(profile)
        reader._strict = False
        return reader

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        try:
            return super()._visible(profile, current)
        except ValueError as error:
            if getattr(error, "status", None) in (401, 403, 404):
                return set()
            raise

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"Authorization": settings.token.reveal()})

    def access(self) -> dict[str, Grant]:
        # DelegatedSnapshot skips the primary scan when clearing the last profile.
        if self.context.scope.workspace_id and not self.context.settings.profiles:
            with self._client() as api:
                self._spaces(api)
        return super().access()

    def _spaces(self, api) -> set[str]:
        scope = self.context.scope
        api.session.hooks["response"].append(_check_page)
        data = api.get(
            f"/api/v2/team/{scope.workspace_id}/space",
            params={"archived": "false"},
            rate_limit_wait=_reset_wait,
        )
        # Get Spaces returns one complete array, with no continuation.
        if (
            not isinstance(data, dict)
            or data.keys() - {"spaces", "last_page"}
            or data.get("last_page", True) is not True
        ):
            raise ValueError("clickup_spaces_invalid")
        known, eligible = set(), set()
        for space in entries(data.get("spaces"), ValueError("clickup_spaces_invalid")):
            identity = space.get("id")
            if (
                not isinstance(identity, str)
                or not ID.fullmatch(identity)
                or identity in known
                or not isinstance(space.get("private"), bool)
                or not isinstance(space.get("archived", False), bool)
            ):
                raise ValueError("clickup_spaces_invalid")
            known.add(identity)
            if not space["private"] and not space.get("archived"):
                eligible.add(identity)
        wanted = eligible if scope.spaces == ("*",) else set(scope.spaces or ())
        excluded = set(scope.exclude or ())
        selected = (wanted & eligible) - excluded
        if self._strict and (not selected or (wanted | excluded) - known):
            raise ValueError("clickup_spaces_invalid")
        return selected

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        with self._client() as api:
            if scope.list_id is not None:
                list_id = str(scope.list_id)
                params = {"archived": "false", "include_closed": "true", "include_timl": "false"}
                for task in self._tasks(api, f"/api/v2/list/{list_id}/task", params):
                    home = task.get("list")
                    if (
                        not isinstance(home, dict)
                        or home.get("id") != list_id
                        or home.get("access") is not True
                        or task.get("archived") is not False
                    ):
                        raise ValueError("clickup_scope_mismatch")
                    yield _task(task, list_id)
                return

            spaces = self._spaces(api)
            if not spaces:
                return
            path = f"/api/v2/team/{scope.workspace_id}/task"
            filters = {"space_ids[]": sorted(spaces), "include_closed": "true"}
            for task in self._tasks(api, path, filters):
                if home_id := _home_list(task, spaces):
                    yield _task(task, home_id)

    def _tasks(self, api, path: str, params: dict) -> Iterator[dict]:
        params = {
            **params,
            "subtasks": "true",
            "include_markdown_description": "true",
            "order_by": "id",
        }
        page = 0
        promised = False
        while True:
            data = api.get(path, params={**params, "page": page}, rate_limit_wait=_reset_wait)
            if (
                not isinstance(data, dict)
                or {"err", "ECODE", "error", "errors"} & data.keys()
                or (self.context.scope.workspace_id and data.keys() - {"tasks", "last_page"})
                or ("last_page" in data and not isinstance(data["last_page"], bool))
                or (self.context.scope.list_id is not None and "last_page" not in data)
            ):
                raise ValueError("clickup_page_invalid")
            last = data.get("last_page")
            tasks = entries(data.get("tasks"), ValueError("clickup_page_invalid"))
            if len(tasks) > 100 or (not tasks and (promised or last is False)):
                raise ValueError("clickup_page_invalid")
            yield from tasks
            # A short page may still have a successor. Without a last_page
            # flag, read to an empty page, even after filtering every row.
            if last or not tasks:
                return
            promised = last is False
            page += 1

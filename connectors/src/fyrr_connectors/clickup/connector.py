"""ClickUp tasks and subtasks in one home List."""

import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings


def _reset_wait(headers) -> float:
    reset = headers.get("X-RateLimit-Reset", "")
    if not re.fullmatch(r"[0-9]{1,10}", reset):
        raise ValueError("rate_header_invalid")
    return max(0.0, int(reset) - time.time())


def _task(task, list_id: str) -> Document:
    home = task.get("list")
    if (
        not isinstance(home, dict)
        or home.get("id") != list_id
        or home.get("access") is not True
        or task.get("archived") is not False
    ):
        raise ValueError("clickup_scope_mismatch")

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

    def documents(self) -> Iterator[Document]:
        list_id = str(self.context.scope.list_id)
        params = {
            "archived": "false",
            "include_closed": "true",
            "include_timl": "false",
            "subtasks": "true",
            "include_markdown_description": "true",
            "order_by": "id",
        }
        settings = self.context.settings
        with client(settings.api_endpoint, {"Authorization": settings.token.reveal()}) as api:
            page = 0
            while True:
                data = api.get(
                    f"/api/v2/list/{list_id}/task",
                    params={**params, "page": page},
                    rate_limit_wait=_reset_wait,
                )
                if (
                    not isinstance(data, dict)
                    or not isinstance(data.get("last_page"), bool)
                    or {"err", "ECODE", "error", "errors"} & data.keys()
                ):
                    raise ValueError("clickup_page_invalid")
                last = data["last_page"]
                tasks = entries(data.get("tasks"), ValueError("clickup_page_invalid"))
                # A short page may still have a successor.
                if len(tasks) > 100 or (not tasks and (page or not last)):
                    raise ValueError("clickup_page_invalid")
                for task in tasks:
                    yield _task(task, list_id)
                if last:
                    return
                page += 1

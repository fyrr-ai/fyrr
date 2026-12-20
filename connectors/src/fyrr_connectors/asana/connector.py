"""Asana project tasks."""

from collections.abc import Iterator
from datetime import datetime

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

_LIMIT = 100


def _task(item, project: str) -> Document:
    projects = entries(item.get("projects"), ValueError("asana_projects_invalid"))
    if not any(p.get("gid") == project for p in projects):
        raise ValueError("asana_project_mismatch")

    match item:
        case {
            "gid": str(gid),
            "name": str(name),
            "notes": str(notes),
            "completed": bool(completed),
            "modified_at": str(modified),
            "permalink_url": str(url),
        } if gid.isascii() and gid.isdecimal() and url.startswith("https://app.asana.com/"):
            pass
        case _:
            raise ValueError("asana_task_invalid")
    try:
        updated = datetime.fromisoformat(modified)
    except ValueError:
        raise ValueError("asana_timestamp_invalid") from None
    if updated.tzinfo is None:
        raise ValueError("asana_timestamp_invalid")
    return Document(
        root_id=f"asana:task:{gid}",
        source_type="asana-task",
        source_uri=url,
        title=name if name.strip() else f"Task {gid}",
        text=notes,
        project=project,
        status="completed" if completed else "incomplete",
        updated_at=updated,
    )


class Asana(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        project = self.context.scope.project_gid
        path = f"/api/1.0/projects/{project}/tasks"
        params = {
            "limit": str(_LIMIT),
            "opt_fields": "name,notes,completed,modified_at,permalink_url,projects,offset",
        }
        seen: set[str] = set()
        settings = self.context.settings
        with client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.token.reveal()}"}
        ) as api:
            while True:
                page = api.get(path, params=params)
                if not isinstance(page, dict) or "next_page" not in page or "errors" in page:
                    raise ValueError("asana_page_invalid")
                tasks = entries(page.get("data"), ValueError("asana_page_invalid"))
                if len(tasks) > _LIMIT or (not tasks and (seen or page["next_page"] is not None)):
                    raise ValueError("asana_page_invalid")
                # Only reuse the opaque offset. Never follow a server-supplied URI.
                following = page["next_page"]
                if following is not None:
                    offset = following.get("offset") if isinstance(following, dict) else None
                    if (
                        not isinstance(offset, str)
                        or not offset.strip()
                        or len(offset) > 4096
                        or offset in seen
                    ):
                        raise ValueError("asana_offset_invalid")
                    seen.add(offset)
                    params["offset"] = offset
                for item in tasks:
                    yield _task(item, project)
                if following is None:
                    return

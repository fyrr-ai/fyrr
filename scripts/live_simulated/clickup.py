"""One task in a ClickUp List.

https://developer.clickup.com/reference/gettasks
https://developer.clickup.com/docs/authentication

"You can only view task information of tasks you can access": without access the List is empty.
ClickUp documents no error for this call.
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

LIST, TASK = 901500000042, "86c0harbr"


@contextmanager
def fixture(work, marker):
    folder = {"id": "90150000007", "name": "Harbor", "hidden": False, "access": True}
    task = {
        "id": TASK,
        "custom_item_id": 0,
        "name": "Harbor notes",
        "text_content": marker,
        "description": marker,
        "markdown_description": marker,
        "status": {
            "id": "p90150000003_a1B2c3D4",
            "status": "to do",
            "color": "#d3d3d3",
            "orderindex": 0,
            "type": "open",
        },
        "orderindex": "1.00000000000000000000000000000000",
        "date_created": "1772359200000",
        "date_updated": "1772359200000",
        "archived": False,
        "creator": {
            "id": 183,
            "username": "Robin Example",
            "color": "#827718",
            "email": "robin@example.com",
            "profilePicture": None,
        },
        "team_id": "90150000001",
        "url": f"https://app.clickup.com/t/{TASK}",
        "sharing": {
            "public": False,
            "public_share_expires_on": None,
            "public_fields": [],
            "token": None,
            "seo_optimized": False,
        },
        "permission_level": "create",
        "list": {"id": str(LIST), "name": "Maintenance", "access": True},
        "project": folder,
        "folder": folder,
        "space": {"id": "90150000003"},
        **dict.fromkeys(("custom_id", "date_closed", "date_done", "parent", "top_level_parent")),
        **dict.fromkeys(("priority", "due_date", "start_date", "points", "time_estimate")),
        **{key: [] for key in ("assignees", "group_assignees", "watchers", "checklists", "tags")},
        **{key: [] for key in ("custom_fields", "dependencies", "linked_tasks", "locations")},
    }
    query = {
        "archived": "false",
        "include_closed": "true",
        "include_timl": "false",
        "subtasks": "true",
        "include_markdown_description": "true",
        "order_by": "id",
        "page": "0",
    }

    def answer(request):
        if (request.method, request.path) != ("GET", f"/api/v2/list/{LIST}/task"):
            return 404, {}
        if request.query != query:
            return 400, {}
        return 200, {"tasks": [task] if request.allowed else [], "last_page": True}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "token": {"env": ALICE}}],
        }
        scope, reader = {"list_id": LIST}, "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore

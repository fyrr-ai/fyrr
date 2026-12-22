"""One task in an Asana project.

https://developers.asana.com/reference/gettasksforproject
https://developers.asana.com/docs/inputoutput-options
https://developers.asana.com/docs/errors
https://github.com/Asana/openapi/blob/master/defs/asana_oas.yaml

The denial has the documented status. Its `help` text is one that the real API returned.
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

PROJECT, TASK = "1200000000000013", "1200000000000081"
HELP = (
    "For more information on API status codes and how to handle them, "
    "read the docs on errors: https://developers.asana.com/docs/errors"
)


@contextmanager
def fixture(work, marker):
    # With opt_fields, Asana returns the gid and the selected fields. A task has no offset.
    task = {
        "gid": TASK,
        "name": "Harbor notes",
        "notes": marker,
        "completed": False,
        "modified_at": "2026-03-01T10:00:00.000Z",
        "permalink_url": f"https://app.asana.com/1/1200000000000001/project/{PROJECT}/task/{TASK}",
        "projects": [{"gid": PROJECT, "resource_type": "project"}],
    }
    query = {
        "limit": "100",
        "opt_fields": "name,notes,completed,modified_at,permalink_url,projects,offset",
    }

    def answer(request):
        if (request.method, request.path) != ("GET", f"/api/1.0/projects/{PROJECT}/tasks"):
            return 404, {"errors": [{"message": "Not Found", "help": HELP}]}
        if request.query != query:
            return 400, {"errors": [{"message": "Bad Request", "help": HELP}]}
        if not request.allowed:
            return 403, {"errors": [{"message": "Forbidden", "help": HELP}]}
        return 200, {"data": [task], "next_page": None}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "token": {"env": ALICE}}],
        }
        scope, reader = {"project_gid": PROJECT}, "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore

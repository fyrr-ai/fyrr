"""One published article in a ServiceNow knowledge base.

https://www.servicenow.com/docs/r/api-reference/rest-apis/c_TableAPI.html
https://www.servicenow.com/docs/r/api-reference/rest-apis/knowledge-api.html
https://www.servicenow.com/docs/r/api-reference/rest-api-explorer/c_RESTAPI.html
https://www.servicenow.com/docs/r/api-reference/rest-api-explorer/r_RESTAPIHTTPResponseCodes.html

The Table API applies the limit before the access rules, so a hidden row leaves an empty
result. That X-Total-Count still counts the row is a report of users, not documented.
"""

import re
from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

BASE, ARTICLE = "a7e8a78bff0221009b20ffffffffff17", "0b48fd75474321009db4b5b08b9a71c2"
USERS = {
    INDEXER: "6816f79cc0a8016401c5a33be04be441",
    ALICE: "5137153cc611227c000bbd1bd8cd2005",
}
PARAMETERS = {"sysparm_query", "sysparm_fields", "sysparm_exclude_reference_link"} | {
    "sysparm_suppress_pagination_header",
    "sysparm_limit",
    "sysparm_offset",
}
PUBLISHED = (
    rf"kb_knowledge_base={BASE}\^active=true\^workflow_state=published"
    r"\^valid_to>=\d{4}-\d\d-\d\d\^ORDERBYsys_id"
)


@contextmanager
def fixture(work, marker):
    title, body = "How to Deal with Spam", f"<p>{marker}</p>"
    row = {
        "sys_id": ARTICLE,
        "kb_knowledge_base": BASE,
        "active": "true",
        "workflow_state": "published",
        "valid_to": "2100-01-01",
        "short_description": title,
        "text": body,
    }
    article = {
        "content": body,
        "template": False,
        "number": "KB0000011",
        "sys_id": ARTICLE,
        "short_description": title,
        "display_attachments": True,
        "attachments": [],
        "embedded_content": [],
    }

    def answer(request):
        query = request.query
        if request.method != "GET" or request.headers.get("Accept") != "application/json":
            return 400, {"error": {"message": "Bad Request"}, "status": "failure"}
        if request.path == f"/api/sn_km_api/knowledge/articles/{ARTICLE}" and not query:
            if request.allowed:
                return 200, {"result": article}
            return 403, {"error": {"message": "Forbidden"}, "status": "failure"}
        search = query.get("sysparm_query", "")
        user = {"sys_id": USERS[request.user], "active": "true"}
        if request.path == "/api/now/table/sys_user":
            known = search == "sys_id=javascript:gs.getUserID()^active=true^ORDERBYsys_id"
            record, visible = user, True
        else:
            known = request.path == "/api/now/table/kb_knowledge" and re.fullmatch(
                PUBLISHED, search
            )
            record, visible = row, request.allowed
        if (
            not known
            or query.keys() != PARAMETERS
            or query["sysparm_exclude_reference_link"] != "true"
            or query["sysparm_suppress_pagination_header"] != "true"
            or query["sysparm_offset"] != "0"
        ):
            return 400, {"error": {"message": "Invalid request"}, "status": "failure"}
        # The service ignores unknown fields.
        fields = query["sysparm_fields"].split(",")
        rows = [{name: record[name] for name in fields if name in record}] if visible else []
        return 200, {"result": rows}, {"X-Total-Count": "1"}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": USERS[ALICE], "access_token": {"env": ALICE}}],
        }
        reader = f"usr:profile:live:{USERS[ALICE]}"
        scope = {"knowledge_base_id": BASE}
        yield settings, scope, service.env, reader, service.revoke, service.restore

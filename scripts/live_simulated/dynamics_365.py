"""One active account in a Dataverse environment.

https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/compose-http-requests-handle-errors
https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/use-web-api-functions
https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/query/count-rows
https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/query/filter-rows

A query leaves out the rows that the user may not read.
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

ACCOUNT = "4b757ff7-9c85-4e11-8179-000d3a9933c9"
USERS = {
    INDEXER: "22cc22cc-dd33-4e44-8f55-66aa66aa66aa",
    ALICE: "33dd33dd-ee44-4f55-8a66-77bb77bb77bb",
}
# Accept is only a best practice there.
HEADERS = {"OData-MaxVersion": "4.0", "OData-Version": "4.0"}


@contextmanager
def fixture(work, marker):
    account = {
        "accountid": ACCOUNT,
        "name": "A. Datum Corporation (sample)",
        "description": marker,
        "statecode": 0,
    }

    def answer(request):
        def error(status, message):
            return status, {"error": {"code": "0x0", "message": message}}, version

        version = {"OData-Version": "4.0"}
        context = f"{service.endpoint}/api/data/v9.2/$metadata#"
        if request.method != "GET":
            return error(405, "Method not allowed")
        if any(request.headers.get(name) != value for name, value in HEADERS.items()):
            return error(400, "Missing required header")
        if request.path == "/api/data/v9.2/WhoAmI" and not request.query:
            identity = {
                "@odata.context": context + "Microsoft.Dynamics.CRM.WhoAmIResponse",
                "BusinessUnitId": "11bb11bb-cc22-4d33-8e44-55ff55ff55ff",
                "UserId": USERS[request.user],
                "OrganizationId": "00aa00aa-bb11-4c22-8d33-44ee44ee44ee",
            }
            return 200, identity, version
        if request.path != "/api/data/v9.2/accounts":
            return error(404, "Resource not found")
        query = request.query
        selected = query.get("$select", "").split(",")
        if (
            query.keys() != {"$select", "$filter", "$count"}
            or query["$filter"] != f"statecode eq 0 and (accountid eq {ACCOUNT})"
            or query["$count"] != "true"
            or not account.keys() >= set(selected)
        ):
            return error(400, "Invalid query")
        row = {"@odata.etag": 'W/"112430907"'} | {name: account[name] for name in selected}
        rows = [row] if request.allowed else []
        names = f"accounts({','.join(selected)})"
        page = {"@odata.context": context + names, "@odata.count": len(rows), "value": rows}
        return 200, page, version

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": USERS[ALICE], "access_token": {"env": ALICE}}],
        }
        reader = f"usr:profile:live:{USERS[ALICE]}"
        scope = {"account_ids": [ACCOUNT]}
        yield settings, scope, service.env, reader, service.revoke, service.restore

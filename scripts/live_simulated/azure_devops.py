"""One work item in an Azure DevOps project.

https://learn.microsoft.com/en-us/rest/api/azure/devops/wit/work-items/list?view=azure-devops-rest-7.1
https://learn.microsoft.com/en-us/azure/devops/integrate/concepts/rest-api-versioning?view=azure-devops
https://learn.microsoft.com/en-us/azure/devops/organizations/security/permissions?view=azure-devops

A denied area path hides its work items. Microsoft does not document the status of that
answer. The 404 with TF401232 is the one that users of the API report.
"""

from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

PARAMETERS = {"ids", "fields", "asOf", "$expand", "errorPolicy", "api-version"}


@contextmanager
def fixture(work, marker):
    fields = {
        "System.AreaPath": "Ops team",
        "System.TeamProject": "Ops team",
        "System.WorkItemType": "Task",
        "System.State": "To Do",
        "System.Title": "Rotate the backup keys",
        "System.Description": f"<div>{marker}</div>",
    }

    def answer(request):
        query = request.query
        if request.path != "/example-org/Ops%20team/_apis/wit/workitems":
            return 404, {"message": "The resource cannot be found."}
        if (
            request.method != "GET"
            or query.keys() - PARAMETERS
            or query.get("api-version") != "7.1"
            or query.get("errorPolicy", "fail").lower() != "fail"
        ):
            return 400, {"message": "The request is invalid."}
        if query.get("ids") != "297" or not request.allowed:
            message = (
                f"TF401232: Work item {query.get('ids')} does not exist, "
                "or you do not have permissions to read it."
            )
            return 404, {"message": message, "typeKey": "WorkItemUnauthorizedAccessException"}
        selected = query["fields"].split(",") if "fields" in query else fields
        item = {
            "id": 297,
            "rev": 1,
            "fields": {name: fields[name] for name in selected},
            "url": f"{service.endpoint}/example-org/_apis/wit/workItems/297",
        }
        return 200, {"count": 1, "value": [item]}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "personal_access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "personal_access_token": {"env": ALICE}}],
        }
        scope = {"organization": "example-org", "project": "Ops team", "work_item_ids": [297]}
        reader = "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore

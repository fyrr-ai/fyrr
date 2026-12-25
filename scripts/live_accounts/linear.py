"""One temporary comment read by a second member of the test workspace."""

import time
from contextlib import ExitStack, contextmanager

import requests

API = "https://api.linear.app/graphql"


@contextmanager
def account(case, credentials):
    env = {
        "FYRR_LINEAR_API_KEY": credentials["api_key"],
        "FYRR_LINEAR_READER": credentials["reader_api_key"],
    }
    issue = case["expected"]["root_id"].removeprefix("linear:issue:")
    member = case["reader_id"]

    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False

        def post(variable, query, **variables):
            return session.post(
                API,
                json={"query": query, "variables": variables},
                headers={"Authorization": env[variable]},
                timeout=25,
                allow_redirects=False,
            )

        def admin(query, **variables):
            response = post("FYRR_LINEAR_API_KEY", query, **variables)
            response.raise_for_status()
            result = response.json()
            if result.get("errors"):
                raise RuntimeError("Linear rejected the request")
            return result["data"]

        read = "query($id: String!) { viewer { id } issue(id: $id) { id updatedAt } }"
        original = admin(read, id=issue)
        # Never suspend the account that has to restore access.
        if original["viewer"]["id"] == member:
            raise ValueError("The reader must be a separate member")

        created = admin(
            "mutation($input: CommentCreateInput!) {"
            " commentCreate(input: $input) { comment { id } } }",
            input={"issueId": issue, "body": case["comment"], "doNotSubscribeToIssue": True},
        )

        def remove_comment():
            result = admin(
                "mutation($id: String!) { commentDelete(id: $id) { success } }",
                id=created["commentCreate"]["comment"]["id"],
            )
            if not result["commentDelete"]["success"]:
                raise RuntimeError("Linear comment cleanup failed")

        cleanup.callback(remove_comment)
        # Creating a comment can change the issue's timestamp. Hold it fixed across revocation.
        original = admin(read, id=issue)

        def reader_allowed():
            response = post("FYRR_LINEAR_READER", read, id=issue)
            result = response.json()
            if response.status_code == 200 and not result.get("errors"):
                expected = {"viewer": {"id": member}, "issue": original["issue"]}
                if result["data"] != expected:
                    raise AssertionError("Unexpected Linear reader or issue")
                return True
            errors = {(error["message"], error["extensions"]["code"]) for error in result["errors"]}
            if errors != {("Account disabled", "FORBIDDEN")}:
                # A bad key, a rate limit or an outage does not prove the suspension.
                raise RuntimeError("Inconclusive Linear reader response")
            return False

        def wait_for(allowed):
            deadline = time.monotonic() + 30
            while reader_allowed() != allowed:
                if time.monotonic() > deadline:
                    raise TimeoutError("Linear access change did not take effect")
                time.sleep(1)
            if admin(read, id=issue) != original:
                raise AssertionError("Indexed issue changed")

        # Private teams need a paid plan. On the Free plan every member reads every
        # team, so only suspending the member removes access to the issue.
        def revoke():
            admin("mutation($id: String!) { userSuspend(id: $id) { success } }", id=member)
            wait_for(False)

        def restore():
            user = admin("query($id: String!) { user(id: $id) { active } }", id=member)["user"]
            if not user["active"]:
                admin("mutation($id: String!) { userUnsuspend(id: $id) { success } }", id=member)
            wait_for(True)

        cleanup.callback(restore)
        restore()
        settings = {
            "api_key": {"env": "FYRR_LINEAR_API_KEY"},
            "profiles": [{"user_id": "alice", "api_key": {"env": "FYRR_LINEAR_READER"}}],
        }
        yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore

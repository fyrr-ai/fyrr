"""One Confluence page restricted to a group whose only member is the reader."""

from contextlib import contextmanager

import requests

from fyrr_connectors.jira.members import user_id

from ._atlassian import settle, sign_in


@contextmanager
def account(case, credentials):
    settings, scope = case["settings"], case["scope"]
    site = f"confluence/{settings['cloud_id']}/wiki/"
    [account_id] = scope["account_ids"]
    [space] = scope["spaces"]
    group = case["reader_group_id"]
    with requests.Session() as session:
        token, sync = sign_in(session, credentials, "sync")
        _, reader = sign_in(session, credentials, "reader")

        def pages():
            return sync("GET", f"{site}api/v2/spaces/{space}/pages")["results"]

        def versions():
            return {row["id"]: row["version"] for row in pages()}

        original = versions()

        # The connector checks every page in the space, and child pages inherit
        # the restriction.
        def agrees(allowed):
            for page in original:
                subject = {"type": "user", "identifier": account_id}
                check = sync(
                    "POST",
                    f"{site}rest/api/content/{page}/permission/check",
                    json={"subject": subject, "operation": "read"},
                )
                read = reader("GET", f"{site}api/v2/pages/{page}", status=None)
                if check["hasPermission"] is not allowed or read != (200 if allowed else 404):
                    return False
            return True

        def check_access(allowed):
            settle(lambda: agrees(allowed))
            if versions() != original:
                raise AssertionError("Indexed page changed")

        # Edit the group, not the page restriction. Confluence Free keeps
        # restrictions but does not let anyone change them.
        path = f"{site}rest/api/group/userByGroupId"

        def revoke():
            query = {"groupId": group, "accountId": account_id}
            sync("DELETE", path, params=query, status=204)
            check_access(False)

        def restore():
            # Adding a current member also succeeds.
            data = {"accountId": account_id}
            sync("POST", path, params={"groupId": group}, json=data, status=201)
            check_access(True)

        restore()
        try:
            yield (
                {**settings, "api_token": {"env": "FYRR_LIVE_API_TOKEN"}},
                scope,
                {"FYRR_LIVE_API_TOKEN": token},
                "usr:" + user_id(settings["cloud_id"], account_id),
                revoke,
                restore,
            )
        finally:
            restore()

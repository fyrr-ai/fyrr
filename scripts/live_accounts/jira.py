"""One Jira issue in a project that only its lead and the sync account can browse."""

from contextlib import contextmanager

import requests

from fyrr_connectors.jira.members import user_id

from ._atlassian import settle, sign_in


@contextmanager
def account(case, credentials):
    settings, scope = case["settings"], case["scope"]
    site = f"jira/{settings['cloud_id']}/rest/api/3/"
    [project] = scope["projects"]
    issue = int(case["expected"]["root_id"].rsplit(":", 1)[1])
    account_id = case["reader_account_id"]
    with requests.Session() as session:
        token, sync = sign_in(session, credentials, "sync")
        sync_id = sync("GET", site + "myself")["accountId"]

        def updated():
            return sync("GET", f"{site}issue/{issue}?fields=updated")["fields"]["updated"]

        original = updated()

        # The connector grants only human accounts, whose tokens expire. Ask Jira
        # for the reader's effective permission instead of reading as them.
        def agrees(allowed):
            browse = {"permissions": ["BROWSE_PROJECTS"], "issues": [issue]}
            data = {"accountId": account_id, "projectPermissions": [browse]}
            [answer] = sync("POST", site + "permissions/check", json=data)["projectPermissions"]
            return answer["issues"] == ([issue] if allowed else [])

        # Group changes take minutes to apply, and Jira Free locks permission
        # schemes and roles. A new lead applies at once.
        def lead(identity, allowed):
            sync("PUT", f"{site}project/{project}", json={"leadAccountId": identity})
            settle(lambda: agrees(allowed), stable=5)
            if updated() != original:
                raise AssertionError("Indexed issue changed")

        def revoke():
            lead(sync_id, False)

        def restore():
            lead(account_id, True)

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

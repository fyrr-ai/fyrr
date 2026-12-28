"""One issue in a private GitHub repository with a revocable collaborator.

The reader is a member of a test organization without a base permission, so adding
them back as a collaborator needs no accepted invitation. The app changes only the
collaborator list. The reader has no token here: GitHub's own answer about their
effective permission stands in for a read with their identity.
"""

import time
from contextlib import contextmanager

import jwt
import requests

API = "https://api.github.com"
POLLS = 30


@contextmanager
def account(case, credentials):
    settings, reader = case["settings"], case["reader_id"]
    [target] = case["scope"]["repositories"]
    number = case["expected"]["root_id"].rsplit(":", 1)[1]
    with requests.Session() as session:
        session.trust_env = False
        session.headers["Accept"] = "application/vnd.github+json"
        session.headers["X-GitHub-Api-Version"] = "2026-03-10"

        def api(method, path, **data):
            response = session.request(
                method, API + path, json=data or None, timeout=30, allow_redirects=False
            )
            response.raise_for_status()
            return response

        def get(path):
            return api("GET", path).json()

        now = int(time.time())
        claims = {"iat": now - 60, "exp": now + 540, "iss": str(settings["app_id"])}
        signed = jwt.encode(claims, credentials["private_key"], algorithm="RS256")
        session.headers["Authorization"] = f"Bearer {signed}"
        # The app may write content to seed the repository. This token may not.
        token = api(
            "POST",
            f"/app/installations/{settings['installation_id']}/access_tokens",
            repository_ids=[target["id"]],
            permissions={
                "administration": "write",
                "contents": "read",
                "issues": "read",
                "metadata": "read",
            },
        ).json()["token"]
        session.headers["Authorization"] = f"Bearer {token}"

        repository = get(f"/repositories/{target['id']}")
        if (
            repository["owner"]["id"] != settings["account_id"]
            or repository["visibility"] != "private"
        ):
            raise ValueError("Unexpected test repository")
        path = f"/repos/{repository['full_name']}"
        login = get(f"/user/{reader}")["login"]
        collaborator = f"{path}/collaborators/{login}"

        def content():
            issue = get(f"{path}/issues/{number}")
            head = get(f"{path}/branches/{target['branch']}")["commit"]["sha"]
            return head, *(issue[key] for key in ("updated_at", "state", "title", "body"))

        original = content()

        def check_access(allowed):
            expected = (allowed, "read" if allowed else "none")
            # GitHub applies some permission changes after it answers.
            for _ in range(POLLS):
                listed = get(f"{path}/collaborators?affiliation=all&per_page=100")
                level = get(f"{collaborator}/permission")["permission"]
                if (any(user["id"] == reader for user in listed), level) == expected:
                    break
                time.sleep(1)
            else:
                raise AssertionError("Unexpected GitHub collaborator access")
            if content() != original:
                raise AssertionError("Indexed repository changed")

        def revoke():
            api("DELETE", collaborator)
            check_access(False)

        def restore():
            # 201 means an invitation: the reader is not a member of the organization.
            if api("PUT", collaborator, permission="pull").status_code != 204:
                raise PermissionError("GitHub reader must accept the organization invitation")
            check_access(True)

        restore()
        try:
            yield (
                {**settings, "private_key": {"env": "FYRR_GITHUB_PRIVATE_KEY"}},
                case["scope"],
                {"FYRR_GITHUB_PRIVATE_KEY": credentials["private_key"]},
                f"usr:github.com:{reader}",
                revoke,
                restore,
            )
        finally:
            restore()

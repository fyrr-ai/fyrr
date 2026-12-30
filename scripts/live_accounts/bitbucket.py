"""Revoke one private Bitbucket Cloud repository from a workspace member.

For a workspace check, use two explicit slugs with a searchable phrase in both.
The expected pull request is in the first. Keep the reader on the second.

The index reads with an OAuth client that renews itself. Bitbucket accepts permission
changes only from an administrator's API token, and the reader needs an API token too.
"""

from contextlib import contextmanager

import requests

from fyrr_connectors.bitbucket.config import Scope

from ._atlassian import settle

API = "https://api.bitbucket.org"
TOKEN = "https://bitbucket.org/site/oauth2/access_token"


def _send(token, method, path, **kwargs):
    with requests.Session() as session:
        session.trust_env = False
        session.headers["Authorization"] = f"Bearer {token}"
        return session.request(method, API + path, timeout=25, allow_redirects=False, **kwargs)


def _get(token, path):
    response = _send(token, "GET", path)
    if response.status_code != 200:
        raise RuntimeError(f"Unexpected Bitbucket status {response.status_code}")
    return response.json()


def _primary(credentials):
    with requests.Session() as session:
        session.trust_env = False
        response = session.post(
            TOKEN,
            auth=(credentials["client_id"], credentials["client_secret"]),
            data={"grant_type": "client_credentials"},
            timeout=25,
            allow_redirects=False,
        )
    if response.status_code != 200:
        raise PermissionError("Bitbucket rejected the OAuth client")
    return response.json()["access_token"]


@contextmanager
def account(case, credentials):
    scope = case["scope"]
    primary, reader = _primary(credentials), credentials["reader_token"]
    root, number = case["expected"]["root_id"].rsplit(":", 1)
    if "repositories" in scope:
        target, other = scope["repositories"]
        for slug in (target, other):
            Scope.parse({"workspace": scope["workspace"], "repository": slug})
        if target == other or scope.get("exclude"):
            raise ValueError("Expected two distinct test repositories")
    else:
        target = scope["repository"]
    repository = f"/2.0/repositories/{scope['workspace']}/{target}"
    pull = f"{repository}/pullrequests/{number}"
    if "repositories" in scope and root != f"bitbucket:{_get(primary, repository)['uuid']}:pr":
        raise ValueError("Unexpected Bitbucket test repository")
    user = _get(reader, "/2.0/user")["uuid"]
    if user == _get(credentials["admin_token"], "/2.0/user")["uuid"]:
        raise ValueError("The administrator cannot be the reader")
    grant = f"{repository}/permissions-config/users/{user}"

    def revision():
        records = [_get(primary, pull), *_get(primary, pull + "/comments")["values"]]
        return [(item["id"], item["updated_on"]) for item in records]

    def agrees(readable):
        status = _send(reader, "GET", pull).status_code
        # An expired token (401) must not pass for removed access.
        if status not in {200, 403, 404}:
            raise RuntimeError(f"Unexpected Bitbucket status {status}")
        return (status == 200) == readable

    def change(method, readable, **kwargs):
        response = _send(credentials["admin_token"], method, grant, **kwargs)
        if response.status_code not in {200, 204}:
            raise RuntimeError(f"Bitbucket permission change failed: {response.status_code}")
        settle(lambda: agrees(readable), stable=5)

    def restore():
        change("PUT", True, json={"permission": "read"})

    def revoke():
        change("DELETE", False)
        if revision() != indexed:
            raise RuntimeError("The test record changed with the permission")

    indexed = revision()
    try:
        restore()
        yield (
            {
                "access_token": {"env": "FYRR_LIVE_PRIMARY"},
                "profiles": [{"user_id": "alice", "access_token": {"env": "FYRR_LIVE_READER"}}],
            },
            scope,
            {"FYRR_LIVE_PRIMARY": primary, "FYRR_LIVE_READER": reader},
            "usr:profile:live:alice",
            revoke,
            restore,
        )
    finally:
        restore()

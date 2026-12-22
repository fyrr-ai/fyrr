"""Unassign and reassign one HubSpot company whose reader sees only owned companies."""

import time
from contextlib import contextmanager

import requests

API = "https://api.hubapi.com"
COMPANY = "/crm/objects/2026-03/companies"
VIEWERS = "/resource-permissions/2027-03-beta/permitted-users/search"


@contextmanager
def account(case, credentials):
    if case["settings"] or case["scope"]["object_type"] != "companies":
        raise ValueError("HubSpot needs empty settings and one company")
    (company,) = case["scope"]["record_ids"]
    names = case["scope"]["properties"]
    if "hubspot_owner_id" in names:
        raise ValueError("the owner must not be part of the indexed text")
    with requests.Session() as session:
        session.trust_env = False

        def call(token, method, path, **kwargs):
            headers = {"Authorization": f"Bearer {token}"} if token else {}
            return session.request(
                method, API + path, headers=headers, allow_redirects=False, timeout=25, **kwargs
            )

        def checked(*args, **kwargs):
            response = call(*args, **kwargs)
            response.raise_for_status()
            return response.json()

        # Access tokens last 30 minutes. The refresh token stays valid while the app is installed.
        app = {key: credentials[key] for key in ("client_id", "client_secret")}
        oauth = "/oauth/2026-09/token"
        grant = {"grant_type": "refresh_token", "refresh_token": credentials["refresh_token"]}
        token = checked(None, "POST", oauth, data={**app, **grant})["access_token"]
        hint = {"token": token, "token_type_hint": "access_token"}
        info = checked(None, "POST", f"{oauth}/introspect", data={**app, **hint})
        if info["signed_access_token"]["isUserLevel"] is not True:
            raise PermissionError("the reader needs a user-level token")
        user = str(info["user_id"])
        service = credentials["service_key"]

        def read(key):
            body = {"inputs": [{"id": company}], "properties": names, "propertiesWithHistory": []}
            response = call(key, "POST", f"{COMPANY}/batch/read", json=body)
            response.raise_for_status()
            rows = response.json()["results"]
            return {name: rows[0]["properties"][name] for name in names} if rows else None

        original = read(service)
        if not original:
            raise ValueError("the test company is missing")

        def viewer():
            body = {"objectTypeId": "0-2", "action": "VIEW", "inputs": [{"id": company}]}
            rows = checked(service, "POST", VIEWERS, json={**body, "limit": 1000})["results"]
            return user in {row["userId"] for row in rows}

        def assign(owner, allowed):
            body = {"properties": {"hubspot_owner_id": owner}}
            checked(service, "PATCH", f"{COMPANY}/{company}", json=body)
            expected = (original if allowed else None, allowed)
            deadline = time.monotonic() + 45
            while (read(token), viewer()) != expected:
                if time.monotonic() > deadline:
                    raise TimeoutError("HubSpot access did not change")
                time.sleep(1)
            if read(service) != original:
                raise RuntimeError("the indexed company changed")

        def revoke():
            assign("", False)

        def restore():
            assign(user, True)

        restore()
        try:
            yield (
                {
                    "access_token": {"env": "FYRR_LIVE_SERVICE_KEY"},
                    "profiles": [{"user_id": user, "access_token": {"env": "FYRR_LIVE_READER"}}],
                },
                case["scope"],
                {"FYRR_LIVE_SERVICE_KEY": service, "FYRR_LIVE_READER": token},
                f"usr:profile:live:{user}",
                revoke,
                restore,
            )
        finally:
            restore()

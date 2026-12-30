"""A private Salesforce record and the test reader's own active status."""

import re
import time
from contextlib import contextmanager

import jwt
import requests


@contextmanager
def account(case, credentials):
    settings, scope = case["settings"], case["scope"]
    origin = settings["api_endpoint"]
    if not re.fullmatch(r"https://[a-zA-Z0-9-]+\.develop\.my\.salesforce\.com", origin):
        raise ValueError
    name, (record,) = scope["object_name"], scope["record_ids"]
    reader = case["reader"]["user_id"]
    data = "/services/data/v64.0"
    share = f"{data}/sobjects/{name.removesuffix('__c')}__Share"
    path = f"{data}/sobjects/{name}/{record}"

    with requests.Session() as session:
        session.trust_env = False

        def send(method, url, token=None, **options):
            headers = {"Authorization": f"Bearer {token}"} if token else {}
            return session.request(
                method, origin + url, headers=headers, timeout=30, allow_redirects=False, **options
            )

        def login(**form):
            response = send("POST", "/services/oauth2/token", data=form)
            if response.status_code != 200 or response.json()["instance_url"] != origin:
                raise PermissionError("Salesforce sign-in failed")
            return response.json()["access_token"]

        primary = login(
            grant_type="client_credentials",
            client_id=credentials["consumer_key"],
            client_secret=credentials["consumer_secret"],
        )
        # The certificate replaces a refresh token, which Salesforce rotates on every use.
        claims = {
            "iss": credentials["reader_consumer_key"],
            "sub": case["reader"]["username"],
            "aud": "https://login.salesforce.com",
            "exp": int(time.time()) + 120,
        }
        personal = login(
            grant_type="urn:ietf:params:oauth:grant-type:jwt-bearer",
            assertion=jwt.encode(claims, credentials["reader_private_key"], algorithm="RS256"),
        )

        def api(method, url, **options):
            response = send(method, url, primary, **options)
            response.raise_for_status()
            return response.json() if response.content else None

        original = api("GET", path)

        def check_access(allowed):
            for _ in range(10):
                response = send("GET", path, personal)
                if response.status_code == (200 if allowed else 404):
                    break
                time.sleep(1)
            else:
                raise AssertionError("Unexpected Salesforce record visibility")
            if allowed and any(response.json()[key] != original[key] for key in scope["fields"]):
                raise AssertionError("The reader sees another revision")
            # This includes LastModifiedDate and SystemModstamp.
            if api("GET", path) != original:
                raise AssertionError("Indexed record changed")

        def revoke():
            query = (
                f"SELECT Id FROM {name.removesuffix('__c')}__Share WHERE ParentId = '{record}' "
                f"AND UserOrGroupId = '{reader}' AND RowCause = 'Manual'"
            )
            for row in api("GET", f"{data}/query", params={"q": query})["records"]:
                api("DELETE", f"{share}/{row['Id']}")
            check_access(False)

        def restore():
            # Salesforce keeps one manual share per user, so a repeat changes nothing.
            grant = {"ParentId": record, "UserOrGroupId": reader, "AccessLevel": "Read"}
            api("POST", share, json=grant)
            check_access(True)

        restore()
        try:
            yield (
                {
                    **settings,
                    "access_token": {"env": "FYRR_LIVE_PRIMARY"},
                    "profiles": [{"user_id": reader, "access_token": {"env": "FYRR_LIVE_READER"}}],
                },
                {
                    "objects": [
                        {
                            "object_name": name,
                            "fields": scope["fields"],
                            "where": f"Id = '{record}'",
                        },
                        {
                            "object_name": "User",
                            "fields": ["IsActive"],
                            "where": f"Id = '{reader}'",
                        },
                    ]
                },
                {"FYRR_LIVE_PRIMARY": primary, "FYRR_LIVE_READER": personal},
                f"usr:profile:live:{reader}",
                revoke,
                restore,
            )
        finally:
            restore()

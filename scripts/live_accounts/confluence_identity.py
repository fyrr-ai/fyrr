"""Observe the test reader's profile without changing group membership.

Confluence's User schema does not attest email verification. The two test
accounts have generated service addresses, so even agreement cannot establish
a verified company address for a person. Linking needs an observation for
a human reader and an Atlassian guarantee for the returned address.
"""

from enum import StrEnum
from uuid import UUID

import requests

from fyrr_connectors._http import strict_json
from fyrr_connectors.connector import plain_address
from fyrr_connectors.jira.members import account_id

from ._atlassian import exchange

PROFILE_SCOPES = {"read:confluence-user", "read:content-details:confluence"}


class Observation(StrEnum):
    VISIBLE = "OBSERVED (reader email visible, verification unknown)"
    ABSENT = "OBSERVED (reader email not returned)"
    NO_SCOPE = "OBSERVED (profile scope unavailable)"
    UNKNOWN = "OBSERVED (reader email inconclusive)"


def observe(case, credentials):
    try:
        targets = case["scope"]["account_ids"]
        if not isinstance(targets, list) or len(targets) != 1:
            return Observation.UNKNOWN
        target = account_id(targets[0])
        cloud = UUID(str(case["settings"]["cloud_id"]))
        url = f"https://api.atlassian.com/ex/confluence/{cloud}/wiki/rest/api/user"

        def profile(session, *, current=False):
            response = session.get(
                url + "/current" if current else url,
                params=None if current else {"accountId": target},
                timeout=25,
                allow_redirects=False,
            )
            if response.status_code != 200:
                raise ValueError
            user = strict_json(response.content, ValueError())
            if user["type"] != "known":
                raise ValueError
            return account_id(user["accountId"]), user.get("email")

        with requests.Session() as sync, requests.Session() as reader:
            for session, role in ((sync, "sync"), (reader, "reader")):
                token = strict_json(exchange(session, credentials, role).content, ValueError())
                if not isinstance(token, dict):
                    return Observation.UNKNOWN
                scopes = token.get("scope")
                if not isinstance(scopes, str) or PROFILE_SCOPES.isdisjoint(scopes.split()):
                    return Observation.NO_SCOPE
                if not token["access_token"]:
                    return Observation.UNKNOWN
                session.headers["Authorization"] = "Bearer " + token["access_token"]

            sync_id, _ = profile(sync, current=True)
            reader_id, own = profile(reader, current=True)
            if sync_id == target or reader_id != target:
                return Observation.UNKNOWN
            identity, address = profile(sync)
            if identity != target:
                return Observation.UNKNOWN
            if address in (None, ""):
                return Observation.ABSENT
            if plain_address(address) and address == own:
                return Observation.VISIBLE
    except (KeyError, TypeError, ValueError, PermissionError, requests.RequestException):
        # Never pass provider data, request URLs or exception text to the report.
        pass
    return Observation.UNKNOWN

"""Cloud service accounts that exchange a one-hour token on every run."""

import time


def exchange(session, credentials, role):
    session.trust_env = False
    response = session.post(
        "https://auth.atlassian.com/oauth/token",
        json={
            "grant_type": "client_credentials",
            "client_id": credentials[role + "_client_id"],
            "client_secret": credentials[role + "_client_secret"],
        },
        allow_redirects=False,
        timeout=25,
    )
    if response.status_code != 200:
        raise PermissionError("Atlassian token exchange failed")
    return response


def sign_in(session, credentials, role):
    """Return a caller of the Cloud gateway acting as one service account."""
    token = exchange(session, credentials, role).json()["access_token"]

    def call(method, path, *, status=200, **options):
        response = session.request(
            method,
            "https://api.atlassian.com/ex/" + path,
            headers={"Authorization": f"Bearer {token}"},
            allow_redirects=False,
            timeout=25,
            **options,
        )
        if status is None:
            return response.status_code
        if response.status_code != status:
            raise PermissionError(f"Unexpected Atlassian status {response.status_code}")
        return response.json() if response.content else None

    return token, call


def settle(check, stable=15, limit=100):
    """Wait until the provider gives the expected answer for `stable` seconds.

    Its nodes cache group members separately, so one good answer proves nothing.
    """
    start = since = time.monotonic()
    while time.monotonic() - since < stable:
        if not check():
            since = time.monotonic()
            if since - start > limit:
                raise AssertionError("Atlassian access did not settle in time")
        time.sleep(0.5)

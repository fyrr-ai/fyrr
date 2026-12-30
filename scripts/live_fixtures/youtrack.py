"""Two YouTrack projects, only one of which the reader can open."""

import os
import secrets
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

import requests

YOUTRACK = (
    "jetbrains/youtrack:2026.3.22418@sha256:"
    "fb60a0b46a30c6fc7453925f2fa474b92256b31f93fedb736be80140693df8cd"
)


@contextmanager
def fixture(work: Path, marker: str):
    if os.environ.get("FYRR_ACCEPT_YOUTRACK_TERMS") != "1":
        raise PermissionError("YouTrack unattended setup requires consent")

    def docker(*args, **env):
        return subprocess.check_output(
            ["docker", *args], env={**os.environ, **env}, text=True, timeout=300
        ).strip()

    with ExitStack() as cleanup:
        password = secrets.token_hex(24)
        # Unattended setup accepts the YouTrack agreements and uses the default license.
        app = docker(
            "create",
            "-p",
            "127.0.0.1::8080",
            "-e",
            "JETBRAINS_YOUTRACK_SETUP_UNATTENDED=true",
            "-e",
            "JETBRAINS_YOUTRACK_SETUP_ADMIN_PASSWORD",
            YOUTRACK,
            JETBRAINS_YOUTRACK_SETUP_ADMIN_PASSWORD=password,
        )
        cleanup.callback(docker, "rm", "-fv", app)
        docker("start", app)
        url = "http://" + docker("port", app, "8080/tcp")
        docker(
            "exec",
            app,
            "sh",
            "-ec",
            "until curl -fs http://127.0.0.1:8080/api/config >/dev/null; do sleep 1; done",
        )
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False
        # The bundled Hub issues tokens with a password. YouTrack itself accepts only tokens.
        session.auth = ("admin", password)

        def api(method, path, **data):
            response = session.request(
                method, url + path, json=data or None, timeout=30, allow_redirects=False
            )
            response.raise_for_status()
            return response.json() if response.content else None

        service = api("GET", "/api/config?fields=ring(serviceId)")["ring"]["serviceId"]

        def token(user):
            path = f"/hub/api/rest/users/{user}/permanenttokens?fields=token"
            return api("POST", path, name="fixture", scope=[{"id": service}])["token"]

        alice = api("POST", "/hub/api/rest/users?fields=id", login="alice", name="Alice")["id"]
        env = {"FYRR_YOUTRACK_TOKEN": token("me"), "FYRR_YOUTRACK_ALICE": token(alice)}
        session.auth = None

        def sign_in(variable):
            session.headers["Authorization"] = f"Bearer {env[variable]}"
            return {"id": api("GET", "/api/users/me?fields=id")["id"]}

        # YouTrack user IDs differ from the Hub ones.
        member = sign_in("FYRR_YOUTRACK_ALICE")
        admin = sign_in("FYRR_YOUTRACK_TOKEN")

        def create(name, key):
            project = api(
                "POST", "/api/admin/projects?fields=id", name=name, shortName=key, leader=admin
            )["id"]
            issue = api(
                "POST",
                "/api/issues?fields=id",
                project={"id": project},
                summary="Test",
                description=marker,
            )["id"]
            path = f"/api/issues/{issue}?fields=updated,description"
            return project, path, api("GET", path)

        project, path, original = create("Handbook", "HB")
        _, other, hidden = create("Operations", "OPS")

        def check_access(path, original, allowed):
            if api("GET", path) != original:
                raise AssertionError("Indexed issue changed")
            response = session.get(
                url + path,
                headers={"Authorization": f"Bearer {env['FYRR_YOUTRACK_ALICE']}"},
                timeout=30,
                allow_redirects=False,
            )
            if response.status_code != (200 if allowed else 404) or (
                allowed and response.json() != original
            ):
                raise AssertionError("Unexpected YouTrack issue visibility")

        team = f"/api/admin/projects/{project}/team/ownUsers"

        # Changing the issue's own visibility would also change its indexed revision.
        def revoke():
            api("DELETE", f"{team}/{member['id']}")
            check_access(path, original, False)

        def restore():
            api("POST", team, **member)
            check_access(path, original, True)
            check_access(other, hidden, False)

        restore()
        settings = {
            "api_endpoint": url,
            "token": {"env": "FYRR_YOUTRACK_TOKEN"},
            "profiles": [{"user_id": "alice", "token": {"env": "FYRR_YOUTRACK_ALICE"}}],
        }
        scope = {"projects": ["*"]}
        yield settings, scope, env, "usr:profile:live:alice", revoke, restore

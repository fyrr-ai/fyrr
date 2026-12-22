"""One WebDAV folder shared read-only with a second Nextcloud account."""

import os
import secrets
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

import requests

IMAGE = (
    "nextcloud:32.0.15-apache@sha256:"
    "ceade7140fd249432f2bd4f28cb4a89cdd44ee3f42ef69516a4cac72f869db43"
)


@contextmanager
def fixture(work: Path, marker: str):
    env = {
        "FYRR_NEXTCLOUD_PRIMARY": secrets.token_hex(24),
        "FYRR_NEXTCLOUD_ALICE": secrets.token_hex(24),
    }

    def docker(*args):
        return subprocess.check_output(
            ["docker", *args],
            env={
                **os.environ,
                "NEXTCLOUD_ADMIN_PASSWORD": env["FYRR_NEXTCLOUD_PRIMARY"],
            },
            text=True,
            timeout=300,
        ).strip()

    container = docker(
        "create",
        "--label",
        f"fyrr.fixture={work.name}",
        "-p",
        "127.0.0.1::80",
        "-e",
        "NEXTCLOUD_ADMIN_USER=primary",
        "-e",
        "NEXTCLOUD_ADMIN_PASSWORD",
        "-e",
        "NEXTCLOUD_TRUSTED_DOMAINS=127.0.0.1",
        "-e",
        "SQLITE_DATABASE=fyrr",
        IMAGE,
    )
    try:
        docker("start", container)
        port = int(docker("port", container, "80/tcp").split(":")[-1])
        url = f"http://127.0.0.1:{port}"
        with requests.Session() as session:
            session.trust_env = False
            session.auth = ("primary", env["FYRR_NEXTCLOUD_PRIMARY"])

            def request(method, path, data=None):
                response = session.request(
                    method, url + path, data=data, timeout=15, allow_redirects=False
                )
                response.raise_for_status()
                if response.status_code >= 300:
                    raise RuntimeError("Unexpected Nextcloud redirect")
                return response

            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                try:
                    if request("GET", "/status.php").json()["installed"]:
                        break
                except requests.RequestException:
                    pass
                time.sleep(1)
            else:
                raise TimeoutError("Nextcloud did not start")

            session.headers["OCS-APIRequest"] = "true"

            def ocs(method, path, data=None):
                endpoint = f"/ocs/v2.php/{path}?format=json"
                result = request(method, endpoint, data).json()["ocs"]
                if result["meta"]["status"] != "ok":
                    raise RuntimeError("Nextcloud OCS request failed")
                return result["data"]

            ocs(
                "POST",
                "cloud/users",
                {"userid": "alice", "password": env["FYRR_NEXTCLOUD_ALICE"]},
            )
            folder = "/remote.php/dav/files/primary/SharedTest"
            request("MKCOL", folder)
            request("PUT", folder + "/Test%20%2520%20%C3%9Avod.md", marker.encode())

            shares = "apps/files_sharing/api/v1/shares"
            share_id = None

            def restore():
                nonlocal share_id
                if share_id is None:
                    share_id = ocs(
                        "POST",
                        shares,
                        {
                            "path": "/SharedTest",
                            "shareType": 0,
                            "shareWith": "alice",
                            "permissions": 1,
                        },
                    )["id"]

            def revoke():
                nonlocal share_id
                if share_id is not None:
                    ocs("DELETE", f"{shares}/{share_id}")
                    share_id = None

            restore()
            settings = {
                "api_endpoint": url,
                "username": "primary",
                "app_password": {"env": "FYRR_NEXTCLOUD_PRIMARY"},
                "profiles": [
                    {
                        "username": "alice",
                        "user_id": "alice",
                        "app_password": {"env": "FYRR_NEXTCLOUD_ALICE"},
                    }
                ],
            }
            scope = {"folder": "SharedTest"}
            yield settings, scope, env, "usr:profile:live:alice", revoke, restore
    finally:
        docker("rm", "-fv", container)

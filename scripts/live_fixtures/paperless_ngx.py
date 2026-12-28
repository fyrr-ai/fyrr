"""Upload a text document to Paperless-ngx and wait for ingestion."""

import secrets
import time
from contextlib import contextmanager
from pathlib import Path

from ._docker import origin, services

REDIS = "redis:7.4-bookworm@sha256:19f8c410eb398a34e767a57c9fd37cb9fb6e8c7b34439db8e8b856d861c10669"
PAPERLESS = (
    "ghcr.io/paperless-ngx/paperless-ngx:3.6.3@sha256:"
    "51992fd0d2b070a52c55b389025ee13d80991f05828f3c07b360e15d6a58b517"
)


@contextmanager
def fixture(work: Path, marker: str):
    with services(work, "paperless-ngx") as (start, session):
        start(REDIS, "--network-alias", "redis")
        password = secrets.token_hex(24)
        app = start(
            PAPERLESS,
            "-p",
            "127.0.0.1:0:8000",
            PAPERLESS_REDIS="redis://redis:6379",
            PAPERLESS_SECRET_KEY=secrets.token_hex(32),
            PAPERLESS_ADMIN_USER="owner",
            PAPERLESS_ADMIN_PASSWORD=password,
            PAPERLESS_TASK_WORKERS="1",
            PAPERLESS_THREADS_PER_WORKER="1",
        )
        url = origin(session, app, 8000, "/api/schema/view/")

        def api(method, path, **kwargs):
            response = session.request(
                method, url + "/api/" + path, timeout=15, allow_redirects=False, **kwargs
            )
            response.raise_for_status()
            return response.json()

        token = api("POST", "token/", json={"username": "owner", "password": password})["token"]
        session.headers["Authorization"] = "Token " + token
        task = api(
            "POST",
            "documents/post_document/",
            files={"document": ("guide.txt", f"Handbook\n{marker}\n", "text/plain")},
        )
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            tasks = api("GET", "tasks/", params={"task_id": task})["results"]
            if tasks and tasks[0]["status"] == "success":
                break
            if tasks and tasks[0]["status"] in {"failure", "revoked"}:
                raise RuntimeError("Paperless ingestion failed")
            time.sleep(1)
        else:
            raise TimeoutError("Paperless ingestion did not finish")

        settings = {"api_endpoint": url, "token": {"env": "FYRR_PAPERLESS_TOKEN"}}
        yield settings, {}, {"FYRR_PAPERLESS_TOKEN": token}, None, None, None

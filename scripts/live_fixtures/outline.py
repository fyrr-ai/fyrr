"""Discover private collections and give Alice read access to just one."""

import os
import secrets
import subprocess
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

import requests

POSTGRES = (
    "postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325"
)
REDIS = "redis:7.4-bookworm@sha256:19f8c410eb398a34e767a57c9fd37cb9fb6e8c7b34439db8e8b856d861c10669"
OUTLINE = (
    "docker.getoutline.com/outlinewiki/outline:1.13.0@sha256:"
    "4583bb244dbb4464d8a632c75044d3b2f9fe44382b6a4b84d97995f473b823e4"
)

# Bootstrap the workspace without configuring an external identity provider.
BOOTSTRAP = """
const {Team, User, ApiKey} = require("./build/server/models");
const {sequelize} = require("./build/server/storage/database");
(async () => {
    await sequelize.authenticate();
    const team = await Team.create({name: "Fyrr", passkeysEnabled: false});
    const user = (name, role) => User.create({
        teamId: team.id, name, role, email: name + "@example.invalid", lastActiveAt: new Date()
    });
    const owner = await user("owner", "admin");
    const reader = await user("alice", "member");
    const key = await ApiKey.create({name: "index", userId: owner.id});
    console.log(owner.id, reader.id, key.value);
    process.exit(0);
})().catch(error => { console.error(error.name); process.exit(1); });
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args, **env):
        return subprocess.check_output(
            ["docker", *args], env={**os.environ, **env}, text=True, timeout=300
        ).strip()

    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-outline-{work.name}")
        cleanup.callback(docker, "network", "rm", network)

        def start(image, *options, **env):
            flags = [flag for key in env for flag in ("-e", key)]
            container = docker("create", *options, *flags, image, **env)
            cleanup.callback(docker, "rm", "-fv", container)
            docker("start", container)
            return container

        # Share the network namespace so Docker reserves the URL before Outline starts.
        password = secrets.token_hex(32)
        db = start(
            POSTGRES, "--network", network, "-p", "127.0.0.1::3000", POSTGRES_PASSWORD=password
        )
        host = docker("port", db, "3000/tcp")
        url = f"http://{host}"
        start(REDIS, "--network", f"container:{db}")
        docker(
            "exec", db, "sh", "-ec", "until pg_isready -qh 127.0.0.1 -U postgres; do sleep 1; done"
        )
        app = start(
            OUTLINE,
            "--network",
            f"container:{db}",
            NODE_ENV="production",
            SECRET_KEY=secrets.token_hex(32),
            UTILS_SECRET=secrets.token_hex(32),
            DATABASE_URL=f"postgres://postgres:{password}@127.0.0.1:5432/postgres",
            PGSSLMODE="disable",
            REDIS_URL="redis://127.0.0.1:6379",
            URL=url,
            FORCE_HTTPS="false",
            FILE_STORAGE="local",
            ENABLE_UPDATES="false",
            TELEMETRY="false",
        )
        docker(
            "exec",
            app,
            "sh",
            "-ec",
            "until wget -qO- http://127.0.0.1:3000/_health | grep -q OK; do sleep 1; done",
        )
        output = docker("exec", app, "node", "--no-warnings", "-e", BOOTSTRAP)
        owner, user, key = output.splitlines()[-1].split()
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False
        session.headers["Authorization"] = f"Bearer {key}"

        def api(method, **body):
            response = session.post(
                url + "/api/" + method, json=body, timeout=15, allow_redirects=False
            )
            response.raise_for_status()
            return response.json()

        def publish(name, title):
            collection = api("collections.create", name=name, permission=None)["data"]["id"]
            api("documents.create", collectionId=collection, title=title, text=marker, publish=True)
            return collection, title

        shared = publish("Private", "Handbook")
        private = publish("Staff", "Restricted")
        excluded = publish("Archive", "Archived")

        def wait_published(*projects):
            collections = api("collections.list", limit=100)["data"]
            eligible = {
                c["id"] for c in collections if c["ownerId"] is None and c["permission"] is None
            }
            if not {project for project, _ in projects} <= eligible:
                raise AssertionError("expected private non-personal collections")

            # Outline can list a collection before its document appears in the workspace.
            deadline = time.monotonic() + 30
            while True:
                docs = api(
                    "documents.list",
                    statusFilter=["published"],
                    sort="createdAt",
                    direction="ASC",
                    limit=100,
                )["data"]
                published = {
                    (doc["collectionId"], doc["title"]): doc["id"]
                    for doc in docs
                    if marker in doc["text"]
                }
                missing = set(projects) - published.keys()
                if not missing:
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Outline did not publish {sorted(missing)}")
                time.sleep(1)

            # A document invisible to the owner would not test exclude.
            readers = api("documents.users", id=published[excluded])["data"]
            if owner not in {reader["id"] for reader in readers}:
                raise AssertionError("expected a readable excluded document")

        def add_collection():
            added = publish("News", "Update")
            wait_published(shared, private, excluded, added)
            return added

        def restore():
            api("collections.add_user", id=shared[0], userId=user, permission="read")

        def revoke():
            api("collections.remove_user", id=shared[0], userId=user)

        restore()
        wait_published(shared, private, excluded)
        settings = {"api_endpoint": url, "api_key": {"env": "FYRR_OUTLINE_API_KEY"}}
        scope = {"collections": ["*"], "exclude": [excluded[0]]}
        env = {"FYRR_OUTLINE_API_KEY": key}
        control = (f"usr:outline:{host}:{owner}", shared, private, add_collection)
        yield settings, scope, env, f"usr:outline:{host}:{user}", revoke, restore, control

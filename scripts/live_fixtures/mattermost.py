"""Discover a third public Mattermost channel as a non-admin account."""

import secrets
from contextlib import contextmanager
from pathlib import Path

from ._docker import docker, origin, services

POSTGRES = (
    "postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325"
)
MATTERMOST = (
    "mattermost/mattermost-team-edition:11.5.3@sha256:"
    "2d07f61112eae7253da10525dfc314eeeffe7be4dc7ca8071a950eed5abca709"
)


@contextmanager
def fixture(work: Path, marker: str):
    with services(work, "mattermost") as (start, session):
        password = secrets.token_hex(24)
        db = start(POSTGRES, "--network-alias", "db", POSTGRES_PASSWORD=password)
        docker(
            "exec", db, "sh", "-ec", "until pg_isready -qh 127.0.0.1 -U postgres; do sleep 1; done"
        )
        app = start(
            MATTERMOST,
            "-p",
            "127.0.0.1:0:8065",
            MM_SQLSETTINGS_DATASOURCE=f"postgres://postgres:{password}@db/postgres?sslmode=disable",
            MM_SERVICESETTINGS_ENABLEUSERACCESSTOKENS="true",
            MM_LOGSETTINGS_ENABLEDIAGNOSTICS="false",
            MM_LOGSETTINGS_ENABLEFILE="false",
        )
        url = origin(session, app, 8065, "/api/v4/system/ping")

        def post(path, **data):
            response = session.post(
                url + "/api/v4/" + path, json=data, timeout=15, allow_redirects=False
            )
            response.raise_for_status()
            if path == "users/login":
                session.headers["Authorization"] = "Bearer " + response.headers["Token"]
                session.cookies.clear()
            return response.json()

        def user(name):
            password = "Aa1!" + secrets.token_hex(24)
            account = post(
                "users", username=name, email=f"{name}@example.invalid", password=password
            )
            return account["id"], password

        # The first account on a fresh server is the system admin.
        _, admin_password = user("owner")
        post("users/login", login_id="owner", password=admin_password)
        reader, _ = user("alice")
        team = post("teams", name="fyrr", display_name="Fyrr", type="I")["id"]
        post(f"teams/{team}/members", team_id=team, user_id=reader)
        channel = post("channels", team_id=team, name="ops", display_name="Ops", type="O")["id"]
        post(f"channels/{channel}/members", user_id=reader)
        question = post("posts", channel_id=channel, message="What changed?")["id"]
        post("posts", channel_id=channel, root_id=question, message=f"Reply {marker}")
        news = post("channels", team_id=team, name="news", display_name="News", type="O")["id"]
        post(f"channels/{news}/members", user_id=reader)
        post("posts", channel_id=news, message=f"Update {marker}")
        private = post("channels", team_id=team, name="staff", display_name="Staff", type="P")["id"]
        post("posts", channel_id=private, message=f"Private {marker}")
        token = post(f"users/{reader}/tokens", description="Index")["token"]
        denied = session.get(
            f"{url}/api/v4/channels/{private}/posts",
            headers={"Authorization": "Bearer " + token},
            timeout=15,
            allow_redirects=False,
        )
        if denied.status_code not in (403, 404):
            raise AssertionError("Private channel must be inaccessible")

        def add_channel():
            new = post("channels", team_id=team, name="plans", display_name="Plans", type="O")["id"]
            post(f"channels/{new}/members", user_id=reader)
            post("posts", channel_id=new, message=f"Plans {marker}")
            return "plans", "mattermost-window"

        settings = {"api_endpoint": url, "token": {"env": "FYRR_MATTERMOST_TOKEN"}}
        scope = {"team_id": team, "include": ["*"]}
        yield settings, scope, {"FYRR_MATTERMOST_TOKEN": token}, None, None, None, add_channel

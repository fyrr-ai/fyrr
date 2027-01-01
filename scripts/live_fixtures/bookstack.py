"""Discover a new book, exclude one by slug and grant Alice only the shared page."""

import base64
import json
import os
import secrets
import subprocess
from contextlib import ExitStack, contextmanager
from html import escape
from pathlib import Path

import requests

MYSQL = "mysql:8.0.40@sha256:d58ac93387f644e4e040c636b8f50494e78e5afc27ca0a87348b2f577da2b7ff"
BOOKSTACK = (
    "lscr.io/linuxserver/bookstack@sha256:"
    "cf3c407ddca8e1bdfac13d0ef46e9c8cc1ae9972ac4b417a153fc5c7e90b3b78"
)

# BookStack has no REST endpoint for issuing API tokens.
TOKEN = r"""
require "vendor/autoload.php";
$app = require "bootstrap/app.php";
$app->make(Illuminate\Contracts\Console\Kernel::class)->bootstrap();
$user = BookStack\Users\Models\User::where("email", $argv[1])->firstOrFail();
$secret = bin2hex(random_bytes(16));
$token = (new BookStack\Api\ApiToken())->forceFill([
    "name" => "fixture", "user_id" => $user->id, "token_id" => bin2hex(random_bytes(16)),
    "secret" => Illuminate\Support\Facades\Hash::make($secret),
    "expires_at" => now()->addDay(),
]);
$token->saveOrFail();
echo json_encode([$token->token_id, $secret]);
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args, **env):
        return subprocess.check_output(
            ["docker", *args], env={**os.environ, **env}, text=True, timeout=300
        ).strip()

    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-bookstack-{work.name}")
        cleanup.callback(docker, "network", "rm", network)

        def start(image, *args, **env):
            flags = [flag for key in env for flag in ("-e", key)]
            cid = docker("create", "--network", network, *args, *flags, image, **env)
            cleanup.callback(docker, "rm", "-fv", cid)
            docker("start", cid)
            return cid

        password = secrets.token_hex(24)
        db = start(
            MYSQL,
            "--network-alias",
            "db",
            MYSQL_ROOT_PASSWORD=secrets.token_hex(24),
            MYSQL_DATABASE="bookstack",
            MYSQL_USER="book",
            MYSQL_PASSWORD=password,
        )
        docker(
            "exec",
            db,
            "sh",
            "-ec",
            "until mysqladmin ping -h127.0.0.1 -s; do sleep 1; done",
        )
        app = start(
            BOOKSTACK,
            "-p",
            "127.0.0.1::80",
            APP_KEY="base64:" + base64.b64encode(secrets.token_bytes(32)).decode(),
            APP_URL="http://127.0.0.1",
            DISABLE_EXTERNAL_SERVICES="true",
            API_MAX_ITEM_COUNT="2",  # Force both lists across a server-imposed boundary.
            DB_HOST="db",
            DB_DATABASE="bookstack",
            DB_USERNAME="book",
            DB_PASSWORD=password,
        )
        port = int(docker("port", app, "80/tcp").split(":")[-1])
        url = f"http://127.0.0.1:{port}"
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False
        docker(
            "exec",
            app,
            "sh",
            "-ec",
            "until curl -fs http://127.0.0.1/login >/dev/null; do sleep 1; done",
        )

        env = {}

        def token(email, prefix):
            token_id, secret = json.loads(
                docker("exec", "-w", "/app/www", app, "php", "-r", TOKEN, email)
            )
            env[prefix + "_ID"] = token_id
            env[prefix + "_SECRET"] = secret
            return {
                "token_id": {"env": prefix + "_ID"},
                "token_secret": {"env": prefix + "_SECRET"},
            }

        settings = {"api_endpoint": url, **token("admin@admin.com", "FYRR_BOOKSTACK")}
        session.headers["Authorization"] = (
            f"Token {env['FYRR_BOOKSTACK_ID']}:{env['FYRR_BOOKSTACK_SECRET']}"
        )

        def api(method, path, **data):
            response = session.request(
                method,
                url + "/api/" + path,
                json=data,
                timeout=15,
                allow_redirects=False,
            )
            response.raise_for_status()
            return response.json()

        role = api("POST", "roles", display_name="Reader", permissions=["access-api"])["id"]
        email = "alice@example.invalid"
        api("POST", "users", name="Alice", email=email, roles=[role])
        settings["profiles"] = [
            {"user_id": "alice", **token(email, "FYRR_BOOKSTACK_ALICE")},
            {"user_id": "admin", **token("admin@admin.com", "FYRR_BOOKSTACK_ADMIN")},
        ]
        book = api("POST", "books", name="Handbook")["id"]
        html = f"<p>{escape(marker)}</p>"
        page = api("POST", "pages", book_id=book, name="Test", html=html)["id"]

        excluded = api("POST", "books", name="Archive")
        archived = api("POST", "pages", book_id=excluded["id"], name="Archived", html=html)
        # Prove the excluded page is published and readable by the indexing account.
        detail = api("GET", f"pages/{archived['id']}")
        if (
            detail["draft"]
            or detail["book_id"] != excluded["id"]
            or marker not in detail["raw_html"]
        ):
            raise AssertionError("expected a readable archived page")

        private = api("POST", "books", name="Private")["id"]
        api("POST", "pages", book_id=private, name="Restricted", html=html)

        def add_book():
            later = api("POST", "books", name="News")["id"]
            api("POST", "pages", book_id=later, name="Update", html=html)
            return str(later), "Update"

        def grant(view):
            rights = {
                "role_id": role,
                "view": view,
                "create": False,
                "update": False,
                "delete": False,
            }
            api("PUT", f"content-permissions/page/{page}", role_permissions=[rights])

        def revoke():
            grant(False)

        def restore():
            grant(True)

        restore()
        scope = {"books": ["*"], "exclude": [excluded["slug"]]}
        control = (
            "usr:profile:live:admin",
            (str(book), "Test"),
            (str(private), "Restricted"),
            add_book,
        )
        yield settings, scope, env, "usr:profile:live:alice", revoke, restore, control

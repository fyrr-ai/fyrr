"""One MediaWiki page with public read access controlled by LocalSettings.php."""

import secrets
import subprocess
from contextlib import contextmanager
from pathlib import Path

import requests

IMAGE = "mediawiki:1.47.1@sha256:e2e3e9db737b3a24720bd381ebcca2952b211a1637f32a546e426ff4af40efae"
INSTALL = r"""
php maintenance/run.php install --dbtype sqlite --dbpath /tmp --server "$1" \
    --scriptpath="" --pass="$(php -r 'echo bin2hex(random_bytes(24));')" Fyrr Admin
cat >> LocalSettings.php <<'PHP'

$wgGroupPermissions['*']['read'] = !file_exists('/tmp/private');
PHP
php maintenance/run.php edit --user Admin Fixture
"""
BOT = r"""
php maintenance/run.php createAndPromote Reader "$(php -r 'echo bin2hex(random_bytes(24));')"
read -r password
php maintenance/run.php createBotPassword --appid fyrr --grants basic Reader "$password" >/dev/null
"""


@contextmanager
def fixture(work: Path, marker: str, *, bot=False):
    def docker(*args, stdin=None):
        return subprocess.check_output(
            ["docker", *args], input=stdin, text=True, timeout=300
        ).strip()

    container = docker(
        "create", "--label", f"fyrr.fixture={work.name}", "-p", "127.0.0.1::80", IMAGE
    )
    try:
        docker("start", container)
        port = int(docker("port", container, "80/tcp").split(":")[-1])
        url = f"http://127.0.0.1:{port}"
        docker(
            "exec",
            "-i",
            "-u",
            "www-data",
            container,
            "sh",
            "-ec",
            INSTALL,
            "sh",
            url,
            stdin=marker,
        )

        def revoke():
            docker("exec", container, "touch", "/tmp/private")

        def restore():
            docker("exec", container, "rm", "-f", "/tmp/private")

        if bot:
            revoke()
        with requests.Session() as session:
            session.trust_env = False
            response = session.get(
                url + "/api.php",
                params={
                    "action": "query",
                    "titles": "Fixture",
                    "format": "json",
                    "formatversion": 2,
                },
                allow_redirects=False,
                timeout=15,
            )
            response.raise_for_status()

        settings = {
            "api_endpoint": url,
            "script_path": "",
            "contact_email": "fyrr@example.invalid",
        }
        if bot:
            assert response.json()["error"]["code"] == "readapidenied"
            password = secrets.token_hex(16)
            docker(
                "exec", "-i", "-u", "www-data", container, "sh", "-ec", BOT, stdin=password + "\n"
            )
            settings.update(username="Reader@fyrr", password={"env": "FYRR_MEDIAWIKI_PASSWORD"})
            env = {"FYRR_MEDIAWIKI_PASSWORD": password}
            yield settings, {"namespaces": [0]}, env, None, None, None
        else:
            (page,) = response.json()["query"]["pages"]
            scope = {"page_ids": [page["pageid"]]}
            yield settings, scope, {}, "usr:public:live", revoke, restore
    finally:
        docker("rm", "-fv", container)

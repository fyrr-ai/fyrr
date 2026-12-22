"""One MediaWiki page with public read access controlled by LocalSettings.php."""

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


@contextmanager
def fixture(work: Path, marker: str):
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
            (page,) = response.json()["query"]["pages"]

        def revoke():
            docker("exec", container, "touch", "/tmp/private")

        def restore():
            docker("exec", container, "rm", "-f", "/tmp/private")

        settings = {
            "api_endpoint": url,
            "script_path": "",
            "contact_email": "fyrr@example.invalid",
        }
        scope = {"page_ids": [page["pageid"]]}
        yield settings, scope, {}, "usr:public:live", revoke, restore
    finally:
        docker("rm", "-fv", container)

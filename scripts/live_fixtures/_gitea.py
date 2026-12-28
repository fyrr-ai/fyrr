"""Private SQLite-backed Gitea or Forgejo repository with a comment and a Markdown file."""

import base64
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

import requests


@contextmanager
def repository(work: Path, marker: str, name: str, image: str):
    def docker(*args):
        return subprocess.check_output(
            ["docker", *args], text=True, stderr=subprocess.PIPE, timeout=300
        ).strip()

    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-{name}-{work.name}")
        cleanup.callback(docker, "network", "rm", network)
        # Both servers must generate links with the origin Docker assigns at start.
        container = docker(
            "create",
            "--network",
            network,
            "-p",
            "127.0.0.1::3000",
            "-e",
            "INSTALL_LOCK=true",
            "-e",
            "DISABLE_REGISTRATION=true",
            image,
            "sh",
            "-ec",
            "until test -s /tmp/origin; do sleep 0.1; done; "
            'export ROOT_URL="$(cat /tmp/origin)"; exec /usr/bin/s6-svscan /etc/s6',
        )
        cleanup.callback(docker, "rm", "-fv", container)
        docker("start", container)
        url = "http://" + docker("port", container, "3000/tcp")
        docker("exec", container, "sh", "-ec", 'echo "$1" > /tmp/origin', "sh", url)
        docker(
            "exec",
            container,
            "sh",
            "-ec",
            "until wget -qO- http://127.0.0.1:3000/api/v1/version >/dev/null; do sleep 1; done",
        )

        admin = ("exec", "-u", "git", container, name, "admin", "user")
        docker(
            *admin,
            "create",
            "--username",
            "alice",
            "--email",
            "alice@example.invalid",
            "--admin",
            "--random-password",
            "--must-change-password=false",
        )

        def token(label, scopes):
            return docker(
                *admin,
                "generate-access-token",
                "--username",
                "alice",
                "--token-name",
                label,
                "--scopes",
                scopes,
                "--raw",
            )

        with requests.Session() as session:
            session.trust_env = False
            session.headers["Authorization"] = "token " + token(
                "setup", "write:user,write:repository,write:issue"
            )

            def post(path, **data):
                response = session.post(
                    url + "/api/v1/" + path, json=data, timeout=15, allow_redirects=False
                )
                response.raise_for_status()
                return response.json()

            if post("user/repos", name="handbook", private=True)["private"] is not True:
                raise AssertionError("expected a private repository")
            repo = "repos/alice/handbook"
            issue = post(f"{repo}/issues", title="Sample issue")
            post(f"{repo}/issues/{issue['number']}/comments", body=marker)
            content = base64.b64encode(f"# Guide\n{marker}\n".encode()).decode()
            post(f"{repo}/contents/guide.md", content=content, message="Add guide")

        variable = f"FYRR_{name.upper()}_TOKEN"
        settings = {"api_endpoint": url, "token": {"env": variable}}
        scope = {"owner": "alice", "repository": "handbook"}
        env = {variable: token("index", "read:repository,read:issue")}
        yield settings, scope, env, None, None, None

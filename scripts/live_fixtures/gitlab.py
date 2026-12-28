"""Two private projects in a GitLab CE group. The Reporter can read only the subgroup project."""

import secrets
import subprocess
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import requests

IMAGE = (
    "gitlab/gitlab-ce:19.7.0-ce.0@sha256:"
    "ee679d1bf127f7494bf39b8028193b4fab2dc71705856c19fc6f78ef94fc3716"
)
CONFIG = """
external_url File.read('/tmp/origin').strip
nginx['listen_port'] = 80
nginx['custom_gitlab_server_config'] = 'if (-f /tmp/fyrr$uri) { return 403; }'
prometheus_monitoring['enable'] = false
gitlab_rails['usage_ping_enabled'] = false
gitlab_rails['smtp_enable'] = false
gitlab_rails['gitlab_signup_enabled'] = false
puma['worker_processes'] = 0
sidekiq['concurrency'] = 5
gitlab_kas['enable'] = false
"""
BOOTSTRAP = """
root = User.find_by_username('root')
token = root.personal_access_tokens.create!(
  name: 'setup', scopes: [:api], expires_at: Date.current + 2
)
puts token.token
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args):
        output = subprocess.check_output(["docker", *args], text=True, timeout=600)
        return output.strip()

    # GitLab must generate issue URLs with the port Docker assigns at start.
    container = docker(
        "create",
        "--label",
        f"fyrr.fixture={work.name}",
        "--shm-size=256m",
        "-p",
        "127.0.0.1::80",
        "-e",
        f"GITLAB_OMNIBUS_CONFIG={CONFIG}",
        IMAGE,
        "sh",
        "-ec",
        "until test -s /tmp/origin; do sleep 0.2; done; exec /assets/init-container",
    )
    try:
        docker("start", container)
        host = docker("port", container, "80/tcp")
        url = f"http://{host}"
        docker("exec", container, "sh", "-ec", 'echo "$1" > /tmp/origin', "sh", url)
        with requests.Session() as session:
            session.trust_env = False
            readiness = url + "/users/sign_in"
            deadline = time.monotonic() + 600
            while time.monotonic() < deadline:
                try:
                    response = session.get(readiness, timeout=5, allow_redirects=False)
                    if response.status_code == 200:
                        break
                except requests.RequestException:
                    pass
                time.sleep(2)
            else:
                raise TimeoutError("GitLab did not start")

            token = docker("exec", container, "gitlab-rails", "runner", BOOTSTRAP)
            session.headers["PRIVATE-TOKEN"] = token.splitlines()[-1]

            def api(method, route, **body):
                response = session.request(
                    method,
                    url + "/api/v4/" + route,
                    json=body or None,
                    timeout=45,
                    allow_redirects=False,
                )
                response.raise_for_status()
                if response.status_code >= 300:
                    raise RuntimeError("Unexpected GitLab redirect")
                return response.json() if response.content else None

            user = api(
                "POST",
                "users",
                username="alice",
                name="Alice",
                email="alice@example.invalid",
                password=secrets.token_hex(24),
                skip_confirmation=True,
            )["id"]
            group = api("POST", "groups", name="Team", path="team", visibility="private")
            subgroup = api(
                "POST",
                "groups",
                name="Docs",
                path="docs",
                parent_id=group["id"],
                visibility="private",
            )
            other = api(
                "POST", "projects", name="Other", namespace_id=group["id"], visibility="private"
            )
            api("POST", f"projects/{other['id']}/issues", title="Other issue", description=marker)
            project = api(
                "POST",
                "projects",
                name="Handbook",
                path="handbook",
                namespace_id=subgroup["id"],
                visibility="private",
            )
            path = f"projects/{project['id']}"
            issue = api("POST", path + "/issues", title="Sample issue")
            api("POST", f"{path}/issues/{issue['iid']}/notes", body=marker)
            for repo in (project, other):
                api(
                    "POST",
                    f"projects/{repo['id']}/repository/files/guide.md",
                    branch="main",
                    commit_message="Add guide",
                    content=f"# {repo['name']}\n{marker}",
                )
            key = api(
                "POST",
                f"groups/{group['id']}/access_tokens",
                name="index",
                scopes=["read_api"],
                access_level=20,
                expires_at=(datetime.now(UTC).date() + timedelta(days=2)).isoformat(),
            )["token"]

            granted = False

            def restore():
                nonlocal granted
                if not granted:
                    api("POST", path + "/members", user_id=user, access_level=20)
                    granted = True

            def revoke():
                nonlocal granted
                if granted:
                    api("DELETE", f"{path}/members/{user}")
                    granted = False
                    # Keep the sibling listed but refuse its issue feed through both rights runs.
                    denied = f"/tmp/fyrr/api/v4/projects/{other['id']}"
                    docker("exec", container, "mkdir", "-p", denied)
                    docker("exec", container, "touch", denied + "/issues")

            restore()
            yield (
                {"api_endpoint": url, "token": {"env": "FYRR_GITLAB_TOKEN"}},
                {"group_id": group["id"], "prose": True, "comments": True},
                {"FYRR_GITLAB_TOKEN": key},
                f"usr:gitlab:{host}:{user}",
                revoke,
                restore,
            )
    finally:
        docker("rm", "-fv", container)

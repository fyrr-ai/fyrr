"""One Atlassian Data Center server beside its own PostgreSQL."""

import os
import re
import secrets
import subprocess
import time
from contextlib import ExitStack, contextmanager

import requests

POSTGRES = (
    "postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325"
)
# Test licenses for app developers. The Atlassian terms forbid redistributing the keys.
LICENSES = "https://developer.atlassian.com/platform/marketplace/timebomb-licenses-for-testing-server-apps/"


def docker(*args, **env):
    return subprocess.check_output(
        ["docker", *args], env={**os.environ, **env}, text=True, timeout=600
    ).strip()


def poll(ready):
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        try:
            if result := ready():
                return result
        except requests.RequestException:
            pass
        time.sleep(3)
    raise TimeoutError("The Atlassian server did not start")


def license_key(product):
    with requests.Session() as session:
        session.trust_env = False
        page = session.get(LICENSES, timeout=60)
    page.raise_for_status()
    [key] = re.findall(
        rf"<strong>10 user {product} Data Center license, expires in 3 hours</strong></p>"
        r'\s*<pre>(?:(?!<strong>).)*?<code class="bash">([A-Za-z0-9+/=\s]+)</code>',
        page.text,
        re.DOTALL,
    )
    return "".join(key.split())


@contextmanager
def server(work, product, image, port, **env):
    """Yield the server's address, a password for its administrator and the license key."""
    # Downloading the server already accepts the Atlassian Customer Agreement.
    if os.environ.get("FYRR_ACCEPT_ATLASSIAN_DC_TERMS") != "1":
        raise PermissionError(f"{product} requires consent to the Atlassian terms")
    key = license_key(product)
    password = secrets.token_hex(24)
    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-atlassian-{work.name}")
        cleanup.callback(docker, "network", "rm", network)

        def start(image, *options, **env):
            flags = [flag for name in env for flag in ("-e", name)]
            container = docker("create", *options, *flags, image, **env)
            cleanup.callback(docker, "rm", "-fv", container)
            docker("start", container)
            return container

        db = start(
            POSTGRES, "--network", network, "-p", f"127.0.0.1::{port}", POSTGRES_PASSWORD=password
        )
        docker(
            "exec", db, "sh", "-ec", "until pg_isready -qh 127.0.0.1 -U postgres; do sleep 1; done"
        )
        start(
            image,
            "--network",
            f"container:{db}",
            ATL_JDBC_URL="jdbc:postgresql://127.0.0.1:5432/postgres",
            ATL_JDBC_USER="postgres",
            ATL_JDBC_PASSWORD=password,
            ATL_LICENSE_KEY=key,  # Jira ignores it and asks in its setup wizard.
            **env,
        )
        yield "http://" + docker("port", db, f"{port}/tcp"), password, key

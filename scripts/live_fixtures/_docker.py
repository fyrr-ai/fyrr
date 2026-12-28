"""Disposable containers and a proxy-free HTTP session for a live fixture."""

import os
import subprocess
import time
from contextlib import ExitStack, contextmanager

import requests


def docker(*args, **env):
    return subprocess.check_output(
        ["docker", *args], env={**os.environ, **env}, text=True, stderr=subprocess.PIPE, timeout=600
    ).strip()


@contextmanager
def services(work, name):
    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-{name}-{work.name}")
        cleanup.callback(docker, "network", "rm", network)

        def start(image, *options, **env):
            flags = [flag for key in env for flag in ("-e", key)]
            container = docker(
                "create", "--network", network, "--log-driver=none", *options, *flags, image, **env
            )
            cleanup.callback(docker, "rm", "-fv", container)
            docker("start", container)
            return container

        session = cleanup.enter_context(requests.Session())
        session.trust_env = False
        yield start, session


def origin(session, container, port, path):
    url = "http://" + docker("port", container, f"{port}/tcp")
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        try:
            if session.get(url + path, allow_redirects=False, timeout=5).status_code == 200:
                return url
        except (requests.ConnectionError, requests.Timeout):
            pass
        time.sleep(1)
    raise TimeoutError("Service did not start")

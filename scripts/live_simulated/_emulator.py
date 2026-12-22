"""A public emulator behind a stand-in, which checks the token and the reader's access."""

import subprocess
import time
from contextlib import contextmanager

import requests

# The stand-in frames the body itself.
FRAMING = {"connection", "content-length", "content-type", "keep-alive", "transfer-encoding"}


@contextmanager
def emulator(work, port, image, *command, env=()):
    """Run `image` and yield `call(method, path, ...)`, which returns status, body and headers."""

    def docker(*args):
        output = subprocess.check_output(["docker", *args], text=True, timeout=600)
        return output.strip()

    options = ["--label", f"fyrr.fixture={work.name}", "-p", f"127.0.0.1::{port}"]
    for value in env:
        options += ["-e", value]
    container = docker("create", *options, image, *command)
    try:
        docker("start", container)
        url = "http://" + docker("port", container, f"{port}/tcp")
        with requests.Session() as session:
            session.trust_env = False
            session.headers["Accept-Encoding"] = "identity"

            def call(method, path, **options):
                response = session.request(
                    method, url + path, timeout=30, allow_redirects=False, **options
                )
                headers = {
                    name: value
                    for name, value in response.headers.items()
                    if name.lower() not in FRAMING
                }
                return response.status_code, response.content, headers

            deadline = time.monotonic() + 60
            while True:
                try:
                    call("GET", "/")
                    break
                except requests.ConnectionError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.2)
            yield call
    finally:
        docker("rm", "-fv", container)

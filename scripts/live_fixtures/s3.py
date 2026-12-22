"""S3 compatibility coverage only. RustFS cannot verify AWS IAM."""

import os
import secrets
import subprocess
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def fixture(work, marker):
    def run(action):
        return subprocess.check_output(
            [Path(__file__).resolve().parents[1] / "s3-fixture", action],
            env=env,
            text=True,
            timeout=180,
        )

    env = {**os.environ, "FYRR_FIXTURE_ID": "live-" + secrets.token_hex(8)}
    try:
        run("start")
        values = dict(
            line.removeprefix("export FYRR_TEST_S3_").split("=", 1)
            for line in run("env").splitlines()
            if line.startswith("export FYRR_TEST_S3_")
        )
        endpoint, bucket = values["ENDPOINT"], values["BUCKET"]
        subprocess.run(
            [
                "curl",
                "-q",
                "--noproxy",
                "*",
                "-fsS",
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--config",
                "-",
                "-X",
                "PUT",
                f"{endpoint}/{bucket}/notes/test.md",
                "--data-binary",
                marker,
            ],
            input=f'user = "{values["ACCESS_KEY_ID"]}:{values["SECRET_ACCESS_KEY"]}"\n',
            text=True,
            check=True,
            timeout=30,
        )
        settings = {
            "api_endpoint": endpoint,
            "access_key_id": {"env": "KEY"},
            "secret_access_key": {"env": "SECRET"},
        }
        keys = {"KEY": values["ACCESS_KEY_ID"], "SECRET": values["SECRET_ACCESS_KEY"]}
        yield settings, {"bucket": bucket, "prefix": "notes/"}, keys, None, None, None
    finally:
        run("stop")

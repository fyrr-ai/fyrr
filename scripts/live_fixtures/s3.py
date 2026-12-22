"""S3 compatibility coverage only. RustFS cannot verify AWS IAM."""

import json
import os
import secrets
import subprocess
from contextlib import contextmanager
from pathlib import Path

import requests
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials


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
        accounts = {
            "root": Credentials(values["ACCESS_KEY_ID"], values["SECRET_ACCESS_KEY"]),
            "indexer": Credentials("indexer", secrets.token_hex(20)),
            "alice": Credentials("alice", secrets.token_hex(20)),
        }

        def call(account, method, path, body=""):
            signed = AWSRequest(method=method, url=endpoint + path, data=body)
            S3SigV4Auth(accounts[account], "s3", "us-east-1").add_auth(signed)
            with requests.Session() as session:
                session.trust_env = False
                return session.request(
                    method,
                    signed.url,
                    data=body,
                    headers=dict(signed.headers),
                    timeout=30,
                    allow_redirects=False,
                )

        def setup(path, body=""):
            if call("root", "PUT", path, body).status_code != 200:
                raise RuntimeError("RustFS setup failed")

        # https://docs.rustfs.com/administration/iam/policies
        admin = "/rustfs/admin/v3"

        def attach(user, policy):
            query = f"isGroup=false&policyName={policy}&userOrGroup={user}"
            setup(f"{admin}/set-user-or-group-policy?{query}")

        key = f"{bucket}/notes/test.md"
        setup("/" + key, marker)
        bucket_only = {
            "Effect": "Allow",
            "Action": ["s3:ListBucket"],
            "Resource": [f"arn:aws:s3:::{bucket}"],
        }
        object_read = {
            "Effect": "Allow",
            "Action": ["s3:GetObject"],
            "Resource": [f"arn:aws:s3:::{key}"],
        }
        for policy, statements in {
            "list": [bucket_only],
            "read": [bucket_only, object_read],
        }.items():
            document = {"Version": "2012-10-17", "Statement": statements}
            setup(f"{admin}/add-canned-policy?name={policy}", json.dumps(document))
        for user in ("indexer", "alice"):
            account = {"secretKey": accounts[user].secret_key, "status": "enabled"}
            setup(f"{admin}/add-user?accessKey={user}", json.dumps(account))
        attach("indexer", "read")

        def get(user, path):
            response = call(user, "GET", path)
            return response.status_code, response.content

        # The listing includes the ETag and modification time that identify the revision.
        listing = f"/{bucket}?list-type=2&prefix=notes%2F"
        original = get("indexer", listing)
        if original[0] != 200:
            raise AssertionError("Indexer cannot list the bucket")

        def check_access(allowed):
            content = (200, marker.encode())
            if get("indexer", "/" + key) != content or any(
                get(user, listing) != original for user in ("indexer", "alice")
            ):
                raise AssertionError("Indexed object changed")
            result = get("alice", "/" + key)
            if (allowed and result != content) or (not allowed and result[0] != 403):
                raise AssertionError("Unexpected S3 object visibility")

        def revoke():
            attach("alice", "list")
            check_access(False)

        def restore():
            attach("alice", "read")
            check_access(True)

        restore()
        keys = {}

        def account_settings(user):
            key = f"FYRR_S3_{user.upper()}_KEY"
            secret = f"FYRR_S3_{user.upper()}_SECRET"
            keys[key] = accounts[user].access_key
            keys[secret] = accounts[user].secret_key
            return {"access_key_id": {"env": key}, "secret_access_key": {"env": secret}}

        settings = {
            "api_endpoint": endpoint,
            **account_settings("indexer"),
            "profiles": [{"user_id": "alice", **account_settings("alice")}],
        }
        scope = {"bucket": bucket, "prefix": "notes/"}
        yield settings, scope, keys, "usr:profile:live:alice", revoke, restore
    finally:
        run("stop")

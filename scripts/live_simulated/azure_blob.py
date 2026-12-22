"""One blob in Azurite (92 MB to download).

Azurite does not check who owns an Entra token or which roles the owner has. The stand-in in front
of it decides about access, so this proves nothing about Entra or Azure RBAC.

https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
https://learn.microsoft.com/en-us/rest/api/storageservices/get-blob
https://learn.microsoft.com/en-us/rest/api/storageservices/create-account-sas
https://learn.microsoft.com/en-us/troubleshoot/azure/azure-storage/blobs/authentication/storage-troubleshoot-403-errors
"""

import base64
import hashlib
import hmac
import secrets
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

from ._emulator import emulator
from ._provider import ALICE, INDEXER, provider

IMAGE = (
    "mcr.microsoft.com/azure-storage/azurite:3.38.0@sha256:"
    "c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec"
)
COMMAND = ("azurite-blob", "--blobHost", "0.0.0.0", "--inMemoryPersistence", "--disableTelemetry")
ACCOUNT = "examplenotes"
BLOB = "/team-docs/notes/Notes.md"
DENIED = "This request is not authorized to perform this operation using this permission."
LIST = {"restype": "container", "comp": "list"}


def account_sas(key):
    """Sign requests to Azurite. It refuses bearer tokens over HTTP."""
    expiry = (datetime.now(UTC) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    sas = {"sp": "rlcw", "ss": "b", "srt": "co", "se": expiry, "sv": "2023-11-03"}
    fields = [ACCOUNT, sas["sp"], sas["ss"], sas["srt"], "", expiry, "", "", sas["sv"], "", ""]
    signature = hmac.new(key, "\n".join(fields).encode(), hashlib.sha256).digest()
    return {**sas, "sig": base64.b64encode(signature).decode()}


def error(status, code, message):
    body = f'<?xml version="1.0" encoding="utf-8"?><Error><Code>{code}</Code><Message>{message}'
    return status, f"{body}</Message></Error>".encode(), {"x-ms-error-code": code}


@contextmanager
def fixture(work, marker):
    key = secrets.token_bytes(64)
    sas = account_sas(key)
    accounts = f"AZURITE_ACCOUNTS={ACCOUNT}:{base64.b64encode(key).decode()}"
    with emulator(work, 10000, IMAGE, *COMMAND, env=[accounts]) as call:

        def answer(request):
            headers = {name: request.headers.get(name) for name in ("x-ms-version", "x-ms-date")}
            if not all(headers.values()):
                return error(400, "MissingRequiredHeader", "A required header was missing.")
            listing = request.path == "/team-docs" and LIST.items() <= request.query.items()
            extra = request.query.keys() - {*LIST, "prefix", "marker", "maxresults"}
            if request.method != "GET" or extra or not (listing or request.path == BLOB):
                return error(400, "InvalidUri", "The requested URI is not valid.")
            if not request.allowed:
                return error(403, "AuthorizationPermissionMismatch", DENIED)
            headers |= {"Host": request.headers["Host"]}
            headers |= {"If-Match": request.headers.get("If-Match")}
            status, body, sent = call(
                "GET", f"/{ACCOUNT}{request.path}", params=request.query | sas, headers=headers
            )
            # Azurite has the account in the path. Azure has it in the host name.
            return status, body.replace(f'/{ACCOUNT}"'.encode(), b'/"', 1), sent

        blob = {"x-ms-blob-type": "BlockBlob", "Content-Type": "text/markdown"}
        for path, query, options in (
            ("/team-docs", {"restype": "container"}, {}),
            (BLOB, {}, {"data": marker, "headers": blob}),
        ):
            if call("PUT", f"/{ACCOUNT}{path}", params=query | sas, **options)[0] != 201:
                raise RuntimeError("Azurite setup failed")
        with provider(answer) as service:
            settings = {
                "api_endpoint": service.endpoint,
                "access_token": {"env": INDEXER},
                "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
            }
            scope = {"container": "team-docs", "prefix": "notes/"}
            reader = "usr:profile:live:alice"
            yield settings, scope, service.env, reader, service.revoke, service.restore

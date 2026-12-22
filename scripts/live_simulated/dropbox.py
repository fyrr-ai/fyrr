"""One text file in a shared Dropbox folder. API and content host share this origin.

https://docs.dropboxapi.com/dropbox-api/api-reference/user-endpoints/files/list-folder
https://docs.dropboxapi.com/dropbox-api/api-reference/user-endpoints/files/download
https://docs.dropboxapi.com/dropbox-api/docs/technical-reference/request-response-formats
"""

import json
from contextlib import contextmanager
from hashlib import sha256

from ._provider import ALICE, INDEXER, provider


@contextmanager
def fixture(work, marker):
    folder = "/Team Notes"
    data = marker.encode()
    file = {
        "name": "Release.txt",
        "id": "id:q7RtYw2_u-IAAAAAAAAABg",
        "client_modified": "2026-03-01T10:00:00Z",
        "server_modified": "2026-03-01T10:00:05Z",
        "rev": "0164f2a9c3d5e7b0000000",
        "size": len(data),
        "path_lower": "/team notes/release.txt",
        "path_display": "/Team Notes/Release.txt",
        "sharing_info": {"read_only": False, "parent_shared_folder_id": "73519046285"},
        "is_downloadable": True,
        "content_hash": sha256(sha256(data).digest()).hexdigest(),
    }
    listing = {
        "entries": [{".tag": "file", **file}],
        "cursor": "AAGx4Kp9sLm2QvTz7WnYb3",
        "has_more": False,
    }

    def answer(request):
        kind = request.headers.get("Content-Type")
        call = request.method, request.path, kind
        if call == ("POST", "/2/files/list_folder", "application/json"):
            argument = json.loads(request.body)
            valid = argument == {"path": folder, "recursive": False}
            found = 200, listing
        elif call == ("POST", "/2/files/download", None) and not request.body:
            argument = json.loads(request.headers["Dropbox-API-Arg"])
            valid = argument == {"path": file["id"]}
            found = 200, data, {"Dropbox-API-Result": json.dumps(file)}
        else:
            return 400, b"Error in call to API function"
        if valid and request.allowed:
            return found
        error = {".tag": "path", "path": {".tag": "not_found"}}
        return 409, {"error_summary": "path/not_found/...", "error": error}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        reader = "usr:profile:live:alice"
        scope = {"folder_path": folder}
        yield settings, scope, service.env, reader, service.revoke, service.restore

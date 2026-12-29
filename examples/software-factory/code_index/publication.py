"""Feed the publication replay from a loopback GitHub in the locked connector environment."""

import json
import os
import sys
from pathlib import Path

from fyrr_connectors.github.client import ApiError
from fyrr_connectors.github.tree import eligible

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "connectors/tests/github"))
from fake_github import FakeGitHub, FakeServer  # type: ignore[import-not-found]
from github_kit import Index  # type: ignore[import-not-found]

PATHS = ("*.py", "*.rs", "*.ts")


def producer(world):
    index = Index(world, mode="sync")
    index.settings["api_endpoint"] = world.origin
    index.scope["repositories"] = [
        dict(
            pattern="*",
            branch="main",
            issues=False,
            pull_requests=False,
            prose=False,
            code=True,
            code_paths=list(PATHS),
        )
    ]
    return index


def scan(world, index, request):
    if "readers" in request:
        world.acls[1].clear()
        for user in request["readers"]:
            world.collaborator(1, user)
        [grant] = [g for batch in index.run("permissions") for g in batch.container_grants]
        return {"readers": grant.readers}

    if "files" in request:
        world.branch(1, request["files"], parents=[world.heads[1, "main"]])
    if "force" in request:
        world.heads[1, "main"] = request["force"]
    if request.get("delete"):
        del world.heads[1, "main"]

    # Compare the connector's incremental view with the independent frozen Git manifest.
    head = world.heads.get((1, "main"))
    manifest = world.commits[head] if head is not None else {}
    expected = {
        path: sha
        for path, sha in manifest.items()
        if eligible(path, prose=False, code=True, code_paths=PATHS)
    }
    if "fail" in request:
        blob = expected[request["fail"]]
        world.fail(f"/repos/{world.repos[1]['full_name']}/git/blobs/{blob}", 404)
    try:
        changes = index.sync()
    except ApiError as error:
        if error.status != 404 or "fail" not in request:
            raise
        return {"head": head, "expected": None, "files": {}}

    files = {}
    for doc in index.published.values():
        meta = doc["metadata"]["connector_map"]
        assert meta["extraction_status"] == "parsed"
        files[meta["path"]] = (meta["blob_sha"], [s["text"] for s in doc["sections"]])
    return {"head": head, "expected": expected, "files": files, "changes": len(changes)}


def main():
    with FakeServer(FakeGitHub()) as server:
        world = server.world
        os.environ["FYRR_TEST_GITHUB_KEY"] = world.key
        index = producer(world)
        for line in sys.stdin:
            request = json.loads(line)
            if request.get("rebuild"):
                index = producer(world)
            world.requests.clear()
            result = scan(world, index, request)
            result["github"] = len(world.requests)
            result["blobs"] = sum("/git/blobs/" in path for _, path, _ in world.requests)
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()

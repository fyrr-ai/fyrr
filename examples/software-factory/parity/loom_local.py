"""Run the pinned Loom server and index in one isolated process owning chDB."""

import argparse
import asyncio
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from pathlib import Path


def repository(namespace, files):
    checkout = Path.cwd() / namespace
    checkout.mkdir()
    mirror = Path.cwd() / "mirrors" / (namespace + ".git")

    def git(*args):
        return subprocess.check_output(["git", "-C", checkout, *args])

    git("init", "-q", "-b", "main")
    for path, text in files.items():
        target = checkout / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(text.encode())
    git("add", "-f", ".")
    git("-c", "user.name=Fixture", "-c", "user.email=test@example.org", "commit", "-qm", "Fixture")
    git("clone", "--bare", "-q", ".", mirror)
    sha = git("rev-parse", "HEAD").decode().strip()
    if any(git("show", f"{sha}:{path}") != text.encode() for path, text in files.items()):
        raise ValueError("fixture blob changed")
    return dict(
        org="parity",
        namespace=namespace,
        repo="parity/" + namespace,
        forge="git",
        git_branch="main",
        git_remote=str(checkout),
        git_dir=str(mirror),
    ), sha


async def probe(client, trees, heads):
    from server.auth.jwt import mint_token
    from server.cli.code import _add_backfill_parser, _backfill

    parser = argparse.ArgumentParser()
    _add_backfill_parser(parser.add_subparsers())
    seconds = {}
    for ns, sha in heads.items():
        args = parser.parse_args(
            ["backfill", "--org", "parity", "--namespace", ns, "--workers", "1", "--commit", sha]
        )
        started = time.monotonic()
        if await _backfill(args):
            raise RuntimeError("Loom backfill failed")
        seconds[ns] = time.monotonic() - started

    tokens = [
        mint_token(
            subject=f"sa:reader{i}",
            org="parity",
            namespaces=scope,
            roles=["viewer"],
            ttl_seconds=1800,
            is_service_account=True,
        )
        for i, scope in enumerate((list(trees), ["matrix"]))
    ]
    retries = 0

    async def call(token, ns, op, **args):
        nonlocal retries
        for attempt in range(6):
            response = await client.post(
                "/v1/code." + op,
                json=dict(org="parity", namespace=ns, **args),
                headers={"Authorization": "Bearer " + token},
            )
            if response.status_code != 429 or attempt == 5:
                return response.status_code, response.json()
            retries += 1
            await asyncio.sleep(response.json()["detail"]["retry_after_s"])

    listing = await call(tokens[0], "matrix", "files", glob="**/*", limit=500)
    results = {}
    for ns, files in trees.items():
        results[ns] = {}
        for path, text in files.items():
            pairs = []
            for token in tokens:
                grep = await call(
                    token,
                    ns,
                    "grep",
                    pattern="Needle" if ns == "matrix" else "ForbiddenContent",
                    path_prefix=path,
                    path_globs=[path],
                    limit=2,
                    include_body=False,
                    include_lessons=False,
                )
                read = await call(
                    token,
                    ns,
                    "read",
                    path=path,
                    start_line=1,
                    end_line=len(text.splitlines()),
                    expected_commit=heads[ns],
                )
                pairs.append([grep, read])
            results[ns][path] = pairs
    return dict(
        listing=listing, results=results, commits=heads, index_seconds=seconds, retries=retries
    )


async def main():
    trees = json.load(sys.stdin)
    entries, commits = zip(*(repository(ns, files) for ns, files in trees.items()), strict=True)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        os.environ.update(
            LOOM_ENV_FILE="",
            LOOM_SETTINGS_FILE="",
            LOOM_CODE_INTEL_ENABLED="true",
            LOOM_SHUTDOWN_READY_DELAY_S="0",
            LOOM_INSTANCE_LABEL="parity:local",
            LOOM_STORAGE="chdb",
            LOOM_CHDB_PATH=str(Path.cwd() / "db"),
            LOOM_BIND_HOST="127.0.0.1",
            LOOM_PUBLIC_BASE_URL=url,
            LOOM_AUTH_REQUIRED="true",
            LOOM_SELF_SIGNUP="off",
            LOOM_JWT_SECRET=secrets.token_hex(32),
            LOOM_SEALING_SECRET=secrets.token_hex(32),
            LOOM_BACKGROUND_WORKERS="off",
            LOOM_ASSISTANT_ENABLED="false",
            LOOM_LLM_PROVIDER="none",
            LOOM_EMBEDDING_MODEL="fake-ngram-1024",
            LOOM_OUTBOUND_HOSTS_MODE="enforce",
            LOOM_OUTBOUND_HOSTS_IMPLICIT="false",
            LOOM_ADOPTION_TELEMETRY_ENABLED="false",
            LOOM_CODE_ORG="parity",
            LOOM_CODE_NAMESPACE="matrix",
            LOOM_CODE_REPOS_ROOT=str(Path.cwd() / "mirrors"),
            LOOM_CODE_REPOS_JSON=json.dumps(entries),
            LOOM_CODE_SQL_STATEMENT_RECORDS="true",
            LOOM_CODE_PY_SQL_ISLANDS="true",
            LOOM_CODE_SHELL_ISLANDS="true",
            LOOM_CODE_HOST_ISLANDS="true",
        )
        sys.path.insert(0, sys.argv[1])
        import httpx
        import uvicorn
        from server.main import app

        server = uvicorn.Server(uvicorn.Config(app, lifespan="on", access_log=False))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            while not server.started:
                if serving.done():
                    raise RuntimeError("Loom startup failed")
                await asyncio.sleep(0.1)
            async with httpx.AsyncClient(base_url=url, timeout=90, trust_env=False) as client:
                data = await probe(client, trees, dict(zip(trees, commits, strict=True)))
            Path("responses.json").write_text(json.dumps(data))
        finally:
            server.should_exit = True
            await serving


if __name__ == "__main__":
    asyncio.run(main())

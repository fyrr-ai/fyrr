"""Local code-index replay. Only synthetic GitHub and loopback HTTP services."""

import json
import os
import resource
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from functools import partial
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "connectors/tests/github")]
from benchlib import Server, free_addresses  # type: ignore[import-not-found]  # noqa: E402
from fake_github import FakeGitHub, FakeServer  # type: ignore[import-not-found]  # noqa: E402

FILES: dict[str, str | bytes] = {
    "src/a.rs": "struct Mug;\nimpl Mug { fn tealeaves(&self) {} }\n",
    "src/b.py": "# 🍵\ndef refill():\n    return 'čaj cinderwalnut'\n",
    "src/c.ts": "export class Kettle { simmer() { return '茶' } }",
    "src/App.kt": "class Čaj",
    "src/Program.cs": "class Cup {}",
    "src/index.php": "<?php echo '茶';",
    "src/App.vue": "<template>茶</template>",
    "src/run": "#!/usr/bin/env python3\nprint('茶')",
    "src/Dockerfile": "FROM scratch",
    "src/x.odd": "葉 🌿",
    "src/binary": b"x\0y",
    "src/generated/a.rs": "fn excludedterm() {}",
}


@contextmanager
def instance(folder, source="", *, binary=None, calls=None, env=None):
    """A caller that passes its own `env` can read the keys from it."""
    port, admin, second_port = free_addresses(3)
    env = {} if env is None else env
    env.update(os.environ, VIRTUAL_ENV=str(ROOT / "connectors/.venv"))
    for name in ("HASH", "ENC", "ADMIN", "WRITE", "A", "B"):
        env[name] = ("fyrr_key_" if name in ("WRITE", "A", "B") else "") + secrets.token_hex(32)
    config = folder / "config.toml"
    config.write_text(f"""
[namespace]
name='code'
[namespace.write_api]
open=false
[storage]
uri='file://{folder}/storage'
[identity]
hashing_key={{env='HASH'}}
encryption_key={{env='ENC'}}
[[identity.api_keys]]
name='writer'
key={{env='WRITE'}}
roles=['write']
[[identity.api_keys]]
name='first'
key={{env='A'}}
readers=['usr:github.com:7']
[[identity.api_keys]]
name='second'
key={{env='B'}}
readers=['usr:github.com:8']
[writer.serve.admin]
listen='{admin}'
operator_token={{env='ADMIN'}}
[reader]
mirror_path='{folder}/mirror'
mirror_max_bytes=1073741824
[reader.http]
listen='{port}'
public_url='http://{port}/mcp'
user_requests_per_minute=10000
{source}
""")
    command = [Path(binary or sys.argv[1]).resolve(), "--config", config]
    processes = ExitStack()
    running = {}

    def cli(*args):
        return subprocess.check_output([*command, "writer", *args], env=env, text=True)

    def stop(process):
        process.terminate()
        try:
            process.wait(30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def start(role, reader_binary=None):
        if (role, reader_binary) in running:  # A second start is a restart.
            stop(running[role, reader_binary])
        cmd, address = command, port
        if reader_binary:
            address = second_port
            second = folder / "second.toml"
            second.write_text(
                config.read_text().replace(port, address).replace("/mirror'", "/second'")
            )
            cmd = [Path(reader_binary).resolve(), "--config", second]
        args = [role, "serve"] + (["--jobs", "1"] if role == "writer" else [])
        process = subprocess.Popen([*cmd, *args], env=env, stdout=subprocess.DEVNULL)
        running[role, reader_binary] = process
        processes.callback(stop, process)
        return partial(post, address=address)

    def post(route, body, key="A", *, address=port):
        server = Server(admin if key == "WRITE" else address)
        for _ in range(150):
            try:
                status, result, _ = server.call(
                    "POST",
                    f"/v1/namespaces/code/{route}",
                    env[key],
                    json.dumps(body).encode() if body is not None else None,
                )
                if calls is not None:
                    calls[route] += 1
                if status != 503:
                    assert status == 200, (status, result)
                    return result
            except ConnectionRefusedError:
                pass
            time.sleep(0.1)
        raise TimeoutError(route)

    with processes:
        cli("keys")
        cli("namespace", "create")
        yield cli, start, post


def lifecycle(folder, world):
    os.environ["FAKE_KEY"] = world.key
    source = f"""
[[sources]]
id='github'
type='github'
permissions='sync'
intervals={{permissions='15m',members='15m'}}
[sources.settings]
app_id=10
installation_id=20
account_id=30
private_key={{env='FAKE_KEY'}}
api_endpoint='{world.origin}'
[[sources.scope.repositories]]
id=1
branch='main'
code=true
code_paths=['src/*']
code_exclude=['src/generated/*']
issues=false
pull_requests=false
prose=false
"""
    with instance(folder, source) as (cli, start, post):
        files = FILES.copy()
        world.branch(1, files)
        world.collaborator(1, 7)

        def sync(step, blobs, changes, *kinds):
            world.requests.clear()
            before = time.monotonic()
            report = cli("sync", "github", *(a for kind in kinds for a in ("--kind", kind)))
            stats = json.loads(report)["stats"]
            assert (stats["upserts"], stats["deletes"]) == changes, stats
            count = sum("/git/blobs/" in p for _, p, _ in world.requests)
            assert count == blobs, count
            if step == "edit":
                # Exit after staging, then restart against the durable pending view.
                assert hits("cinderwalnut") and not hits("olivewillow")
                retry = json.loads(cli("sync", "github", "--kind", "content"))
                assert not retry["stats"]["upserts"]
            publication = json.loads(cli("commit"))["publication_id"]
            print(
                step,
                dict(
                    requests=len(world.requests),
                    blobs=count,
                    batches=stats["batches"],
                    changes=changes,
                    rows=stats["sections"],
                    bytes=stats["text_bytes"],
                    commit_ms=round(1000 * (time.monotonic() - before)),
                    peak_child_kib=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
                ),
            )
            return publication

        def hits(q, key="A"):
            return post("query", dict(query=q, limit=3, text_hits=3, consistency="strong"), key)[
                "hits"
            ]

        def fetch(root, key="A"):
            return post("fetch", dict(source_id="github", root_id=root, consistency="strong"), key)

        initial = sync("load", 11, (11, 0), "permissions", "members", "content")
        start("reader")
        [hit] = hits("cinderwalnut")
        root = hit["root_id"]
        [doc] = fetch(root)["documents"]
        original = files["src/b.py"]
        assert isinstance(original, str)
        record = doc["connector_map"]["sections"][1]
        span = record["code_symbol"]["source_span"]
        assert (span["start_line"], span["end_line"]) == (2, 3)
        assert (
            original.encode()[span["start_byte"] : span["end_byte"]].decode()
            == doc["records"][1]["text"].rstrip()
        )
        assert "čaj" in doc["records"][1]["text"]
        assert not hits("excludedterm") and not hits("cinderwalnut", "B")
        world._tick += 1
        assert sync("idle", 0, (0, 0), "content") == initial
        files["src/b.py"] = original.replace("cinderwalnut", "olivewillow")
        world.branch(1, files)
        sync("edit", 1, (1, 0), "content")
        assert not hits("cinderwalnut") and hits("olivewillow")
        files["src/čaj.py"] = files.pop("src/b.py")
        world.branch(1, files)
        sync("rename", 1, (1, 1), "content", "permissions")
        [moved] = hits("olivewillow")
        assert moved["root_id"] != root and "olivewillow" not in str(fetch(root))
        del files["src/čaj.py"]
        world.branch(1, files)
        sync("delete", 0, (0, 1), "content")
        assert not hits("olivewillow") and not fetch(moved["root_id"])["documents"]
        [ts] = hits("simmer")
        world.acls[1].clear()
        world.collaborator(1, 8)
        sync("revoke", 0, (0, 0), "permissions")
        assert not hits("simmer") and hits("simmer", "B")
        assert not fetch(ts["root_id"])["documents"]

        def snapshot():
            from fyrr_connectors.github.tree import FileRef

            texts = {}
            for path, content in files.items():
                if "generated/" in path:
                    continue
                identity = FileRef(1, "main", path, "", "", None).root
                [visible] = fetch(identity, "B")["documents"]
                assert not fetch(identity, "A")["documents"]
                metadata = visible["connector_map"]
                texts[path] = [row["text"] for row in visible["records"]]
                if isinstance(content, bytes):
                    assert metadata["reason"] == "binary" and texts[path] == ["binary"]
                else:
                    assert "".join(texts[path]) == content
                    for part, section in zip(texts[path], metadata["sections"], strict=True):
                        span = section["source_span"]
                        assert (
                            content.encode()[span["start_byte"] : span["end_byte"]] == part.encode()
                        )
            return texts

        before = snapshot()
    # Rebuild a fresh namespace from the same authorized snapshot.
    clean = folder / "clean"
    clean.mkdir()
    with instance(clean, source) as (cli, start, post):
        sync("rebuild", 10, (10, 0), "permissions", "members", "content")
        start("reader")
        assert before == snapshot()
        assert not hits("olivewillow", "B") and not hits("simmer")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, FakeServer(FakeGitHub()) as server:
        lifecycle(Path(tmp), server.world)

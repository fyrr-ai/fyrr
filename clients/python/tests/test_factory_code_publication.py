"""GitHub trees, a real writer, two independent mirrors and two caller identities."""

import inspect
import json
import os
import socket
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest

from fyrr_client import Client, FyrrError

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_publication import File, Source, Unavailable  # type: ignore[import-not-found]


@pytest.fixture
def deployment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Deployment]:
    # Extend the guide fixture only here. Both mirrors share the writer's keys and store.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    monkeypatch.setenv("SECOND", str(port))
    monkeypatch.setenv("COUNTERS", str(tmp_path))
    monkeypatch.setenv("FYRR_OBJECT_STORE_DIAGNOSTICS", str(tmp_path / "objects"))
    reader = ROOT / "target/ci-build/reader/fyrr"
    # Standalone guide runs can still use the full binary for both mirrors.
    default = str(reader) if reader.exists() or os.getenv("FYRR_CI_PREBUILT") else "fyrr"
    monkeypatch.setenv("SECOND_BIN", os.getenv("FYRR_READER_BIN", default))
    start = r"""
python3() {
    if [[ $1 == examples/quickstart/toy-embeddings.py ]]; then
        shift
        exec python3 -c '
import runpy, sys, os
def count(frame, event, arg):
    if event == "call" and frame.f_code.co_name == "do_POST":
        with open(os.environ["COUNTERS"] + "/provider", "ab") as out:
            out.write(b".")
sys.setprofile(count)
runpy.run_path("examples/quickstart/toy-embeddings.py")
' "$@"
    else
        command python3 "$@"
    fi
}
source examples/guides/start || exit 1
sed -e "s/:$reader_port/:$SECOND/g" -e 's|/mirror"|/second"|' \
    "$FYRR_CONFIG" > "$FYRR_GUIDE_DIR/second.toml"
"$SECOND_BIN" --config "$FYRR_GUIDE_DIR/second.toml" reader serve >&2 &
FYRR_GUIDE_PIDS+=("$!")
for _ in $(seq 1 100); do
    curl -fsS -o /dev/null "http://127.0.0.1:$SECOND/readyz" 2>/dev/null && break
    sleep 0.1
done
echo "http://127.0.0.1:$SECOND" > "$COUNTERS/url"
"""
    command = conftest.START.replace("source examples/guides/start || exit 1;", start)
    monkeypatch.setattr(conftest, "START", command)
    yield from inspect.unwrap(conftest.deployment)()


@pytest.fixture
def producer() -> Iterator[subprocess.Popen[str]]:
    # Keep Tree-sitter and the GitHub SDK in their own locked environment.
    script = ROOT / "examples/software-factory/code_index/publication.py"
    with subprocess.Popen(
        ["uv", "run", "--locked", "--all-extras", "python", script],
        cwd=ROOT / "connectors",
        env={k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        yield process
        assert process.stdin
        process.stdin.close()
        assert process.wait(timeout=10) == 0


class Wire(httpx.HTTPTransport):
    def __init__(self) -> None:
        super().__init__()
        self.bodies: list[bytes] = []
        self.reads = 0
        self.stop = ""
        self.race: Callable[[], None] | None = None

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.split("/")[-1]
        if op in ("query", "fetch"):
            self.reads += 1
        if op == "documents":
            self.bodies.append(request.content)
            if self.stop == "before":
                raise httpx.WriteError("before")
        response = super().handle_request(request)
        if op == "documents" and self.stop == "after":
            response.read()
            assert response.status_code == 200
            raise httpx.ReadError("after")
        if self.race and (
            op == "query" or (op == "fetch" and "cursor" in json.loads(request.content))
        ):
            self.race()
        return response


def test_publish(deployment: Deployment, tmp_path: Path, producer: subprocess.Popen[str]) -> None:
    wire = Wire()
    second = (tmp_path / "url").read_text().strip()
    first = deployment.reader_url
    source = Source(tmp_path / "main")
    old = {
        "čaj a.py": "def sample(): return '茶'\ndef removed(): pass\n",
        "gone.rs": "fn sample() { obsolete(); }",
        "move.ts": "function sample() { return 'moved'; }",
    }
    new = {"čaj a.py": "def sample(): return 42\n", "renamed.ts": old["move.ts"]}
    github = blobs = 0

    def produce(**request: object) -> dict[str, Any]:
        nonlocal github, blobs
        assert producer.stdin and producer.stdout
        print(json.dumps(request), file=producer.stdin, flush=True)
        result: dict[str, Any] = json.loads(producer.stdout.readline())
        github += result["github"]
        blobs += result["blobs"]
        return result

    def counts() -> dict[str, int]:
        return {
            "github": github,
            "blobs": blobs,
            "provider": (tmp_path / "provider").stat().st_size,
            "reader": wire.reads,
            "storage": (tmp_path / "objects").read_bytes().count(b"\n"),
            "mutations": len(wire.bodies),
        }

    @contextmanager
    def measure(label: str) -> Iterator[None]:
        before = counts()
        yield
        delta = {key: value - before[key] for key, value in counts().items()}
        print(label, delta)
        if label in ("idle", "unrelated"):
            assert delta["provider"] == delta["reader"] == delta["mutations"] == delta["blobs"] == 0
        if label in ("access", "edit", "grouped"):
            assert delta["mutations"] == 1
        if label == "access":
            assert delta["provider"] == delta["blobs"] == 0
        if label == "edit":
            assert delta["blobs"] == 1
        if label == "rebuild":
            assert delta["blobs"] == len(new)

    with (
        Client(
            first,
            deployment.writer_url,
            api_key=deployment.admin_key,
            transport=wire,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(second, api_key=deployment.admin_key, transport=wire) as mirror,
        Client(first, api_key=deployment.read_key, transport=wire) as ann,
        Client(second, api_key=deployment.bob_key, transport=wire) as bob,
        Client(second, api_key=deployment.read_key, transport=wire) as ann_second,
        Client(first, api_key=deployment.bob_key, transport=wire) as bob_first,
    ):

        def access(event: int, users: list[int], minimum: int) -> None:
            identities = {"usr:github.com:7": "usr:ann", "usr:github.com:8": "usr:bob"}
            grants = produce(readers=users)["readers"]
            source.access(writer, event, [identities[g] for g in grants], minimum=minimum)

        def publish(event: int, tree: dict[str, Any], limit: int = 2) -> None:
            files = {p: File(sha, tuple(parts)) for p, (sha, parts) in tree["files"].items()}
            source.publish(writer, event, tree["head"], tree["expected"], files, limit=limit)

        def snapshot(user: Client, code: Client) -> dict[str, list[str]]:
            version, stage = source.status()
            assert stage is None
            hits = source.search(user, code, version, "sample")["hits"]
            result = {}
            for hit in hits:
                root = hit["root_id"]
                page = source.fetch(user, code, version, root.removeprefix("file:"))
                result[root] = [r["text"] for r in page["documents"][0]["records"]]
            return result

        wire.stop = "after"
        with pytest.raises(httpx.ReadError):
            source.initialize(writer)
        namespace = source.status()[0].namespace
        wire.stop = ""
        source.initialize(writer)
        assert source.status()[0].namespace == namespace
        access(1, [7], 1)
        base = produce(files={"renamed.ts": new["renamed.ts"]})
        first_tree = produce(files=old)
        publish(1, first_tree)
        original = snapshot(ann, writer)
        assert original == {
            "file:čaj a.py": ["def sample(): return '茶'\n", "def removed(): pass\n"],
            "file:gone.rs": [old["gone.rs"]],
            "file:move.ts": [old["move.ts"]],
        }
        assert not ann.fetch(
            namespace, {"source_id": "_api", "root_id": "file:move.ts", "consistency": "strong"}
        )["documents"]
        with measure("idle"):
            idle = produce()
            assert idle["changes"] == 0
            publish(1, idle)
        with measure("unrelated"):
            unrelated = produce(files={**old, "notes.txt": "not selected"})
            assert unrelated["changes"] == 0
            publish(2, unrelated)
        assert first_tree["head"] != source.status()[0].revision == unrelated["head"]
        before, _ = source.status()
        with measure("access"):
            access(2, [7, 8], 3)
        with pytest.raises(Unavailable):
            source.search(bob, mirror, source.status()[0], "sample")
        with pytest.raises(Unavailable):
            source.fetch(ann, writer, before, "move.ts")
        edited = {**old, "čaj a.py": new["čaj a.py"]}
        with measure("edit"):
            publish(3, produce(files=edited))
        assert len(json.loads(wire.bodies[-1])["upserts"]) == 1
        version, _ = source.status()
        assert not source.search(bob, mirror, version, "removed")["hits"]
        assert snapshot(ann, writer) == snapshot(bob, mirror)

        # One edit, one rename and a deletion fit together at four IDs.
        publish(4, produce(files=old))
        with measure("grouped"):
            publish(5, produce(files=new), limit=4)
        batch = json.loads(wire.bodies[-1])
        assert set(batch["deletes"]) == {"file:move.ts", "file:gone.rs"}
        assert len(batch["upserts"]) == 2
        previous = produce(files=old)
        publish(6, previous, limit=4)
        late = json.loads(wire.bodies[-1])
        cached, _ = source.status()

        target = produce(files=new)
        for stop in ("before", "after"):
            wire.stop = stop
            with pytest.raises(httpx.TransportError, match=stop):
                publish(7, target)
            source = Source(tmp_path / "main")
            assert source.status() == (cached, "write")
            for user, code in ((ann, writer), (bob, mirror)):
                with pytest.raises(Unavailable):
                    source.search(user, code, cached, "sample")
                with pytest.raises(Unavailable):
                    source.fetch(user, code, cached, "move.ts")
        assert wire.bodies[-1] == wire.bodies[-2]
        lost = wire.bodies[-1]
        before_revoke = blobs
        with pytest.raises(httpx.ReadError):
            access(3, [8], 7)
        patch = wire.bodies[-1]
        assert source.status() == (cached, "write")
        with pytest.raises(Unavailable):
            source.fetch(ann, writer, cached, "move.ts")
        wire.stop = ""
        access(3, [8], 7)
        assert blobs == before_revoke
        assert wire.bodies[-1] == patch and json.loads(patch)["idempotency_key"]
        pending, stage = source.status()
        assert (pending.event, pending.grant, stage) == (6, 3, "write")
        assert not ann.fetch(
            namespace, {"source_id": "_api", "root_id": "access", "consistency": "strong"}
        )["documents"]
        retry = len(wire.bodies)
        publish(7, produce())
        assert len(wire.bodies) == retry + 2
        assert wire.bodies[retry] == lost and json.loads(lost)["idempotency_key"]
        assert set(json.loads(lost)["deletes"]) == {"file:move.ts", "file:gone.rs"}
        writer.write(cached.namespace, late)
        current, _ = source.status()
        assert (current.event, current.revision, current.grant) == (7, target["head"], 3)
        for denied, allowed, code in ((ann, bob_first, writer), (ann_second, bob, mirror)):
            with pytest.raises(Unavailable):
                source.search(denied, code, current, "sample")
            with pytest.raises(Unavailable):
                source.fetch(denied, code, current, "renamed.ts")
            with pytest.raises(Unavailable):
                source.fetch(denied, code, cached, "move.ts")
            for path in ("move.ts", "gone.rs"):
                assert not source.fetch(allowed, code, current, path)["documents"]
            for query in ("removed", "obsolete"):
                assert not source.search(allowed, code, current, query)["hits"]
            assert snapshot(allowed, code) == {"file:" + p: [text] for p, text in new.items()}
        recovered = snapshot(bob, mirror)
        with pytest.raises(ValueError, match="stale"):
            publish(6, previous)
        with pytest.raises(ValueError, match="stale"):
            source.access(writer, 2, ["usr:ann"], minimum=1)
        writes = len(wire.bodies)
        with pytest.raises(ValueError, match="partial"):
            publish(8, produce(force=base["head"], rebuild=True, fail="renamed.ts"))
        assert len(wire.bodies) == writes
        assert source.status() == (current, "scan")
        publish(8, produce())
        assert source.status()[0].revision == base["head"]
        with pytest.raises(ValueError, match="stale"):
            publish(7, target)
        assert snapshot(bob, mirror) == {"file:renamed.ts": [new["renamed.ts"]]}
        wire.race = lambda: access(4, [7], 8)
        with pytest.raises(Unavailable):
            source.search(bob, mirror, source.status()[0], "sample")
        wire.race = None
        empty = produce(files={})
        publish(9, empty)
        assert empty["head"] and source.status()[0].revision == empty["head"]
        assert snapshot(ann, writer) == {}
        assert not source.fetch(ann, writer, source.status()[0], "renamed.ts")["documents"]
        publish(10, produce(delete=True))
        assert source.status()[0].revision is None
        with pytest.raises(Unavailable):
            source.search(ann, mirror, source.status()[0], "sample")
        with pytest.raises(Unavailable):
            source.fetch(ann, writer, source.status()[0], "renamed.ts")

        source = Source(tmp_path / "worktree")
        with measure("rebuild"):
            source.initialize(writer)
            clean = produce(force=target["head"], rebuild=True)
            access(1, [8], 7)
            publish(7, clean)
        assert source.status()[0].revision == current.revision
        assert snapshot(bob_first, writer) == snapshot(bob, mirror) == recovered
        with pytest.raises(Unavailable):
            source.fetch(bob, mirror, current, "renamed.ts")

        stable, _ = source.status()
        with pytest.raises(FyrrError) as refused:
            source.access(writer, 2, ["bob"], minimum=7)
        assert refused.value.status == 400
        assert source.status() == (stable, "access")
        access(3, [7], 7)
        with pytest.raises(Unavailable):
            source.fetch(bob, mirror, source.status()[0], "renamed.ts")

        stable, _ = source.status()
        with pytest.raises(FyrrError) as refused:
            source.publish(writer, 8, "large", {"large": "5"}, {"large": File("5", ("x" * 16385,))})
        assert refused.value.status == 413
        assert source.status() == (stable, "write")
        publish(9, target)
        assert snapshot(ann, mirror) == recovered

        # Split a CRLF at record 32 and a long record at the next page's byte limit.
        path = "čaj a.ts"
        prefix = (*(f"// {i}\r\n" for i in range(31)), "// 茶\r")
        parts = prefix + ("\nč\r\nβ\r\nž\r\nδ\r\nε\r\n",) + ("x" * 16380 + "茶",) * 4
        source.publish(writer, 10, "long", {path: "a"}, {path: File("a", parts)})
        access(4, [7, 8], 10)
        version, _ = source.status()
        for user, code in ((ann, writer), (bob, mirror)):
            reads = wire.reads
            pages = source.fetch_pages(user, code, version, path, max_pages=3)
            assert wire.reads == reads
            first_page = next(pages)
            assert first_page == "".join(prefix)
            assert wire.reads == reads + 2
            text = first_page + next(pages)
            assert "".join(text.splitlines(True)[31:37]) == "// 茶\r\nč\r\nβ\r\nž\r\nδ\r\nε\r\n"
            assert wire.reads == reads + 4
            assert text + "".join(pages) == "".join(parts)
            assert wire.reads == reads + 6
            with pytest.raises(Unavailable):
                list(source.fetch_pages(user, code, version, path, max_pages=1))
            assert wire.reads == reads + 8

        # Withdraw the grant after the continuation response but before delivery.
        pages = source.fetch_pages(ann, writer, version, path, max_pages=3)
        next(pages)
        wire.race = lambda: access(5, [8], 10)
        with pytest.raises(Unavailable):
            next(pages)
        wire.race = None
        version, _ = source.status()
        with pytest.raises(Unavailable):
            next(source.fetch_pages(ann, writer, version, path, max_pages=3))

        for event, files in ((11, {path: File("b", (*parts, "edited"))}), (12, {})):
            pages = source.fetch_pages(bob, mirror, source.status()[0], path, max_pages=3)
            next(pages)
            expected = {p: f.blob_sha for p, f in files.items()}
            source.publish(writer, event, str(event), expected, files)
            with pytest.raises(Unavailable):
                next(pages)

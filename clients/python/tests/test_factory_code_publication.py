"""Frozen trees, a real writer, two independent mirrors and two caller identities."""

import inspect
import json
import socket
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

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
fyrr --config "$FYRR_GUIDE_DIR/second.toml" reader serve >&2 &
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
        if op == "query" and self.race:
            self.race()
        return response


def test_publish(deployment: Deployment, tmp_path: Path) -> None:
    wire = Wire()
    second = (tmp_path / "url").read_text().strip()
    first = deployment.reader_url
    source = Source(tmp_path / "main")
    old = {
        "čaj a.py": File("1", ("def sample(): pass", "def removed(): pass")),
        "gone": File("2", ("sample obsolete",)),
        "move": File("3", ("sample moved",)),
    }
    new = {"čaj a.py": File("4", ("def sample(): return 42",)), "renamed": old["move"]}

    def counts() -> tuple[int, ...]:
        return (
            (tmp_path / "provider").stat().st_size,
            wire.reads,
            (tmp_path / "objects").read_bytes().count(b"\n"),
            len(wire.bodies),
        )

    @contextmanager
    def measure(label: str) -> Iterator[None]:
        before = counts()
        yield
        delta = [a - b for a, b in zip(counts(), before, strict=True)]
        print(label, "provider, reader, storage, mutations", delta)
        if label == "idle":
            assert delta[:2] == [0, 0] and delta[3] == 0
        if label in ("access", "edit", "grouped"):
            assert delta[3] == 1
        if label == "access":
            assert delta[0] == 0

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
    ):

        def publish(event: int, tree: dict[str, File], limit: int = 2) -> None:
            source.publish(
                writer,
                event,
                f"rev-{event}",
                {p: f.blob_sha for p, f in tree.items()},
                tree,
                limit=limit,
            )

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
        source.access(writer, 1, ["usr:ann"], minimum=1)
        publish(1, old)
        original = snapshot(ann, writer)
        assert original == {"file:" + p: list(f.sections) for p, f in old.items()}
        assert not ann.fetch(
            namespace, {"source_id": "_api", "root_id": "file:move", "consistency": "strong"}
        )["documents"]
        with measure("idle"):
            publish(1, old)
            publish(2, old)
        before, _ = source.status()
        with measure("access"):
            source.access(writer, 2, ["usr:ann", "usr:bob"], minimum=3)
        with pytest.raises(Unavailable):
            source.search(bob, mirror, source.status()[0], "sample")
        with pytest.raises(Unavailable):
            source.fetch(ann, writer, before, "move")
        edited = {**old, "čaj a.py": new["čaj a.py"]}
        with measure("edit"):
            publish(3, edited)
        assert len(json.loads(wire.bodies[-1])["upserts"]) == 1
        version, _ = source.status()
        assert not source.search(bob, mirror, version, "removed")["hits"]
        assert snapshot(ann, writer) == snapshot(bob, mirror)

        # One edit, one rename and a deletion fit together at four IDs.
        publish(4, old)
        with measure("grouped"):
            publish(5, new, limit=4)
        batch = json.loads(wire.bodies[-1])
        assert set(batch["deletes"]) == {"file:move", "file:gone"}
        assert len(batch["upserts"]) == 2
        publish(6, old, limit=4)
        late = json.loads(wire.bodies[-1])
        cached, _ = source.status()

        for stop in ("before", "after"):
            wire.stop = stop
            with pytest.raises(httpx.TransportError, match=stop):
                publish(7, new)
            source = Source(tmp_path / "main")
            assert source.status() == (cached, "write")
            for user, code in ((ann, writer), (bob, mirror)):
                with pytest.raises(Unavailable):
                    source.search(user, code, cached, "sample")
                with pytest.raises(Unavailable):
                    source.fetch(user, code, cached, "move")
        assert wire.bodies[-1] == wire.bodies[-2]
        lost = wire.bodies[-1]
        with pytest.raises(httpx.ReadError):
            source.access(writer, 3, ["usr:bob"], minimum=7)
        patch = wire.bodies[-1]
        wire.stop = ""
        source.access(writer, 3, ["usr:bob"], minimum=7)
        assert wire.bodies[-1] == patch
        publish(7, new)
        assert wire.bodies[-2] == lost and json.loads(lost)["idempotency_key"]
        writer.write(cached.namespace, late)
        current, _ = source.status()
        for code in (writer, mirror):
            with pytest.raises(Unavailable):
                source.search(ann, code, current, "sample")
            with pytest.raises(Unavailable):
                source.fetch(ann, code, current, "renamed")
            for path in ("move", "gone"):
                assert not source.fetch(bob, code, current, path)["documents"]
            assert snapshot(bob, code) == {"file:" + p: list(f.sections) for p, f in new.items()}
        recovered = snapshot(bob, mirror)
        with pytest.raises(ValueError, match="stale"):
            publish(6, old)
        with pytest.raises(ValueError, match="stale"):
            source.access(writer, 2, ["usr:ann"], minimum=1)
        with pytest.raises(ValueError, match="partial"):
            source.publish(writer, 8, "forced", {"renamed": "3"}, {})
        assert source.status() == (current, "scan")
        source.publish(writer, 8, "forced", {"renamed": "3"}, {"renamed": old["move"]})
        wire.race = lambda: source.access(writer, 4, ["usr:ann"], minimum=8)
        with pytest.raises(Unavailable):
            source.search(bob, mirror, source.status()[0], "sample")
        wire.race = None
        publish(9, {})
        assert source.status()[0].revision == "rev-9" and snapshot(ann, writer) == {}
        source.publish(writer, 10, None, {}, {})
        with pytest.raises(Unavailable):
            source.search(ann, mirror, source.status()[0], "sample")

        source = Source(tmp_path / "worktree")
        with measure("rebuild"):
            source.initialize(writer)
            source.access(writer, 1, ["usr:bob"], minimum=7)
            publish(7, new)
        assert snapshot(bob, writer) == recovered
        with pytest.raises(Unavailable):
            source.fetch(bob, mirror, current, "renamed")

        stable, _ = source.status()
        with pytest.raises(FyrrError) as refused:
            source.access(writer, 2, ["bob"], minimum=7)
        assert refused.value.status == 400
        assert source.status() == (stable, "access")
        source.access(writer, 3, ["usr:ann"], minimum=7)
        with pytest.raises(Unavailable):
            source.fetch(bob, mirror, source.status()[0], "renamed")

        stable, _ = source.status()
        with pytest.raises(FyrrError) as refused:
            publish(8, {"large": File("5", ("x" * 16385,))})
        assert refused.value.status == 413
        assert source.status() == (stable, "write")
        publish(9, new)
        assert snapshot(ann, mirror) == recovered

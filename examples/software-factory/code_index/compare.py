"""Measure splitters with one writer target, frozen files and query budget."""

import argparse
import asyncio
import hashlib
import json
import os
import resource
import subprocess
import sys
import tempfile
import time
from collections import Counter
from importlib.metadata import distribution
from importlib.util import find_spec
from pathlib import Path
from statistics import median
from typing import Any

from publication import producer, scan
from replay import FILES, FakeGitHub, FakeServer, instance

from fyrr_connectors.github import code_extract, render

# Keep the original five probes separate from the two new, held-out packages.
HELD_OUT = {"idna/intranges.py", "urllib3/util/timeout.py"}
QUERIES = {
    "refill": ("src/b.py", "def refill("),
    "simmer": ("src/c.ts", "simmer() {"),
    "tealeaves": ("src/a.rs", "fn tealeaves("),
    "lower_items": ("requests/structures.py", "def lower_items("),
    "force_bytes": ("jwt/utils.py", "def force_bytes("),
    "intranges_from_list": ("idna/intranges.py", "def intranges_from_list("),
    "intranges_contain": ("idna/intranges.py", "def intranges_contain("),
    "start_connect": ("urllib3/util/timeout.py", "def start_connect("),
    "get_connect_duration": ("urllib3/util/timeout.py", "def get_connect_duration("),
}
CORPUS = {
    p: t
    for p, t in FILES.items()
    if isinstance(t, str) and p in ("src/a.rs", "src/b.py", "src/c.ts")
}
for path in sorted({p for p, _ in QUERIES.values()} - CORPUS.keys()):
    package = path.split("/")[0]
    CORPUS[path] = (
        distribution("pyjwt" if package == "jwt" else package).locate_file(path).read_text()
    )
CORPUS["calls.py"] = "".join(f"{q}()\n" for q in [*QUERIES, "absentdefinition"])
DIGEST = hashlib.sha256(json.dumps(CORPUS, sort_keys=True).encode()).hexdigest()


def splitter(mode, size, overlap, symbols):
    if mode == "legacy":
        return lambda p, t: [s.text for s in render.file_sections(p, t, size)]
    if mode == "tree":
        code_extract.SECTION_BYTES = size

        def sections(path, text):
            metadata: dict[str, Any] = {}
            rows = code_extract.extract(path, text.encode(), "", metadata)
            for record in metadata["sections"]:
                if symbol := record.get("code_symbol"):
                    symbols.add((path, symbol["qualified_name"].split(".")[-1]))
            return [s.text for s in rows]

        return sections
    if mode == "split":
        import tree_sitter_python as py
        import tree_sitter_rust as rust
        import tree_sitter_typescript as ts
        from semantic_text_splitter import CodeSplitter  # type: ignore[import-not-found]

        splitters = {
            ext: CodeSplitter(g, size, overlap=overlap)
            for ext, g in {
                ".rs": rust.language(),
                ".py": py.language(),
                ".ts": ts.language_typescript(),
            }.items()
        }
        return lambda p, t: splitters[Path(p).suffix].chunks(t)
    from cocoindex.ops.text import RecursiveSplitter, detect_code_language  # type: ignore[import-not-found]

    split = RecursiveSplitter()
    return lambda p, t: [
        c.text
        for c in split.split(
            t,
            language=detect_code_language(filename=p),
            chunk_size=size,
            min_chunk_size=size // 4,
            chunk_overlap=overlap,
        )
    ]


def sdk_target(folder, send, document):
    import cocoindex as c  # type: ignore[import-not-found]

    sink = c.TargetActionSink.from_fn(lambda ctx, actions: send(dict(actions)))

    class Writer(c.TargetHandler[dict, str, None]):
        def reconcile(self, key, desired, previous, may_be_missing, /):
            absent = c.is_non_existence(desired)
            value = None if absent else desired
            return c.TargetReconcileOutput(
                action=(key, value), sink=sink, tracking_record=c.NON_EXISTENCE if absent else True
            )

    target = c.register_root_target_states_provider("replay/code", Writer())

    @c.fn(memo=True)
    async def parse(path: str, text: str, reader: str):
        c.declare_target_state(target.target_state(path, document(path, text, reader)))

    @c.fn
    async def index(files: dict, reader: str):
        async def submit(path):
            await parse(path, files[path], reader)

        await c.map(submit, list(files))

    async def update(files, reader):
        env = c.Environment(c.Settings(db_path=folder / "checkpoint"))
        try:
            await (
                c.App(c.AppConfig(name="Code", environment=env), index, files, reader)
                .update()
                .result()
            )
        finally:
            env.close()

    return lambda files, reader: asyncio.run(update(files, reader))


def select(index, cache):
    # Stop at validated Git blobs so the other splitters do not pay for Tree-sitter.
    github = index.connector()
    github._open()
    repo, scope = github.repos[1], github.items[1]
    head = github.tree.head(repo, scope)
    files = {}
    for ref in github.tree.files(repo, scope, head):
        if ref.blob not in cache:
            cache[ref.blob] = github.tree.blob(repo, ref).decode()
        files[ref.path] = cache[ref.blob]
    return files


def score(hits):
    found, decoys = [], []
    for query, (path, declaration) in QUERIES.items():
        results = hits(query)
        if any(h["root_id"] == path and declaration in h["excerpt"]["text"] for h in results):
            found.append(query)
        if any(h["root_id"] == "calls.py" for h in results):
            decoys.append(query)
    return dict(
        found=found,
        exact=len(found),
        held_out=sum(QUERIES[q][0] in HELD_OUT for q in found),
        decoys=len(decoys),
        absent_hits=len(hits("absentdefinition")),
    )


def measure(folder, binary, world, mode, size, overlap):
    from benchlib import Diagnostics  # type: ignore[import-not-found]

    symbols: set[tuple[str, str]] = set()
    split = splitter(mode, size, overlap, symbols)
    os.environ["FYRR_TEST_GITHUB_KEY"] = world.key
    index = producer(world)
    calls: Counter[str] = Counter()
    log = Diagnostics(folder / "operations")
    os.environ["FYRR_OBJECT_STORE_DIAGNOSTICS"] = str(log.path)
    with instance(folder, "[writer.serve]\nmaintenance=false", binary=binary, calls=calls) as (
        _,
        start,
        post,
    ):
        start("writer")

        def send(actions):
            if not actions:
                return
            upserts = [d for d in actions.values() if d]
            deletes = [p for p, d in actions.items() if not d]
            post("documents", dict(upserts=upserts, deletes=deletes), "WRITE")
            for doc in upserts:
                rows[doc["id"]] = [s["text"] for s in doc["sections"]]
            writes.extend(actions)

        def document(path, text, reader):
            before = time.process_time()
            pieces = split(path, text)
            parse.append(time.process_time() - before)
            return dict(
                id=path,
                readers=[reader],
                sections=[
                    dict(text=part, location=dict(kind="code", index=i))
                    for i, part in enumerate(pieces)
                ],
            )

        last: dict[str, tuple[str, str]] = {}

        def incremental(files, reader):
            current = {p: (t, reader) for p, t in files.items()}
            changes = {p: document(p, *v) for p, v in current.items() if v != last.get(p)}
            send({**changes, **dict.fromkeys(last.keys() - files.keys())})
            last.clear()
            last.update(current)

        update = sdk_target(folder, send, document) if mode == "coco" else incremental
        files = CORPUS.copy()
        cache: dict[str, str] = {}
        stages: list[dict[str, Any]] = []
        readers = []
        reader = ""
        result: dict[str, Any] = dict(
            mode=mode, size=size, overlap=overlap, corpus=DIGEST, stages=stages
        )
        for name in ("load", "idle", "edit", "rename", "delete", "rights"):
            if name == "edit":
                files["src/b.py"] = files["src/b.py"].replace("cinderwalnut", "olivewillow")
            if name == "rename":
                files["src/renamed.py"] = files.pop("src/b.py")
            if name == "delete":
                del files["src/renamed.py"]
            if name not in ("idle", "rights"):
                world.branch(1, {**files, "excluded.txt": "excludedterm"})
            stage: dict[str, Any] = dict(stage=name)
            rows: dict[str, list[str]] = {}
            writes: list[str] = []
            parse: list[float] = []
            calls.clear()
            log.take()
            world.requests.clear()
            before, cpu = time.perf_counter(), time.process_time()
            if name in ("load", "rights"):
                [reader] = scan(world, index, {"readers": [7 if name == "load" else 8]})["readers"]
            if name != "rights":
                selected = select(index, cache)
            assert selected == files
            selection_cpu = time.process_time() - cpu
            start_update = time.perf_counter()
            update(selected, reader)
            elapsed = time.perf_counter() - start_update
            stage.update(
                select_ms=round(1000 * (start_update - before), 2),
                select_cpu_ms=round(1000 * selection_cpu, 2),
                update_ms=round(1000 * elapsed, 2),
                cpu_ms=round(1000 * (time.process_time() - cpu - selection_cpu), 2),
                parse_cpu_ms=round(1000 * sum(parse), 2),
                rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                github=len(world.requests),
                blobs=sum("/git/blobs/" in p for _, p, _ in world.requests),
                rows=sum(map(len, rows.values())),
                text_bytes=sum(len(t.encode()) for parts in rows.values() for t in parts),
                actions=len(writes),
            )
            ops = log.take()
            stage["storage_writes"] = sum(
                n for method, n in ops.items() if method not in ("GET", "HEAD", "LIST")
            )
            stages.append(stage)
            if name == "load":
                assert stage["storage_writes"]
                readers.append(start("reader"))
                if other := os.getenv("FYRR_READER_BIN"):
                    readers.append(start("reader", other))
                if mode == "tree":
                    assert not any(path == "calls.py" for path, _ in symbols)
                    result["symbols"] = sum((p, q) in symbols for q, (p, _) in QUERIES.items())
            if name == "idle":
                assert not writes and not calls["documents"] and not parse
                assert not stage["storage_writes"] and not stage["blobs"]
            if name == "edit":
                assert writes == ["src/b.py"]
            if name == "rename":
                assert sorted(writes) == ["src/b.py", "src/renamed.py"]
            if name == "delete":
                assert writes == ["src/renamed.py"]
            if name in ("load", "rights"):
                assert sorted(writes) == sorted(files)
            for read in readers:
                verify(name, read, rows, result)
            stage.update(
                fresh=True, writes=calls["documents"], reads=calls["query"] + calls["fetch"]
            )

        result["readers"] = len(readers)
        result["median_ms"] = round(median(s["update_ms"] for s in stages[2:]), 2)
        return result


def verify(name, read, rows, result):
    def hits(q, key="A"):
        return read(
            "query",
            dict(query=q, limit=3, text_hits=3, excerpt_chars=400, consistency="strong"),
            key,
        )["hits"]

    def fetch(path, key="A"):
        page = read("fetch", dict(source_id="_api", root_id=path, consistency="strong"), key)
        if not page["documents"]:
            return None
        texts: list[str] = []
        while True:
            [doc] = page["documents"]
            assert doc["root_id"] == path
            texts.extend(record["text"] for record in doc["records"])
            if not (cursor := page.get("next_cursor")):
                return texts
            page = read("fetch", dict(cursor=cursor, consistency="strong"), key)

    for path, expected in rows.items():
        assert fetch(path, "B" if name == "rights" else "A") == expected, path
        if name == "rights":
            assert fetch(path) is None
    if name == "load":
        scores = score(hits)
        if "found" in result:
            assert scores.items() <= result.items()
        result.update(scores)
        assert not hits("excludedterm") and not hits("simmer", "B")
    elif name == "idle":
        assert hits("cinderwalnut")
    elif name == "edit":
        assert not hits("cinderwalnut") and hits("olivewillow")
    elif name == "rename":
        assert [h["root_id"] for h in hits("olivewillow")] == ["src/renamed.py"]
        assert fetch("src/b.py") is None
    elif name == "delete":
        assert not hits("olivewillow") and fetch("src/renamed.py") is None
    elif name == "rights":
        assert not hits("simmer") and hits("simmer", "B")


def variants(quick):
    yield "legacy", 16384, 0
    yield "tree", 4096, 0
    if quick:
        return
    for size in (500, 1000):
        yield "tree", size, 0
    for package, modes in (
        ("semantic_text_splitter", ["split"]),
        ("cocoindex", ["direct", "coco"]),
    ):
        if find_spec(package) is None:
            print(f"Skipping unavailable {package}", file=sys.stderr)
            continue
        for mode in modes:
            for size, overlap in ((500, 0), (1000, 0), (1000, 150)):
                yield mode, size, overlap


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", nargs="?", default=os.getenv("FYRR_BINARY"))
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--arm", nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not args.binary:
        parser.error("supply the full executable or set FYRR_BINARY")
    os.environ["COCOINDEX_DISABLE_USAGE_TRACKING"] = "1"
    if args.arm:
        mode, size, overlap = args.arm
        with tempfile.TemporaryDirectory() as tmp, FakeServer(FakeGitHub()) as server:
            data = measure(Path(tmp), args.binary, server.world, mode, int(size), int(overlap))
            print(json.dumps(data))
    else:
        for mode, size, overlap in variants(args.quick):
            subprocess.run(
                [sys.executable, __file__, args.binary, "--arm", mode, str(size), str(overlap)],
                check=True,
            )

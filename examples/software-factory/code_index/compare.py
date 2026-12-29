"""Measure splitters with one writer target, frozen files and query budget."""

import asyncio
import json
import resource
import subprocess
import sys
import tempfile
import time
from importlib.metadata import distribution
from pathlib import Path

from replay import FILES, instance

from fyrr_connectors.github import code_extract, render

# Two held-out library files come from the locked connector environment.
CORPUS = {
    name: text for name, text in FILES.items() if name in {"src/a.rs", "src/b.py", "src/c.ts"}
}
for package, path in [("requests", "requests/structures.py"), ("pyjwt", "jwt/utils.py")]:
    CORPUS[path] = distribution(package).locate_file(path).read_text()
CORPUS["calls.py"] = (
    "refill()\nsimmer()\ntealeaves()\nlower_items()\nforce_bytes()\nabsentdefinition()\n"
)
QUERIES = {
    "refill": "def refill(",
    "simmer": "simmer() {",
    "tealeaves": "fn tealeaves(",
    "lower_items": "def lower_items(",
    "force_bytes": "def force_bytes(",
}


def splitter(mode, size, overlap):
    if mode == "legacy":
        return lambda p, t: [s.text for s in render.file_sections(p, t, 16384)]
    if mode == "tree":
        code_extract.SECTION_BYTES = size
        return lambda p, t: [s.text for s in code_extract.extract(p, t.encode(), "", {})]
    if mode == "split":
        import tree_sitter_python as py
        import tree_sitter_rust as rust
        import tree_sitter_typescript as ts
        from semantic_text_splitter import CodeSplitter

        splitters = {
            ext: CodeSplitter(g, size, overlap=overlap)
            for ext, g in {
                ".rs": rust.language(),
                ".py": py.language(),
                ".ts": ts.language_typescript(),
            }.items()
        }
        return lambda p, t: splitters[Path(p).suffix].chunks(t)
    from cocoindex.ops.text import RecursiveSplitter, detect_code_language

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
    import cocoindex as c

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


def measure(folder, mode, size, overlap):
    split = splitter(mode, size, overlap)
    with instance(folder) as (_, start, post):
        start("writer")

        def send(actions):
            upserts = [d for d in actions.values() if d]
            deletes = [p for p, d in actions.items() if not d]
            if actions:
                post("documents", dict(upserts=upserts, deletes=deletes), "WRITE")
                writes.extend(actions)

        def document(path, text, reader):
            before = time.process_time()
            pieces = split(path, text)
            parse.append(time.process_time() - before)
            rows.extend(pieces)
            return dict(
                id=path,
                readers=[reader],
                sections=[
                    dict(text=part, location=dict(kind="code", index=i))
                    for i, part in enumerate(pieces)
                ],
            )

        last = {}

        def incremental(files, reader):
            current = {p: (t, reader) for p, t in files.items()}
            changes = {p: document(p, *v) for p, v in current.items() if v != last.get(p)}
            send({**changes, **dict.fromkeys(last.keys() - files.keys())})
            last.clear()
            last.update(current)

        update = sdk_target(folder, send, document) if mode == "coco" else incremental
        files = CORPUS.copy()

        def turn(name, count, reader="7"):
            rows.clear()
            writes.clear()
            parse.clear()
            before, cpu = time.perf_counter(), time.process_time()
            update(files, f"usr:github.com:{reader}")
            assert len(writes) == count, (name, writes)
            print(
                json.dumps(
                    dict(
                        mode=mode,
                        size=size,
                        overlap=overlap,
                        stage=name,
                        ms=round(1000 * (time.perf_counter() - before), 2),
                        cpu_ms=round(1000 * (time.process_time() - cpu), 2),
                        parse_cpu_ms=round(1000 * sum(parse), 2),
                        rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                        rows=len(rows),
                        text_bytes=sum(len(t.encode()) for t in rows),
                        actions=count,
                    )
                ),
                flush=True,
            )

        rows, writes, parse = [], [], []

        def hits(q, key="A"):
            return post(
                "query",
                dict(query=q, limit=3, text_hits=3, excerpt_chars=400, consistency="strong"),
                key,
            )["hits"]

        turn("load", len(files))
        start("reader")
        exact = negatives = 0
        for name, decl in QUERIES.items():
            found = hits(name)
            exact += any(decl in h["excerpt"]["text"] for h in found)
            negatives += sum(h["root_id"] == "calls.py" for h in found)
        print(
            json.dumps(
                dict(
                    mode=mode,
                    size=size,
                    overlap=overlap,
                    exact=exact,
                    decoys=negatives,
                    absent_hits=len(hits("absentdefinition")),
                )
            ),
            flush=True,
        )
        turn("idle", 0)
        files["src/b.py"] = files["src/b.py"].replace("cinderwalnut", "olivewillow")
        turn("edit", 1)
        assert not hits("cinderwalnut") and hits("olivewillow")
        files["src/renamed.py"] = files.pop("src/b.py")
        turn("rename", 2)
        assert [h["root_id"] for h in hits("olivewillow")] == ["src/renamed.py"]
        del files["src/renamed.py"]
        turn("delete", 1)
        assert not hits("olivewillow")
        turn("rights", len(files), "8")
        assert not hits("simmer") and hits("simmer", "B")


if len(sys.argv) == 2:
    for mode in ("legacy", "tree", "split", "direct", "coco"):
        variants = [(500, 0), (1000, 0), (1000, 150)]
        if mode == "legacy":
            variants = [(16384, 0)]
        if mode == "tree":
            variants = [(500, 0), (1000, 0), (4096, 0)]
        for size, overlap in variants:
            subprocess.run(
                [sys.executable, __file__, sys.argv[1], mode, str(size), str(overlap)], check=True
            )
else:
    with tempfile.TemporaryDirectory() as tmp:
        measure(Path(tmp), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))

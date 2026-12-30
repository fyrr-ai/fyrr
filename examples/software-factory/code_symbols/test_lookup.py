"""Replay with the real local writer and HTTP reader."""

import os
import runpy
import secrets
import subprocess
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace

import pytest
from labelled_sources import LONG, MATRIX, NAMES, File, corpus, symbol
from lookup import BUDGET, attributes, documents, encode, lookup

ROOT = Path(__file__).resolve().parents[3]
ev = runpy.run_path(str(ROOT / "scripts/eval-retrieval"))
from benchlib import Diagnostics, free_address  # noqa: E402


def configure(work, readers=("ann", "ben"), source=""):
    work.mkdir()
    writer, reader = free_address(), free_address()
    env = dict(
        os.environ,
        VIRTUAL_ENV=str(ROOT / "connectors/.venv"),
        EVAL_HASH=secrets.token_hex(32),
        EVAL_ENCRYPT=secrets.token_hex(32),
        EVAL_OPERATOR=secrets.token_hex(16),
    )
    config = work / "fyrr.toml"
    config_text = f"""[namespace]
name = "eval"
[namespace.write_api]
open = false
[storage]
uri = "{(work / "storage").as_uri()}"
[identity]
hashing_key = {{ env = "EVAL_HASH" }}
encryption_key = {{ env = "EVAL_ENCRYPT" }}
[writer]
threads = 2
serve.maintenance = false
[writer.serve.admin]
listen = "{writer}"
operator_token = {{ env = "EVAL_OPERATOR" }}
[reader]
mirror_path = "{work / "mirror"}"
mirror_max_bytes = 1073741824
[reader.http]
listen = "{reader}"
public_url = "http://{reader}/mcp"
user_requests_per_minute = 10000
group_requests_per_minute = 10000
"""
    for name, principal in zip(("writer", "ann", "ben"), ("", *readers), strict=True):
        var = "EVAL_" + name.upper()
        env[var] = "fyrr_key_" + secrets.token_hex(32)
        config_text += f'[[identity.api_keys]]\nname = "{name}"\nkey = {{ env = "{var}" }}\n'
        config_text += (
            'roles = ["write"]\n'
            if name == "writer"
            else f'roles = ["read"]\nreaders = ["usr:{principal}"]\n'
        )
    config.write_text(config_text + source)
    base = [os.environ["FYRR_BIN"], "--config", str(config)]
    subprocess.run([*base, "writer", "keys"], env=env, check=True, stdout=subprocess.DEVNULL)

    return base, env, writer, reader


@contextmanager
def deployment(work, sections, files, revision, vectors=False, reader_binary=None):
    base, env, writer, reader = configure(work)

    def serve(role, addr):
        log = work / role
        command = [reader_binary, *base[1:]] if role == "reader" and reader_binary else base
        return ev["serve"](
            command, dict(env, FYRR_OBJECT_STORE_DIAGNOSTICS=str(log)), role, addr
        ), Diagnostics(log)

    writer, writes = serve("writer", writer)
    reader, reads = serve("reader", reader)
    rows = [doc for f in files for doc in documents(f, sections)]
    with writer as w:

        def publish(rows, **kwargs):
            writes.take()
            started = perf_counter()
            result = ev["post"](w, env["EVAL_WRITER"], "documents", upserts=rows, **kwargs)
            print(
                "write",
                result,
                "passages",
                sum(len(r.get("sections", [1])) for r in rows),
                "ms",
                round((perf_counter() - started) * 1000),
                "store",
                writes.take().total(),
            )
            assert result["upserted"] == len(rows)

        settings = {"attributes": attributes(sections)}
        if vectors:
            settings["embedding"] = {"model": "fixture", "dimensions": ev["DIM"]}
            for row in rows:
                row["vector"] = ev["axis"](0)
        publish(rows, settings=settings)
        with reader as r:
            calls = response_bytes = 0

            def query(user="ANN", **kwargs):
                nonlocal calls, response_bytes
                calls += 1
                status, result, _ = r.call(
                    "POST", ev["PATH"] + "query", env["EVAL_" + user], encode(kwargs)
                )
                if status != 200 and (status, result) != (400, {"error": "scan_limit_exceeded"}):
                    raise RuntimeError(f"query HTTP {status} {result}")
                response_bytes += len(encode(result))
                return result

            publication = query(order="updated_at", limit=1)["metadata"]["publication_id"]
            pin = SimpleNamespace(
                publication=publication,
                blobs={(f.repo, f.path): f.data for f in files},
                revisions={"demo": revision, "other": "b" * 40},
            )

            def ask(**kwargs):
                answer = lookup(query, pin, sections, **kwargs)
                assert len(encode(answer)) <= BUDGET
                return answer

            def measure():
                nonlocal calls, response_bytes
                reads.take()
                response_bytes = 0
                calls = size = declarations = 0
                for index, name in enumerate(NAMES):
                    reply = ask(name=name, body=64)
                    assert reply["state"] == "ambiguous"
                    a, b = reply["items"]
                    assert (a["path"], a["generated"], b["path"], b["generated"]) == (
                        "copy.py",
                        True,
                        "one.py",
                        False,
                    )
                    assert (
                        a["blob_sha"] == b["blob_sha"]
                        and a["start_line"] == b["start_line"] == index + 1
                    )
                    declarations += a["text"] == b["text"] == f"def {name}(): pass"
                    size += len(encode(reply))
                print(
                    "exact",
                    dict(
                        http=calls,
                        reader_bytes=response_bytes / len(NAMES),
                        store=reads.take().total(),
                        bytes_per_answer=size / len(NAMES),
                        declarations=declarations,
                    ),
                )
                assert declarations == len(NAMES)

            yield ask, query, pin, publish, measure


def check_languages(ask, pin):
    for lang, path, _, before, text, _, name, sig in MATRIX:
        qname = "A." + name if before.startswith("class") else name
        reply = ask(path=path, qualified=qname, body=100)
        assert reply["state"] == "ok"
        (item,) = reply["items"]
        assert (
            item["language"],
            item["qualified_name"],
            item["symbol_name"],
            item["signature"],
            item["kind"],
            item["match_source"],
        ) == (lang, qname, name, sig, "method" if qname != name else "function", "syntax")
        src = pin.blobs["demo", path]
        i, j = item["start_byte"], item["end_byte"]
        assert src[i:j] == text.encode() == item["text"].encode()
        line = 2 + int(lang in {"go", "php"})
        assert (item["start_line"], item["end_line"]) == (line, line + text.count("\n"))
        assert ask(path=path, name="ghost") == {"state": "missing", "items": []}
        assert ask(path=path, literal="ghost")["items"][0]["match_source"] == "text"


def check_matches(ask, pin):
    reply = ask(identifier="žluť")
    assert reply["state"] == "ok"
    (match,) = reply["items"]
    assert match["path"] == "lib.rs" and match["excerpt"] == "fn žluť() {}"
    assert match["record_id"] and match["record_revision"]
    assert match["end"] - match["start"] == len(match["excerpt"])
    src = pin.blobs["demo", "lib.rs"]
    assert src[match["start_byte"] : match["end_byte"]] == match["excerpt"].encode()
    assert match["start_line"] == match["end_line"] == 2
    assert ask(identifier="ŽLUŤ") == {"state": "missing", "items": []}

    # The preceding record holds the indentation of the nested declaration.
    (inner,) = ask(identifier="inner")["items"]
    assert inner["start"] == 0 and inner["excerpt"] == "def inner(): pass"
    src = pin.blobs["demo", "nested.py"]
    assert src.splitlines()[inner["start_line"] - 1] == b"    def inner(): pass"
    repeated = ask(identifier="čaj")
    assert repeated["state"] == "partial"
    (hit,) = repeated["items"]
    assert hit["excerpt"] == "  // čaj" and hit["record_id"] and hit["record_revision"]
    assert not {"start_byte", "end_byte", "start_line", "end_line"}.intersection(hit)

    for name in NAMES:
        hits = ask(words=name)["items"]
        filtered = ask(words=name, name=name)["items"]
        assert {i["path"] for i in filtered} == {"one.py", "copy.py"}
        assert {i["path"] for i in hits} == {"one.py", "copy.py", "comments.py"}

    methods = ask(name="run")
    assert methods["state"] == "ambiguous"
    assert [i["qualified_name"] for i in methods["items"]] == ["A.run", "B.run", "B.run"]
    overloads = ask(qualified="B.run")
    assert [i["signature"] for i in overloads["items"]] == ["void run()", "void run(int x)"]
    pattern = {"kind": "method", "enclosing_symbol": "B", "signature": "*int*"}
    assert ask(pattern=pattern)["items"] == overloads["items"][1:]
    outline = ask(path="nested.py")
    assert outline["state"] == "partial"
    assert [(i["qualified_name"], i["kind"]) for i in outline["items"]] == [
        ("alias", "import"),
        ("outer", "function"),
        ("outer.inner", "function"),
    ]
    assert ask(path="nested.py", name="unfinished") == {"state": "partial", "items": []}
    assert ask(path="unknown.raw", name="unfinished")["state"] == "unavailable"
    ts, sql = ask(path="App.vue", body=100)["items"]
    assert ts["language"] == "typescript" and sql["language"] == "sql"
    assert "start_byte" not in sql
    vue = pin.blobs["demo", "App.vue"]
    assert (
        b"".join(vue[s["start_byte"] : s["end_byte"]] for s in sql["spans"])
        == (sql["text"].encode())
        == b"SELECT  FROM orders"
    )
    assert ask(words=LONG)["state"] == "missing"
    (match,) = ask(words="needle")["items"]
    assert "fn " not in match["excerpt"]
    assert (
        pin.blobs["demo", "big.rs"][match["start_byte"] : match["end_byte"]]
        == match["excerpt"].encode()
    )
    (large,) = ask(name=LONG, body=10000)["items"]
    assert large["truncated"] and large["text"].startswith(f"fn {LONG}()")
    assert pin.blobs["demo", "big.rs"].startswith(large["text"].encode())


def outline(ask, path):
    page = ask(path=path)
    stale = page["next"]
    names: list[str] = []
    while True:
        names.extend(i["symbol_name"] for i in page["items"])
        if "next" not in page:
            break
        page = ask(path=path, cursor=page["next"])
    assert names == NAMES
    return stale


@pytest.mark.parametrize("sections", [True, False], ids=["file", "definition"])
def test_lookup(tmp_path, sections):
    files = list(corpus())
    with deployment(tmp_path / "live", sections, files, "a" * 40) as (
        ask,
        query,
        pin,
        publish,
        measure,
    ):
        check_languages(ask, pin)
        assert (
            ask(name="absent")
            == ask(repo="other", name=NAMES[0])
            == {"state": "missing", "items": []}
        )
        other = lookup(lambda **kw: query("BEN", **kw), pin, sections, name=NAMES[0])
        assert [i["path"] for i in other["items"]] == ["denied.py"]
        measure()
        check_matches(ask, pin)
        stale = outline(ask, "one.py")
        one = next(f for f in files if f.path == "one.py")
        pin.blobs["demo", "one.py"] = one.data + b"# edit"
        assert ask(path="one.py") == {"state": "changed"}
        edited = replace(one, data=pin.blobs["demo", "one.py"])
        publish(list(documents(edited, sections)))
        assert ask(path="one.py") == {"state": "changed"}

        def refresh(revision):
            meta = query(order="updated_at", limit=1, consistency="strong")["metadata"]
            pin.publication, pin.revisions["demo"] = meta["publication_id"], revision

        refresh("c" * 40)
        assert ask(path="one.py", cursor=stale) == {"state": "changed"}
        assert ask(path="one.py", literal="# edit")["items"][0]["revision"] == "c" * 40
        moved = replace(edited, path="nový soubor.py", version="manual-v2")
        files[files.index(one)] = moved
        publish(
            list(documents(moved, sections)), deletes=[r["id"] for r in documents(edited, sections)]
        )
        refresh("d" * 40)
        pin.blobs["demo", moved.path] = pin.blobs.pop(("demo", "one.py"))
        assert ask(path="one.py")["state"] == "missing"
        outline(ask, moved.path)
        after = [ask(name=name) for name in NAMES]
        assert after[0]["items"][1]["extractor_version"] == "manual-v2"
    with deployment(
        tmp_path / "clean", sections, files, "d" * 40, reader_binary=os.environ["FYRR_READER_BIN"]
    ) as (ask, _, pin, *_):
        check_languages(ask, pin)
        assert after == [ask(name=name) for name in NAMES]


@pytest.mark.parametrize("sections", [True, False], ids=["file", "definition"])
def test_candidate_limit(tmp_path, sections):
    data = b"def run(): pass"
    fact = symbol("python", "run", "def run():", (0, len(data)))
    files = [File(f"{i}.py", data, [fact], repo="demo" if i < 249 else "other") for i in range(251)]
    with deployment(tmp_path / "limit", sections, files, "a" * 40) as (ask, *_):
        assert ask(identifier="RUN") == {"state": "partial", "items": []}
        assert ask(identifier="RUN", path="0.py") == {"state": "missing", "items": []}
        for field in ("name", "qualified"):
            query = {field: "run"}
            assert ask(repo="demo", **query)["state"] == "ambiguous"
            page = ask(**query)
            paths: set[str] = set()
            while True:
                assert page["state"] == "partial"
                paths.update(item["path"] for item in page["items"])
                if "next" not in page:
                    break
                page = ask(cursor=page["next"], **query)
            assert len(paths) == 250


def test_hybrid(tmp_path):
    text = "from jobs import submit as enqueue"
    fact = symbol("python", "enqueue", text, (0, len(text)), kind="import", source="resolved")
    files = [
        File("client.py", text.encode(), [fact]),
        File("private.py", text.encode(), [fact], repo="other", reader="usr:ben"),
    ]
    with deployment(tmp_path / "vectors", False, files, "a" * 40, vectors=True) as (
        ask,
        query,
        pin,
        *_,
    ):
        assert ask(name="enqueue")["items"][0]["match_source"] == "resolved"
        words = "schedule a task"
        assert ask(words=words)["state"] == "missing"

        def embedded(**kwargs):
            return query(vector=ev["axis"](0), **kwargs)

        answer = lookup(embedded, pin, False, words=words, hybrid=True)
        assert answer["state"] == "ok"
        assert [i["path"] for i in answer["items"]] == ["client.py"]

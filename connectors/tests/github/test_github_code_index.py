"""Code selection, exact Git byte coordinates and incremental publication."""

import json
import sys
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest

from fyrr_connectors.github import render


def test_missing_grammar_is_isolated(github, index, monkeypatch):
    index.scope["repositories"][0].update(code=True, code_paths=["*"])
    github.branch(
        1,
        {
            "a.rs": "fn f() {}",
            "a.py": 'def f(): db.execute("SELECT * FROM tea")',
            "a.php": "<?php function f() {}",
            "a.c": "void f(void) {}",
            "a.cpp": "void f() {}",
            "a.md": "# Heading",
            "a.yml": "test: 1",
            "a.sql": "CREATE TABLE f (id INT);",
            "a.vue": "<script>function f() {}</script>",
            "a.astro": "---\nfunction f() {}\n---",
        },
    )

    def sync():
        docs = [d["metadata"]["connector_map"] for d in index.sync().values()]
        return {d["language"]: d for d in docs}

    for lang in ("php", "cpp", "sql", "yaml", "markdown", "javascript", "typescript"):
        with monkeypatch.context() as missing:
            missing.setitem(sys.modules, f"tree_sitter_{lang}", None)
            render.code_extract._grammars.cache_clear()
            try:
                docs = sync()
            finally:
                render.code_extract._grammars.cache_clear()
        lang = {"javascript": "vue", "typescript": "astro"}.get(lang, lang)
        expected = {"rust", "python", "c", "cpp", "php", "sql", "yaml", "markdown", "vue", "astro"}
        assert docs.keys() == expected
        for other in expected - {lang}:
            assert docs[other]["extraction_status"] == "parsed"
        assert [
            s["code_symbol"]["qualified_name"]
            for s in docs["python"]["sections"]
            if "code_symbol" in s
        ] == (["f"] if lang == "sql" else ["f", "tea"])
        assert docs[lang]["extraction_status"] == "text_fallback"
        assert docs[lang]["reason"] == "missing_extra"
        assert docs[lang]["extractor_version"].startswith(
            render.code_extract.EXTRACTOR_VERSION + "-"
        )
        assert sync()[lang]["extraction_status"] == "parsed"


@pytest.mark.parametrize("ext", ["vue", "svelte", "astro"])
@pytest.mark.parametrize(
    "source",
    [
        "<script>function split() { const x = a // note</script>\n<script> 0; }</script>",
        "<script>const a = /'/; function cross() { const b = 1 </script><script> ' /; }</script>",
        '<script>function s() { const x = a // note</script>\n"<script>"; }</script>',
    ],
    ids=["line-comment", "regex-quote", "quoted-opening"],
)
def test_disconnected_scripts(ext, source):
    meta = {}
    sections = render.code_extract.extract("a." + ext, source.encode(), "", meta)
    assert "".join(section.text for section in sections) == source
    assert meta["extraction_status"] == "partial"
    assert not any("code_symbol" in record for record in meta["sections"])


@pytest.mark.parametrize("path", ["a.astro", "a.ipynb"])
def test_scan_budget(monkeypatch, path):
    source = rb"{\" " * 16384
    if path == "a.ipynb":
        source = json.dumps(
            {"cells": [{"cell_type": "code", "source": "#" + source.decode()}]}
        ).encode()
    start = time.monotonic()
    render.code_extract.extract(path, source, "", {})
    assert time.monotonic() - start < 1

    # Expire the deadline during the scan, before Tree-sitter runs.
    ticks = iter([0.0, 0.1, 0.3])
    monkeypatch.setattr(
        render.code_extract, "time", SimpleNamespace(monotonic=lambda: next(ticks, 1))
    )
    meta = {}
    render.code_extract.extract(path, source, "", meta)
    assert meta["reason"] == "parse_limit"


@pytest.mark.parametrize(
    "edit",
    [None, "def broken(", "x = )", "%time x", "%%bash", "def unfinished():", "if True:"],
)
def test_notebook_sources(github, index, edit):
    index.scope["repositories"][0].update(
        code=True, code_paths=["*"], language_overrides=[{"path": "book.json", "language": "ipynb"}]
    )
    needle = "def Needle(): return 42"
    unicode_def = "def Čaj(): return '茶'"
    # All four identical decoys precede the real definition. Source can precede cell_type.
    book = {
        "metadata": {"source": needle, "kernelspec": {"language": "IPython"}},
        "cells": [
            {"cell_type": "markdown", "source": needle},
            {"cell_type": "raw", "source": needle},
            {"cell_type": "code", "outputs": [{"source": needle}], "source": []},
            {"source": ["# π\n", needle], "cell_type": "code"},
            {"cell_type": "code", "source": '# 🍵\t"\\/\r\n' + unicode_def + "\n"},
        ],
    }
    if edit:
        source = edit + "\ndef ghost(): pass" if edit == "%%bash" else "def ghost(): pass\n" + edit
        book["cells"].insert(-1, {"cell_type": "code", "source": source})
    text = json.dumps(book, ensure_ascii=False, indent=2).replace("🍵", r"\ud83c\udf75")
    text = text.replace("/", r"\/")
    files = {"book.ipynb": text.encode(), "book.json": text.replace("\n", "\r\n").encode()}
    github.branch(1, files)
    for doc in index.sync().values():
        meta = doc["metadata"]["connector_map"]
        data = files.pop(meta["path"])
        assert meta["language"] == "ipynb"
        assert meta["extraction_status"] == ("partial" if edit else "parsed")
        assert meta.get("reason") == ("incomplete_parse" if edit else None)
        assert "".join(s["text"] for s in doc["sections"]).encode() == data
        symbols = [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]
        for symbol, body in zip(symbols, [needle, unicode_def], strict=True):
            start = data.rindex(body.encode())
            line = 1 + data.count(b"\n", 0, start)
            assert symbol["signature"] == body.split(" return")[0]
            assert symbol["source_span"] == dict(
                start_byte=start,
                end_byte=start + len(body.encode()),
                start_line=line,
                end_line=line,
            )
    assert not files


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        (b'{"cells":', "incomplete_parse"),
        (b"[" * 1000, "incomplete_parse"),
        (b'{"cells":{}}', "incomplete_parse"),
        (b'{"cells":[],"metadata":{"x":' + b"[" * 1000 + b"]" * 1000 + b"}}", "incomplete_parse"),
        (b'{"cells":[],"cells":[]}', "incomplete_parse"),
        (
            b'{"cells":[{"cell_type":"code","execution_count":NaN,'
            b'"source":["def f(): return 1"]}]}',
            "incomplete_parse",
        ),
        (b'{"cells":[{"cell_type":"code","source":[42]}]}', "incomplete_parse"),
        (
            rb'{"cells":[{"cell_type":"code","source":["def f():\n","    pass"]}]}',
            "incomplete_parse",
        ),
        (rb'{"cells":[{"cell_type":"code","source":"def f(): return \"x\""}]}', "incomplete_parse"),
        (rb'{"cells":[{"cell_type":"code","source":"def \u03c0(): pass"}]}', "incomplete_parse"),
        (
            rb'{"cells":[{"cell_type":"code","source":"def f(): return 1 # \\"}]}',
            "incomplete_parse",
        ),
        (
            b'{"cells":[{"cell_type":"code","source":"def f(): pass"},'
            b'{"cell_type":"code","source":"def broken("},'
            b'{"cell_type":"code","source":[42]}]}',
            "incomplete_parse",
        ),
        (
            b'{"cells":[{"cell_type":"code","source":"def f(): pass"}],'
            b'"metadata":{"kernelspec":{"language":"r"}}}',
            "unsupported_grammar",
        ),
        (
            b'{"cells":[{"cell_type":"code","source":"def f(): pass"}],'
            b'"metadata":{"kernelspec":{"language":"python3"},"language_info":{"name":"julia"}}}',
            "unsupported_grammar",
        ),
    ],
    ids=[
        "json",
        "depth",
        "cells",
        "nested",
        "duplicate",
        "nan",
        "source",
        "split",
        "quoted",
        "escaped",
        "trailing-escape",
        "malformed-after-edit",
        "r",
        "julia",
    ],
)
def test_notebook_fallback(data, reason):
    meta = {}
    sections = render.code_extract.extract("a.ipynb", data, "", meta)
    assert "".join(s.text for s in sections).encode() == data
    assert meta["language"] == "ipynb"
    assert meta["extraction_status"] == (
        "partial" if reason == "incomplete_parse" else "text_fallback"
    )
    assert meta["reason"] == reason
    assert not any("code_symbol" in record for record in meta["sections"])


@pytest.mark.parametrize(
    ("count", "reason", "kept"),
    [(1, "incomplete_parse", True), (100, "metadata_limit", True), (513, "parse_limit", False)],
)
def test_notebook_limits(count, reason, kept):
    cells = [{"cell_type": "code", "source": "def keep(): pass"}] * count
    if count == 513:
        # Even a captured declaration with an empty body spends the file budget.
        cells[0] = {"cell_type": "code", "source": "def unfinished():"}
        cells.insert(256, {"cell_type": "code", "source": "%time x"})
    if count == 1:
        cells.append({"cell_type": "code", "source": ["def dr", "op(): pass"]})
    data = json.dumps({"cells": cells}).encode()
    meta = {}
    sections = render.code_extract.extract("a.ipynb", data, "", meta)
    assert "".join(s.text for s in sections).encode() == data
    assert meta["reason"] == reason
    assert meta["extraction_status"] == ("partial" if kept else "text_fallback")
    assert len(json.dumps(meta, separators=(",", ":")).encode()) <= 16384
    names = [s["code_symbol"]["qualified_name"] for s in meta["sections"] if "code_symbol" in s]
    assert set(names) == ({"keep"} if kept else set())


def test_yaml_and_markdown(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["*"])
    files = {
        "ci.yml": (
            "# 🍵\r\nname: build\r\njobs: &all\r\n"
            "  'test.it': &job {run: " + "x" * 1000 + "} # comment\r\n"
            "  copy: *job\r\n---\r\n{jobs: {second: {uses: run}}}"
        ),
        "deploy.yaml": (
            "kind: ConfigMap\napiVersion: v1\nmetadata:\n  name: tea.pot\n"
            "  labels: {id: ghost}\n---\nsettings: &s\n"
            + "".join(f"  key{i}: value\n" for i in range(100))
            + "copy: *s\n"
        ),
        "a.md": (
            "# Čaj\r\n## C# ###\r\n\r\nSetext\r\n" + "=" * 900 + "\r\n\r\n"
            "# " + "茶" * 400 + "\r\n# Last\r\n~~~\r\n# ghost"
        ),
    }
    github.branch(1, files)
    expected = {
        "ci.yml": [
            ("test.it", "job", "'test.it'"),
            ("copy", "job", "copy"),
            ("second", "job", "second"),
        ],
        "deploy.yaml": [
            ("tea.pot", "resource", "name: tea.pot"),
            ("settings", "key", "settings"),
            ("copy", "key", "copy"),
        ],
        "a.md": [
            ("Čaj", "heading", "# Čaj"),
            ("C#", "heading", "## C# ###"),
            ("Setext", "heading", "Setext"),
            ("Last", "heading", "# Last"),
        ],
    }
    for doc in index.sync().values():
        meta = doc["metadata"]["connector_map"]
        assert meta["extraction_status"] == "parsed"
        symbols = [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]
        assert all(s["enclosing_symbol"] is None for s in symbols)
        if meta["language"] == "markdown":
            start = files["a.md"].encode().index(b"Setext")
            assert symbols[2]["source_span"] == dict(
                start_byte=start,
                end_byte=start + len(b"Setext\r\n") + 902,
                start_line=4,
                end_line=5,
            )
        assert [(s["qualified_name"], s["kind"], s["signature"]) for s in symbols] == expected.pop(
            meta["path"]
        )
    assert not expected


def test_deep_yaml_keeps_sibling(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["*"])
    alternating = b"".join(b" " * i + b"k:\n" + b" " * i + b"-\n" for i in range(127))
    alternating += b" " * 127 + b"x\n"
    files = {
        "alternating.yml": alternating,
        "crlf.yml": alternating.replace(b"\n", b"\r\n"),
        "cr.yml": alternating.replace(b"\n", b"\r"),
        "tabs.yml": b"--- [] " + b"?\t" * 50 + b"x\n",
        "trailing.yml": b"x: " * 79 + b"-\n",
        "prefix.yml": b"[] " + b"- " * 254 + b"x\n",
        "separated.yml": b"- a: " * 150 + b"x\n",
        "sequence.yml": b"- " * 254 + b"x\n",
        "explicit.yaml": b"? " * 254 + b"x\n",
        "keys.yml": b"".join(b" " * i + b"x:\n" for i in range(254)),
        "flow.yml": b"[" * 100 + b"x" + b"]" * 100,
        "list.yml": b"[" * 254 + b"x" + b"]" * 254,
        "map.yml": b"{x: " * 254 + b"x" + b"}" * 254,
        "ok.py": b"def ok(): pass",
    }
    github.branch(1, files)
    for doc in index.sync().values():
        meta = doc["metadata"]["connector_map"]
        assert "".join(s["text"] for s in doc["sections"]).encode() == files.pop(meta["path"])
        if meta["language"] == "python":
            assert meta["extraction_status"] == "parsed"
            assert meta["sections"][0]["code_symbol"]["qualified_name"] == "ok"
        else:
            assert (meta["extraction_status"], meta["reason"]) == ("text_fallback", "parse_limit")
    assert not files


@pytest.mark.parametrize(
    ("path", "source", "expected"),
    [
        (
            "many.py",
            "".join(f'def f{i}(): db.execute("SELECT * FROM users")\n' for i in range(40)),
            [f"f{i}" for i in range(40)],
        ),
        ("calls.py", "def run():\n" + '    c.execute("ls -la")\n' * 512, ["run"]),
        ("full.sh", "run() { :; }\n" * 101 + "psql -c 'SELECT * FROM tea'", []),
        (
            "bulk.py",
            'def run(): db.execute("'
            + "INSERT INTO users VALUES (1);" * 600
            + '")\ndef after(): pass',
            ["run", "after"],
        ),
    ],
    ids=["map", "non-sql", "shell", "statements"],
)
def test_embedded_sql_keeps_host(github, index, path, source, expected):
    index.scope["repositories"][0].update(code=True, code_paths=["*"])
    github.branch(1, {path: source})
    [doc] = index.sync().values()
    meta = doc["metadata"]["connector_map"]
    assert meta["extraction_status"] == ("parsed" if expected else "partial")
    assert "".join(section["text"] for section in doc["sections"]) == source
    if path == "full.sh":
        # Withheld names still count, so the SQL gets no section of its own.
        assert meta["reason"] == "metadata_limit" and len(doc["sections"]) == 101
    symbols = [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]
    assert [s["qualified_name"] for s in symbols if s["kind"] == "function"] == expected
    if path == "many.py":
        assert 0 < sum(s["kind"] == "table_reference" for s in symbols) < len(expected)


def test_embedded_sql(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["*"])
    files = {
        "a.py": (
            'def read():\r\n    db.execute("""SELECT \'茶\'\r\nFROM "a.b"."t.x" WHERE x = 1""")\r\n'
            '    db.execute("SELECT * FROM ghost" " WHERE x")\r\n'
            '    db.execute("SELECT * FROM ghost" + suffix)\r\n'
            '    db.execute(f"SELECT * FROM ghost")\r\n'
            '    db.execute(f"SELECT * FROM ghost WHERE x = {x}")\r\n'
            "    db.execute(\"SELECT * FROM ghost WHERE x = 'a\\tb'\")\r\n"
            '    db.execute("SELECT * FROM ghost\\n")\r\n'
            '    db.execute("SELECT * FROM ")\r\n'
            '    print("SELECT * FROM ghost")\r\n'
            '    db.execute("CREATE TABLE ' + " " * 900 + 'new_data AS SELECT * FROM old_data")\r\n'
            "def after(): pass"
        ),
        "a.sh": (
            'read() {\r\n  psql -c \'SELECT /* 茶 */ *\r\nFROM "a.b"."t.x"\'\r\n'
            '  psql -c "SELECT * FROM ghost"\\\n"tail"\n'
            '  psql -c "SELECT * FROM t_$x"\r\n'
            '  psql -c "SELECT * FROM ghost $x"\r\n'
            '  psql -c "SELECT * FROM ghost $(id)"\r\n'
            "  psql -c 'SELECT * FROM ghost'\"$x\"\r\n"
            '  psql -c "CREATE TABLE new_data AS SELECT * FROM old_data"\r\n'
            '  echo -c "SELECT * FROM ghost"\r\n}\r\nafter() { :; }'
        ),
    }
    github.branch(1, files)
    for doc in index.sync().values():
        meta = doc["metadata"]["connector_map"]
        data = files.pop(meta["path"]).encode()
        python = meta["language"] == "python"
        assert meta["extraction_status"] == ("parsed" if python else "text_fallback")
        starts = [s["source_span"]["start_byte"] for s in meta["sections"]]
        assert data.index(b"def after" if python else b"after()") in starts
        symbols = [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]
        names = ['"a.b"."t.x"', "new_data", "old_data"]
        assert [s["qualified_name"] for s in symbols] == (
            ["read", *names, "after"] if python else names
        )
        symbols = symbols[python:]
        assert symbols[1]["signature"] == ("new_data" if python else "CREATE TABLE new_data")
        name = '"a.b"."t.x"'
        start = data.index(name.encode())
        assert symbols[0] == dict(
            qualified_name=name,
            enclosing_symbol='"a.b"',
            kind="table_reference",
            signature=name,
            source_span=dict(
                start_byte=start, end_byte=start + len(name), start_line=3, end_line=3
            ),
        )
    assert not files


def test_selected_code(github, index, monkeypatch):
    files = {
        "src/lib.rs": ("rust", "struct Café;\nimpl Café { fn brew(&self) {} }\n", "Café.brew"),
        "src/app.py": (
            "python",
            "# 🍵\r\nclass Čaj:\r\n    def brew(self):\r\n        pass\r\n",
            "Čaj.brew",
        ),
        "src/app.pyw": ("python", "# 🍵\r\ndef brew(): return '茶'\r\n", "brew"),
        "src/broken.pyw": ("python", "def unfinished(", None),
        "src/ui.ts": ("typescript", "export class Čaj { brew() { return '茶' } }", "Čaj.brew"),
        "src/cup.js": ("javascript", "// 茶\r\nclass Čaj { brew() {} }", "Čaj.brew"),
        "src/view.jsx": ("jsx", "// 茶\r\nconst brew = () => <b>茶</b>;", "brew"),
        "src/cup.go": (
            "go",
            "package tea\r\ntype Čaj[T any] struct {}\r\nfunc (c *Čaj[T]) brew() {}",
            "Čaj.brew",
        ),
        "src/Cup.java": ("java", "// 茶\r\nclass Čaj { void brew() {} }", "Čaj.brew"),
        "src/App.kt": ("kotlin", "object Čaj {\r\n fun brew() = 1\r\n}", "Čaj.brew"),
        "src/Program.cs": ("csharp", "// 茶\r\nclass Čaj { void brew() {} }", "Čaj.brew"),
        "src/index.php": ("php", "<?php\r\nclass Čaj { function brew() {} }", "Čaj.brew"),
        "src/App.vue": (
            "vue",
            "<script lang='ts'>function brew(): void {}</script><template>茶</template>",
            "brew",
        ),
        "src/list.astro": (
            "astro",
            "---\nconst items = ['a'];\n---\n"
            "<ul>{items.map((i) => <li>Don't click {i}</li>)}</ul>\n"
            "<script>\nfunction brew() {}\n</script>\n"
            "<ul>{items.map((i) => <li>Can't click {i}</li>)}</ul>",
            "brew",
        ),
        "src/filter.svelte": (
            "svelte",
            """{a.replace(/'/g, "")}<script>function brew() {}</script>{a.replace(/'/g, "")}""",
            "brew",
        ),
        "src/filter.vue": (
            "vue",
            """<script setup>function brew() { return s.replace(/"/g, ''); }</script>""",
            "brew",
        ),
        "src/prose.vue": (
            "vue",
            "<template><p>Use { for objects</p></template><script>function brew() {}</script>",
            "brew",
        ),
        "src/run": ("python", "#!/usr/bin/env python3\ndef brew(): pass", "brew"),
        "Dockerfile": ("dockerfile", "# čaj\r\nFROM scratch AS brew", "brew"),
        "src/x.dialect": ("unknown", "žluťoučký 🫖", None),
        "src/x.h": ("cpp", "class Čaj { void brew() {} };", "Čaj.brew"),
        "src/cup.h": ("c", "// 茶\r\nchar *brew(void) { return 0; }", "brew"),
        "src/cup.c": ("c", "int (*brew(void))(int) { return 0; }", "brew"),
        "src/cup.cc": ("cpp", "struct Čaj { int &brew() { return x; } };", "Čaj.brew"),
        "src/cup.sc": ("scala", "object Čaj { def brew() = 1 }", "Čaj.brew"),
        "src/cup.swift": ("swift", "struct Čaj { func brew() {} }", "Čaj.brew"),
        "src/Gemfile": ("ruby", "class Tea\r\n def self.brew; end\r\nend", "Tea.brew"),
        "src/cup.lua": ("lua", "function Čaj : brew() end", "Čaj.brew"),
        "src/.bashrc": ("shell", "# 茶\r\nfunction brew { :; }", None),
        "src/build": ("shell", "#!/usr/bin/env bash\nbrew() { :; }", None),
        "src/check": ("shell", "#!/bin/sh\nbrew() { :; }", None),
        "src/broken.yaml": ("yaml", "jobs: {brew: [", None),
        "src/broken.py": ("python", "def unfinished(:\n", None),
        "src/broken.vue": (
            "vue",
            "<script>function split() { // note</script><script>\r\n}</script>",
            None,
        ),
        "src/broken.svelte": ("svelte", "<script>function brew() {}", None),
        "src/broken.astro": ("astro", "---\r\nfunction brew() {}", None),
        "src/long.rs": ("rust", "// " + "茶" * 2500 + "\nfn brew() {}", "brew"),
    }
    inputs = {path: text for path, (_, text, _) in files.items()}
    inputs.update(
        {
            "outside.rs": "fn hidden() {}",
            "src/generated/x.py": "secret",
            "src/binary": b"x\0y",
            "src/bad.py": b"\xff",
            "src/big.py": b"x" * 65537,
        }
    )
    inputs["src/link.py"] = "target"
    inputs["src/many.py"] = "def brew(): pass\n" * 200
    original = github.handle

    def respond(method, path, params, headers):
        status, body, extra = original(method, path, params, headers)
        if "/git/trees/" in path:
            next(entry for entry in body["tree"] if entry["path"] == "src/link.py")["mode"] = (
                "120000"
            )
        return status, body, extra

    monkeypatch.setattr(github, "handle", respond)
    head = github.branch(1, inputs)
    rule = index.scope["repositories"][0]
    rule.update(code_paths=["src/*"])
    assert not index.sync()
    rule.update(code=True, code_paths=[])
    assert "src/App.kt" not in {d["metadata"].get("title") for d in index.sync().values()}
    rule.update(code_paths=["src/*", "Dockerfile"], code_exclude=["src/generated/*"])
    github.requests.clear()
    index.sync()
    docs = {d["metadata"]["title"]: d for d in index.published.values()}
    assert set(docs) == {*files, "src/binary", "src/bad.py", "src/big.py", "src/many.py"}
    many = docs["src/many.py"]
    assert many["metadata"]["connector_map"]["reason"] == "metadata_limit"
    assert "".join(section["text"] for section in many["sections"]) == inputs["src/many.py"]
    assert index.listing() == set(index.published)
    for path in ["outside.rs", "src/generated/x.py", "src/big.py", "src/link.py"]:
        assert not any(url.endswith(github.commits[head][path]) for _, url, _ in github.requests)
    for path, reason in [
        ("src/binary", "binary"),
        ("src/bad.py", "invalid_utf8"),
        ("src/big.py", "size_limit"),
    ]:
        assert docs[path]["metadata"]["connector_map"]["reason"] == reason
        assert docs[path]["sections"][0]["location"]["kind"] == "code_status"
    for path, (language, text, name) in files.items():
        doc = docs[path]
        meta = doc["metadata"]["connector_map"]
        assert meta["language"] == language
        assert meta["tenant"] == "github.com:30" and meta["repo"] == 1 and meta["ref"] == "main"
        assert meta["revision"] == head and meta["blob_sha"] == github.commits[head][path]
        assert meta["extraction_status"] == (
            "parsed" if name else "partial" if path.startswith("src/broken.") else "text_fallback"
        )
        data = text.encode()
        assert "".join(s["text"] for s in doc["sections"]) == text
        symbols = {}
        for section, record in zip(doc["sections"], meta["sections"], strict=True):
            span = record["source_span"]
            assert data[span["start_byte"] : span["end_byte"]].decode() == section["text"]
            assert len(section["text"].encode()) <= 4096
            if symbol := record.get("code_symbol"):
                symbols[symbol["qualified_name"]] = symbol
            for coords in [span] + ([symbol["source_span"]] if symbol else []):
                assert coords["start_line"] == 1 + data[: coords["start_byte"]].count(b"\n")
                assert coords["end_line"] == 1 + data[: coords["end_byte"] - 1].count(b"\n")
        if name:
            symbol = symbols[name]
            assert "brew" in symbol["signature"]
            span = symbol["source_span"]
            assert "brew" in data[span["start_byte"] : span["end_byte"]].decode()
            if "." in name:
                assert (
                    symbol["kind"] == "method" and symbol["enclosing_symbol"] == name.split(".")[0]
                )
        else:
            assert not symbols
            expected = (
                "incomplete_parse" if path.startswith("src/broken.") else "unsupported_grammar"
            )
            assert meta["reason"] == expected
    github.requests.clear()
    assert index.sync() == {}
    assert not any("/git/blobs/" in url for _, url, _ in github.requests)
    monkeypatch.setattr(render.code_extract, "EXTRACTOR_VERSION", "next")
    monkeypatch.setattr(render.code_extract, "PARSE_BYTES", 10)
    assert set(index.sync()) == set(index.published)
    assert index.sync() == {}
    changed = next(d for d in index.published.values() if d["metadata"]["title"] == "src/app.py")
    fallback = changed["metadata"]["connector_map"]
    assert fallback["reason"] == "parse_limit"
    assert not any("code_symbol" in s for s in fallback["sections"])
    assert "".join(s["text"] for s in changed["sections"]) == inputs["src/app.py"]


def test_language_change_and_revocation(github, index):
    rule = index.scope["repositories"][0]
    rule.update(code=True, code_paths=["src/*"], issues=False, pull_requests=False)
    index.mode = "sync"
    github.collaborator(1, 7)
    body = "def brew(): pass"
    github.branch(1, {"src/a.py": body, "src/b.py": body})
    assert len(index.sync()) == 2
    github.branch(1, {"src/a.kt": body, "src/b.py": body})
    changes = index.sync()
    assert sorted(d["op"] for d in changes.values()) == ["delete", "upsert"]
    rule.update(language_overrides=[{"path": "src/a.kt", "language": "python"}])
    [changed] = index.sync().values()
    assert changed["metadata"]["connector_map"]["language"] == "python"
    assert not changed["readers"]
    assert (
        changed["metadata"]["connector_map"]["sections"][0]["code_symbol"]["qualified_name"]
        == "brew"
    )
    github._tick += 1
    assert list(index.run(cursor=index.cursor)) == []
    github.acls[1].clear()
    github.requests.clear()
    assert not index.sync()
    [grant] = [g for batch in index.run("permissions") for g in batch.container_grants]
    assert not grant.readers
    assert not any("/git/blobs/" in url for _, url, _ in github.requests)


def test_raised_size_limit_replaces_marker(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["src/*"])
    source = "def brew(): pass\n"
    github.branch(1, {"src/app.py": source})
    index.limits = replace(index.limits, document_max_bytes=len(source) - 1)
    [marker] = index.sync().values()
    assert marker["metadata"]["connector_map"]["reason"] == "size_limit"
    assert not index.sync()

    index.limits = replace(index.limits, document_max_bytes=len(source))
    [doc] = index.sync().values()
    assert doc["root_id"] == marker["root_id"]
    assert doc["sections"][0]["text"] == source
    assert doc["metadata"]["connector_map"]["extraction_status"] == "parsed"
    assert not index.sync()


def test_abstract_class_and_named_scopes(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["src/*"])
    prerequisites = " ".join(f"target{i:04}" for i in range(80))
    github.branch(
        1,
        {
            "src/vars.tf": 'variable "input" {}\noutput "x" {}',
            "src/Makefile": f".PHONY: {prerequisites}\nbuild: {prerequisites}\n\t@true\n",
            "src/schema.sql": 'CREATE TABLE "a.b"."tea.cup" (id INT);',
            "src/pot.ts": (
                "export abstract class Teapot { abstract lid(): void; pour() { return 1 } }"
                "\nmodule Tea { class Leaf {} }"
            ),
            "src/cup.c": "/* void ghost() {} */ struct TeaC { int x; };",
            "src/cup.cpp": (
                "namespace Hot { namespace Tea { class Pot { void pour() {} }; } } // class ghost;"
            ),
            "src/tea.cc": "void Hot :: steep() {}",
            "src/cup.scala": "trait Pour { def serve(): Unit } // def ghost() = 1",
            "src/cup.swift": "protocol Brew { func steep() } // func ghost() {}",
            "src/cup.rb": 'module DrinksRb::Cup\n def čaj; "def ghost; end"; end\nend',
            "src/cup.lua": 'function tea . pot . pour() return "function ghost() end" end',
            "src/cup.rs": "union Cup { volume: u32, weight: f32 }",
            "src/cup.php": "<?php namespace A; class Cup {} namespace B; trait Pot {}",
            "src/cup.cs": "namespace Drinks; interface Kettle { void Pour(); }",
            "src/cup.kt": "private enum class Size\ntypealias Label = String",
        },
    )
    symbols = {}
    for doc in index.sync().values():
        meta = doc["metadata"]["connector_map"]
        assert meta["extraction_status"] == "parsed"
        for record in meta["sections"]:
            if symbol := record.get("code_symbol"):
                if symbol["kind"] == "target":
                    assert symbol["signature"] == "build:"
                symbols[symbol["qualified_name"]] = (symbol["kind"], symbol["enclosing_symbol"])
    assert symbols == {
        '"a.b"."tea.cup"': ("table", '"a.b"'),
        "input": ("variable", None),
        "build": ("target", None),
        "TeaC": ("struct", None),
        "Hot": ("module", None),
        "Hot.steep": ("function", "Hot"),
        "Hot.Tea": ("module", "Hot"),
        "Hot.Tea.Pot": ("class", "Hot.Tea"),
        "Hot.Tea.Pot.pour": ("method", "Hot.Tea.Pot"),
        "Pour": ("trait", None),
        "Pour.serve": ("method", "Pour"),
        "Brew": ("protocol", None),
        "Brew.steep": ("method", "Brew"),
        "DrinksRb.Cup": ("module", "DrinksRb"),
        "DrinksRb.Cup.čaj": ("method", "DrinksRb.Cup"),
        "tea.pot.pour": ("function", "tea.pot"),
        "Teapot": ("class", None),
        "Teapot.lid": ("method", "Teapot"),
        "Teapot.pour": ("method", "Teapot"),
        "Tea": ("module", None),
        "Tea.Leaf": ("class", "Tea"),
        "Cup": ("union", None),
        "A": ("module", None),
        "A.Cup": ("class", "A"),
        "B": ("module", None),
        "B.Pot": ("trait", "B"),
        "Drinks": ("module", None),
        "Drinks.Kettle": ("interface", "Drinks"),
        "Drinks.Kettle.Pour": ("method", "Drinks.Kettle"),
        "Size": ("enum", None),
        "Label": ("type", None),
    }


def test_conditional_make_targets(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["*"])
    build = "build:\n\t@echo b"
    test = "test: build\n\t@echo t\n"
    clean = "clean:\n\t@echo c\nifdef FULL\nifndef QUIET\n\t@echo čaj\nendif\nendif"
    source = f"{build}\nifeq ($(OS),Linux)\n{test}endif\n{clean}"
    endings = {"Makefile": "\n", "sub/Makefile": "\r\n"}
    github.branch(1, {path: source.replace("\n", nl) for path, nl in endings.items()})
    docs = {d["metadata"]["title"]: d["metadata"]["connector_map"] for d in index.sync().values()}
    for path, nl in endings.items():
        meta = docs[path]
        assert meta["extraction_status"] == "parsed"
        data = source.replace("\n", nl).encode()
        symbols = [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]
        expected = [("build", build, 1, 2), ("test", test, 4, 5), ("clean", clean, 7, 13)]
        for symbol, (name, body, first, last) in zip(symbols, expected, strict=True):
            assert symbol["qualified_name"] == name
            assert symbol["enclosing_symbol"] is None
            declaration = body.replace("\n", nl).encode()
            start = data.index(declaration)
            assert symbol["source_span"] == {
                "start_byte": start,
                "end_byte": start + len(declaration),
                "start_line": first,
                "end_line": last,
            }


def test_cpp_conversion_operators_and_specialization(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["src/*"])
    data = (
        "// 茶\r\n"
        "class Tea { explicit operator bool() const { return true; } };\r\n"
        "struct A { operator bool() const; operator const char*() const; };\r\n"
        "A::operator bool() const { return false; }\r\n"
        "template <typename T> void f(T) {}\r\n"
        "template <> void f<int>(int) {}\r\n"
        "void sibling() {}\r\n"
        "A::operator const char*() const { return nullptr; }"
    ).encode()
    templates = (
        "namespace N { template <class... Ts> struct S<Ts...> {}; }\r\n"
        "struct A { template <class... Ts> operator std::tuple<Ts...>() const { return {}; } };\r\n"
        "template <> void N::f<1.5>() {}"
    )
    github.branch(1, {"src/tea.cpp": data, "src/templates.cpp": templates})
    docs = {d["metadata"]["title"]: d["metadata"]["connector_map"] for d in index.sync().values()}

    def definitions(path):
        meta = docs[path]
        assert meta["extraction_status"] == "parsed"
        return [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]

    assert [
        (s["qualified_name"], s["enclosing_symbol"]) for s in definitions("src/templates.cpp")
    ] == [
        ("N", None),
        ("N.S<Ts...>", "N"),
        ("A", None),
        ("A.operator std::tuple<Ts...>", "A"),
        ("N.f<1.5>", "N"),
    ]
    symbols = definitions("src/tea.cpp")
    expected = [
        ("Tea", "class Tea", " { explicit operator bool() const { return true; } }", 2),
        ("Tea.operator bool", "explicit operator bool() const", " { return true; }", 2),
        ("A", "struct A", " { operator bool() const; operator const char*() const; }", 3),
        ("A.operator bool", "A::operator bool() const", " { return false; }", 4),
        ("f", "void f(T)", " {}", 5),
        ("f<int>", "void f<int>(int)", " {}", 6),
        ("sibling", "void sibling()", " {}", 7),
        ("A.operator const char*", "A::operator const char*() const", " { return nullptr; }", 8),
    ]
    for symbol, (name, signature, body, line) in zip(symbols, expected, strict=True):
        assert symbol["qualified_name"] == name
        assert symbol["signature"] == signature
        source = (signature + body).encode()
        start = data.index(source)
        assert symbol["source_span"] == {
            "start_byte": start,
            "end_byte": start + len(source),
            "start_line": line,
            "end_line": line,
        }


def test_large_fallback_keeps_original_reason(github, index):
    index.scope["repositories"][0].update(code=True, code_paths=["src/*"])
    index.limits = replace(index.limits, document_max_bytes=1 << 20, max_bytes=4 << 20)
    source = "茶\n" * (1 << 18)
    reasons = {
        "src/Big.odd": "unsupported_grammar",
        "src/Big.ipynb": "parse_limit",
        "src/Big.vue": "parse_limit",
        "src/Big.kt": "parse_limit",
    }
    github.branch(1, dict.fromkeys(reasons, source))
    coverage = {}
    for doc in index.sync().values():
        meta = doc["metadata"]["connector_map"]
        assert len(meta["sections"]) < len(doc["sections"])
        assert not any("code_symbol" in record for record in meta["sections"])
        assert "".join(section["text"] for section in doc["sections"]) == source
        coverage[meta["path"]] = (meta["extraction_status"], meta["reason"])
    assert coverage == {path: ("text_fallback", reason) for path, reason in reasons.items()}

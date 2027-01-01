"""Replay hand-labelled blobs through the GitHub worker, HTTP and the installed CLI."""

import json
import os
import runpy
import subprocess
from contextlib import contextmanager
from dataclasses import replace
from itertools import groupby
from pathlib import Path

from const_arrow import completed_source, find_arrow
from labelled_sources import LONG, NAMES, File, corpus, symbol
from lookup import blob_sha, encode, location
from test_lookup import ROOT, configure, ev

from fyrr_connectors.github import code_extract
from fyrr_connectors.github.feeds import Repository
from fyrr_connectors.github.tree import FileRef

fake = runpy.run_path(str(ROOT / "connectors/tests/github/fake_github.py"))

# Language, path, search term, commented and quoted decoys, enclosing declaration,
# member, signature and incomplete edit. All line breaks below become CRLF.
CASES = [
    (
        "rust",
        "nested.rs",
        "rustprobe",
        '// fn ghost() {}\nconst MSG: &str = "fn ghost() {}";',
        "impl Žluť",
        "impl",
        "fn rustprobe(&self) {\n" + "    // 🍵 čaj\n" * 600 + "}",
        "fn rustprobe(&self)",
        "fn unfinished(",
    ),
    (
        "python",
        "inner.py",
        "pyprobe",
        '# def ghost(): pass\nmsg = "def ghost(): pass"',
        "def Žluť():",
        "function",
        "def pyprobe():\n        return '茶'",
        "def pyprobe():",
        "def unfinished(",
    ),
    (
        "python",
        "window.pyw",
        "windowprobe",
        '# def ghost(): pass\nmsg = "def ghost(): pass"',
        "def Žluť():",
        "function",
        "def windowprobe(): return '茶'",
        "def windowprobe():",
        "def unfinished(",
    ),
    (
        "typescript",
        "nested.ts",
        "tsprobe",
        '// function ghost() {}\nconst msg = "function ghost() {}";',
        "class Žluť",
        "class",
        "tsprobe(x: number): number { return x }",
        "tsprobe(x: number): number",
        "function unfinished(",
    ),
    (
        "tsx",
        "nested.tsx",
        "tsxprobe",
        '// const ghost=()=>0\nconst Tea=()=> <b a="ghost=()=>0"/>;',
        "class Žluť",
        "class",
        "tsxprobe() { return <b>茶</b> }",
        "tsxprobe()",
        "function unfinished(",
    ),
    (
        "javascript",
        "nested.js",
        "jsprobe",
        '// function ghost() {}\nconst msg = "function ghost() {}";',
        "class Žluť",
        "class",
        "jsprobe(x) { return x }",
        "jsprobe(x)",
        "function unfinished(",
    ),
    (
        "jsx",
        "nested.jsx",
        "jsxprobe",
        '// function ghost() {}\nconst msg = "function ghost() {}";',
        "class Žluť",
        "class",
        "jsxprobe() { return <b>茶</b> }",
        "jsxprobe()",
        "function unfinished(",
    ),
    (
        "go",
        "nested.go",
        "goprobe",
        'package demo\n// func ghost() {}\nconst msg = "func ghost() {}"',
        "type Žluť interface",
        "interface",
        "goprobe() string",
        "goprobe() string",
        "func unfinished(",
    ),
    (
        "java",
        "Nested.java",
        "javaprobe",
        "// void ghost() {}",
        "class Žluť",
        "class",
        'String javaprobe() { return "void ghost() {}"; }',
        "String javaprobe()",
        "class Unfinished {",
    ),
    (
        "csharp",
        "Nested.cs",
        "csprobe",
        "// void ghost() {}",
        "struct Žluť",
        "struct",
        'string csprobe() => "void ghost() {}";',
        "string csprobe()",
        "class Unfinished {",
    ),
    (
        "kotlin",
        "nested.kt",
        "ktprobe",
        '// fun ghost() {}\nval msg = "fun ghost() {}"',
        "class Žluť",
        "class",
        'fun ktprobe(): String = "茶"',
        "fun ktprobe(): String",
        "fun unfinished(",
    ),
    (
        "php",
        "nested.php",
        "phpprobe",
        '<?php\n// function ghost() {}\n$msg = "function ghost() {}";',
        "trait Žluť",
        "trait",
        'public function phpprobe() { return "茶"; }',
        "public function phpprobe()",
        "function unfinished(",
    ),
    (
        "c",
        "nested.c",
        "cprobe",
        '// void ghost() {}\nconst char *msg = "void ghost() {}";',
        "void Žluť(void)",
        "function",
        "struct cprobe { int x; }",
        "struct cprobe",
        "void unfinished(",
    ),
    (
        "cpp",
        "nested.cpp",
        "cppprobe",
        '// class ghost {};\nconst char *msg = "void ghost() {}";',
        "class Žluť",
        "class",
        "void cppprobe(int x) {}",
        "void cppprobe(int x)",
        "class Unfinished {",
    ),
    (
        "scala",
        "nested.scala",
        "scalaprobe",
        '// def ghost() = 0\nval msg = "def ghost() = 1"',
        "object Žluť",
        "object",
        'def scalaprobe(): String = /* def ghost() = 0 */ "茶"',
        "def scalaprobe(): String",
        "def unfinished(",
    ),
    (
        "swift",
        "nested.swift",
        "swiftprobe",
        '// func ghost() {}\nlet msg = "func ghost() {}"',
        "struct Žluť",
        "struct",
        'func swiftprobe() -> String { return "茶" }',
        "func swiftprobe() -> String",
        "func unfinished(",
    ),
    (
        "ruby",
        "nested.rb",
        "rubyprobe",
        '# def ghost; end\nmsg = "def ghost; end"',
        "class Tea",
        "class",
        'def rubyprobe(čaj)\n        "茶"\n    end',
        "def rubyprobe(čaj)",
        "def unfinished(",
    ),
    (
        "lua",
        "nested.lua",
        "luaprobe",
        '-- function ghost() end\nlocal msg = "function ghost() end"',
        "local function Žluť()",
        "function",
        'local function luaprobe() return "茶" end',
        "local function luaprobe()",
        "function unfinished(",
    ),
    (
        "shell",
        "nested.bash",
        "shprobe",
        '# ghost() { :; }\nmsg="ghost() { :; }"',
        "Žluť()",
        "function",
        'shprobe() { echo "茶"; }',
        "shprobe()",
        "unfinished() {",
    ),
]


# Independent labels for the exact bytes of each declaration or reference.
FORMATS = [
    (
        "yaml",
        "workflow.yml",
        "# jobs: {ghost: {}}\njobs:\n  ",
        "job",
        "jobprobe",
        "jobprobe",
        ': {run: "ghost: {}"}',
        "",
        "invalid: [",
    ),
    (
        "markdown",
        "guide.md",
        "```sh\n# ghost\n```",
        "heading",
        "mdprobe",
        "## mdprobe",
        "\n",
        "text",
        "~~~\n# ghost",
    ),
    (
        "python",
        "query.py",
        '# db.execute("SELECT * FROM ghost")\ndb.execute("SELECT * FROM ',
        "table_reference",
        "pytable",
        "pytable",
        "",
        '")',
        "db.execute(",
    ),
    (
        "shell",
        "query.sh",
        "# psql -c 'SELECT * FROM ghost'\npsql -c '",
        "table",
        "shtable",
        "CREATE TABLE shtable",
        " (id INT)",
        ";'",
        "psql -c '",
    ),
    (
        "sql",
        "schema.sql",
        "-- CREATE TABLE ghost (id INT);\nSELECT 'CREATE TABLE ghost';",
        "table",
        "sqlprobe",
        "CREATE TABLE sqlprobe",
        " (id INT)",
        ";",
        "CREATE TABLE x (",
    ),
    (
        "hcl",
        "main.tf",
        '# variable "ghost" {}',
        "variable",
        "tfprobe",
        'variable "tfprobe"',
        ' {\n  default = "variable ghost"\n}',
        "",
        'variable "unfinished" {',
    ),
    (
        "hcl",
        "vars.tfvars",
        "# ghost = true",
        "attribute",
        "varprobe",
        "varprobe",
        ' = "ghost = true"',
        "",
        "unfinished =",
    ),
    (
        "hcl",
        "params.hcl",
        "# ghost = true",
        "attribute",
        "hclprobe",
        "hclprobe",
        ' = "ghost = true"',
        "",
        "unfinished =",
    ),
    (
        "make",
        "Makefile",
        '# ghost: ; @true\nmsg = "ghost: ; @true"',
        "target",
        "makeprobe",
        "makeprobe  :",
        ' dep\n\t@echo "ghost: test"\n',
        "",
        "unfinished ???",
    ),
    (
        "dockerfile",
        "Dockerfile",
        "# FROM scratch AS ghost",
        "stage",
        "stageprobe",
        "FROM scratch AS stageprobe",
        "",
        '\nRUN echo "FROM scratch AS ghost"',
        "FROM scratch AS",
    ),
]


def components():
    decoys = (
        "<!-- 茶 <script>function Fake(){}</script> -->\r\n"
        "<template><script>function Fake(){}</script></template>\r\n"
        "<style>/* <script>function Fake(){}</script> */</style>\r\n"
        '<p>{"<script>function Fake(){}</script>"}</p>\r\n'
        '<div title="> <script>function Fake(){}</script>"></div>\r\n'
    )
    for lang, opening, closing in (
        ("vue", '<script setup lang="ts">', "</script>"),
        ("svelte", "<script context='module' lang='ts'>", "</script>"),
        ("astro", "---\r\n", "\r\n---\r\n"),
    ):
        path = "page." + lang
        prefix = opening + "// čaj </script>\r\n" + 'const tag = "</script>function Fake(){}";\r\n'
        outer = "class Čaj {\r\n  serve(): void {}\r\n}"
        js = "function again() { return `</script>`; }"
        data = (prefix + outer + closing + decoys + "<script>" + js + "</script>").encode()
        facts = []
        for name, kind, sig, body in (
            ("Čaj", "class", "class Čaj", outer),
            ("Čaj.serve", "method", "serve(): void", "serve(): void {}"),
            ("again", "function", "function again()", js),
        ):
            start = data.index(body.encode())
            facts.append(symbol(lang, name, sig, (start, start + len(body.encode())), kind=kind))
        yield lang, File(path, data, facts), b"<script>function unfinished(</script>"


def notebook(path, *, broken=False):
    first = "def bookprobe(): return '茶'"
    middle = "def Čaj(): pass"
    last = "def bookprobe(): return '酒'"
    edit = r"\ndef unfinished(" if broken else ""
    data = (
        f'{{"metadata":{{"source":"{first}"}},"cells":[\r\n'
        f'{{"cell_type":"markdown","source":"{first}"}},\r\n'
        f'{{"cell_type":"code","outputs":[{{"text":"{first}"}}],"source":["# π\\n",\r\n'
        f'"{first}\\r\\n"]}},\r\n'
        f'{{"cell_type":"code","source":"{middle}{edit}"}},\r\n'
        f'{{"cell_type":"code","source":"{last}"}}]}}'
    ).encode()
    facts = []
    for name, body in (("bookprobe", first), ("Čaj", middle), ("bookprobe", last)):
        if broken and body == middle:
            continue
        start = data.rindex(body.encode())
        facts.append(symbol("ipynb", name, f"def {name}():", (start, start + len(body.encode()))))
    return File(path, data, facts, coverage="partial" if broken else "ok")


def fixtures():
    supported = {row[0] for row in CASES + FORMATS}
    assert set(code_extract._grammars()) == supported
    files = {}
    for file in corpus():
        lang = file.facts[0]["language"] if file.facts else "unknown"
        if file.path == "comments.py":
            lang = "python"
        if file.coverage == "partial":
            # The producer drops all captures on a syntax error.
            file = replace(file, facts=[])
        if file.path == "App.vue":
            # Interpolated SQL and its variable are manual lookup labels only.
            lang = "vue"
            file = replace(file, facts=[])
        if lang == "zig":
            lang = "unknown"
        if lang not in supported and lang != "vue":
            file = replace(file, facts=[], coverage="text_fallback")
        files[file.path] = lang, file
    for lang, path, term, decoys, outer, kind, member, sig, broken in CASES:
        name = "Tea" if lang == "ruby" else "Žluť"
        opening, closing = {
            "python": ("", ""),
            "ruby": ("", "\r\nend"),
            "lua": ("", "\r\nend"),
            "c": (" {", " local;\r\n}"),
        }.get(lang, (" {", "\r\n}"))
        trailing = {"go": b"\r\n", "cpp": b";"}.get(lang, b"")
        member_kind = {"c": "struct", "python": "function", "lua": "function", "shell": "function"}
        prefix = (decoys + "\n").replace("\n", "\r\n").encode()
        opening = (outer + opening + "\r\n    ").encode()
        start = len(prefix) + len(opening)
        body = member.replace("\n", "\r\n").encode()
        data = prefix + opening + body + closing.encode()
        files[path] = (
            lang,
            File(
                path,
                data + trailing,
                [
                    symbol(lang, name, outer, (len(prefix), len(data)), kind=kind),
                    symbol(
                        lang,
                        name + "." + term,
                        sig,
                        (start, start + len(body)),
                        kind=member_kind.get(lang, "method"),
                    ),
                ],
            ),
        )
        duplicate = "copy/" + path
        files[duplicate] = lang, replace(files[path][1], path=duplicate)
        bad = "broken" + Path(path).suffix
        files[bad] = (
            lang,
            File(bad, data + trailing + b"\r\n" + broken.encode(), [], coverage="partial"),
        )
    extra = list(components())
    for lang, path, before, kind, name, sig, body, tail, broken in FORMATS:
        header = {"sql": "-- π", "markdown": "<!-- π -->"}.get(lang, "# π")
        prefix = header + "\n" + before
        if lang not in {"python", "shell", "yaml"}:
            prefix += "\n"
        data = (prefix + sig + body + tail).replace("\n", "\r\n").encode()
        start = data.index(sig.encode())
        end = start + len((sig + body).replace("\n", "\r\n").encode())
        fact = symbol(lang, name, sig, (start, end), kind=kind)
        extra.append((lang, File(path, data, [fact]), broken.encode()))
    for lang, file, edit in extra:
        files[file.path] = lang, file
        copy = "copy/" + file.path
        files[copy] = lang, replace(file, path=copy)
        bad = "broken/" + file.path
        changed = file.data + b"\r\n" + edit
        # An unclosed fence is valid Markdown through EOF.
        if lang == "markdown":
            files[bad] = lang, replace(file, path=bad, data=changed)
        else:
            files[bad] = lang, File(bad, changed, [], coverage="partial")
    for path in ("book.ipynb", "copy/book.ipynb", "broken/book.ipynb"):
        files[path] = "ipynb", notebook(path, broken=path.startswith("broken/"))
    files["rules.custom"] = (
        "rules",
        File("rules.custom", b"const customprobe: i32 = 3;", [], coverage="text_fallback"),
    )
    return files


@contextmanager
def github(work, world, plugin=None, reader_binary=None):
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
"""
    for repo in (1, 2):
        source += f"""
[[sources.scope.repositories]]
id={repo}
branch='main'
code=true
code_paths=['*']
language_overrides=[{{path='rules.custom',language='rules'}}]
issues=false
pull_requests=false
prose=false
"""
    base, env, _, addr = configure(work, ("github.com:7", "github.com:8"), source)
    env["FAKE_KEY"] = world.key

    def writer(*args):
        subprocess.run([*base, "writer", *args], env=env, check=True, stdout=subprocess.DEVNULL)

    def sync(plugin=None, *, permissions_only=False):
        if plugin:
            env["PYTHONPATH"] = str(plugin)
        extra = [] if permissions_only else ["--kind", "members", "--kind", "content"]
        writer("sync", "github", "--kind", "permissions", *extra)
        writer("commit")

    def context(binary, user="ANN", **request):
        args = [] if "question" in request else ["read"]
        raw = subprocess.check_output(
            [binary, "context", *args],
            env=dict(
                os.environ,
                FYRR_READER="http://" + addr,
                FYRR_NAMESPACE="eval",
                FYRR_API_KEY=env["EVAL_" + user],
            ),
            input=encode(request),
        )
        assert len(raw) <= 8192
        return json.loads(raw)["items" if args else "hits"]

    writer("namespace", "create")
    sync(plugin)
    reader = [reader_binary, *base[1:]] if reader_binary else base
    with ev["serve"](reader, env, "reader", addr) as server:

        def fetch(path, repo=1, user="ANN"):
            root = FileRef(repo, "main", path, "", "", None).root

            def page(**request):
                return ev["post"](
                    server, env["EVAL_" + user], "fetch", consistency="strong", **request
                )

            result = page(source_id="github", root_id=root)
            docs = result["documents"]
            while cursor := result.get("next_cursor"):
                result = page(cursor=cursor)
                [more] = result["documents"]
                assert more["root_id"] == root
                docs[0]["records"].extend(more["records"])
            return docs

        yield fetch, context, sync


def check_file(doc, file, revision, language, version):
    meta = doc["connector_map"]
    assert (meta["tenant"], meta["repo"], meta["ref"], meta["path"]) == (
        "github.com:30",
        1,
        "main",
        file.path,
    )
    assert (meta["revision"], meta["blob_sha"], meta["language"], meta["extractor_version"]) == (
        revision,
        blob_sha(file.data),
        language,
        version,
    )
    status, reason = "parsed", None
    if file.coverage == "partial":
        status, reason = "partial", "incomplete_parse"
    elif file.coverage == "text_fallback":
        status, reason = "text_fallback", "unsupported_grammar"
    assert (meta["extraction_status"], meta.get("reason")) == (status, reason)
    expected = []
    for fact in file.facts:
        [(i, j)] = fact["ranges"]
        expected.append(
            dict(
                qualified_name=fact["qualified_name"],
                kind=fact["kind"],
                signature=fact["signature"],
                enclosing_symbol=fact["enclosing_symbol"] or None,
                source_span=location(file.data, i, j),
            )
        )
    actual = []
    data = b""
    for record, section in zip(doc["records"], meta["sections"], strict=True):
        text = record["text"].encode()
        assert section["source_span"] == location(file.data, len(data), len(data) + len(text))
        data += text
        if "code_symbol" in section:
            fact = section["code_symbol"]
            assert fact["source_span"]["start_byte"] == section["source_span"]["start_byte"]
            actual.append(fact)
    assert data == file.data
    assert actual == expected, file.path


def branch(world, files, repo=1):
    rev = world.branch(repo, {path: f.data for path, (_, f) in files.items()})
    # The synthetic server normally uses sha1(data). Give it Git blob IDs.
    for path, (_, file) in files.items():
        key = blob_sha(file.data)
        world.commits[rev][path] = key
        world.blobs[key] = file.data
    return rev


def snapshot(fetch, files, revision, version, notebook_version):
    docs = {}
    for path, (lang, file) in files.items():
        [doc] = fetch(path)
        check_file(doc, file, revision, lang, notebook_version if lang == "ipynb" else version)
        docs[path] = doc
    return docs


def read(context, binary, *, doc=None, **request):
    if doc is not None:
        request = {"uri": doc["source_uri"]}
    parts = []
    first_cursor = None
    for _ in range(64):
        [item] = context(binary, **request)
        assert item["status"] == "ok"
        parts.append(item)
        if not item["truncated"]:
            if doc is not None:
                assert all(p["text"] and p["uri"] == doc["source_uri"] for p in parts)
                check_records(doc, parts)
            return b"".join(p["text"].encode() for p in parts), first_cursor, parts
        first_cursor = first_cursor or item["next_cursor"]
        request = {"cursor": item["next_cursor"]}
    raise AssertionError("too many pages")


def check_records(doc, parts):
    def records(parts):
        for key, group in groupby(parts, lambda p: (p["record_id"], p["revision"])):
            yield key, b"".join(p["text"].encode() for p in group)

    merged = list(records(parts))
    assert merged == list(records(doc["records"]))
    return merged


def check_file_pages(context, binary, doc, data):
    uri = doc["source_uri"]
    assert doc["connector_map"]["blob_sha"] == blob_sha(data)
    assert context(binary, file_uri=uri) == [{"status": "unavailable"}]
    request = {"file_uri": uri}
    replies = []
    parts = []
    first = None
    for page in range(64):
        [item] = context(binary, "BEN", **request)
        assert item["status"] == "ok" and item["uri"] == uri
        assert item["parts"] and all(p["text"] and "uri" not in p for p in item["parts"])
        replies.append({"items": [item]})
        parts.extend(item["parts"])
        if not item["truncated"]:
            assert "next_cursor" not in item
            break
        request = {"cursor": item["next_cursor"]}
        if page == 0:
            assert parts[0]["text"] != doc["records"][0]["text"]
            first = item["next_cursor"]
    else:
        raise AssertionError("too many file pages")
    merged = check_records(doc, parts)
    assert first and len(merged) > 64 and len(parts) > len(merged)
    assert b"".join(text for _, text in merged) == data
    assert completed_source(uri, replies) == data
    return first


def check_cli(context, docs, files, binaries, repo, tsx):
    # A URI crosses section boundaries. A citation stops at the end of one record.
    for path, doc in docs.items():
        for binary in binaries:
            data, _, parts = read(context, binary, doc=doc)
            assert data == files[path][1].data, path
            if path == tsx.path:
                replies = [{"items": [part]} for part in parts]
                assert find_arrow(repo, tsx, replies, "ghost") is None
                assert find_arrow(repo, replace(tsx, blob="0" * 40), replies, "Tea") is None
                hit = find_arrow(repo, tsx, replies, "Tea")
                assert hit["signature"] == "Tea=()=>"
                assert (hit["start_line"], hit["end_line"]) == (2, 2)
                assert data[hit["start_byte"] : hit["end_byte"]] == b'Tea=()=> <b a="ghost=()=>0"/>'

    refs = {}
    queries = {
        term: [path, "copy/" + path, "broken" + Path(path).suffix] for _, path, term, *_ in CASES
    }
    queries.update(
        {term: [path, "copy/" + path, "broken/" + path] for _, path, _, _, term, *_ in FORMATS}
    )
    queries["bookprobe"] = ["book.ipynb", "copy/book.ipynb", "broken/book.ipynb"]
    queries.update({name: ["one.py", "copy.py", "comments.py"] for name in NAMES})
    assert not context(binaries[0], question="absent")
    assert not context(binaries[0], question=LONG)
    for term, paths in queries.items():
        visible = {docs[p]["root_id"]: p for p in paths}
        hits = context(binaries[0], question=term)
        assert sorted(h["root_id"] for h in hits) == sorted(visible)
        for hit in hits:
            name = visible[hit["root_id"]]
            [record] = [r for r in docs[name]["records"] if r["record_id"] == hit["record_id"]]
            assert term in record["text"]
            assert record["revision"] == hit["revision"]
            assert hit["uri"] == docs[name]["source_uri"]
            ref = hit["evidence_ref"]
            assert ref.startswith("v1.")
            if term in NAMES and name != "comments.py":
                assert record["text"] == f"def {term}(): pass\n"
            for binary in binaries:
                body, cursor, _ = read(context, binary, evidence_ref=ref)
                assert body == record["text"].encode()
                assert context(binary, "BEN", evidence_ref=ref) == [{"status": "unavailable"}]
                if name == "nested.rs":
                    assert cursor
                refs[name] = ref, cursor
    return refs


def test_broken_pages():
    part = dict(record_id="one", revision="v1", text='茶"')
    page = dict(uri="source", status="ok", committed_at="now", truncated=False)
    first = {"items": [dict(page, parts=[part], truncated=True, next_cursor="next")]}

    def last(**fields):
        return {"items": [dict(page, **fields)]}

    other = dict(part, record_id="two")
    for tail in (
        last(**part),
        last(parts=[part], next_cursor="extra"),
        last(parts=[dict(part, uri="other")]),
        last(parts=[dict(part, record_id=1)]),
        last(parts=[dict(part, text="")]),
        last(parts=[dict(part, revision="v2")]),
        last(parts=[other, part]),
        last(parts=[part], status="stale_cursor"),
    ):
        assert completed_source("source", [first, tail]) is None
    assert completed_source("source", [first]) is None
    # The compact JSON wrapper, escaped quote, UTF-8 bytes and LF all count.
    final = last(parts=[part])
    part["text"] += "a" * (8191 - len(encode(final)))
    assert completed_source("source", [final]) == part["text"].encode()
    part["text"] += "a"
    assert completed_source("source", [final]) is None


def test_producer(tmp_path):
    files = fixtures()
    binaries = os.environ["FYRR_BIN"], os.environ["FYRR_READER_BIN"]
    with fake["FakeServer"](fake["FakeGitHub"]()) as server:
        world = server.world
        world.repo(2)
        world.collaborator(1, 7)
        world.collaborator(2, 8)
        book = "broken/book.ipynb"
        # Force a CLI cut on JSON escapes, a 64 KiB HTTP cut and over 64 declarations.
        path = "velký soubor.py"
        data = (
            "# "
            + ('"\\' * 40 + "🍵") * 50
            + "🍵\r\n"
            + "# čaj 🍵\r\n" * 5500
            + "".join(f"def part{i}(): pass\r\n" for i in range(70))
        ).encode()
        other = {"denied.py": files.pop("denied.py"), book: files[book]}
        other[path] = "python", File(path, data, [])
        branch(world, other, 2)
        revision = branch(world, files)
        with github(tmp_path / "live", world) as (fetch, context, sync):
            docs = snapshot(fetch, files, revision, "ts-7", "ts-8")
            assert not fetch("denied.py", 2)
            assert not fetch(book, 2)
            [private] = fetch("denied.py", 2, "BEN")
            [hit] = context(binaries[0], "BEN", question=NAMES[0])
            assert hit["root_id"] == private["root_id"]
            for binary in binaries:
                assert context(binary, evidence_ref=hit["evidence_ref"]) == [
                    {"status": "unavailable"}
                ]
                [item] = context(binary, "BEN", evidence_ref=hit["evidence_ref"])
                assert item["text"] == f"def {NAMES[0]}(): pass\n"
            repo = Repository(1, world.repos[1]["full_name"], "private", 30, "Organization", False)
            tsx_path = "nested.tsx"
            tsx = FileRef(
                repo.id,
                "main",
                tsx_path,
                world.commits[revision][tsx_path],
                revision,
                len(files[tsx_path][1].data),
                "",
            )
            refs = check_cli(context, docs, files, binaries, repo, tsx)
            [page] = context(binaries[0], file_uri=docs["nested.rs"]["source_uri"])

            lang, file = files["inner.py"]
            file = replace(file, data=file.data.replace("茶".encode(), "酒".encode()))
            files[file.path] = lang, file
            files[book] = "ipynb", notebook(book)
            edited = branch(world, files)
            sync()
            [corrected] = fetch(book)
            check_file(corrected, files[book][1], edited, "ipynb", "ts-8")
            [doc] = fetch(file.path)
            check_file(doc, file, edited, lang, "ts-7")
            for binary in binaries:
                assert context(binary, uri=docs[book]["source_uri"]) == [{"status": "unavailable"}]
                assert read(context, binary, doc=corrected)[0] == files[book][1].data
                assert context(binary, evidence_ref=refs["inner.py"][0]) == [{"status": "changed"}]
                assert context(binary, cursor=refs["nested.rs"][1]) == [{"status": "stale_cursor"}]
                assert context(binary, cursor=page["next_cursor"]) == [{"status": "stale_cursor"}]

            lang, file = files.pop("copy.py")
            files["nový soubor.py"] = lang, replace(file, path="nový soubor.py")
            revision = branch(world, files)
            # Install a new dialect for the worker alone. The HTTP reader stays up.
            plugin = tmp_path / "plugin"
            plugin.mkdir()
            (plugin / "sitecustomize.py").write_text("""
from fyrr_connectors.github import code_extract
from tree_sitter import Query

registry = code_extract._grammars()
rust, _ = registry["rust"]
registry["rules"] = rust, Query(rust, "(const_item) @constant")
code_extract.EXTRACTOR_VERSION = code_extract.NOTEBOOK_VERSION = "test-rules"
""")
            sync(plugin)
            assert not fetch("copy.py")
            lang, file = files["rules.custom"]
            fact = symbol(
                lang, "customprobe", file.data.decode(), (0, len(file.data)), kind="constant"
            )
            files[file.path] = lang, replace(file, facts=[fact], coverage="ok")
            after = snapshot(fetch, files, revision, "test-rules", "test-rules")
            [hit] = context(binaries[0], question="customprobe")
            assert hit["root_id"] == after[file.path]["root_id"]
            for binary in binaries:
                assert read(context, binary, evidence_ref=hit["evidence_ref"])[0] == file.data
        with github(tmp_path / "clean", world, plugin, binaries[1]) as (
            fetch,
            context,
            sync,
        ):
            assert snapshot(fetch, files, revision, "test-rules", "test-rules") == after
            [large] = fetch(path, 2, "BEN")
            saved = [check_file_pages(context, binary, large, data) for binary in binaries]
            world.acls[2].clear()
            world.collaborator(2, 7)
            sync(permissions_only=True)
            for binary, cursor in zip(binaries, saved, strict=True):
                assert context(binary, "BEN", file_uri=large["source_uri"]) == [
                    {"status": "unavailable"}
                ]
                assert context(binary, "BEN", cursor=cursor) == [{"status": "stale_cursor"}]

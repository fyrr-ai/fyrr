"""Replay the frozen local context checks. Emit JSON even when release is blocked."""

import argparse
import ast
import csv
import hashlib
import json
import runpy
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

from fyrr_connectors.github.tree import eligible

HERE = Path(__file__).resolve().parent
RETRIEVAL = runpy.run_path(str(HERE.parents[2] / "scripts/eval-retrieval"))
CLIENTS = ("Claude Code", "Codex", "Gemini CLI")
NOTEBOOK = "a.ipynb"


def table(name):
    with (HERE / f"{name}.tsv").open(encoding="utf-8") as file:
        yield from csv.DictReader(file, delimiter="\t", quoting=csv.QUOTE_NONE)


def fixtures(download):
    for row in table("languages"):
        for path in row["paths"].split():
            text = row["source"]
            if path != NOTEBOOK:
                text = text.replace("\\n", "\n")
            yield path, row, text, "Needle"
    for item in table("held_out"):
        path = item["path"]
        row = next(r for r in table("languages") if "a" + Path(path).suffix in r["paths"].split())
        text = None
        if download:
            url = f"https://raw.githubusercontent.com/{item['repository']}/{item['commit']}/{path}"
            with urllib.request.urlopen(url, timeout=30) as response:
                data = response.read()
            if hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise ValueError(f"{path}: source digest mismatch")
            start = int(item["line"]) - 1
            text = b"".join(data.splitlines(True)[start : start + 6]).decode()
        yield path, row, text, item["query"]


def check(owner, example, expected=None, observed=None, *, available=True):
    """Compare complete sets of labelled facts. Never accept duplicate or missing evidence."""
    result = dict(owner=owner, example=example, status="untested", metrics=None)
    if not available:
        result.update(status="unavailable")
    elif expected is not None:
        actual = observed or []
        correct = len(set(expected) & set(actual))
        passed = correct == len(expected) == len(actual) and correct > 0
        result.update(
            status="passed" if passed else "failed",
            metrics=dict(
                precision=[correct, len(actual)],
                recall=[correct, len(expected)],
                unknown=len(expected) - correct,
            ),
        )
    return result


def notebook_control(source, parse=ast.parse):
    """Native syntax only. Positions refer to UTF-8 bytes in the original JSON."""
    definitions: list[tuple[int, int]] = []
    references: list[tuple[int, int]] = []
    if parse:
        lines = json.loads(source)["cells"][0]["source"]
        for node in ast.walk(parse("".join(lines))):
            if isinstance(node, ast.FunctionDef):
                facts = definitions
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                facts = references
            else:
                continue
            offset = source.encode().index(lines[node.lineno - 1].strip().encode())
            facts.append((offset + node.col_offset, offset + node.end_col_offset))
    return definitions, references


def controls(definitions, references):
    rows = {}
    for kind, gold, found in (
        ("syntax", (91, 114), definitions),
        ("reference-site", (129, 135), references),
    ):
        result = check(2237, f"Missing or misplaced {kind} at {gold}", [gold], found)
        result["metrics"]["span_accuracy"] = result["metrics"]["recall"]
        rows[f"native/{NOTEBOOK}/{kind}"] = result
    return rows


def task_rows():
    rows = {}
    for task in table("tasks"):
        scope = task["scope"]
        clients = CLIENTS if scope == "client" else ("shared",)
        arms = ["native", "fyrr"]
        if scope in ("code", "handoff", "common", "client"):
            arms.append("Loom")
        if scope in ("engram", "common", "client"):
            arms.append("Engram")
        for arm in arms:
            for client in clients:
                for name in task["capabilities"].split():
                    key = f"{arm}/{client}/{name}"
                    if key in rows:
                        raise ValueError(f"Duplicate task: {key}")
                    rows[key] = check(int(task["owner"]), task["failing_example"])
    return rows


def language_rows(path, row):
    for arm in ("native", "fyrr", "Loom"):
        prefix = f"{arm}/{path}/"
        yield prefix + "discovery", check(2235, f"Skip {path}")
        yield prefix + "text", check(2235, f"Miss the literal in {path}")
        yield prefix + "freshness", check(2236, "Serve previous blob after rename")
        for name, owner, example in (
            ("syntax", 2237, "Wrong definition, qualified name, signature or byte range"),
            ("resolved", 2238, "Missing reference or false exact target under partial coverage"),
        ):
            available = row["edges"] != "-" and not (name == "syntax" and row["language"] == "Docs")
            yield prefix + name, check(owner, example, available=available)
        if row["edges"] != "-":
            for edge in row["edges"].split():
                yield prefix + edge, check(2238, f"Miss {edge} or bind same-name decoy")


def denied(query, fetch):
    leaked = query["hits"] or fetch["documents"] or "Forbidden" in json.dumps([query, fetch])
    return check(2228, "Denied content or metadata", [True], [not leaked])


def run(binary, download=False):
    started = time.monotonic()
    rows = task_rows()
    files, docs, queries = {}, {}, {}
    for path, row, text, query in fixtures(download):
        rows.update(language_rows(path, row))
        selected = eligible(path, prose=True, code=True)
        files[path] = dict(
            language=row["language"],
            compiler=row["compiler"],
            eligible=1,
            selected=int(selected),
            skipped=None if selected else "GitHub suffix/name filter",
            partial=None,
            failed=None,
            span_accuracy=None,
            incorrect_exact_edges=None,
            freshness=None,
        )
        rows[f"fyrr/{path}/discovery"] = check(
            2235, f"Skip {path}", [path], [path] if selected else []
        )
        if text is None:
            continue
        queries[path] = query
        docs[path] = dict(id=path, text=text, section=path, readers=["usr:ann", "usr:ben"])
    docs["ForbiddenRepo"] = dict(
        id="ForbiddenRepo",
        text="Needle ForbiddenContent",
        section="private",
        title="ForbiddenTitle",
        readers=["usr:ann"],
    )
    for doc in docs.values():
        doc["vector"] = RETRIEVAL["axis"](0)
    setup = time.monotonic()
    for path, query in queries.items():
        text = docs[path]["text"]
        match = subprocess.run(
            ["rg", "--no-config", "-nF", query],
            input=text.encode(),
            capture_output=True,
            check=False,
        )
        if match.returncode not in (0, 1):
            match.check_returncode()
        found = [int(match.stdout.split(b":", 1)[0])] if match.stdout else []
        expected = next(i for i, line in enumerate(text.splitlines(), 1) if query in line)
        rows[f"native/{path}/text"] = check(2235, "Wrong first literal line", [expected], found)
    rows.update(controls(*notebook_control(docs[NOTEBOOK]["text"])))
    indexed = time.monotonic()
    with tempfile.TemporaryDirectory() as work:
        reader, keys = RETRIEVAL["publish"](binary.resolve(), Path(work), docs)
        with reader as server:
            ev = RETRIEVAL["Evaluation"](server, keys, docs)
            ready = time.monotonic()
            for path, query in queries.items():
                found = []
                for user in RETRIEVAL["READERS"]:
                    hits, _ = ev.query(
                        user,
                        path,
                        query=query,
                        retrieval="lexical",
                        limit=2,
                        text_hits=2,
                        excerpt_chars=512,
                    )
                    if len(hits) == 1 and query in ev.passage(user, hits[0]):
                        found.append(user)
                rows[f"fyrr/{path}/text"] = check(
                    2235, "Missing literal or invalid window", RETRIEVAL["READERS"], found
                )
            allowed = ev.read("ann", "query", query="ForbiddenContent", retrieval="lexical")
            rows["fyrr/private/positive"] = check(
                2228,
                "Private control absent",
                ["ForbiddenRepo"],
                [h["root_id"] for h in allowed["hits"]],
            )
            rows["fyrr/private/denied"] = denied(
                ev.read("ben", "query", query="ForbiddenContent", retrieval="lexical"),
                ev.read("ben", "fetch", source_id="_api", root_id="ForbiddenRepo"),
            )
            done = time.monotonic()
    with binary.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    return dict(
        release=release(rows),
        files=files,
        rows=rows,
        seconds=dict(
            setup=setup - started, native=indexed - setup, index=ready - indexed, read=done - ready
        ),
        bytes=sum(len(d["text"].encode()) for d in docs.values()),
        ongoing_cost=None,
        python=sys.version.split()[0],
        native=subprocess.check_output(["rg", "--version"], text=True).splitlines()[0],
        binary_sha256=digest,
        binary=subprocess.check_output([binary, "--version"], text=True).strip(),
    )


def release(rows):
    # Pin the complete inventory independently of the observations, including open rows.
    digest = hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest()
    if digest != "3037e0553c9ee15e2865e670fd75f4d68e5b8ed97943a341f15759b76a9948f8":
        raise ValueError("Frozen matrix changed or missing row")
    if any(row["status"] == "failed" for row in rows.values()):
        return "blocked"
    if any(row["status"] != "passed" for row in rows.values()):
        return "open"
    return "passed"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--held-out", action="store_true", help="Download the pinned public files")
    args = parser.parse_args()
    report = run(args.binary, args.held_out)
    print(json.dumps(report, sort_keys=True))
    sys.exit({"passed": 0, "blocked": 1, "open": 2}[report["release"]])

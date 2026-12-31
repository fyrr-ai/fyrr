"""Offline companion to run_matrix. Never replace the release rows."""

import argparse
import hashlib
import json
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path

import run_matrix as matrix

PIN = "8b39da867e4d47e8aa159c38d716a8bdaf17ac18"
PRIVATE = "Needle ForbiddenContent"
CONTROL = "ForbiddenRepo.txt"
UNMAPPED_LINES = "some indexed chunks have no exact source line mapping; inspect the source file"


def inputs():
    rows = matrix.task_rows()
    files = {}
    for path, spec, text, query in matrix.fixtures(False):
        rows.update(matrix.language_rows(path, spec))
        if text is not None:
            if Path(path).is_absolute() or ".." in Path(path).parts or path in files:
                raise ValueError("invalid fixture path")
            if query != "Needle" or len(text) > 512:
                raise ValueError("unexpected offline fixture")
            files[path] = text
    inventory = {k: v["status"] for k, v in rows.items() if k.startswith(("Loom/", "Engram/"))}
    digest = hashlib.sha256("\n".join(sorted(inventory)).encode()).hexdigest()
    if digest != "493ecdcaa0afdba9592bd1cc4a52e0dcf02aa9b6314e9bdb549cfa0ec2a00ae5":
        raise ValueError("comparison inventory changed")
    return inventory, dict(
        matrix=files,
        private={CONTROL: PRIVATE},
        diagnostic={CONTROL: PRIVATE + " synthetic length check"},
    )


def run(loom, trees):
    def git(*args):
        return subprocess.check_output(["git", "-C", loom, *args], text=True).strip()

    if git("rev-parse", "HEAD") != PIN or git("status", "--porcelain"):
        raise ValueError("expected clean Loom checkout at " + PIN)
    started = time.monotonic()
    with tempfile.TemporaryDirectory() as work:
        env = dict(
            PATH="/usr/bin:/bin",
            HOME=work,
            LANG="C.UTF-8",
            GIT_AUTHOR_DATE="2026-12-29T00:00:00Z",
            GIT_COMMITTER_DATE="2026-12-29T00:00:00Z",
        )
        subprocess.run(
            [loom / ".venv/bin/python", "-I", Path(__file__).with_name("loom_local.py"), loom],
            cwd=work,
            env=env,
            input=json.dumps(trees),
            text=True,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=600,
        )
        data = json.loads((Path(work) / "responses.json").read_text())
    data["elapsed_seconds"] = time.monotonic() - started
    return data


def fresh(reply, sha):
    status, body = reply
    return status == 200 and body["as_of"]["commit"] == sha and body["as_of"]["stale"] is False


def lookup(pair, sha, path, text, literal):
    grep, read = pair
    partial_reason = None
    if grep[1].get("partial") is True:
        partial_reason = (
            "unmapped_lines" if grep[1].get("partial_reason") == UNMAPPED_LINES else "other"
        )
    hits = grep[1].get("matches", [])
    results = read[1].get("results", [])
    lines = text.splitlines()
    expected = [(i, s) for i, s in enumerate(lines, 1) if literal in s]
    matched = (
        fresh(grep, sha)
        and not grep[1]["truncated"]
        and not grep[1]["has_more"]
        and len(hits) == 1
        and hits[0]["path"] == path
        and [(hits[0]["line"], hits[0]["text"])] == expected
    )
    complete = (
        fresh(read, sha)
        and len(results) == 1
        and results[0]["status"] == "complete"
        and results[0]["path"] == path
        and results[0]["indexed_commit"] == sha
        and results[0]["windows"] == [dict(start_line=1, end_line=len(lines), text=text)]
    )
    return dict(
        grep_http=grep[0],
        partial_reason=partial_reason,
        hits=len(hits),
        exact_line=matched,
        read_http=read[0],
        read=results[0]["status"] if results else None,
        exact_window=complete,
    )


def denied(reply, ns):
    # Compare the entire pinned error so extra fields or text fail closed.
    message = (
        f"principal 'sa:reader1' cannot access 'parity/{ns}' (JWT namespaces + no grant). "
        "This is a repository namespace: join it with namespace.join and role viewer, or "
        "from the dashboard's Repositories page while no request waits on it, or call "
        "code.repos to see what you can join."
    )
    detail = dict(
        code="AUTH_INSUFFICIENT",
        message=message,
        reason="NO_REPO_ACCESS",
        namespace=ns,
        retry=False,
        category="auth",
        retryable=False,
    )
    return reply == [403, {"detail": detail}]


def status(ok):
    return "passed" if ok else "failed"


def score(rows, trees, data):
    rows = rows.copy()
    observations = {}
    listing = data["listing"]
    sha = data["commits"]["matrix"]
    files = listing[1].get("files", [])
    valid = (
        fresh(listing, sha)
        and not listing[1]["truncated"]
        and listing[1]["total"] == len(files)
        and all(f["indexed_commit"] == sha for f in files)
    )
    counts = Counter(f["path"] for f in files)
    valid = valid and counts.keys() <= trees["matrix"].keys()
    for path, text in trees["matrix"].items():
        first, second = data["results"]["matrix"][path]
        readers = [lookup(pair, sha, path, text, "Needle") for pair in (first, second)]
        observations[path] = dict(listed=counts[path], readers=readers)
        rows[f"Loom/{path}/discovery"] = status(valid and counts[path] == 1)
        rows[f"Loom/{path}/text"] = status(
            all(r["exact_line"] and r["exact_window"] for r in readers)
        )

    for name in ("files", "grep.literal", "read"):
        rows["Loom/shared/" + name] = "partial"
    controls = {}
    for ns in ("private", "diagnostic"):
        allowed, blocked = data["results"][ns][CONTROL]
        positive = lookup(
            allowed, data["commits"][ns], CONTROL, trees[ns][CONTROL], "ForbiddenContent"
        )
        grep, read = blocked
        found = positive["exact_line"] and positive["exact_window"]
        clean = denied(grep, ns) and denied(read, ns)
        controls[ns] = dict(
            status=status(found and clean),
            permitted=positive,
            positive=status(found),
            denied_http=[grep[0], read[0]],
            exact_denials=clean,
        )
    counts = {
        arm: Counter(v for k, v in rows.items() if k.startswith(arm + "/"))
        for arm in ("Loom", "Engram")
    }
    return dict(
        loom=PIN,
        release="open",
        counts=counts,
        rows=rows,
        observations=observations,
        controls=controls,
        index_seconds=data["index_seconds"],
        retries=data["retries"],
        elapsed_seconds=data["elapsed_seconds"],
        listing_http=listing[0],
        listing_valid=valid,
    )


def exit_code(report):
    failed = any(c["status"] == "failed" for c in report["controls"].values())
    return 1 if failed or "failed" in report["rows"].values() else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("loom", type=Path)
    args = parser.parse_args()
    rows, trees = inputs()
    report = score(rows, trees, run(args.loom.resolve(), trees))
    print(json.dumps(report, sort_keys=True))
    return exit_code(report)


if __name__ == "__main__":
    raise SystemExit(main())

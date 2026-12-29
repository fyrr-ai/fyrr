"""Retire multi-source findings, then copy a real backup back to fresh storage."""

import importlib
import json
import os
import secrets
import shutil
import sqlite3
import subprocess
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client, FyrrError
from fyrr_client.models import FetchRequest

from .conftest import ROOT, START, WRITE_TIMEOUT, Deployment
from .test_factory_memory_proofs import NS, serve
from .test_factory_memory_review import cite, reader_binaries, review_config
from .test_factory_memory_review import review_store as review_store

# Keep the guide credentials inside the fixture. The two barriers bracket deletion.
RESTORE = (
    START.split("read -r _")[0]
    + r"""
trap fyrr_stop EXIT
set -e
cd "$FYRR_GUIDE_DIR"
sed 's/name = "main"/name = "task-memory-demo"/' fyrr.toml > active.toml
sed 's|/index"|/backup"|' active.toml > backup.toml
sed 's|/index"|/restored"|;s|/mirror"|/fresh"|' active.toml > restored.toml
read -r _
fyrr --config active.toml writer namespace copy --to-config backup.toml >/dev/null
echo copied
read -r _
fyrr --config backup.toml writer namespace copy --to-config restored.toml >/dev/null
kill "${FYRR_GUIDE_PIDS[@]:1}"
wait "${FYRR_GUIDE_PIDS[@]:1}" || true
FYRR_GUIDE_PIDS=("${FYRR_GUIDE_PIDS[0]}")
export FYRR_CONFIG="$PWD/restored.toml"
fyrr writer keys >/dev/null
fyrr writer serve >&2 &
FYRR_GUIDE_PIDS+=("$!")
fyrr reader serve >&2 &
FYRR_GUIDE_PIDS+=("$!")
curl -fsS --retry 8 --retry-connrefused --retry-delay 1 "$READER/readyz" >/dev/null
echo restored
read -r _
"""
)


def granted(client: Client, namespace: str, refs: tuple[str, ...]) -> bool:
    page = client.fetch(
        namespace,
        {
            "documents": [{"source_id": "_api", "root_id": ref} for ref in refs],
            "consistency": "strong",
        },
    )
    return [doc["root_id"] for doc in page["documents"]] == list(refs)


def test_memory_admin(
    deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    module = importlib.import_module("memory_admin")
    database = tmp_path / "private ledger"
    job = module.Job("team", "repo", "fix", "abc", "retry", "a1", "ann", 200, ("bob", "operator"))
    namespace = "task-memory-demo"
    lookup: FetchRequest = {"source_id": "_api", "root_id": "f1", "consistency": "strong"}
    sources, personal = ("test-" + uuid4().hex[:12] for _ in range(2))
    credentials = {uuid4().hex: actor for actor in ("ann", "bob", "operator")}
    owner, denied, operator = credentials
    private = "Čaj 📦 private"
    save = {
        "op": "remember",
        "id": "f1",
        "text": private,
        "reason": "timeout",
        "evidence_refs": ["ticket", "log"],
    }
    inspect = {"op": "inspect", "id": "f1"}
    withheld = {"error": "withheld"}
    copies = {name: {"f1": private, "f2": private} for name in module.STORES}
    offline = True

    def check(name: str, key: str, purge: bool) -> int:
        if offline and name == "caches":
            if key == "f2":
                raise httpx.ReadTimeout(private)
            raise TimeoutError(private)
        if offline and name == "feedback":
            raise ValueError(private)
        if purge:
            copies[name].pop(key, None)
        return int(key in copies[name])

    with (
        subprocess.Popen(
            ["bash", "-c", RESTORE],
            cwd=ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as shell,
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        assert shell.stdout and shell.stdin
        guide = Deployment(*(shell.stdout.readline().strip() for _ in range(5)))
        writer.write(
            sources,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": ref, "text": ref, "readers": ["usr:ann", "usr:admin", "usr:bob"]}
                    for ref in ("repo", "ticket", "log")
                ],
            },
        )

        def can_read(context: object, actor: str, ref: str) -> bool:
            client = {"ann": ann, "bob": bob, "operator": writer}[actor]
            return bool(client.fetch(sources, {**lookup, "root_id": ref})["documents"])

        def restart(client: Client) -> Any:
            memory = module.TaskMemory(
                client, namespace, "usr:admin", database, lambda _: True, can_read, lambda: 100
            )
            stores = {
                name: module.Store(lambda k, p, n=name: check(n, k, p), 300, name == "caches")
                for name in copies
            }
            return module.Admin(
                memory, ("team", "repo"), credentials.get, lambda subject: subject == "ann", stores
            )

        def connect() -> Client:
            return Client(
                guide.reader_url, guide.writer_url, api_key=guide.admin_key, timeout=WRITE_TIMEOUT
            )

        with connect() as client:
            admin = restart(client)
            admin.setup()
            client.write(
                personal,
                {
                    "settings": {"write_api": {"open": False}},
                    "upserts": [{"id": "f1", "text": "note", "readers": ["usr:ann"]}],
                },
            )
            first = admin.run(owner, job, save)
            assert first["version"] == 1
            second = admin.run(
                owner,
                job,
                {"op": "correct", "id": "f1", "version": 1, "text": "fixed", "reason": "retested"},
            )
            obsolete = {"op": "withdraw", "id": "f1", "version": 1}
            assert admin.run(owner, job, obsolete) == {"error": "stale_edit"}
            assert admin.run(denied, job, obsolete) == withheld
            assert admin.run(owner, replace(job, assignment="other"), obsolete) == withheld
            trace = admin.run(operator, replace(job, expires_at=150), inspect)
            assert trace == dict(
                second,
                history=[first, second],
                deadline=150,
                source_valid=True,
                review="unreviewed",
                derivation="task_finding",
            )
            with Client(guide.reader_url, api_key=guide.bob_key) as reader:
                assert not reader.fetch(namespace, lookup)["documents"]
                count = reader.aggregate(
                    namespace, {"aggregations": [{"op": "count"}], "consistency": "strong"}
                )
                assert count["groups"][0]["values"] == [0]
            assert admin.run(denied, job, inspect)["history"] == [first, second]
            writer.write(sources, {"patches": [{"id": "log", "readers": ["usr:ann", "usr:admin"]}]})
            for token in (denied, "invalid"):
                for key in ("f1", "missing"):
                    for op in ("inspect", "export", "recall"):
                        assert admin.run(token, job, {"op": op, "id": key}) == withheld
                assert admin.control(token, "delete", "project") == admin.audit(token) == withheld
            assert admin.run(owner, replace(job, revision="other"), inspect) == withheld
            assert admin.run(owner, job, inspect | {"op": "export"})["history"] == [first, second]
            assert admin.control(operator, "pause", "project")["confirmed"]
            assert admin.run(owner, job, inspect) == withheld
            admin.control(operator, "resume", "project")
            single = save | {"id": "f2", "evidence_refs": ["ticket"]}
            assert admin.run(owner, job, single)["version"] == 1
            shell.stdin.write("backup\n")
            shell.stdin.flush()
            assert shell.stdout.readline().strip() == "copied"

            assert private.encode() in database.read_bytes()
            writer.write(sources, {"deletes": ["log"]})
            assert admin.run(owner, job, inspect) == withheld
            assert admin.control(operator, "delete", "source", "log")["confirmed"]
            assert admin.run(owner, job, inspect | {"id": "f2"})["version"] == 1
            assert (
                admin.run(owner, job, {"op": "withdraw", "version": 1, "id": "f2"})["status"]
                == "withdrawn"
            )
            assert private.encode() not in database.read_bytes()
            assert admin.audit(operator)["f1"]["stores"]["active"]["copies"] == 1
            report = admin.audit(operator, retry=True)
            assert private not in str(report)
            assert report["f1"]["requested"] == "delete" and report["f2"]["requested"] == "withdraw"
            stores = report["f1"]["stores"]
            assert stores["caches"]["outcome"] == stores["caches"]["processor"] == "unknown"
            timed_out = report["f2"]["stores"]["caches"]
            assert timed_out["outcome"] == "unknown" and timed_out["copies"] is None
            assert stores["feedback"]["outcome"] == "failed"
            assert set(report["f1"]["outstanding"]) == {
                "caches",
                "feedback",
                "review_history",
                "backups",
                "publications",
            }
            assert admin.audit(denied, retry=True) == withheld
            offline = False
            result = restart(client).audit(operator, retry=True)["f1"]
            # The guide writer has no version retention and skips the repeated delete.
            assert result["stores"]["active"]["outcome"] == "unknown"
            assert result["outstanding"] == ["review_history", "publications", "backups", "active"]
            assert result["stores"]["backups"] == dict(
                outcome="retained", copies=1, deadline=300, reason="retention", processor="local"
            )
            assert {name for name, items in copies.items() if items} == {
                "review_history",
                "publications",
                "backups",
            }
            assert not client.fetch(namespace, lookup)["documents"]
            with Client(guide.reader_url, api_key=guide.read_key) as reader:
                note = reader.fetch(personal, lookup)["documents"][0]
                assert note["records"][0]["text"] == "note"
            with Client(guide.reader_url, api_key=guide.bob_key) as reader:
                assert not reader.fetch(personal, lookup)["documents"]
            with closing(sqlite3.connect(database)) as db:
                assert private not in "\n".join(db.iterdump())
                assert not db.execute("SELECT * FROM history").fetchall()

        shell.stdin.write("restore\n")
        shell.stdin.flush()
        assert shell.stdout.readline().strip() == "restored"
        with connect() as client:
            admin = restart(client)
            writer.write(
                sources, {"upserts": [{"id": "log", "text": "restored", "readers": ["usr:ann"]}]}
            )
            assert client.fetch(namespace, lookup)["documents"]
            assert admin.run(owner, job, inspect) == withheld
            assert client.fetch(namespace, {**lookup, "root_id": "f2"})["documents"]
            assert admin.run(owner, job, inspect | {"id": "f2"}) == withheld
            assert admin.run(owner, job, single) == withheld
            assert admin.audit(operator)["f2"]["stores"]["active"]["outcome"] == "retained"
            restored: FetchRequest = {**lookup, "root_id": "f2"}
            client.write(namespace, {"patches": [{"id": "f2", "readers": ["usr:ann"]}]})
            with Client(guide.reader_url, api_key=guide.read_key) as reader:
                assert reader.fetch(namespace, restored)["documents"]
                assert not client.fetch(namespace, restored)["documents"]
                active = admin.audit(operator)["f2"]["stores"]["active"]
                assert active["outcome"] == "unknown" and active["copies"] is None
                retried = admin.audit(operator, retry=True)["f2"]["stores"]["active"]
                assert retried["outcome"] == "purged"
                assert not reader.fetch(namespace, restored)["documents"]
            # Split SQLite history pages, then retire one record while its neighbors stay live.
            for key in ("x", "a", "b", "c"):
                text = f"private-{key} " * 60
                assert admin.run(owner, job, single | {"id": key, "text": text})["version"] == 1
                edit = dict(op="correct", id=key, version=1, text=text + "!", reason="fix")
                assert admin.run(owner, job, edit)["version"] == 2
            assert admin.control(operator, "delete", "record", "x")["confirmed"]
            assert admin.run(owner, job, inspect | {"id": "x"}) == withheld
            ledger = database.read_bytes()
            assert b"private-x" not in ledger and b"private-a" in ledger
            for key, kind, value in (("y", "subject", "ann"), ("z", "project", "")):
                assert admin.run(owner, job, single | {"id": key})["version"] == 1
                assert admin.control(operator, "delete", "subject", "bob") == withheld
                assert admin.control(operator, "delete", kind, value)["confirmed"]
                assert admin.run(owner, job, inspect | {"id": key}) == withheld
            expiring: FetchRequest = {**lookup, "root_id": "expiring"}
            assert admin.run(owner, job, single | {"id": "expiring"})["version"] == 1
            admin.control(operator, "opt_out", "subject", "ann")
            admin.control(operator, "resume", "subject", "ann")
            assert admin.run(owner, job, single | {"id": "new"}) == withheld
            admin.memory.clock = lambda: job.expires_at
            assert admin.run(owner, job, inspect | {"id": "expiring"}) == withheld
            assert "expiring" in admin.audit(operator)
            assert not client.fetch(namespace, expiring)["documents"]


@pytest.mark.parametrize("binary", reader_binaries(), ids=lambda b: "reader" if b else "full")
def test_admin_review_restore(
    review_store: tuple[Path, str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    binary: Path | None,
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    module = importlib.import_module("memory_admin")
    proofs = importlib.import_module("memory_proofs")
    review = importlib.import_module("memory_review")
    decisions = importlib.import_module("decisions.reviewed")
    live, reader, writer = review_store
    backup, restored = (
        review_config(tmp_path, name, reader, writer) for name in ("backup", "restored")
    )
    full = shutil.which("fyrr")
    assert full
    if binary:
        (tmp_path / "fyrr").symlink_to(binary)
    sources, personal = NS + "-reviews", "personal-notes"
    monkeypatch.setenv("NOTES_KEY", "fyrr_key_" + secrets.token_hex(32))
    for path in (live, backup, restored):
        with path.open("a") as config:
            config.write(f"""
[[identity.api_keys]]
name = "notes"
key = {{ env = "NOTES_KEY" }}
namespace_prefix = "{personal}"
roles = ["read", "write"]
readers = ["usr:ann"]
""")
    subprocess.run([full, "--config", live, "writer", "keys"], check=True, timeout=90)

    def copy(source: Path, destination: Path) -> None:
        def named(path: Path, namespace: str) -> Path:
            config = path.with_suffix(".copy.toml")
            config.write_text(path.read_text().replace(f'name = "{NS}"', f'name = "{namespace}"'))
            return config

        for namespace in (NS, sources, personal):
            src, dst = named(source, namespace), named(destination, namespace)
            subprocess.run(
                [full, "--config", src, "writer", "namespace", "copy", "--to-config", dst],
                check=True,
                timeout=90,
            )

    @contextmanager
    def reading(path: Path) -> Iterator[None]:
        with monkeypatch.context() as env:
            if binary:
                env.setenv("PATH", str(tmp_path), prepend=os.pathsep)
            with serve(path, "reader", reader):
                yield

    statuses: Counter[int] = Counter()
    promotions: set[str] = set()

    class Count(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            # One review chain in this project. Record every private approval before sending.
            if request.url.path.endswith(f"/{sources}/documents"):
                for row in json.loads(request.content).get("upserts", []):
                    if row["id"].startswith("review/memory/"):
                        promotions.add(row["id"])
            response = super().handle_request(request)
            statuses[response.status_code] += 1
            return response

    def connect(key: str) -> Client:
        return Client(
            f"http://{reader}",
            f"http://{writer}" if key in ("RUNNER_KEY", "NOTES_KEY") else None,
            api_key=os.environ[key],
            transport=Count(),
            timeout=WRITE_TIMEOUT,
            max_retries=0,
        )

    with (
        connect("RUNNER_KEY") as client,
        connect("ANN_KEY") as ann,
        connect("WORKER_KEY") as bob,
        connect("NOTES_KEY") as notes,
    ):
        team = ["usr:runner", "usr:ann", "usr:bob"]
        credentials = {uuid4().hex: actor for actor in ("ann", "bob", "operator")}
        owner, denied, operator = credentials
        job = module.Job(
            "team", "repo", "fix", "abc", "retry", "a1", "ann", 200, ("bob", "operator")
        )
        lookup: FetchRequest = {"source_id": "_api", "consistency": "strong"}
        roots = ("repo", "ticket", "log")
        book = decisions.Decisions(
            sources,
            "main",
            team[0],
            client,
            {"ann": ann, "bob": bob},
            {("_api", root) for root in roots},
        )
        journal = review.Journal(book, tmp_path / "review.sqlite", lambda: 100)
        chains: dict[str, list[tuple[str, str, int]]] = {}
        cache: list[str] = []
        offline = True

        def present(reader: Client, namespace: str, key: str) -> bool:
            return bool(reader.fetch(namespace, {**lookup, "root_id": key})["documents"])

        def confirm(context: object, actor: str, refs: tuple[str, ...]) -> bool:
            return context == job and granted(
                {"ann": ann, "bob": bob, "operator": client}[actor], sources, refs
            )

        def approvals(key: str, purge: bool) -> int | None:
            if key != "f1":
                return 0
            if purge:
                result = client.write(sources, {"deletes": sorted(promotions)})
                if result["deleted"] != len(promotions):
                    return None
            count = sum(present(client, sources, name) for name in promotions)
            return count if count or purge else None

        def cached(key: str, purge: bool) -> int:
            if key != "f1":
                return 0
            if offline:
                raise httpx.ReadTimeout("private path")
            if purge:
                cache.clear()
            return len(cache)

        def restart() -> Any:
            memory = module.TaskMemory(
                client,
                NS,
                team[0],
                tmp_path / "admin.sqlite",
                lambda current: current == job,
                lambda context, actor, ref: confirm(context, actor, (ref,)),
                lambda: 100,
            )
            runner = proofs.Runner(memory, True, confirm)
            return module.Admin(
                runner,
                ("team", "repo"),
                credentials.get,
                lambda _: False,
                {
                    "review_history": module.review_history(replace(journal), chains),
                    "review_promotions": module.Store(approvals),
                    "caches": module.Store(cached, external=True),
                },
            )

        withheld = {"error": "withheld"}
        save = dict(op="remember", text="Retry", reason="test", evidence_refs=["ticket"])
        edit = dict(op="correct", version=1, text="Only once", reason="retested")
        withdraw = dict(op="withdraw", id="lost", version=2)
        recall = dict(op="recall", id="active")
        with serve(live, "writer", writer):
            admin = restart()
            admin.setup()
            client.write(
                sources, {"upserts": [{"id": ref, "readers": team, "text": ref} for ref in roots]}
            )
            notes.write(
                personal, {"upserts": [{"id": "f1", "text": "note", "readers": ["usr:ann"]}]}
            )
            with reading(live):
                finding = admin.run(
                    owner, job, dict(save, id="f1", evidence_refs=["ticket", "log"])
                )
                ticket, log = (cite(client, sources, ref) for ref in finding["evidence_refs"])
                topic = job.task
                scope = decisions.Scope("main", "abc", ["košík.py"], [], [topic])
                rule = decisions.Review(
                    scope,
                    "constraint",
                    "confirmed_outcome",
                    "2026-12-24",
                    [ticket, log],
                    finding["text"],
                    "When retries change",
                )
                window = (["ann", "bob"], 90, 200)
                old, v = journal.submit(topic, "ann", "old", rule, *window)
                v = journal.review(topic, old, v, "confirm", current=scope)
                cache.append(journal.view(topic, "ann")[old].summary)
                for author, refs in (("ann", [ticket, log]), ("bob", [log])):
                    key, n = journal.submit(
                        topic,
                        author,
                        "new",
                        replace(rule, reason="Opakuj", evidence_refs=refs),
                        *window,
                        relation="replacement",
                        target=old,
                    )
                n = journal.review(topic, key, n, "confirm", current=scope)
                merged = journal.view(topic, "bob")[key]
                assert merged.related == {old: "replacement"} and len(merged.supports) == 2
                cache.append(merged.summary)
                n = journal.review(topic, key, n, "amend", current=scope, amendment="Jednou 📦")
                n = journal.review(topic, key, n, "pin")
                pinned = journal.view(topic, "ann", current=scope)[key]
                assert pinned.pinned and pinned.summary == "Jednou 📦"
                cache.append(pinned.summary)
                assert len(promotions) == 5
                for name in ("active", "pending", "lost"):
                    assert admin.run(owner, job, dict(save, id=name))["version"] == 1
                copy(live, backup)
                active, pending, lost = (
                    admin.run(owner, job, dict(edit, id=name))
                    for name in ("active", "pending", "lost")
                )
                assert lost["version"] == 2
                admin.run(owner, job, withdraw)  # Lose the acknowledgement.
                v = journal.review(topic, old, v, "supersede")
                client.write(sources, {"deletes": ["log"]})
                assert admin.control(operator, "delete", "source", "log")["confirmed"]
                assert not journal.view(topic, "bob")
                assert (
                    admin.run(denied, job, {"op": "export", "id": "f1"})
                    == admin.audit(denied, retry=True)
                    == withheld
                )
                assert len(cache) == 3
                chains["f1"] = [(topic, old, v), (topic, key, n)]
                n = journal.review(topic, key, n, "withdraw")
                audit = admin.audit(operator)
                assert audit["lost"]["stores"]["review_history"]["outcome"] == "unknown"
                report = audit["f1"]["stores"]
                assert report["review_history"]["outcome"] == "unknown"
                assert report["review_promotions"]["copies"] == 5
                chains["f1"] = [(topic, old, v), (topic, key, n)]
                report = admin.audit(operator, retry=True)["f1"]
                assert {"caches", "review_history"} <= set(report["outstanding"])
                assert report["stores"]["review_history"]["copies"] == v + n == 9
                assert report["stores"]["caches"]["outcome"] == "unknown"
                assert report["stores"]["review_promotions"]["outcome"] == "purged"
                assert not any(present(client, sources, name) for name in promotions)
                offline = False
                assert (
                    restart().audit(operator, retry=True)["f1"]["stores"]["caches"]["outcome"]
                    == "purged"
                )
                assert not cache
                admin.runner.begin_restore([active, pending])

        copy(backup, restored)
        subprocess.run([full, "--config", restored, "writer", "keys"], check=True, timeout=90)
        with serve(restored, "writer", writer), reading(restored):
            admin = restart()
            assert present(client, sources, "log") and present(client, NS, "f1")
            assert not replace(journal).view(topic, "ann")
            client.write(sources, {"deletes": ["log"]})
            assert admin.run(owner, job, withdraw) == {"status": "withdrawn", "id": "lost"}
            assert admin.run(denied, job, withdraw) == withheld
            assert admin.run(owner, replace(job, assignment="a2"), withdraw) == withheld
            assert admin.run(owner, job, dict(withdraw, version=1)) == withheld
            request = dict(withdraw, id="pending")
            assert admin.run(owner, job, request) == {"error": "stale_edit"}
            assert admin.run(owner, job, dict(request, version=1)) == {"error": "stale_edit"}
            assert admin.memory.run(job, "ann", dict(edit, id="pending")) == pending
            assert restart().run(owner, job, request) == {"status": "withdrawn", "id": "pending"}
            assert admin.audit(operator)["f1"]["stores"]["review_promotions"]["copies"] == 5
            report = admin.audit(operator, retry=True)["f1"]["stores"]
            assert report["review_history"]["copies"] == 9
            assert report["review_promotions"]["outcome"] == "purged"
            with pytest.raises(RuntimeError, match="Reconcile"):
                restart().runner.purge_restored()
            assert admin.memory.run(job, "ann", dict(edit, id="active")) == active
            assert restart().run(owner, job, recall) == withheld
            restart().runner.purge_restored()
            assert restart().run(owner, job, recall) == active
            for name in ("f1", "lost", "pending"):
                assert not present(client, NS, name)
                assert admin.run(owner, job, dict(recall, id=name)) == withheld
            note = notes.fetch(personal, {**lookup, "root_id": "f1"})["documents"][0]
            assert note["records"][0]["text"] == "note"
            for project_client in (ann, bob, client):
                with pytest.raises(FyrrError) as error:
                    present(project_client, personal, "f1")
                assert error.value.status == 403
        methods = Counter(
            json.loads(line)["method"]
            for path in (live, restored)
            for line in path.with_suffix(".reader.jsonl").read_bytes().splitlines()
        )
        assert statuses[200] and not statuses[429]
        assert methods and methods.keys() <= {
            "GET",
            "HEAD",
            "LIST",
            "LIST_OFFSET",
            "LIST_DELIMITER",
        }
        print(
            "reader" if binary else "full", "HTTP", dict(statuses), "reader storage", dict(methods)
        )

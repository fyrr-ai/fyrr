"""Retire multi-source findings, then copy a real backup back to fresh storage."""

import importlib
import sqlite3
import subprocess
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchRequest

from .conftest import ROOT, START, WRITE_TIMEOUT, Deployment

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
                "backups",
                "publications",
            }
            assert admin.audit(denied, retry=True) == withheld
            offline = False
            result = restart(client).audit(operator, retry=True)["f1"]
            # The guide writer has no version retention and skips the repeated delete.
            assert result["stores"]["active"]["outcome"] == "unknown"
            assert result["outstanding"] == ["publications", "backups", "active"]
            assert result["stores"]["backups"] == dict(
                outcome="retained", copies=1, deadline=300, reason="retention", processor="local"
            )
            assert {name for name, items in copies.items() if items} == {"publications", "backups"}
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

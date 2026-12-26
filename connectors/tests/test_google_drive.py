"""Google Drive over HTTP with a key that cannot impersonate anyone."""

import pytest
from google_drive.fake_drive import ADMIN, FOLDER, SERVICE_ACCOUNT, FakeDrive, FakeServer

from fyrr_connectors import testkit
from fyrr_connectors.google_drive.client import ApiError


def test_files_shared_with_the_service_account(monkeypatch: pytest.MonkeyPatch) -> None:
    drive = FakeDrive(page_size=1)
    owner = "owner@example.test"
    shared = (SERVICE_ACCOUNT,)
    drive.put("direct", b"Direct", owner=owner, shared_with=shared)
    drive.put("private", b"Private", owner=owner)
    drive.put("team", owner=owner, mime=FOLDER, shared_with=shared)
    drive.put("sub", owner=owner, parent="team", mime=FOLDER)
    drive.put("nested", "Příliš žluťoučký".encode(), owner=owner, parent="sub", name="Plán týmu")
    drive.drive("company", "Company", [owner])
    drive.put("project", drive="company", mime=FOLDER, shared_with=shared)
    drive.put("inside", drive="company", parent="project", mime=FOLDER)
    drive.put("brief", b"Brief", drive="company", parent="inside")
    drive.drive("joined", "Joined", [SERVICE_ACCOUNT])
    drive.put("minutes", b"Minutes", drive="joined")
    drive.put("other", b"Other", drive="company")
    drive.drive("archive", "Archive", [owner])
    drive.put("old", b"Before joining", drive="archive")

    with FakeServer(drive, delegation=False) as server:
        monkeypatch.setenv("FYRR_TEST_GDRIVE_KEY", server.service_account)
        settings = {
            "service_account": {"env": "FYRR_TEST_GDRIVE_KEY"},
            "api_endpoint": server.endpoint,
        }

        def run(kind="content", cursor=None, **scope):
            return testkit.run_sync(
                "google-drive",
                kind,
                permissions="fixed",
                settings=settings,
                scope=scope,
                readers=["grp:team"],
                cursor=cursor,
            )

        first = run()
        rows = {r["root_id"]: r for b in first.documents for r in b["body"]["changes"]}
        assert rows.keys() == {"direct", "nested", "brief", "minutes"}
        assert all("revision_order" not in row for row in rows.values())
        assert rows["nested"]["sections"][0]["text"] == "Plán týmu\n\nPříliš žluťoučký"
        assert all(r["readers"] == ["grp:team"] for r in rows.values())
        assert rows["brief"]["metadata"]["connector_map"]["drive_id"] == "company"
        drives = run("reconcile", my_drive=False, shared_drives=["company"])
        assert drives.documents[-1]["body"]["root_ids"] == ["brief"]
        scoped = run("reconcile", folders=["team"], owners=[])
        assert scoped.documents[-1]["body"]["complete"]
        assert scoped.documents[-1]["body"]["root_ids"] == ["nested"]

        # Joined drives have their own change logs. Joining reports no file edits.
        drive.put("minutes", b"Revised")
        drive.put("new", b"New", drive="joined")
        drive.put("victim", b"Victim", drive="joined")
        drive.join("archive", type="user", emailAddress=SERVICE_ACCOUNT)
        changed = run(cursor=first.cursor)
        edits = {r["root_id"]: r for b in changed.documents for r in b["body"]["changes"]}
        assert edits.keys() == {"minutes", "new", "old", "victim"}
        assert edits["minutes"]["sections"][0]["text"] == "minutes\n\nRevised"
        assert all("revision_order" not in row for row in edits.values())
        assert drive.paths().count("/drive/v3/files/minutes/export") == 2

        drive.touch("new", trashed=True)
        trashed = run(cursor=changed.cursor)
        assert [
            (r["root_id"], r["op"]) for b in trashed.documents for r in b["body"]["changes"]
        ] == [("new", "delete")]

        # Reconciliation removes the document without advancing the content cursor.
        drive.leave("archive", f"p-{SERVICE_ACCOUNT}")
        left = run("reconcile")
        assert left.documents[-1]["body"]["complete"]
        assert "old" not in {r for b in left.documents for r in b["body"]["root_ids"]}
        drive.join("archive", type="user", emailAddress=SERVICE_ACCOUNT)
        restored = run(cursor=trashed.cursor)
        assert [r for b in restored.documents for r in b["body"]["changes"]] == [edits["old"]]

        # Relisting skips trash. The previous token must still deliver its deletion.
        drive.leave("joined", f"p-{SERVICE_ACCOUNT}")
        drive.join("joined", type="user", emailAddress=SERVICE_ACCOUNT)
        drive.touch("victim", trashed=True)
        rejoined = run(cursor=restored.cursor)
        ops = {r["root_id"]: r["op"] for b in rejoined.documents for r in b["body"]["changes"]}
        assert ops == {"minutes": "upsert", "victim": "delete"}

        # Drive reports the newly shared folder alone, not its existing children.
        drive.put("later", owner=owner, mime=FOLDER)
        drive.put("child", b"Child", owner=owner, parent="later")
        drive.share("later", type="user", emailAddress=SERVICE_ACCOUNT)
        added = run(cursor=rejoined.cursor)
        assert [r["root_id"] for b in added.documents for r in b["body"]["changes"]] == ["child"]

        drive.unshare("direct", f"p-{SERVICE_ACCOUNT}")
        drive.unshare("team", f"p-{SERVICE_ACCOUNT}")
        run(cursor=added.cursor)
        drive.fail(lambda path, p: path.endswith("/files") and "pageToken" in p, 403)
        with pytest.raises(ApiError):
            run("reconcile")
        for status in (403, 404):
            drive.fail(lambda path, p: "'inside' in parents" in p.get("q", ""), status)
            with pytest.raises(ApiError) as error:
                run("reconcile")
            assert error.value.status == status
        listing = run("reconcile")
        assert listing.documents[-1]["body"]["complete"]
        assert sorted(r for b in listing.documents for r in b["body"]["root_ids"]) == [
            "brief",
            "child",
            "minutes",
            "old",
        ]
        assert {subject for subject, _, _ in drive.requests} == {SERVICE_ACCOUNT}
        assert all(
            "/admin/" not in path and not path.endswith("/permissions") for path in drive.paths()
        )

        for admin in ({}, {"admin_email": ADMIN}):
            with pytest.raises(ValueError, match="google_drive_sync_requires_directory_delegation"):
                testkit.run_sync(
                    "google-drive", "content", permissions="sync", settings=settings | admin
                )

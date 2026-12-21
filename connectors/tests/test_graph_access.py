"""Only a confirmed delegated read of the indexed version grants access."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors._graph_access import Settings
from fyrr_connectors.config import ConfigError

ALICE = "44444444-4444-4444-8444-444444444444"
BOB = "55555555-5555-4555-8555-555555555555"
LIBRARY = {"drive_id": "b!docs", "folder_id": "folder"}
FILE = {
    "id": "01ABC",
    "name": "Notes.md",
    "size": 4,
    "file": {},
    "eTag": "v1",
    "parentReference": {"driveId": "b!docs", "id": "folder"},
    "webUrl": "https://contoso.sharepoint.com/docs/Notes.md",
    "lastModifiedDateTime": "2026-03-01T10:00:00Z",
}
DRIVE = "/v1.0/drives/b!docs/items"
ROOT = "onedrive:b!docs:01ABC"


def test_delegated_profiles(monkeypatch):
    for env in ("PRIMARY", "ALICE", "BOB"):
        monkeypatch.setenv("FYRR_TEST_" + env, env.lower())
    profiles = [
        {"user_id": ALICE, "access_token": {"env": "FYRR_TEST_ALICE"}},
        {"user_id": BOB, "access_token": {"env": "FYRR_TEST_BOB"}},
    ]
    ids = {"alice": ALICE, "bob": BOB}
    views = {"primary": "v1", "alice": "v1", "bob": "redacted"}
    me = {"id": ALICE, "accountEnabled": True}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            token = self.headers.get("Authorization")
            if token not in ("Bearer primary", "Bearer alice", "Bearer bob"):
                return self.send_json(401, {})
            who = token.split()[1]
            calls.append(who)
            url = urlsplit(self.path)
            if url.path == "/v1.0/me" and parse_qs(url.query) == {"$select": ["id,accountEnabled"]}:
                if who == "alice":
                    return self.send_json(200, me)
                if who == "bob":
                    return self.send_json(200, {"id": BOB, "accountEnabled": True})
            view = views[who]
            file = dict(FILE, eTag="v2" if view == "v2" else "v1")
            if url.path == DRIVE + "/folder/children":
                page = {"value": [file]}
                if view == "partial":
                    if url.query == "$skiptoken=next":
                        return self.send_json(200, {"value": [], "error": {}})
                    page["@odata.nextLink"] = server.endpoint + url.path + "?$skiptoken=next"
                return self.send_json(200, page)
            if url.path == DRIVE + "/01ABC/content":
                if view == "denied":
                    return self.send_json(403, {})
                return self.send_json(200, b"diff" if view == "redacted" else b"same")
            if url.path == DRIVE + "/01ABC":
                return self.send_json(200, file)
            self.send_json(400, {})

    with Serving(Handler) as server:
        prefix = "usr:graph:" + urlsplit(server.endpoint).netloc + ":"
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_PRIMARY"},
            "profiles": profiles,
        }
        source = dict(
            provider="onedrive",
            source_id="docs",
            permissions="sync",
            settings=settings,
            scope=LIBRARY,
            limits=asdict(testkit.DEFAULT_LIMITS),
        )

        def grants():
            return [
                r
                for batch in runtime.open_connector(source).permissions(None)
                for r in batch.documents
            ]

        [grant] = grants()
        assert grant.readers == (prefix + ALICE,)
        [members] = runtime.open_connector(source).members(None)
        assert [user.id for user in members.users] == [prefix[4:] + ALICE]
        for invalid in (
            {"id": ALICE},
            {"accountEnabled": True},
            {"id": BOB, "accountEnabled": True},
            {"id": ALICE, "accountEnabled": False},
            {"id": ALICE, "accountEnabled": 1},
            {"id": ALICE, "accountEnabled": True, "error": {}},
        ):
            me = invalid
            assert not grants()
        me = {"id": ALICE, "accountEnabled": True}
        calls.clear()
        for shared in ("primary ", "bob"):
            with monkeypatch.context() as patch:
                patch.setenv("FYRR_TEST_ALICE", shared)
                with pytest.raises(ConfigError, match="dedicated token"):
                    grants()
        assert not calls
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["access_token"], "env", "FYRR_TEST_PRIMARY")
            with pytest.raises(ConfigError, match="dedicated token"):
                Settings.parse(settings)

        revisions = {}
        for tag in ("v1", "v2"):
            views["primary"] = tag
            [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
            assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            revisions[tag] = row["source_revision"]
        assert revisions["v1"] != revisions["v2"]

        # Only a complete view matching both the service account and the index grants access.
        states = ("v1", "v2", "redacted", "denied", "partial")
        for indexed, primary, alice, bob in product(revisions, revisions, states, states):
            views.update(primary=primary, alice=alice, bob=bob)
            revision = revisions[indexed]
            pages = iter([[(ROOT, revision)]])
            api = runtime.open_connector(
                source, revision_view=(None, lambda pages=pages: next(pages, []))
            )
            [grant] = next(api.permissions(None)).documents
            expected = tuple(
                prefix + uid for who, uid in ids.items() if views[who] == primary == indexed
            )
            assert grant.root_id == ROOT and grant.readers == expected
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(
                expected
            )
        profiles.append(profiles[0])
        with pytest.raises(ConfigError, match="duplicate user ID"):
            Settings.parse(settings)
        profiles.clear()
        assert not grants()

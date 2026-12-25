"""Dataverse through installed provider discovery, HTTP and Arrow."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.dynamics_365.config import Scope

ID = "11111111-1111-4111-8111-111111111111"
OTHER = "22222222-2222-4222-8222-222222222222"
ACCOUNT = {"accountid": ID, "name": "Přehled", "description": "Résumé 東京 🦊", "statecode": 0}
SECOND = ACCOUNT | {"accountid": OTHER, "description": None}
USERS = {
    name: f"bbbbbbbb-1111-4111-8111-{i:012}" for i, name in enumerate(("primary", "alice", "bob"))
}
ORG = "aaaaaaaa-1111-4111-8111-111111111111"


def page(*rows, **changes):
    return {"@odata.count": len(rows), "value": rows, **changes}


@pytest.fixture
def accounts(monkeypatch):
    identities = {}
    views = {}
    for who, user in USERS.items():
        monkeypatch.setenv("TEST_" + who.upper(), who)
        identities[who] = {"UserId": user, "OrganizationId": ORG}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            bearer, _, who = self.headers["Authorization"].partition(" ")
            if bearer != "Bearer" or who not in identities:
                return self.send_json(401, {})
            if any(
                self.headers.get(name) != "4.0" for name in ("OData-Version", "OData-MaxVersion")
            ):
                return self.send_json(400, {})
            if url.path == "/api/data/v9.2/WhoAmI":
                return self.send_json(200, identities[who])
            selected = f"accountid eq {ID} or accountid eq {OTHER}"
            if ORG in url.query:
                selected += f" or accountid eq {ORG}"
            if (
                url.path != "/api/data/v9.2/accounts"
                or self.headers.get("Prefer") != "odata.maxpagesize=64"
                or parse_qs(url.query)
                != {
                    "$select": ["accountid,name,description,statecode"],
                    "$filter": [f"statecode eq 0 and ({selected})"],
                    "$count": ["true"],
                }
            ):
                return self.send_json(400, {})
            view = views[who]
            self.send_json(*(next(view) if hasattr(view, "__next__") else view))

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "TEST_PRIMARY"}}
        yield settings, views, identities


def fixed(accounts, kind, rows, **changes):
    settings, views, _ = accounts
    views["primary"] = (200, page(*rows, **changes))
    return testkit.run_sync(
        "dynamics-365",
        kind,
        settings=settings,
        scope={"account_ids": [ID, OTHER]},
        readers=["grp:sales"],
    ).documents[-1]["body"]


def test_active_accounts(accounts):
    settings, _, _ = accounts
    origin = settings["api_endpoint"]
    first, second = fixed(accounts, "content", [ACCOUNT, SECOND])["changes"]
    assert first["root_id"] == f"dynamics-365:account:{ID}"
    assert first["sections"][0]["text"] == "Přehled\n\nRésumé 東京 🦊"
    assert first["metadata"] == {
        "source_type": "dynamics-365-account",
        "title": "Přehled",
        "labels": [],
        "status": "active",
        "source_uri": f"{origin}/main.aspx?etn=account&pagetype=entityrecord&id=%7B{ID}%7D",
    }
    assert first["readers"] == ["grp:sales"]
    assert second["sections"][0]["text"] == "Přehled"
    listing = fixed(accounts, "reconcile", [])
    assert listing["complete"] and listing["root_ids"] == []


@pytest.mark.parametrize(
    ("rows", "change", "error"),
    [
        ([ACCOUNT], {"@odata.count": 2}, "listing"),
        ([ACCOUNT], {"@odata.nextLink": "https://bad.invalid"}, "listing"),
        ([ACCOUNT], {"@odata.count": True}, "listing"),
        ([ACCOUNT], {"@odata.deltaLink": None}, "listing"),
        ([ACCOUNT], {"@Microsoft.Dynamics.CRM.totalrecordcountlimitexceeded": True}, "listing"),
        ([ACCOUNT], {"@Microsoft.Dynamics.CRM.totalrecordcount": 2}, "listing"),
        ([ACCOUNT], {"@Microsoft.Dynamics.CRM.totalrecordcount": True}, "listing"),
        ([ACCOUNT], {"error": {}}, "listing"),
        ([ACCOUNT, SECOND | {"error": {}}], {}, "listing"),
        ([ACCOUNT, SECOND | {"accountid": None}], {}, "account"),
        ([ACCOUNT | {"accountid": ORG}], {}, "account"),
        ([ACCOUNT, ACCOUNT], {}, "account"),
        ([ACCOUNT | {"statecode": 1}], {}, "account"),
        ([ACCOUNT | {"statecode": False}], {}, "account"),
    ],
)
def test_bad_scan(accounts, rows, change, error):
    with pytest.raises(ValueError, match=f"^dynamics_365_{error}_invalid$"):
        fixed(accounts, "reconcile", rows, **change)


def test_quarantine_account(accounts):
    settings, views, _ = accounts

    def run(kind="content"):
        return testkit.run_sync(
            "dynamics-365", kind, settings=settings, scope={"account_ids": [ID, OTHER, ORG]}
        ).documents[0]["body"]

    bad = SECOND | {"name": " "}
    views["primary"] = (200, page(ACCOUNT, bad, ACCOUNT | {"accountid": ORG}))
    for _ in range(2):
        first, middle, last = run()["changes"]
        assert middle["sections"] == [{"text": "\0"}]
        assert first["sections"] == last["sections"] != middle["sections"]
    assert run("reconcile")["root_ids"] == [r["root_id"] for r in (first, middle, last)]
    views["primary"] = (200, page(bad))
    with pytest.raises(ValueError, match=r"^dynamics_365_account_invalid$"):
        run()
    views["primary"] = (401, {})
    with pytest.raises(ValueError, match=r"^http_failure$"):
        run()


def test_account_selection():
    for ids in (
        [],
        [ORG.upper()],
        [ID, ID],
        [f"{i:08}-1111-4111-8111-111111111111" for i in range(65)],
        [ID + " or statecode eq 1"],
        [ID.replace("-", "")],
    ):
        with pytest.raises(ConfigError):
            Scope.parse({"account_ids": ids})


def test_delegated_accounts(accounts, monkeypatch):
    settings, views, identities = accounts
    profiles = [
        {"user_id": USERS[name], "access_token": {"env": "TEST_" + name.upper()}}
        for name in ("alice", "bob")
    ]
    settings["profiles"] = profiles
    source = {
        "source_id": "sales",
        "provider": "dynamics-365",
        "permissions": "sync",
        "settings": settings,
        "scope": {"account_ids": [ID, OTHER]},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    full = (200, page(ACCOUNT, SECOND))
    absent = (200, page(SECOND))
    masked = (200, page(ACCOUNT | {"description": None}, SECOND))
    missing = (200, page(ACCOUNT, {k: v for k, v in SECOND.items() if k != "description"}))
    complete = {"full": full, "masked": masked, "absent": absent}
    personal = {
        **complete,
        "missing field": missing,
        "missing ID": (200, page(ACCOUNT, SECOND | {"accountid": None})),
        "denied": (403, {}),
        "partial": (206, full[1]),
        "paged": (200, full[1] | {"@odata.nextLink": "/more"}),
        "short": (200, full[1] | {"@odata.count": 3}),
    }
    first, second = (f"dynamics-365:account:{key}" for key in (ID, OTHER))
    alice, bob = (f"usr:profile:sales:{USERS[name]}" for name in ("alice", "bob"))
    published = {"stale": {first: "old", second: "old"}}
    for state in ("full", "masked"):
        views["primary"] = complete[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        published[state] = {r["root_id"]: r["source_revision"] for r in rows}

    # The second account is unchanged and Bob can only see that account.
    views["bob"] = absent
    for primary, reader, indexed in product(complete, personal, published):
        views["primary"], views["alice"] = complete[primary], personal[reader]
        known = published[indexed]
        grants = next(scan(known).permissions(None)).documents
        first_view = "full" if reader == "missing field" else reader
        expected = {
            first: (alice,) if primary == first_view == indexed else (),
            second: () if indexed == "stale" else (alice, bob) if reader in complete else (bob,),
        }
        assert {grant.root_id: grant.readers for grant in grants} == expected
        for g in grants:
            prefix = f"fyrr:proof:v1:{known[g.root_id]}:"
            assert g.permission_revision.startswith(prefix) == bool(g.readers)

    known = published["full"]
    views["primary"] = views["alice"] = full
    for change in (
        {"UserId": USERS["bob"]},
        {"OrganizationId": ID},
        {"error": {}},
        {"UserId": None},
    ):
        with monkeypatch.context() as patch:
            patch.setitem(identities, "alice", identities["alice"] | change)
            assert [g.readers for g in next(scan(known).permissions(None)).documents] == [
                (),
                (bob,),
            ]
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", USERS["primary"])
        patch.setitem(identities, "alice", identities["primary"])
        assert [u.id for u in next(scan(known).members(None)).users] == [bob[4:]]
    for key, value in (
        ("user_id", "alice"),
        ("user_id", USERS["bob"]),
        ("access_token", settings["access_token"]),
    ):
        with monkeypatch.context() as patch, pytest.raises(ConfigError):
            patch.setitem(profiles[0], key, value)
            scan(known)
    with monkeypatch.context() as patch, pytest.raises(ConfigError, match="dedicated token"):
        patch.setenv("TEST_ALICE", "primary ")
        next(scan(known).permissions(None))
    with monkeypatch.context() as patch, pytest.raises(ValueError, match="identity_invalid"):
        patch.setitem(identities["primary"], "OrganizationId", "bad")
        next(scan(known).permissions(None))
    views["primary"] = personal["short"]
    with pytest.raises(ValueError, match="listing_invalid"):
        next(scan(known).permissions(None))
    source["limits"]["max_rows"] = 1
    views["primary"] = missing
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["root_id"] == second and change["sections"][0]["text"] == "\0"
    views["alice"] = full
    grants = [g for part in scan(known).permissions(None) for g in part.documents]
    assert [g.readers for g in grants] == [(alice,), ()]
    views["primary"] = absent
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == first

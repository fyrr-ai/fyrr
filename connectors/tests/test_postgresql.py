"""PostgreSQL discovery and Arrow output at the psycopg streaming boundary."""

from unittest.mock import patch

import psycopg
import pytest

from fyrr_connectors import SourceContext, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.postgresql.config import Scope, Settings
from fyrr_connectors.postgresql.connector import PostgreSQL

SETTINGS = {
    "host": "db.example.com",
    "database": "work",
    "username": "fyrr_reader",
    "password": {"env": "FYRR_TEST_POSTGRESQL"},
}
SCOPE = {"schema": "docs", "table": "articles", "key": "id", "columns": ["Title", "order"]}
ALICE = {"user_id": "a", "username": "alice", "password": {"env": "TEST_ALICE"}}
BOB = {"user_id": "b", "username": "bob", "password": {"env": "TEST_BOB"}}


@pytest.fixture
def database(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_POSTGRESQL", "temporary")
    with patch.object(psycopg, "connect") as connect:
        connection = connect.return_value.__enter__.return_value
        yield connect, connection.cursor.return_value.__enter__.return_value.stream


def test_projection_and_row_identity(database):
    connect, stream = database
    stream.return_value = [(["Č/1", "Článek 🦊", "0"],), (["2", None, None],)]
    result = testkit.run_sync("postgresql", "content", settings=SETTINGS, scope=SCOPE)
    options = connect.call_args.kwargs
    assert options["sslmode"] == "verify-full" and options["gssencmode"] == "disable"
    assert options["require_auth"] == "scram-sha-256,password"
    assert options["sslcertmode"] == "disable"
    assert connect.return_value.__enter__.return_value.read_only is True
    assert "default_transaction_read_only=on" in options["options"]
    assert "search_path=pg_catalog" in options["options"]
    assert options["password"] == "temporary" and options["dbname"] == "work"
    query = stream.call_args.args[0].as_string()
    assert 'ARRAY["src"."id"::text, "src"."Title"::text, "src"."order"::text]' in query
    assert 'FROM "docs"."articles" AS src LIMIT 100001' in query
    assert "pg_column_size(vals) <= 16777216" in query
    row, fallback = result.documents[0]["body"]["changes"]
    assert row["root_id"] == "postgresql:docs.articles:%C4%8C%2F1"
    assert row["readers"] == ["grp:testkit"]
    assert row["metadata"] == {
        "source_uri": "urn:fyrr:testkit-source:postgresql:docs.articles:%C4%8C%2F1",
        "source_type": "postgresql-row",
        "title": "Článek 🦊",
        "project": "docs.articles",
        "labels": [],
    }
    assert row["sections"][0]["text"] == "Článek 🦊\n\norder: 0"
    assert fallback["sections"][0]["text"] == "2"


def test_incomplete_listing_aborts(database):
    _, stream = database
    for values, error in (
        (None, "row_too_large"),
        ([None, "Title", None], "key_invalid"),
        (["  ", "Title", None], "key_invalid"),
        (["x" * 513, "Title", None], "key_invalid"),
        (["1", "Title"], "row_invalid"),
        (["1", "Title", ["nested"]], "row_invalid"),
    ):
        stream.return_value = [(["1", "Title", None],), (values,)]
        with pytest.raises(ValueError, match=f"^postgresql_{error}$"):
            testkit.run_sync("postgresql", "reconcile", settings=SETTINGS, scope=SCOPE)


def test_late_server_error_does_not_expose_values(database):
    connect, stream = database

    def rows(query):
        yield (["1", "Title", None],)
        raise psycopg.OperationalError("sensitive details")

    stream.side_effect = rows
    with pytest.raises(ValueError, match=r"^postgresql_read_failed$") as exc:
        testkit.run_sync(
            "postgresql", "reconcile", settings={**SETTINGS, "host": "127.0.0.1"}, scope=SCOPE
        )
    assert exc.value.__suppress_context__
    assert connect.call_args.kwargs["sslmode"] == "verify-full"


def test_reject_ambiguous_connections_and_projections():
    for invalid in (
        {"database": "postgresql://db.example.org"},
        {"host": "/tmp/socket"},
        {"host": "one,two"},
        {"host": "::1%eth0,two"},
        {"password": "literal"},
        {"profiles": [ALICE, {**BOB, "user_id": "a"}]},
        {"profiles": [{**ALICE, "user_id": "a\n"}]},
        {"profiles": [{**ALICE, "username": "fyrr_reader"}]},
        {"profiles": [{**ALICE, "password": SETTINGS["password"]}]},
        {"profiles": [{**ALICE, "username": "bad role"}]},
        {"profiles": [{**ALICE, "host": "other"}]},
        {"profiles": [{"user_id": "a", "username": "alice"}]},
    ):
        with pytest.raises(ConfigError):
            Settings.parse({**SETTINGS, **invalid})
    cases: list[dict[str, object]] = [
        {"schema": "a.b"},
        {"key": "x" * 64},
        {"columns": ["*"]},
        {"columns": ["id"]},
        {"columns": ["Title", "Title"]},
        {"columns": []},
        {"query": "SELECT * FROM docs.articles"},
    ]
    for bad_scope in cases:
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **bad_scope})


def test_reader_must_finish_and_see_the_indexed_fields(database, monkeypatch):
    connect, stream = database
    monkeypatch.setenv("TEST_ALICE", "first")
    monkeypatch.setenv("TEST_BOB", "second")
    settings = Settings.parse({**SETTINGS, "profiles": [ALICE, BOB]})
    primary = [(["1", "Title", "private"],), (["2", "Other", "shared"],)]
    views = {
        "fyrr_reader": primary,
        "alice": primary[:1],
        "bob": [(["1", "Title", None],), primary[1]],
    }

    def rows(query):
        args = connect.call_args.kwargs
        user = args["user"]
        assert (
            args["password"]
            == {"fyrr_reader": "temporary", "alice": "first", "bob": "second"}[user]
        )
        yield from views[user]
        if user == "alice" and interrupted:
            raise psycopg.OperationalError("sensitive details")

    stream.side_effect = rows
    interrupted = False
    known = {}

    def scan():
        pages = iter([list(known.items())])
        return PostgreSQL(
            SourceContext(
                source_id="docs",
                permissions="sync",
                readers=(),
                settings=settings,
                scope=Scope.parse(SCOPE),
                limits=testkit.DEFAULT_LIMITS,
                next_revisions=lambda: next(pages, []),
                lookup_revisions=lambda roots: {key: known[key] for key in roots},
            )
        )

    [batch] = scan().content(None)
    for row in batch.changes.to_pylist():
        assert not row["readers"]
        known[row["root_id"]] = row["source_revision"]
    first, second = known

    def readers():
        return {
            doc.root_id: tuple(doc.readers)
            for part in scan().permissions(None)
            for doc in part.documents
        }

    alice = ("usr:profile:docs:a",)
    bob = ("usr:profile:docs:b",)
    assert readers() == {first: alice, second: bob}
    interrupted = True
    assert readers() == {first: (), second: bob}
    interrupted = False
    monkeypatch.setenv("TEST_ALICE", "temporary")
    with pytest.raises(ConfigError):
        readers()
    monkeypatch.delenv("TEST_ALICE")
    assert readers() == {first: (), second: bob}
    monkeypatch.setenv("TEST_ALICE", "first")
    # Both accounts now see the new body, but the index still holds the old one.
    primary[0][0][2] = "changed"
    assert readers() == {first: (), second: bob}
    primary.pop(0)
    [batch] = scan().content(None)
    [deleted] = batch.changes.to_pylist()
    assert deleted["op"] == "delete" and deleted["root_id"] == first

"""The clients against a real `fyrr writer serve` and `fyrr reader serve` on local storage."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterable

import pytest

from fyrr_client import AsyncClient, Client, FyrrError, upsert_batches
from fyrr_client.models import (
    AggregateRequest,
    FetchRequest,
    Filter,
    SearchHit,
    Section,
    WriteRequest,
    WriteRow,
)

from .conftest import WRITE_TIMEOUT, Deployment


def fresh_namespace() -> str:
    return f"py-client-{uuid.uuid4().hex[:12]}"


def rows(count: int) -> WriteRequest:
    # A row that carries its own vector makes no embedding call.
    return {
        "upserts": [
            {
                "id": f"doc-{n:02}",
                "text": f"Document number {n}",
                "vector": [float(n + 1)] + [0.0] * 1023,
            }
            for n in range(count)
        ]
    }


def edit(hit: SearchHit) -> str:
    """The root ID of `hit`, after giving it a key that sorts after every document."""
    root = hit["root_id"]
    hit["source_id"] = hit["root_id"] = "~"
    return root


def edited(hits: Iterable[SearchHit]) -> list[str]:
    return [edit(hit) for hit in hits]


async def edited_async(hits: AsyncIterator[SearchHit]) -> list[str]:
    return [edit(hit) async for hit in hits]


def test_namespace_routes(deployment: Deployment) -> None:
    namespace = fresh_namespace()
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as client,
        Client(deployment.reader_url, api_key=deployment.read_key) as reader,
    ):
        upserts: list[WriteRow] = [
            {"id": "a", "text": "📦 backup guide", "readers": ["usr:admin"]},
            {"id": "b", "text": "📦 backup plan", "readers": ["usr:admin"]},
        ]
        counts = client.write(
            namespace, {"settings": {"write_api": {"open": False}}, "upserts": upserts}
        )
        assert (counts["upserted"], counts["deleted"]) == (2, 0)
        reader.prewarm(namespace)
        found = client.query(
            namespace,
            {
                "query": "backup",
                "fields": {"highlights": True, "snippet": True},
                "consistency": "strong",
            },
        )
        assert sorted(hit["root_id"] for hit in found["hits"]) == ["a", "b"]
        for row in upserts:
            page = client.fetch(
                namespace, {"source_id": "_api", "root_id": row["id"], "consistency": "strong"}
            )
            assert page["documents"][0]["records"][0]["text"] == row["text"]

        hit = found["hits"][0]
        snippet = hit["snippet"]
        start, end = snippet["ranges"][0]
        assert snippet["text"][start:end] == "backup"
        excerpt = hit["excerpt"]
        assert excerpt and excerpt["highlights"] == [[2, 8]]
        start, end = excerpt["highlights"][0]
        lookup: FetchRequest = {
            "source_id": hit["source_id"],
            "root_id": hit["root_id"],
            "window": {
                "record_id": hit["record_id"],
                "revision": hit["revision"],
                "start": start,
                "end": end,
            },
            "consistency": "strong",
        }
        passage = client.fetch(namespace, lookup)
        assert passage["documents"][0]["records"] == [
            {"record_id": hit["record_id"], "revision": hit["revision"], "text": "backup"}
        ]
        assert reader.fetch(namespace, lookup)["documents"] == []
        with pytest.raises(FyrrError) as raised:
            client.fetch(namespace, {**lookup, "deadline_ms": 0})
        assert (raised.value.status, raised.value.code) == (400, "invalid_argument")
        count: AggregateRequest = {"aggregations": [{"op": "count"}], "consistency": "strong"}
        assert client.aggregate(namespace, count)["groups"][0]["values"] == [2]
        assert reader.aggregate(namespace, count)["groups"][0]["values"] == [0]
        assert client.recall(namespace, {"count": 1, "consistency": "strong"})["samples"] == 1
        with pytest.raises(FyrrError) as raised:
            reader.recall(namespace, {"count": 1})
        assert (raised.value.status, raised.value.code) == (403, "forbidden")

        for frozen, changed in [(True, True), (True, False), (False, True)]:
            assert client.patch_namespace(namespace, {"read_only": frozen}) == {
                "namespace": namespace,
                "read_only": frozen,
                "changed": changed,
            }
        client.write(namespace, {"patches": [{"id": hit["root_id"], "readers": ["usr:ann"]}]})
        revoked = client.fetch(namespace, lookup)
        assert not revoked["documents"] and not revoked["document_changed"]
        current: FetchRequest = {
            "source_id": hit["source_id"],
            "root_id": hit["root_id"],
            "consistency": "strong",
        }
        assert not client.fetch(namespace, current)["documents"]
        assert reader.fetch(namespace, current)["documents"][0]["records"][0]["text"].startswith(
            "📦 backup"
        )
        client.write(
            namespace,
            {"upserts": [{"id": hit["root_id"], "text": "edited", "readers": ["usr:admin"]}]},
        )
        edited_page = client.fetch(namespace, lookup)
        assert edited_page["document_changed"] and not edited_page["documents"]
        sections: list[Section] = [
            {"text": "Čaj", "location": {"kind": "page", "index": 1}},
            {"text": "Private", "readers": ["usr:ann"]},
        ]
        client.write(
            namespace,
            {
                "upserts": [
                    {
                        "id": hit["root_id"],
                        "sections": sections,
                        "readers": ["usr:admin", "usr:ann"],
                    }
                ]
            },
        )
        assert [r["text"] for r in client.fetch(namespace, current)["documents"][0]["records"]] == [
            "Čaj"
        ]
        assert len(reader.fetch(namespace, current)["documents"][0]["records"]) == 2
        assert client.describe_namespace(namespace)["namespace"] == namespace
        assert namespace in client.list_namespaces(namespace)["namespaces"]
        assert client.delete_namespace(fresh_namespace())["deleted"]


def test_iter_documents_pages_through_every_document(deployment: Deployment) -> None:
    namespace = fresh_namespace()
    with Client(
        deployment.reader_url,
        deployment.writer_url,
        api_key=deployment.admin_key,
        timeout=WRITE_TIMEOUT,
    ) as client:
        client.write(namespace, rows(7))
        every = [
            hit["root_id"]
            for hit in client.iter_documents(namespace, page_size=3, consistency="strong")
        ]
        assert every == [f"doc-{n:02}" for n in range(7)]
        # A caller that changes the hits it gets does not change where the scan goes on.
        assert edited(client.iter_documents(namespace, page_size=3, consistency="strong")) == every
        leaf: Filter = {"field": "root_id", "op": "gte", "value": "doc-05"}
        deep = leaf
        for _ in range(14):
            deep = {"not": deep}
        valid: list[Filter] = [deep, {"or": [leaf] * 57}]
        for tree in valid:
            some = client.iter_documents(namespace, filter=tree, page_size=1, consistency="strong")
            assert [hit["root_id"] for hit in some] == ["doc-05", "doc-06"]
        invalid: list[Filter] = [{"not": deep}, {"or": [leaf] * 58}]
        for tree in invalid:
            with pytest.raises(ValueError, match="pagination"):
                next(client.iter_documents(namespace, filter=tree, page_size=1))
        sibling = namespace + "-1"
        client.write(sibling, rows(1))
        pages = list(client.iter_namespace_pages(namespace, page_size=1))
        assert all(len(page["namespaces"]) <= 1 for page in pages)
        assert sorted(name for page in pages for name in page["namespaces"]) == [namespace, sibling]
        assert list(client.iter_namespaces(namespace, page_size=1)) == [namespace, sibling]


def test_error_answers_raise_with_status_and_code(deployment: Deployment) -> None:
    # A key with the `read` role only may not list namespaces.
    with (
        Client(deployment.reader_url, api_key=deployment.read_key) as client,
        pytest.raises(FyrrError) as raised,
    ):
        client.list_namespaces()
    assert (raised.value.status, raised.value.code) == (403, "forbidden")


def test_a_conditional_write_applies_or_skips(deployment: Deployment) -> None:
    namespace = fresh_namespace()
    with Client(
        deployment.reader_url,
        deployment.writer_url,
        api_key=deployment.admin_key,
        timeout=WRITE_TIMEOUT,
    ) as client:
        client.write(namespace, {"settings": {"attributes": {"version": "int"}}})
        first: WriteRequest = {
            "upserts": [{"id": "a", "text": "one", "version": 1, "vector": [1.0] + [0.0] * 1023}]
        }
        client.write(namespace, first)
        update = {**first["upserts"][0], "text": "two", "version": 2}
        fresh, stale = upsert_batches(
            [{**update, "version": 3}, update],
            conditions={"a": {"field": "version", "op": "lt", "value": {"row": "version"}}},
        )
        assert client.write(namespace, fresh)["upserted"] == 1
        stale["idempotency_key"] = client.issue_write_key(namespace)["idempotency_key"]
        receipt = client.write(namespace, stale)
        assert receipt.get("skipped") == 1
        assert client.write(namespace, stale) == receipt


def test_async_client_covers_the_same_routes(deployment: Deployment) -> None:
    namespace = fresh_namespace()

    async def scenario() -> None:
        async with AsyncClient(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as client:
            # Leave four bytes of the 64 KiB page for the last row, splitting before the emoji.
            batch = rows(5)
            batch["settings"] = {"write_api": {"open": False}}
            for row in batch["upserts"]:
                row["readers"] = ["usr:admin"]
            for row in batch["upserts"][:4]:
                row["text"] = "a" * 16383
            batch["upserts"][4]["text"] = "abc📦é"
            assert (await client.write(namespace, batch))["upserted"] == 5
            await client.prewarm(namespace)
            found = await client.query(namespace, {"order": "updated_at", "consistency": "strong"})
            assert len(found["hits"]) == 5
            page = await client.fetch(
                namespace,
                {
                    "documents": [
                        {"source_id": "_api", "root_id": row["id"]} for row in batch["upserts"]
                    ],
                    "consistency": "strong",
                },
            )
            cursor = page["next_cursor"]
            assert cursor and page["documents"][-1]["records"][0]["text"] == "abc"
            more: FetchRequest = {"cursor": cursor, "consistency": "strong"}
            rest = await client.fetch(namespace, more)
            assert rest["documents"][0]["records"][0]["text"] == "📦é"
            total = await client.aggregate(
                namespace, {"aggregations": [{"op": "count"}], "consistency": "strong"}
            )
            assert total["groups"][0]["values"] == [5]
            recall = await client.recall(namespace, {"count": 1, "consistency": "strong"})
            assert recall["rows"] == 5
            assert not (await client.patch_namespace(namespace, {"read_only": False}))["changed"]
            lookup: FetchRequest = {
                "source_id": "_api",
                "root_id": "doc-04",
                "consistency": "strong",
            }
            before = await client.fetch(namespace, lookup)
            assert before["documents"][0]["records"][0]["text"] == "abc📦é"
            patch: WriteRequest = {
                "idempotency_key": (await client.issue_write_key(namespace))["idempotency_key"],
                "patches": [{"id": "doc-04", "readers": ["usr:ann"]}],
            }
            receipt = await client.write(namespace, patch)
            assert await client.write(namespace, patch) == receipt
            assert not (await client.fetch(namespace, lookup))["documents"]
            with pytest.raises(FyrrError) as raised:
                await client.fetch(namespace, more)
            assert (raised.value.status, raised.value.code) == (409, "stale_cursor")
            assert (await client.delete_namespace(fresh_namespace()))["deleted"]
            ids = [
                hit["root_id"]
                async for hit in client.iter_documents(namespace, page_size=2, consistency="strong")
            ]
            assert ids == [f"doc-{n:02}" for n in range(4)]
            changed = client.iter_documents(namespace, page_size=2, consistency="strong")
            assert await edited_async(changed) == ids
            assert (await client.describe_namespace(namespace))["namespace"] == namespace
            assert [name async for name in client.iter_namespaces(namespace)] == [namespace]

    asyncio.run(scenario())

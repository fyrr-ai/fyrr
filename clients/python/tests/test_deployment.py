"""The clients against a real `fyrr writer serve` and `fyrr reader serve` on local storage."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterable

import pytest

from fyrr_client import AsyncClient, Client, FyrrError
from fyrr_client.models import Filter, SearchHit, WriteRequest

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


def test_write_query_describe_list(deployment: Deployment) -> None:
    namespace = fresh_namespace()
    with Client(
        deployment.reader_url,
        deployment.writer_url,
        api_key=deployment.admin_key,
        timeout=WRITE_TIMEOUT,
    ) as client:
        assert client.write(namespace, rows(3))["upserted"] == 3
        found = client.query(namespace, {"query": "document", "consistency": "strong"})
        assert {hit["root_id"] for hit in found["hits"]} == {"doc-00", "doc-01", "doc-02"}
        assert client.describe_namespace(namespace)["namespace"] == namespace
        assert namespace in client.list_namespaces(namespace)["namespaces"]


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
        assert list(client.iter_namespaces(namespace)) == [namespace]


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
        stale: WriteRequest = {
            "upserts": [{"id": "a", "text": "two", "version": 1, "vector": [1.0] + [0.0] * 1023}],
            "conditions": {"a": {"field": "version", "op": "lt", "value": {"row": "version"}}},
        }
        assert client.write(namespace, stale).get("skipped") == 1


def test_async_client_covers_the_same_routes(deployment: Deployment) -> None:
    namespace = fresh_namespace()

    async def scenario() -> None:
        async with AsyncClient(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as client:
            assert (await client.write(namespace, rows(5)))["upserted"] == 5
            found = await client.query(namespace, {"query": "document", "consistency": "strong"})
            assert len(found["hits"]) == 5
            ids = [
                hit["root_id"]
                async for hit in client.iter_documents(namespace, page_size=2, consistency="strong")
            ]
            assert ids == [f"doc-{n:02}" for n in range(5)]
            changed = client.iter_documents(namespace, page_size=2, consistency="strong")
            assert await edited_async(changed) == ids
            assert (await client.describe_namespace(namespace))["namespace"] == namespace
            assert [name async for name in client.iter_namespaces(namespace)] == [namespace]

    asyncio.run(scenario())

"""Retry, backoff and paging rules, against a transport that answers as scripted."""

from __future__ import annotations

import asyncio
import json
import math
import ssl
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest

from fyrr_client import AsyncClient, Client, FyrrError, upsert_batches
from fyrr_client import client as client_module
from fyrr_client.models import SearchHit, WriteCondition, WriteRequest, WriteRow

READER, WRITER = "http://reader.test", "http://writer.test"


def ok() -> httpx.Response:
    return httpx.Response(200, json={"upserted": 1, "deleted": 0})


class Script:
    """Answers each request with the next of `answers`; a callable answer may raise."""

    def __init__(
        self, *answers: httpx.Response | Callable[[httpx.Request], httpx.Response]
    ) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answer = self.answers.pop(0)
        return answer(request) if callable(answer) else answer


@pytest.fixture
def slept(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Records the waits instead of making them."""
    waits: list[float] = []

    async def async_sleep(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr(client_module, "time", SimpleNamespace(sleep=waits.append))
    monkeypatch.setattr(client_module, "asyncio", SimpleNamespace(sleep=async_sleep))
    return waits


def found() -> httpx.Response:
    return httpx.Response(200, json={"hits": []})


def timed_out(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("slow", request=request)


def connect_timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectTimeout("slow", request=request)


def refused(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("refused", request=request)


def certificate(request: httpx.Request) -> httpx.Response:
    """What httpx raises for a server certificate that does not verify."""
    cause = ssl.SSLCertVerificationError(1, "certificate verify failed: self-signed certificate")
    raise httpx.ConnectError("certificate verify failed", request=request) from cause


def client(script: Script, max_retries: int = 3, backoff: float = 0.5) -> Client:
    return Client(
        READER,
        WRITER,
        api_key="k",
        transport=httpx.MockTransport(script),
        max_retries=max_retries,
        backoff=backoff,
    )


WRITE: WriteRequest = {"upserts": [{"id": "a", "text": "t"}]}


def write(client: Client) -> object:
    return client.write("ns", WRITE)


def patch(client: Client) -> object:
    return client.patch_namespace("ns", {"read_only": True})


def delete(client: Client) -> object:
    return client.delete_namespace("ns")


@pytest.mark.parametrize("status", [408, 429, 500, 503, 504])
def test_a_read_is_retried_on_the_retryable_statuses(status: int, slept: list[float]) -> None:
    script = Script(httpx.Response(status, json={"error": "busy"}), found())
    assert client(script).query("ns", {})["hits"] == []
    assert len(script.requests) == 2 and len(slept) == 1


def test_a_read_is_retried_after_a_connection_error_and_a_timeout(slept: list[float]) -> None:
    script = Script(refused, timed_out, found())
    assert client(script).query("ns", {})["hits"] == []
    assert len(slept) == 2


@pytest.mark.parametrize("send", [write, patch, delete])
def test_a_change_is_retried_only_when_it_was_not_sent(
    send: Callable[[Client], object], slept: list[float]
) -> None:
    script = Script(refused, connect_timeout, ok())
    send(client(script))
    assert len(script.requests) == 3 and len(slept) == 2


@pytest.mark.parametrize("send", [write, patch, delete])
@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(503, json={"error": "outcome_unknown"}),
        httpx.Response(429, headers={"Retry-After": "1"}, json={"error": "rate_limited"}),
        timed_out,
    ],
)
def test_a_change_that_may_have_applied_is_not_retried(
    send: Callable[[Client], object],
    answer: httpx.Response | Callable[[httpx.Request], httpx.Response],
    slept: list[float],
) -> None:
    script = Script(answer, ok())
    with pytest.raises((FyrrError, httpx.TimeoutException)):
        send(client(script))
    assert len(script.requests) == 1 and slept == []


def test_a_wrong_request_is_not_retried(slept: list[float]) -> None:
    def unsupported(request: httpx.Request) -> httpx.Response:
        raise httpx.UnsupportedProtocol("no scheme", request=request)

    script = Script(unsupported, found())
    with pytest.raises(httpx.UnsupportedProtocol):
        client(script).query("ns", {})
    assert len(script.requests) == 1


def test_an_answer_that_is_not_json_is_a_fyrr_error() -> None:
    for status, body in [(200, "<html>"), (202, "")]:
        script = Script(httpx.Response(status, text=body))
        with pytest.raises(FyrrError) as raised:
            client(script).query("ns", {})
        assert (raised.value.status, raised.value.code) == (status, "invalid_json")


@pytest.mark.parametrize(
    ("status", "code"),
    [(400, "invalid_argument"), (400, "scan_limit_exceeded"), (424, "embedding_provider_refused")],
)
def test_other_errors_are_final(slept: list[float], status: int, code: str) -> None:
    script = Script(httpx.Response(status, json={"error": code}))
    with pytest.raises(FyrrError) as raised:
        client(script).query("ns", {})
    assert (raised.value.status, raised.value.code) == (status, code)
    assert slept == []


def test_retry_after_is_honoured_until_the_cap(slept: list[float]) -> None:
    script = Script(
        httpx.Response(408, headers={"Retry-After": "7"}, json={"error": "deadline_exceeded"}),
        httpx.Response(503, headers={"Retry-After": "100000"}, json={"error": "busy"}),
        found(),
    )
    with pytest.raises(FyrrError) as raised:
        client(script).query("ns", {})
    assert slept == [7.0]
    assert raised.value.retry_after == 100000.0 and len(script.requests) == 2


def test_backoff_doubles_and_gives_up(slept: list[float]) -> None:
    script = Script(*[httpx.Response(503, json={"error": "busy"})] * 3)
    with pytest.raises(FyrrError) as raised:
        client(script, max_retries=2, backoff=1.0).query("ns", {})
    assert raised.value.status == 503
    assert len(script.requests) == 3
    assert 0.5 <= slept[0] <= 1.0 and 1.0 <= slept[1] <= 2.0


Answer = httpx.Response | Callable[[httpx.Request], httpx.Response]


def shared_answer(name: str) -> Answer:
    answers: dict[str, Answer] = {
        "refused": refused,
        "connect timeout": connect_timeout,
        "certificate": certificate,
        "ok": ok(),
        "429": httpx.Response(429, json={"error": "rate_limited"}),
        "503 outcome_unknown": httpx.Response(503, json={"error": "outcome_unknown"}),
    }
    return answers[name]


async def write_async(script: Script, request: WriteRequest) -> object:
    transport = httpx.MockTransport(script)
    async with AsyncClient(READER, WRITER, api_key="k", transport=transport) as asynchronous:
        return await asynchronous.write("ns", request)


def outcome_of(flavour: str, script: Script, request: WriteRequest) -> str:
    """What a write ends with, in the words of `clients/retry-cases.json`."""
    try:
        if flavour == "sync":
            client(script).write("ns", request)
        else:
            asyncio.run(write_async(script, request))
    except FyrrError as error:
        return f"{error.status} {error.code}"
    except httpx.ConnectTimeout:
        return "connect timeout"
    except httpx.ConnectError as error:
        return "certificate" if "certificate" in str(error) else "connection refused"
    return "ok"


def test_upsert_batches_bound_the_body_sent_by_write() -> None:
    a = {"id": 'č"', "text": "📦", "vector": [1]}
    b = {"id": "b", "text": "📦", "vector": [2]}
    condition: WriteCondition = {"field": "name", "op": "eq", "value": "á"}
    conditions = {'č"': condition, "b": condition}
    whole: WriteRequest = {"upserts": [a, b], "conditions": conditions}
    first: WriteRequest = {"upserts": [a], "conditions": {'č"': condition}}
    second: WriteRequest = {"upserts": [b], "conditions": {"b": condition}}
    script = Script(ok(), ok())
    with client(script) as writer:
        writer.write("ns", whole)
        writer.write("ns", first)
    limit, single = (len(request.content) for request in script.requests)

    def reused() -> Iterator[WriteRow]:
        row: WriteRow = {"text": "📦", "vector": [0]}
        for i, key in enumerate(conditions, 1):
            row["id"] = key
            row["vector"][0] = i
            yield row

    assert list(upsert_batches(reused(), max_bytes=limit, conditions=conditions)) == [whole]
    assert list(upsert_batches(reused(), max_bytes=limit - 1, conditions=conditions)) == [
        first,
        second,
    ]
    assert list(upsert_batches([a, b, {"id": "c"}], max_rows=2, conditions=conditions)) == [
        whole,
        {"upserts": [{"id": "c"}]},
    ]
    assert not list(upsert_batches([]))
    with pytest.raises(ValueError, match="condition"):
        list(upsert_batches([b], conditions={"b": cast(Any, None)}))
    with pytest.raises(ValueError, match="max_bytes"):
        list(upsert_batches([a], max_bytes=single - 1, conditions=conditions))
    with pytest.raises(ValueError, match="1 MiB"):
        list(upsert_batches([{"id": "a", "data": "x" * 1024**2}]))
    for count, size in [(0, 1), (1, 0), (50_001, 1), (1, 256 * 1024**2 + 1)]:
        with pytest.raises(ValueError):
            list(upsert_batches([], max_rows=count, max_bytes=size))


def test_upsert_batches_stream_whole_sectioned_documents() -> None:
    def document(kind: str, text: str, count: int) -> WriteRow:
        return {
            "id": kind,
            "sections": [
                {"text": text, "location": {"kind": kind, "index": i}} for i in range(count)
            ],
        }

    code = document("code", 'print("č")\n' * 1024, 100)
    guide = document("page", "ř" * 8192, 512)
    conditions: dict[str, WriteCondition] = {"page": {"field": "name", "op": "eq", "value": "á"}}
    expected: WriteRequest = {"upserts": [guide], "conditions": conditions}
    script = Script(ok(), ok(), ok())
    with client(script) as writer:
        writer.write("ns", expected)
        limit = len(script.requests[0].content)
        assert limit > 8 * 1024**2
        for request in upsert_batches([code, guide], max_bytes=limit, conditions=conditions):
            writer.write("ns", request)
    assert json.loads(script.requests[1].content) == {"upserts": [code]}
    assert script.requests[2].content == script.requests[0].content

    def rows() -> Iterator[WriteRow]:
        yield code
        assert received
        yield guide

    received = False
    batches = upsert_batches(rows(), max_rows=1)
    assert next(batches) == {"upserts": [code]}
    received = True
    with pytest.raises(ValueError, match="max_bytes"):
        next(batches)
    with pytest.raises(ValueError, match="max_bytes"):
        next(upsert_batches([guide], max_bytes=limit - 1, conditions=conditions))

    location = {"kind": "page", "label": 'č"'}
    section = {"text": "", "location": location, "readers": ["usr:a"], "vector": [1]}
    row: WriteRow = {"id": "x", "data": "", "readers": ["usr:a"], "sections": [section]}
    row["data"] = "x" * (1024**2 - len(httpx.Request("POST", WRITER, json=row).content))
    section["text"] = '茶📦"\\\n'
    assert list(upsert_batches([row])) == [{"upserts": [row]}]
    location["label"] += "!"
    with pytest.raises(ValueError, match="1 MiB"):
        next(upsert_batches([row]))

    code["sections"][-1]["text"] = "ř" * 8192 + "!"
    with pytest.raises(ValueError, match="16 KiB"):
        next(upsert_batches([code]))


def test_a_write_is_retried_as_the_shared_cases_say(slept: list[float]) -> None:
    """The cases that the TypeScript client tests too: `clients/retry-cases.json`."""
    shared = json.loads((Path(__file__).parents[2] / "retry-cases.json").read_text())
    for case in shared["cases"]:
        request: WriteRequest = {**WRITE}
        conditions = shared["conditions"][case["conditions"]]
        if conditions is not None:
            request["conditions"] = conditions
        for flavour in ("sync", "async"):
            script = Script(*(shared_answer(name) for name in case["answers"]))
            outcome = outcome_of(flavour, script, request)
            assert len(script.requests) == case["requests"], (flavour, case)
            assert outcome == case["outcome"], (flavour, case)


def test_the_async_client_retries_alike(slept: list[float]) -> None:
    script = Script(
        httpx.Response(429, headers={"Retry-After": "3"}, json={"error": "rate_limited"}),
        refused,
        found(),
    )

    async def scenario() -> None:
        async with AsyncClient(
            READER, WRITER, api_key="k", transport=httpx.MockTransport(script)
        ) as asynchronous:
            assert (await asynchronous.query("ns", {}))["hits"] == []
            script.answers[:0] = [refused, ok()]
            assert (await asynchronous.write("ns", WRITE))["upserted"] == 1

    asyncio.run(scenario())
    assert len(slept) == 3 and slept[0] == 3.0


def test_a_key_is_stripped_checked_and_never_shown() -> None:
    secret = "fyrr_key_secret"
    seen: list[str] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers["Authorization"])
        return found()

    with Client(READER, api_key=f"{secret}\n", transport=httpx.MockTransport(record)) as read:
        read.query("ns", {})
        assert secret not in repr(read)
    assert seen == [f"Bearer {secret}"]
    for bad in ["", "  ", f"{secret}\x00", f"{secret} two", "kéy"]:
        with pytest.raises(ValueError) as raised:
            Client(READER, api_key=bad)
        assert secret not in str(raised.value) and "kéy" not in str(raised.value)


def test_a_missing_writer_url_is_refused() -> None:
    with pytest.raises(ValueError, match="writer_url"):
        Client(READER, api_key="k").write("ns", WRITE)
    with pytest.raises(ValueError, match="writer_url"):
        Client(READER, api_key="k").patch_namespace("ns", {"read_only": True})


def _namespace_pages() -> Script:
    return Script(
        httpx.Response(200, json={"namespaces": ["a-1"], "next_cursor": "x_Y-1"}),
        httpx.Response(200, json={"namespaces": [], "next_cursor": "two"}),
        httpx.Response(200, json={"namespaces": ["a", "a0"]}),
    )


def test_iter_namespaces_sorts_across_pages_and_skips_empty_pages() -> None:
    script = _namespace_pages()
    with client(script) as sync:
        assert list(sync.iter_namespaces("a")) == ["a", "a-1", "a0"]
    assert [str(r.url) for r in script.requests] == [
        f"{READER}/v1/namespaces?prefix=a&page_size=1000{suffix}"
        for suffix in ("", "&cursor=x_Y-1", "&cursor=two")
    ]


def test_namespace_pages_stream_until_a_stale_cursor() -> None:
    script = Script(
        httpx.Response(400, json={"error": "too_many_namespaces"}),
        httpx.Response(200, json={"namespaces": [], "next_cursor": "more"}),
        httpx.Response(409, json={"error": "stale_cursor"}),
    )
    with client(script) as sync:
        with pytest.raises(FyrrError, match="too_many_namespaces"):
            sync.list_namespaces()
        pages = sync.iter_namespace_pages(page_size=1)
        first = next(pages)
        assert first["namespaces"] == []
        assert len(script.requests) == 2
        del first["next_cursor"]
        with pytest.raises(FyrrError, match="409 stale_cursor"):
            next(pages)
        for size in (0, 1001):
            with pytest.raises(ValueError, match="page_size"):
                sync.list_namespaces(page_size=size)
        with pytest.raises(ValueError, match="cursor requires page_size"):
            sync.list_namespaces(cursor="more")
    assert [r.url.query for r in script.requests] == [
        b"",
        b"page_size=1",
        b"page_size=1&cursor=more",
    ]


def test_async_iter_namespaces_follows_the_same_cursors() -> None:
    script = _namespace_pages()

    async def scenario() -> None:
        async with AsyncClient(READER, api_key="k", transport=httpx.MockTransport(script)) as read:
            names = [name async for name in read.iter_namespaces("a", page_size=2)]
            assert names == ["a", "a-1", "a0"]

    asyncio.run(scenario())
    assert [r.url.query for r in script.requests] == [
        b"prefix=a&page_size=2",
        b"prefix=a&page_size=2&cursor=x_Y-1",
        b"prefix=a&page_size=2&cursor=two",
    ]


def _scan_pages() -> Script:
    # The first page is cut short by `reader.max_response_bytes`; one root ID is in two sources.
    return Script(
        httpx.Response(
            200,
            json={
                "hits": [{"source_id": "a", "root_id": "x"}, {"source_id": "b", "root_id": "x"}],
                "truncated": {"hits_dropped": 1, "text_dropped": 0},
            },
        ),
        httpx.Response(200, json={"hits": [{"source_id": "b", "root_id": "y"}]}),
        found(),
    )


def _resumed_after(script: Script) -> list[list[str]]:
    filters = [json.loads(request.content)["filter"] for request in script.requests[1:]]
    return [[part["value"] for part in key["or"][1]["and"]] for key in filters]


def _edit(hit: SearchHit) -> str:
    key = f"{hit['source_id']}/{hit['root_id']}"
    hit["source_id"] = hit["root_id"] = "~"
    return key


def test_iter_documents_resumes_from_the_key_it_read_before_yielding() -> None:
    script = _scan_pages()
    with client(script) as sync:
        seen = [_edit(hit) for hit in sync.iter_documents("ns", page_size=3)]
    assert seen == ["a/x", "b/x", "b/y"]
    assert _resumed_after(script) == [["b", "x"], ["b", "y"]]

    script = _scan_pages()

    async def scan() -> list[str]:
        async with AsyncClient(
            READER, WRITER, api_key="k", transport=httpx.MockTransport(script)
        ) as asynchronous:
            return [_edit(hit) async for hit in asynchronous.iter_documents("ns", page_size=3)]

    assert asyncio.run(scan()) == ["a/x", "b/x", "b/y"]
    assert _resumed_after(script) == [["b", "x"], ["b", "y"]]


def test_a_read_is_not_retried_after_a_certificate_error(slept: list[float]) -> None:
    script = Script(certificate, found())
    with pytest.raises(httpx.ConnectError):
        client(script).query("ns", {})
    assert len(script.requests) == 1 and slept == []


def timeouts(script: Script) -> Callable[[httpx.Request], httpx.Response]:
    """Records the read timeout each request reaches the transport with."""
    seen: list[float] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request.extensions["timeout"]["read"])
        return script(request)

    record.seen = seen  # type: ignore[attr-defined]
    return record


def test_a_namespace_deletion_outlasts_a_default_timeout() -> None:
    """The writer answers a deletion after waiting out the namespace lease
    twice, two minutes: the request waits at least 150 s, other routes the
    client's timeout."""
    script = Script(httpx.Response(200, json={"deleted": True}), found())
    record = timeouts(script)
    with Client(READER, WRITER, api_key="k", transport=httpx.MockTransport(record)) as sync:
        sync.delete_namespace("ns")
        sync.query("ns", {})
    assert record.seen == [150.0, 30.0]  # type: ignore[attr-defined]

    script = Script(httpx.Response(200, json={"deleted": True}))
    record = timeouts(script)
    with Client(
        READER, WRITER, api_key="k", timeout=200.0, transport=httpx.MockTransport(record)
    ) as sync:
        sync.delete_namespace("ns")
    assert record.seen == [200.0]  # type: ignore[attr-defined]


def test_the_async_namespace_deletion_outlasts_a_default_timeout() -> None:
    script = Script(httpx.Response(200, json={"deleted": True}))
    record = timeouts(script)

    async def scenario() -> None:
        async with AsyncClient(
            READER, WRITER, api_key="k", transport=httpx.MockTransport(record)
        ) as asynchronous:
            await asynchronous.delete_namespace("ns")

    asyncio.run(scenario())
    assert record.seen == [150.0]  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "options",
    [
        {"timeout": 0},
        {"timeout": -1.0},
        {"timeout": math.inf},
        {"timeout": math.nan},
        {"max_retries": -1},
        {"max_retries": 1.5},
        {"max_retries": True},
        {"backoff": -1},
        {"backoff": math.inf},
        {"backoff": math.nan},
    ],
)
def test_a_number_that_is_wrong_is_refused_at_construction(options: dict[str, Any]) -> None:
    for flavour in (Client, AsyncClient):
        with pytest.raises(ValueError):
            flavour(READER, WRITER, api_key="k", **options)


def test_a_url_that_is_wrong_is_refused_at_construction() -> None:
    wrong = ["", "reader.test", "ftp://reader.test", "/v1", "http://", "http://reader.test:port"]
    parts = ["http://user:pass@reader.test", "http://reader.test?a=1", "http://reader.test/#top"]
    for flavour in (Client, AsyncClient):
        for url in [*wrong, *parts, "http://reader.test?"]:
            with pytest.raises(ValueError, match="reader_url") as raised:
                flavour(url, api_key="k")
            assert "pass" not in str(raised.value)
            with pytest.raises(ValueError, match="writer_url"):
                flavour(READER, url, api_key="k")
        flavour("http://reader.test:8090/base/", api_key="k")


def test_a_namespace_deletion_waits_long_only_for_its_answer() -> None:
    """The deletion's connection takes the client's connect timeout; with no timeout, or an
    `httpx.Timeout` of the caller's, the deletion keeps what they set apart from the wait."""
    for timeout, expected in [
        (30.0, {"connect": 30.0, "read": 150.0, "write": 30.0, "pool": 30.0}),
        (None, {"connect": None, "read": None, "write": None, "pool": None}),
        (
            httpx.Timeout(5.0, read=60.0),
            {"connect": 5.0, "read": 150.0, "write": 5.0, "pool": 5.0},
        ),
    ]:
        seen: list[dict[str, float | None]] = []

        def record(
            request: httpx.Request, seen: list[dict[str, float | None]] = seen
        ) -> httpx.Response:
            seen.append(request.extensions["timeout"])
            return httpx.Response(200, json={"deleted": True})

        with Client(
            READER, WRITER, api_key="k", timeout=timeout, transport=httpx.MockTransport(record)
        ) as sync:
            sync.delete_namespace("ns")
        assert seen == [expected], timeout

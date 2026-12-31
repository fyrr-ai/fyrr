"""Synchronous and asynchronous clients of the fyrr HTTP API."""

from __future__ import annotations

import asyncio
import json
import math
import random
import ssl
import time
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping
from copy import deepcopy
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from ipaddress import ip_address
from typing import Any, NamedTuple, cast
from urllib.parse import quote

import httpx

from .models import (
    AggregateOutput,
    AggregateRequest,
    Consistency,
    DeleteNamespaceResponse,
    DocumentKey,
    FetchOutput,
    FetchRequest,
    Filter,
    NamespaceList,
    NamespaceReport,
    PatchNamespaceRequest,
    PatchNamespaceResponse,
    QueryRequest,
    RecallOutput,
    RecallRequest,
    SearchHit,
    SearchOutput,
    UpsertRow,
    WriteCondition,
    WriteKey,
    WriteRequest,
    WriteResponse,
)

# Longer than the 10 s default deadline of a read (`deadline_ms`), so the server
# answers `408 deadline_exceeded` before the client gives up. A request with a
# longer `deadline_ms` needs a longer `timeout`.
DEFAULT_TIMEOUT = 30.0
# The writer answers a namespace deletion after it waited out the namespace lease twice
# (`LEASE_TTL`, 60 s, in crates/fyrr-core/src/limits.rs): the answer is waited for at least
# this long. The connection is not: it takes the client's connect timeout.
DELETE_TIMEOUT = 150.0
# The server asks for 60 s after a `429`; a larger `Retry-After` is raised, not waited for.
MAX_RETRY_AFTER = 120.0
MAX_BACKOFF = 30.0
RETRY_STATUSES = frozenset({408, 429, *range(500, 600)})
# A request that failed with one of these never reached the server: the connection, TLS
# included, was not made.
UNSENT = (httpx.ConnectError, httpx.ConnectTimeout)
# A request that is wrong, not unlucky: a repeat fails the same way.
PERMANENT = (httpx.UnsupportedProtocol, httpx.LocalProtocolError)


class FyrrError(Exception):
    """An error answer: `{"error": "<code>"}` of the API."""

    def __init__(self, status: int, code: str | None, retry_after: float | None = None) -> None:
        super().__init__(f"{status} {code}" if code else str(status))
        self.status = status
        self.code = code
        self.retry_after = retry_after


class _Request(NamedTuple):
    method: str
    url: str
    body: Any
    params: dict[str, str] | None
    # "all": a read, repeated on every failure the policy names. "unsent": a change, repeated
    # only when it provably did not reach the server (a failed connect). "none": never repeated.
    retry: str
    # When the route needs another timeout than the client's.
    timeout: httpx.Timeout | None = None
    empty_accepted: bool = False


class _Base:
    """What both clients share: URLs, retry policy and the request of each route."""

    def __init__(
        self,
        reader_url: str,
        writer_url: str | None,
        api_key: str,
        timeout: float | httpx.Timeout | None,
        max_retries: int,
        backoff: float,
    ) -> None:
        self._urls = {
            "reader": _checked_url("reader_url", reader_url),
            "writer": None if writer_url is None else _checked_url("writer_url", writer_url),
        }
        # A None mount selects the client's own transport ahead of environment proxies.
        self._mounts = {url: None for url in self._urls.values() if url and _loopback_http(url)}
        self._headers = {"Authorization": f"Bearer {_checked_key(api_key)}"}
        if isinstance(timeout, int | float):
            timeout = _checked_number("timeout", timeout, positive=True)
        self._timeout = httpx.Timeout(timeout)
        self._max_retries = int(_checked_number("max_retries", max_retries, whole=True))
        self._backoff = _checked_number("backoff", backoff)

    def _request(
        self,
        service: str,
        method: str,
        path: str,
        body: Any = None,
        params: dict[str, str] | None = None,
        retry: str = "all",
        timeout: httpx.Timeout | None = None,
        empty_accepted: bool = False,
    ) -> _Request:
        base = self._urls[service]
        if base is None:
            raise ValueError(f"this client has no {service}_url")
        return _Request(method, base + path, body, params, retry, timeout, empty_accepted)

    def _list(self, prefix: str | None, page_size: int | None, cursor: str | None) -> _Request:
        params = {"prefix": prefix} if prefix else {}
        if page_size is not None:
            _checked_number("page_size", page_size, positive=True, whole=True)
            if page_size > 1000:
                raise ValueError("page_size must be at most 1000")
            params["page_size"] = str(page_size)
        if cursor is not None:
            if page_size is None:
                raise ValueError("cursor requires page_size")
            params["cursor"] = cursor
        return self._request("reader", "GET", "/v1/namespaces", params=params)

    def _describe(self, namespace: str) -> _Request:
        return self._request("reader", "GET", _namespace_path(namespace))

    def _delete(self, namespace: str) -> _Request:
        path = _namespace_path(namespace)
        client = self._timeout
        timeout = httpx.Timeout(
            connect=client.connect,
            read=None if client.read is None else max(client.read, DELETE_TIMEOUT),
            write=client.write,
            pool=client.pool,
        )
        body = {"namespace": namespace}
        return self._request("writer", "DELETE", path, body, retry="unsent", timeout=timeout)

    def _patch(self, namespace: str, request: PatchNamespaceRequest) -> _Request:
        return self._request("writer", "PATCH", _namespace_path(namespace), request, retry="unsent")

    def _read(self, namespace: str, operation: str, body: object = None) -> _Request:
        path = f"{_namespace_path(namespace)}/{operation}"
        return self._request("reader", "POST", path, body, empty_accepted=operation == "prewarm")

    def _issue_write_key(self, namespace: str) -> _Request:
        path = _namespace_path(namespace) + "/write-key"
        return self._request("writer", "POST", path, retry="unsent")

    def _write(self, namespace: str, request: WriteRequest) -> _Request:
        # A write that sets `conditions` tests the stored documents when it is applied, so a
        # repeat after a lost answer can decide differently: the caller decides. An empty
        # `conditions` sets none, as the server reads it.
        retry = "none" if request.get("conditions") else "unsent"
        path = _namespace_path(namespace) + "/documents"
        return self._request("writer", "POST", path, request, retry=retry)

    def _retry_delay(
        self,
        request: _Request,
        attempt: int,
        response: httpx.Response | None,
        error: httpx.TransportError | None,
    ) -> float | None:
        """Seconds to wait before the next attempt, or None when the outcome is final."""
        if request.retry == "none" or attempt >= self._max_retries:
            return None
        if response is None:
            if isinstance(error, PERMANENT) or _certificate(error):
                return None
            if request.retry == "unsent" and not isinstance(error, UNSENT):
                return None
        else:
            # An answer to a change does not prove that it was not applied: a proxy may send
            # a 429 or a 5xx after the writer took the request. Only a read repeats on one.
            if request.retry != "all" or response.status_code not in RETRY_STATUSES:
                return None
        if response is not None and (wait := _retry_after(response)) is not None:
            # A longer wait is the caller's to make: raise the answer, which has `retry_after`.
            return wait if wait <= MAX_RETRY_AFTER else None
        delay = min(self._backoff * (1 << attempt), MAX_BACKOFF)
        return delay / 2 + random.uniform(0, delay / 2)

    def _route_timeout(self, request: _Request) -> httpx.Timeout:
        return self._timeout if request.timeout is None else request.timeout

    @staticmethod
    def _decode(request: _Request, response: httpx.Response) -> Any:
        if request.empty_accepted and response.status_code == 202 and not response.content:
            return None
        try:
            body = response.json()
        except ValueError:
            if response.is_success:
                raise FyrrError(response.status_code, "invalid_json") from None
            body = None
        if response.is_success:
            return body
        code = None
        if isinstance(body, dict):
            code = body.get("error")
        raise FyrrError(response.status_code, code, _retry_after(response))


def _checked_number(
    name: str, value: float, *, positive: bool = False, whole: bool = False
) -> float:
    """A finite number of at least 0 (above 0 when `positive`), whole when `whole`."""
    if (
        isinstance(value, bool)
        or not isinstance(value, int | float)
        or not math.isfinite(value)
        or value < 0
        or (positive and value == 0)
        or (whole and not isinstance(value, int))
    ):
        kind = "whole number" if whole else "number"
        bound = "above 0" if positive else "of at least 0"
        raise ValueError(f"{name} must be a finite {kind} {bound}")
    return float(value)


def _certificate(error: BaseException | None) -> bool:
    """Whether the connection failed on a server certificate that does not verify: it does
    not verify the next time either. httpx raises it as a `ConnectError` caused by it."""
    while error is not None:
        if isinstance(error, ssl.SSLCertVerificationError):
            return True
        error = error.__cause__ or error.__context__
    return False


def _checked_url(name: str, value: str) -> str:
    """The base URL without a trailing slash; never echoed in an error."""
    try:
        url = httpx.URL(value)
    except httpx.InvalidURL:
        url = httpx.URL()
    if url.scheme not in ("http", "https") or not url.host:
        raise ValueError(f"{name} must be an http or https URL")
    # A password in a URL would be shown by an error or a log; the key goes in `api_key`.
    if url.userinfo or "?" in value or "#" in value:
        raise ValueError(f"{name} must be a base URL without credentials, query or fragment")
    return value.rstrip("/")


def _loopback_http(value: str) -> bool:
    url = httpx.URL(value)
    try:
        return url.scheme == "http" and ip_address(url.host).is_loopback
    except ValueError:
        return False


def _checked_key(api_key: str) -> str:
    """The key without the newline of the file it was read from; never echoed in an error."""
    key = api_key.strip()
    if not key or not key.isascii() or not key.isprintable() or " " in key:
        raise ValueError("api_key must be one token of printable ASCII, with no spaces")
    return key


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError):
        return None


def _namespace_path(namespace: str) -> str:
    return f"/v1/namespaces/{quote(namespace, safe='')}"


def _json_bytes(value: object) -> int:
    # Match httpx's compact JSON without building a dummy HTTP request per row.
    return len(
        json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    )


def upsert_batches(
    rows: Iterable[UpsertRow],
    *,
    max_rows: int = 1000,
    max_bytes: int = 8 * 1024 * 1024,
    conditions: Mapping[str, WriteCondition] | None = None,
) -> Iterator[WriteRequest]:
    """Group ready upserts in order. Send each request separately and wait for its answer."""
    _checked_number("max_rows", max_rows, positive=True, whole=True)
    _checked_number("max_bytes", max_bytes, positive=True, whole=True)
    if max_rows > 50_000 or max_bytes > 256 * 1024 * 1024:
        raise ValueError("write limits are 50,000 rows and 256 MiB")

    batch: WriteRequest = {"upserts": []}
    seen: set[str] = set()
    size = 0

    def take() -> WriteRequest:
        nonlocal batch
        result, batch = batch, {"upserts": []}
        seen.clear()
        return result

    for source in rows:
        # An iterator can refill the same row, including its vector, on every step.
        row = deepcopy(source)
        key = row["id"]
        condition = None
        if conditions is not None and key in conditions:
            condition = deepcopy(conditions[key])
            if condition is None:
                raise ValueError("an upsert condition cannot be null")
        row_bytes = _json_bytes(row)
        if row_bytes > 1024 * 1024:
            counted = row_bytes
            sections = row.get("sections")
            for section in sections if isinstance(sections, list | tuple) else ():
                text = section.get("text") if isinstance(section, dict) else None
                if (
                    not isinstance(text, str)
                    or not text
                    or "\0" in text
                    or len(text.encode()) > 16 * 1024
                ):
                    raise ValueError("section text must be 1 byte to 16 KiB without NUL")
                counted -= _json_bytes(text) - 2  # Both JSON quotes count toward the row limit.
            if counted > 1024 * 1024:
                raise ValueError("upsert row exceeds 1 MiB excluding section text")

        # Count the compact JSON delimiters once, without re-encoding earlier rows.
        single = len('{"upserts":[]}') + row_bytes
        combined = size + 1 + row_bytes
        if condition is not None:
            entry = _json_bytes({key: condition}) - 2  # omit the outer braces
            header = len(',"conditions":{}')
            single += header + entry
            combined += (1 if "conditions" in batch else header) + entry
        if single > max_bytes:
            raise ValueError("one upsert with its condition exceeds max_bytes")
        if seen and (key in seen or combined > max_bytes):
            yield take()
        size = combined if seen else single
        batch["upserts"].append(row)
        if condition is not None:
            batch.setdefault("conditions", {})[key] = condition
        seen.add(key)
        if len(seen) == max_rows:
            yield take()
    if seen:
        yield batch


def _check_scan_filter(tree: Filter) -> None:
    # The next page adds an outer AND and a five-node key comparison.
    remaining = 64 - 6

    def visit(node: object, depth: int) -> None:
        nonlocal remaining
        if not remaining or depth > 16:
            raise ValueError("filter leaves too little room for pagination")
        remaining -= 1
        match node:
            case {"not": inner}:
                visit(inner, depth + 1)
            case {"and": children} | {"or": children}:
                for child in children:
                    visit(child, depth + 1)

    visit(tree, 2)


def _scan_request(
    after: DocumentKey | None,
    filter: Filter | None,
    page_size: int,
    consistency: Consistency | None,
) -> QueryRequest:
    """The next page of a scan by the document key (docs/mcp-tools.md, Paging and scanning)."""
    if after is None and filter is not None:
        _check_scan_filter(filter)
    conditions: list[Filter] = [filter] if filter is not None else []
    if after is not None:
        source, root = after["source_id"], after["root_id"]
        conditions.append(
            {
                "or": [
                    {"field": "source_id", "op": "gt", "value": source},
                    {
                        "and": [
                            {"field": "source_id", "op": "eq", "value": source},
                            {"field": "root_id", "op": "gt", "value": root},
                        ]
                    },
                ]
            }
        )
    request: QueryRequest = {
        "order_by": [
            {"field": "source_id", "direction": "asc"},
            {"field": "root_id", "direction": "asc"},
        ],
        "output": "metadata",
        "limit": page_size,
    }
    if conditions:
        request["filter"] = conditions[0] if len(conditions) == 1 else {"and": conditions}
    if consistency:
        request["consistency"] = consistency
    return request


class Client(_Base):
    """A synchronous client. Reuses its connections; close it, or use it in a `with` block.

    `reader_url` serves the read routes. `writer_url`, the administration listener of
    `fyrr writer serve`, serves writes, freezes, thaws and deletion; leave it out for a reader-only
    deployment. `api_key` is an API key or an OIDC access token.

    A read is retried on a connection error and on 408, 429 and 5xx, up to `max_retries` times,
    after `backoff` seconds doubling each time (jittered), or after the server's `Retry-After`.
    Writer requests may have applied whatever the answer says, so they are
    retried only when the connection, TLS included, could not be made (nothing was sent); a
    write with `conditions` is never retried. Raise or repeat those yourself. A certificate
    that does not verify is never retried. A namespace deletion waits at least 150 s for its
    answer.

    `timeout` is seconds, an `httpx.Timeout`, or None for no timeout.
    """

    def __init__(
        self,
        reader_url: str,
        writer_url: str | None = None,
        *,
        api_key: str,
        timeout: float | httpx.Timeout | None = DEFAULT_TIMEOUT,
        max_retries: int = 3,
        backoff: float = 0.5,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        super().__init__(reader_url, writer_url, api_key, timeout, max_retries, backoff)
        self._http = httpx.Client(
            headers=self._headers, timeout=self._timeout, transport=transport, mounts=self._mounts
        )

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def _send(self, request: _Request) -> Any:
        attempt = 0
        while True:
            response = error = None
            try:
                response = self._http.request(
                    request.method,
                    request.url,
                    json=request.body,
                    params=request.params,
                    timeout=self._route_timeout(request),
                )
            except httpx.TransportError as exc:
                error = exc
            delay = self._retry_delay(request, attempt, response, error)
            if delay is None:
                if error:
                    raise error
                assert response is not None
                return self._decode(request, response)
            time.sleep(delay)
            attempt += 1

    def list_namespaces(
        self, prefix: str | None = None, *, page_size: int | None = None, cursor: str | None = None
    ) -> NamespaceList:
        """List up to 10,000 names in name order or request one page in storage order."""
        return cast(NamespaceList, self._send(self._list(prefix, page_size, cursor)))

    def iter_namespace_pages(
        self, prefix: str = "", *, page_size: int = 1000
    ) -> Iterator[NamespaceList]:
        """Stream pages in storage order, including empty pages, keeping one page at a time."""
        cursor = None
        while True:
            page = self.list_namespaces(prefix, page_size=page_size, cursor=cursor)
            cursor = page.get("next_cursor")
            yield page
            if cursor is None:
                return

    def iter_namespaces(self, prefix: str = "", *, page_size: int = 1000) -> Iterator[str]:
        """Buffer all matching names and yield them in name order."""
        names: list[str] = []
        for page in self.iter_namespace_pages(prefix, page_size=page_size):
            names.extend(page["namespaces"])
        names.sort()
        yield from names

    def describe_namespace(self, namespace: str) -> NamespaceReport:
        return cast(NamespaceReport, self._send(self._describe(namespace)))

    def delete_namespace(self, namespace: str) -> DeleteNamespaceResponse:
        return cast(DeleteNamespaceResponse, self._send(self._delete(namespace)))

    def patch_namespace(
        self, namespace: str, request: PatchNamespaceRequest
    ) -> PatchNamespaceResponse:
        return cast(PatchNamespaceResponse, self._send(self._patch(namespace, request)))

    def query(self, namespace: str, request: QueryRequest) -> SearchOutput:
        return cast(SearchOutput, self._send(self._read(namespace, "query", request)))

    def fetch(self, namespace: str, request: FetchRequest) -> FetchOutput:
        return cast(FetchOutput, self._send(self._read(namespace, "fetch", request)))

    def aggregate(self, namespace: str, request: AggregateRequest) -> AggregateOutput:
        return cast(AggregateOutput, self._send(self._read(namespace, "aggregate", request)))

    def recall(self, namespace: str, request: RecallRequest) -> RecallOutput:
        return cast(RecallOutput, self._send(self._read(namespace, "recall", request)))

    def prewarm(self, namespace: str) -> None:
        """Request background warming. Acceptance does not mean the namespace is warm."""
        self._send(self._read(namespace, "prewarm"))

    def issue_write_key(self, namespace: str) -> WriteKey:
        return cast(WriteKey, self._send(self._issue_write_key(namespace)))

    def write(self, namespace: str, request: WriteRequest) -> WriteResponse:
        return cast(WriteResponse, self._send(self._write(namespace, request)))

    def iter_documents(
        self,
        namespace: str,
        *,
        filter: Filter | None = None,
        page_size: int = 1000,
        consistency: Consistency | None = None,
    ) -> Iterator[SearchHit]:
        """Every document the key may read that passes `filter`, once, by the document key."""
        after: DocumentKey | None = None
        while True:
            hits = self.query(namespace, _scan_request(after, filter, page_size, consistency))[
                "hits"
            ]
            if not hits:
                return
            # The key is read before the caller gets the hits, which it may change.
            after = {"source_id": hits[-1]["source_id"], "root_id": hits[-1]["root_id"]}
            yield from hits


class AsyncClient(_Base):
    """The asynchronous twin of `Client`: the same methods as coroutines and async iterators."""

    def __init__(
        self,
        reader_url: str,
        writer_url: str | None = None,
        *,
        api_key: str,
        timeout: float | httpx.Timeout | None = DEFAULT_TIMEOUT,
        max_retries: int = 3,
        backoff: float = 0.5,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(reader_url, writer_url, api_key, timeout, max_retries, backoff)
        self._http = httpx.AsyncClient(
            headers=self._headers, timeout=self._timeout, transport=transport, mounts=self._mounts
        )

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _send(self, request: _Request) -> Any:
        attempt = 0
        while True:
            response = error = None
            try:
                response = await self._http.request(
                    request.method,
                    request.url,
                    json=request.body,
                    params=request.params,
                    timeout=self._route_timeout(request),
                )
            except httpx.TransportError as exc:
                error = exc
            delay = self._retry_delay(request, attempt, response, error)
            if delay is None:
                if error:
                    raise error
                assert response is not None
                return self._decode(request, response)
            await asyncio.sleep(delay)
            attempt += 1

    async def list_namespaces(
        self, prefix: str | None = None, *, page_size: int | None = None, cursor: str | None = None
    ) -> NamespaceList:
        """List up to 10,000 names in name order or request one page in storage order."""
        return cast(NamespaceList, await self._send(self._list(prefix, page_size, cursor)))

    async def iter_namespace_pages(
        self, prefix: str = "", *, page_size: int = 1000
    ) -> AsyncIterator[NamespaceList]:
        """Stream pages in storage order, including empty pages, keeping one page at a time."""
        cursor = None
        while True:
            page = await self.list_namespaces(prefix, page_size=page_size, cursor=cursor)
            cursor = page.get("next_cursor")
            yield page
            if cursor is None:
                return

    async def iter_namespaces(
        self, prefix: str = "", *, page_size: int = 1000
    ) -> AsyncIterator[str]:
        """Buffer all matching names and yield them in name order."""
        names: list[str] = []
        async for page in self.iter_namespace_pages(prefix, page_size=page_size):
            names.extend(page["namespaces"])
        names.sort()
        for name in names:
            yield name

    async def describe_namespace(self, namespace: str) -> NamespaceReport:
        return cast(NamespaceReport, await self._send(self._describe(namespace)))

    async def delete_namespace(self, namespace: str) -> DeleteNamespaceResponse:
        return cast(DeleteNamespaceResponse, await self._send(self._delete(namespace)))

    async def patch_namespace(
        self, namespace: str, request: PatchNamespaceRequest
    ) -> PatchNamespaceResponse:
        return cast(PatchNamespaceResponse, await self._send(self._patch(namespace, request)))

    async def query(self, namespace: str, request: QueryRequest) -> SearchOutput:
        return cast(SearchOutput, await self._send(self._read(namespace, "query", request)))

    async def fetch(self, namespace: str, request: FetchRequest) -> FetchOutput:
        return cast(FetchOutput, await self._send(self._read(namespace, "fetch", request)))

    async def aggregate(self, namespace: str, request: AggregateRequest) -> AggregateOutput:
        return cast(AggregateOutput, await self._send(self._read(namespace, "aggregate", request)))

    async def recall(self, namespace: str, request: RecallRequest) -> RecallOutput:
        return cast(RecallOutput, await self._send(self._read(namespace, "recall", request)))

    async def prewarm(self, namespace: str) -> None:
        """Request background warming. Acceptance does not mean the namespace is warm."""
        await self._send(self._read(namespace, "prewarm"))

    async def issue_write_key(self, namespace: str) -> WriteKey:
        return cast(WriteKey, await self._send(self._issue_write_key(namespace)))

    async def write(self, namespace: str, request: WriteRequest) -> WriteResponse:
        return cast(WriteResponse, await self._send(self._write(namespace, request)))

    async def iter_documents(
        self,
        namespace: str,
        *,
        filter: Filter | None = None,
        page_size: int = 1000,
        consistency: Consistency | None = None,
    ) -> AsyncIterator[SearchHit]:
        after: DocumentKey | None = None
        while True:
            page = await self.query(namespace, _scan_request(after, filter, page_size, consistency))
            hits = page["hits"]
            if not hits:
                return
            # The key is read before the caller gets the hits, which it may change.
            after = {"source_id": hits[-1]["source_id"], "root_id": hits[-1]["root_id"]}
            for hit in hits:
                yield hit

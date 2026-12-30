"""Proxy routing for the synchronous and asynchronous clients."""

import asyncio
import errno
import socket
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import httpx
import pytest

from fyrr_client import AsyncClient, Client


class IPv6Server(HTTPServer):
    address_family = socket.AF_INET6


@contextmanager
def listener(host: str = "127.0.0.1") -> Iterator[tuple[str, list[str]]]:
    requests: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            requests.append(self.requestline)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"{}")

        do_POST = do_GET

        def do_CONNECT(self) -> None:
            requests.append(self.requestline)
            self.send_error(403)

    server = IPv6Server if host == "::1" else HTTPServer
    try:
        httpd = server((host, 0), Handler)
    except OSError as exc:
        if host == "::1" and exc.errno in (errno.EADDRNOTAVAIL, errno.EAFNOSUPPORT):
            pytest.skip("IPv6 loopback unavailable")
        raise
    with httpd:
        Thread(target=httpd.serve_forever, args=(0.01,), daemon=True).start()
        try:
            address = "[::1]" if host == "::1" else host
            yield f"http://{address}:{httpd.server_port}", requests
        finally:
            httpd.shutdown()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("host", "proxy_var"),
    [
        ("127.0.0.1", "http_proxy"),
        ("127.0.0.1", "HTTP_PROXY"),
        ("127.0.0.1", "ALL_PROXY"),
        ("::1", "ALL_PROXY"),
    ],
)
def test_loopback_http_is_direct(
    monkeypatch: pytest.MonkeyPatch, host: str, proxy_var: str, asynchronous: bool
) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)

    with listener() as (proxy, proxied), listener(host) as (local, direct):
        monkeypatch.setenv(proxy_var, proxy)
        if proxy_var != "ALL_PROXY":
            monkeypatch.setenv("HTTPS_PROXY", proxy)
        remote = "https://service.test"
        local = local.replace("http:", "HtTp:")
        transport = httpx.MockTransport(
            lambda _: httpx.Response(200, json={"namespaces": ["mock"]})
        )

        async def scenario() -> None:
            async with AsyncClient(remote, local, api_key="k", max_retries=0) as client:
                await client.issue_write_key("ns")
                assert not proxied
                with pytest.raises(httpx.ProxyError):
                    await client.list_namespaces()
            async with AsyncClient(local, api_key="k", transport=transport) as custom:
                assert (await custom.list_namespaces())["namespaces"] == ["mock"]

        if asynchronous:
            asyncio.run(scenario())
            assert direct == ["POST /v1/namespaces/ns/write-key HTTP/1.1"]
        else:
            with Client(local, remote, api_key="k", max_retries=0) as client:
                client.list_namespaces()
                assert not proxied
                with pytest.raises(httpx.ProxyError):
                    client.issue_write_key("ns")
            with Client(local, api_key="k", transport=transport) as custom:
                assert custom.list_namespaces()["namespaces"] == ["mock"]
            assert direct == ["GET /v1/namespaces HTTP/1.1"]
        assert proxied == ["CONNECT service.test:443 HTTP/1.1"]

"""Microsoft Graph can return empty pages and opaque absolute continuation links."""

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors._graph import Settings, pages
from fyrr_connectors._snapshot_http import client as graph_client


def test_graph_continuations_keep_the_token_on_the_selected_collection(monkeypatch, tmp_path):
    monkeypatch.setenv("GRAPH_ACCESS", "test-token")
    netrc = tmp_path / "netrc"
    netrc.write_text("machine 127.0.0.1 login ignored password unrelated")
    monkeypatch.setenv("NETRC", str(netrc))
    path = "/v1.0/drives/b%21docs/items/f/children"
    query = "?$skiptoken=x%2By%3D&$top=20"
    calls = []
    repeat = False

    class Handler(JsonHandler):
        def do_GET(self):
            calls.append((self.path, self.headers.get("Authorization")))
            if self.path == "/redirect":
                return self.send_json(302, {}, {"Location": path})
            if self.path == path or (repeat and len(calls) == 2):
                self.send_json(200, {"value": [], "@odata.nextLink": link})
            else:
                self.send_json(200, {"value": [{"id": "42"}]})

    with Serving(Handler) as server:
        settings = Settings.parse(
            {"api_endpoint": server.endpoint, "access_token": {"env": "GRAPH_ACCESS"}}
        )
        with graph_client(settings.api_endpoint, settings.headers()) as client:
            for valid in (
                server.endpoint + path.replace("%21", "!") + query,
                server.endpoint + "/v1.0/drives('b!docs')/items('f')/children" + query,
                server.endpoint + "/v1.0/drives(%27b%21docs%27)/items(%27f%27)/children" + query,
            ):
                link = valid
                calls.clear()
                assert list(pages(client, path)) == [{"id": "42"}]
                assert calls == [(path, "Bearer test-token"), (path + query, "Bearer test-token")]
            for invalid in (
                None,
                server.endpoint + path,
                server.endpoint + path + query + "#fragment",
                server.endpoint + path + query + "\n",
                server.endpoint + "/other" + query,
                server.endpoint + "/v1.0/drives('other')/items('f')/children" + query,
                server.endpoint + "/v1.0/drives('b!docs%2Fitems%2Ff')/children" + query,
                server.endpoint + "/v1.0/drives('')/items('f')/children" + query,
                "http://example.invalid" + path + query,
            ):
                link = invalid
                calls.clear()
                with pytest.raises(ValueError, match="graph_next_link_invalid"):
                    list(pages(client, path))
                assert calls == [(path, "Bearer test-token")]
            repeat = True
            link = server.endpoint + path + query
            calls.clear()
            with pytest.raises(ValueError, match="graph_next_link_invalid"):
                list(pages(client, path))
            assert len(calls) == 2
            calls.clear()
            with pytest.raises(ValueError, match="http_failure"):
                client.get("/redirect", params=None)
            assert calls == [("/redirect", "Bearer test-token")]

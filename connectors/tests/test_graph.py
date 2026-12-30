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


@pytest.mark.parametrize("drive", ["/drives/b!docs", "/drives('b!docs')"])
def test_delta_function_keeps_drive_and_query(drive):
    path = "/v1.0/drives/b!docs/root/delta"
    token = "(token='abc%2Bdef')"
    query = "?$select=id,name"
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            calls.append(self.path)
            self.send_json(200, {"value": [{"id": "42"}], "@odata.deltaLink": "end"})

    with Serving(Handler) as server, graph_client(server.endpoint, {}) as client:
        target = "/v1.0" + drive + "/root/delta" + token
        for invalid in (
            "http://other.invalid" + target,
            server.endpoint.replace("http:", "https:") + target,
            server.endpoint + target.replace("b!docs", "other"),
            server.endpoint + target.replace("/root", "/../root"),
            server.endpoint + target.replace("/root", "/%2e%2e/root"),
            server.endpoint + target.replace("abc%2Bdef", "%2F..%2Fother"),
        ):
            first = {"value": [], "@odata.nextLink": invalid + query}
            with pytest.raises(ValueError, match="graph_next_link_invalid"):
                list(pages(client, path, first=first))
        assert not calls
        for suffix in (query, ""):
            calls.clear()
            first = {"value": [], "@odata.nextLink": server.endpoint + target + suffix}
            assert list(pages(client, path, first=first)) == [{"id": "42"}]
            assert calls == [path + token + suffix]


@pytest.mark.parametrize(
    ("following", "read"),
    [
        ("def", "abcdef"),
        ("cde", "abcde"),
        ("bcd", "abcd"),
        ("|cde", "abcde"),
        ("cde|def", "abcdef"),
        # The rest is handed on for the scan to refuse: a changed copy, the same item twice
        # in a page and a page that comes again.
        ("Cde", "abcCde"),
        ("ccd", "abccd"),
        ("abc", "abcabc"),
    ],
)
def test_new_items_move_the_end_of_a_page_to_the_next(following, read):
    """One letter is one item, in upper case after a change. `|` ends a page."""

    class Client:
        origin = "https://graph.example"

        def get(self, target, *, params):
            page = {"value": [{"id": c.lower(), "text": c} for c in answers.pop(0)]}
            link = f"{self.origin}/m?$skip={len(answers)}"
            return page | ({"@odata.nextLink": link} if answers else {})

    answers = ["abc", *following.split("|")]
    assert "".join(item["text"] for item in pages(Client(), "/m")) == read

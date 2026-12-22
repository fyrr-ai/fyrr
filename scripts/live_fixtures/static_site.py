"""Publish real files over HTTP and withdraw anonymous access to them."""

from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread


@contextmanager
def fixture(work, marker, name):
    root = work / "public"
    root.mkdir()
    if name == "web":
        page = root / "index.html"
        page.write_text(
            f"<html><head><title>Notes</title></head><body><p>{marker}</p></body></html>"
        )
        scope = {"paths": ["/index.html"]}
    else:
        page = root / "feed.xml"
        page.write_text(
            '<rss version="2.0"><channel><title>News</title><link>https://example.org</link>'
            '<description>Announcements</description><item><guid isPermaLink="false">one</guid>'
            f"<title>Update</title><description>{marker}</description></item></channel></rss>"
        )
        scope = {"feed_path": "/feed.xml"}
    handler = partial(SimpleHTTPRequestHandler, directory=root)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            settings = {"api_endpoint": f"http://127.0.0.1:{server.server_port}"}
            yield (
                settings,
                scope,
                {},
                "usr:public:live",
                lambda: page.chmod(0),
                lambda: page.chmod(0o600),
            )
        finally:
            server.shutdown()
            thread.join()

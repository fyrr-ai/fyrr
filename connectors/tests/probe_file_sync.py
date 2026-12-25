"""Run with the full fyrr binary to check default sync past the HTTP request limit."""

import os
import subprocess
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from fake_http import KeepAliveHandler, Serving

COUNT = 10_001


def check(binary: Path) -> None:
    downloads = Counter()
    lists = Counter()

    class Handler(KeepAliveHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            if url.path not in ("/storage/v1/b/example/o", "/example"):
                downloads[url.path] += 1
                return self.send_json(200, b"x", {"ETag": '"v"', "X-Goog-Generation": "1"})
            lists[url.path] += 1
            gcs = url.path.startswith("/storage/")
            start = int(query.get("pageToken" if gcs else "marker", ["0"])[0])
            end = min(start + 1000, COUNT)
            if gcs:
                items = [
                    dict(bucket="example", name=f"docs/{n:05}.txt", generation="1", size="1")
                    for n in range(start, end)
                ]
                page = {"kind": "storage#objects", "items": items}
                if end < COUNT:
                    page["nextPageToken"] = str(end)
                return self.send_json(200, page)
            blobs = "".join(
                f"<Blob><Name>docs/{n:05}.txt</Name><Properties><Etag>v</Etag>"
                "<Content-Length>1</Content-Length></Properties></Blob>"
                for n in range(start, end)
            )
            xml = (
                f'<EnumerationResults ServiceEndpoint="{server.endpoint}" ContainerName="example">'
                f"<Prefix>docs/</Prefix><Marker>{start or ''}</Marker><Blobs>{blobs}</Blobs>"
                f"<NextMarker>{end if end < COUNT else ''}</NextMarker></EnumerationResults>"
            )
            self.send_json(200, xml.encode())

    with Serving(Handler) as server, TemporaryDirectory() as tmp:
        config = Path(tmp) / "fyrr.toml"
        config.write_text(
            f"""
[namespace]
name = "file-sync"
[storage]
uri = "file://{tmp}/store"
[identity]
stdio_user = "fixture@example.test"
stdio_readers = ["grp:test"]
hashing_key = {{ env = "FYRR_TEST_HASH" }}
encryption_key = {{ env = "FYRR_TEST_KEY" }}
"""
            + "".join(
                f"""
[[sources]]
id = "{provider}"
type = "{provider}"
permissions = "fixed"
readers = ["grp:test"]
[sources.settings]
api_endpoint = "{server.endpoint}"
access_token = {{ env = "FYRR_TEST_TOKEN" }}
[sources.scope]
{key} = "example"
prefix = "docs/"
"""
                for provider, key in (("gcs", "bucket"), ("azure-blob", "container"))
            )
        )

        def writer(*args):
            result = subprocess.run(
                [binary, "--config", config, "writer", *args],
                cwd=tmp,
                env=dict(
                    os.environ,
                    VIRTUAL_ENV=sys.prefix,
                    FYRR_TEST_HASH="test-hash",
                    FYRR_TEST_KEY="ab" * 32,
                    FYRR_TEST_TOKEN="synthetic",
                ),
            )
            return result.returncode

        assert writer("namespace", "create") == 0
        for provider in ("gcs", "azure-blob"):
            assert writer("sync", provider) == 1
        status = writer("sync", "gcs", "azure-blob")
        print(status, lists, len(downloads), downloads.total())
        assert status == 0
        assert len(downloads) == downloads.total() == 2 * COUNT
        # Ten pages before the cap, eleven on retry and two complete reconcile walks.
        assert sorted(lists.values()) == [43, 43]
        assert writer("commit") == 0


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())

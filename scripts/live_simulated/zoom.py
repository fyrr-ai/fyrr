"""One transcript of a cloud recording. Its download redirects to a signed URL.

https://developers.zoom.us/docs/api/meetings/ (List all recordings)
https://developers.zoom.us/docs/api/pagination/
https://developers.zoom.us/docs/api/using-zoom-apis/#download-url

Zoom does not name the host that a download redirects to. `cdn.zoom.us` is made up. A
loopback proxy answers for it, so no request leaves the machine.
"""

import secrets
import ssl
import subprocess
from contextlib import contextmanager

from fake_http import JsonHandler, Serving

from ._provider import ALICE, INDEXER, provider

HOST, FILES = "Kj3xQ0m8R7uVbN2cLwZt5A", "cdn.zoom.us"
MEETING = "q7Yt2LxPTk6mWv9sR4bNcA=="
SCOPE = {"host_id": HOST, "from_date": "2026-03-01", "to_date": "2026-03-31"}
QUERY = {"from": "2026-03-01", "to": "2026-03-31", "recording_source_type": "cloud_recording_only"}


@contextmanager
def files(work, body, signed):
    """Serve `body` at `https://FILES` + `signed` to a client without credentials."""
    key, cert = work / "zoom.key", work / "zoom.crt"
    command = "openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=zoom -addext"
    names = [f"subjectAltName=DNS:{FILES}", "-keyout", key, "-out", cert]
    subprocess.run([*command.split(), *names], check=True, capture_output=True)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)

    class Download(JsonHandler):
        def do_GET(self):
            anonymous = "Authorization" not in self.headers and "Cookie" not in self.headers
            self.send_json(*(200, body) if anonymous and self.path == signed else (403, {}))

    class Proxy(JsonHandler):
        def do_CONNECT(self):
            if self.path != FILES + ":443":
                return self.send_json(403, {})
            self.send_response_only(200)
            self.end_headers()
            with tls.wrap_socket(self.connection, server_side=True) as connection:
                Download(connection, self.client_address, self.server)

    with Serving(Proxy) as server:
        yield {"HTTPS_PROXY": server.endpoint, "REQUESTS_CA_BUNDLE": str(cert)}


@contextmanager
def fixture(work, marker):
    body = f"WEBVTT\r\n\r\n1\r\n00:00:01.000 --> 00:00:04.500\r\nAlice: {marker}\r\n".encode()
    signed = "/signed/transcript.vtt?signature=" + secrets.token_hex(16)
    links = set()

    def answer(request):
        download = request.path in links
        listing = request.path == f"/v2/users/{HOST}/recordings"
        if not request.allowed or not (download or listing):
            return 404, {"code": 1001, "message": f"User does not exist: {HOST}."}
        if request.method != "GET" or request.query != ({} if download else QUERY):
            return 400, {"code": 300, "message": "Validation Failed."}
        if download:
            return 302, b"", {"Location": f"https://{FILES}{signed}"}
        # Zoom makes a new download URL for each request.
        links.add(link := "/rec/download/" + secrets.token_urlsafe(24))
        return 200, recordings(service.endpoint + link, len(body))

    with provider(answer) as service, files(work, body, signed) as env:
        settings = {
            "api_endpoint": service.endpoint,
            "access_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "access_token": {"env": ALICE}}],
        }
        env |= service.env
        yield settings, SCOPE, env, "usr:profile:live:alice", service.revoke, service.restore


def recordings(download_url, size):
    transcript = {
        "id": "5b1c9a52-7d0e-4c36-9f0b-2f6f3f0d8a11",
        "meeting_id": MEETING,
        "recording_start": "2026-03-10T09:00:00Z",
        "recording_end": "2026-03-10T09:20:00Z",
        "file_type": "TRANSCRIPT",
        "file_extension": "VTT",
        "file_size": size,
        "play_url": "https://example.com/rec/play/synthetic",
        "download_url": download_url,
        "status": "completed",
        "recording_type": "audio_transcript",
    }
    meeting = {
        "uuid": MEETING,
        "id": 95500010001,
        "account_id": "Vb8nM4kLQeWz1xCy6tRpHg",
        "host_id": HOST,
        "topic": "Standup",
        "type": "2",
        "start_time": "2026-03-10T09:00:00Z",
        "duration": 20,
        "total_size": size,
        "recording_count": 1,
        "share_url": "https://example.com/rec/share/synthetic",
        "recording_files": [transcript],
    }
    page = {"page_count": 1, "page_size": 30, "total_records": 1, "next_page_token": ""}
    return {"from": QUERY["from"], "to": QUERY["to"], **page, "meetings": [meeting]}

"""One event from each provider for scripts/diff-vs-main."""

import json
import sys
from urllib.parse import urlsplit

import test_google_calendar as google
import test_outlook_calendar as outlook
from fake_http import JsonHandler, Serving

paths: list[str] = []


class Handler(JsonHandler):
    def do_POST(self):
        assert self.path == "/fake/request_log"
        self.send_json(200, {"result": paths})

    def do_GET(self):
        path = urlsplit(self.path).path
        paths.append(path)
        if path == google.PATH:
            event = google.EVENT | {"recurrence": ["RRULE:FREQ=WEEKLY;BYDAY=MO"]}
            if self.headers.get("Authorization") == "Bearer reader":
                event["htmlLink"] += "&authuser=1"
            self.send_json(200, google.PAGE | {"nextSyncToken": "done", "items": [event]})
        elif path == outlook.PATH:
            event = outlook.EVENT | {"location": {"displayName": "Zlín"}}
            self.send_json(200, {"value": [event]})
        else:
            self.send_json(404, {})


if __name__ == "__main__":
    with Serving(Handler) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()

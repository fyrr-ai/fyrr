"""Always call fyrr_search, then report only the documents the tool returned."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Model(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(
            b'{"data":[{"id":"standin","object":"model","owned_by":"test"}]}'
        )

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        last = body["messages"][-1]
        if last["role"] == "tool":
            delta = {"content": last["content"]}
            finish = "stop"
        else:
            assert any(t["function"]["name"] == "fyrr_search" for t in body["tools"])
            call = {
                "index": 0,
                "id": "call_1",
                "type": "function",
                "function": {
                    "name": "fyrr_search",
                    "arguments": '{"query":"salary","limit":10}',
                },
            }
            delta = {"tool_calls": [call]}
            finish = "tool_calls"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for content, reason in [(delta, None), ({}, finish)]:
            choice = {"index": 0, "delta": content, "finish_reason": reason}
            self.wfile.write(
                b"data: " + json.dumps({"choices": [choice]}).encode() + b"\n\n"
            )
        self.wfile.write(b"data: [DONE]\n\n")


ThreadingHTTPServer(("", 8000), Model).serve_forever()

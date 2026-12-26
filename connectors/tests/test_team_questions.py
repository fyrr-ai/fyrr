"""Run the team example against HTTP responses that a healthy reader cannot produce."""

import json
import os
import subprocess
from pathlib import Path

from fake_http import JsonHandler, Serving

TEAM = Path(__file__).parents[2] / "examples/team-server"
META = {"degraded": [], "stale_version": False, "omitted_bytes": 0}
PAYROLL = {
    "source_id": "payroll",
    "root_id": "salaries.md",
    "source_uri": "file:///payroll/salaries.md",
}
EMPTY = {"metadata": META, "hits": []}
HIDDEN: dict[str, object] = {"metadata": META, "documents": [], "next_cursor": None}


def run_cases(tmp_path, cases, replies):
    expected_calls = len(replies)
    calls = []

    class Reader(JsonHandler):
        def do_POST(self):
            calls.append((self.path, self.headers["Authorization"], json.loads(self.read_body())))
            status, body = replies.pop(0) if replies else (500, {})
            self.send_json(status, body)

    path = tmp_path / "otázky týmu.jsonl"
    path.write_text("\n".join(json.dumps(case, ensure_ascii=False) for case in cases))
    with Serving(Reader) as server:
        run = subprocess.run(
            [TEAM / "check-questions", server.endpoint + "/v1/namespaces/team", path],
            env=dict(os.environ, FYRR_CHECK_ADA="marker-a", FYRR_CHECK_GRACE="marker-g"),
            text=True,
            capture_output=True,
            timeout=10,
        )
    assert "marker-" not in run.stdout + run.stderr
    assert len(calls) == expected_calls
    return run, calls


def test_questions_check_search_and_fetch_independently(tmp_path):
    backup, salary, denied = map(json.loads, (TEAM / "questions.jsonl").read_text().splitlines())
    handbook = dict(PAYROLL, source_id="handbook", root_id="backup.md", source_uri="file:///backup")
    by_link = dict(denied, document=PAYROLL["source_uri"], question="Platy zaměstnanců?")
    run, calls = run_cases(
        tmp_path,
        [backup, salary, denied, by_link, denied, salary],
        [
            (200, dict(EMPTY, hits=[handbook])),
            (200, dict(EMPTY, hits=[handbook, PAYROLL])),
            (200, dict(EMPTY, hits=[handbook])),
            (200, HIDDEN),
            (200, EMPTY),
            (200, dict(HIDDEN, documents=[PAYROLL])),
            (200, dict(EMPTY, hits=[handbook] * 5 + [PAYROLL])),
            (200, HIDDEN),
            (200, EMPTY),
        ],
    )
    assert run.returncode == 1
    assert run.stdout.splitlines() == [
        "line 1: first",
        "line 2: top five",
        "line 3: hidden",
        "line 4: exposed",
        "line 5: exposed",
        "line 6: missing",
        "summary: 1 first, 1 top five, 1 missing, 1 hidden, 2 exposed, 0 error",
    ]
    assert calls[3][2] == {"source_id": "payroll", "root_id": "salaries.md"}
    assert calls[4][2]["query"] == by_link["question"]
    assert calls[5][2] == {"uri": by_link["document"]}
    for index, (path, auth, _) in enumerate(calls):
        assert auth == ("Bearer marker-g" if index in (1, 8) else "Bearer marker-a")
        route = "fetch" if index in (3, 5, 7) else "query"
        assert path == "/v1/namespaces/team/" + route


def test_incomplete_or_failed_requests_never_count_as_hidden(tmp_path):
    denied = json.loads((TEAM / "questions.jsonl").read_text().splitlines()[-1])
    run, _ = run_cases(
        tmp_path,
        [denied] * 10 + [dict(denied, token="marker-from-file")],
        [
            (401, {"error": "marker-a"}),
            (200, b"marker-a"),
            (200, {"hits": []}),
            (200, b'{"hits":[{}],"hits":[],"metadata":' + json.dumps(META).encode() + b"}"),
            (200, b'{"invalid":NaN,' + json.dumps(EMPTY).encode()[1:]),
            (200, dict(EMPTY, metadata=dict(META, degraded=["dense"]))),
            (200, dict(EMPTY, metadata=dict(META, stale_version=True))),
            (200, dict(EMPTY, truncated={"hits": 1})),
            (200, dict(EMPTY, hits=[{}])),
            (200, EMPTY),
            (503, {"error": "marker-a"}),
        ],
    )
    assert run.returncode == 1
    assert run.stdout.splitlines()[-1].endswith("0 missing, 0 hidden, 0 exposed, 11 error")

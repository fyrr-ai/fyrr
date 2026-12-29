"""Hard stops around real check acknowledgements in the trusted runner example."""

import importlib.util
import json
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from .conftest import ROOT

RECOVERY = ROOT / "examples/software-factory/recovery"
spec = importlib.util.spec_from_file_location("check_event", RECOVERY / "check_event.py")
assert spec and spec.loader
check_event = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_event)

SCOPE = {"tenant": "demo", "task": "task-7", "run": "run-3", "attempt": 1}
JOB = {
    **SCOPE,
    "event_seq": 1,
    "repo": "demo/shop",
    "branch": "fix/košík",
    "revision": "a" * 40,
    "check_id": "cart",
    "evidence_refs": ["b" * 32],
}
CANARIES = "prompt-canary log-canary diff-canary credential-canary private-session-canary"


@pytest.mark.parametrize(
    ("check", "status"),
    [
        ("assert 2 + 2 == 5", "failed"),
        ("assert 2 + 2 == 4", "finished"),
        ("os.kill(os.getppid(), signal.SIGKILL)", "started"),
        ("os.kill(os.getpid(), signal.SIGKILL)", "unknown"),
    ],
)
def test_restart_after_hard_stop(tmp_path: Path, check: str, status: str) -> None:
    store = tmp_path / "job results"
    store.mkdir(mode=0o700)
    worker = tmp_path / "first"
    worker.mkdir()
    # The check's stream always claims a failure, even on success or a truncated run.
    source = (
        "import os, signal, sys\n"
        f"print('FAILED previously {CANARIES}', end='', flush=True)\n"
        f"print('{CANARIES}', file=sys.stderr)\n" + check
    )
    setup = f"""
import os, signal, sys
from pathlib import Path
sys.path.insert(0, {str(RECOVERY)!r})
import check_event
store = Path({str(store)!r})
"""
    runner = (
        setup
        + f"""
check_event.run_check([sys.executable, "-c", {source!r}], store=store,
                      principal="owner", job={JOB!r}, retry_seconds=3600)
os.kill(os.getpid(), signal.SIGKILL)
"""
    )
    stopped = subprocess.run(
        [sys.executable, "-I", "-B", "-c", runner], cwd=worker, capture_output=True, timeout=10
    )
    assert stopped.returncode == -signal.SIGKILL
    assert not stopped.stdout and not stopped.stderr
    worker.rmdir()
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    restart = (
        setup
        + f"""
import json
print(json.dumps(check_event.latest(store, principal="owner", **{SCOPE!r})))
"""
    )
    recovered = subprocess.run(
        [sys.executable, "-I", "-B", "-c", restart],
        cwd=fresh,
        capture_output=True,
        check=True,
        timeout=10,
    )
    assert not recovered.stderr
    (result,) = store.iterdir()
    assert result.stat().st_mode & 0o777 == 0o600
    data = result.read_bytes()
    assert all(marker.encode() not in data + recovered.stdout for marker in CANARIES.split())
    event = json.loads(recovered.stdout)
    assert event == json.loads(data)
    assert event == {
        **JOB,
        "event_seq": 1 if status == "started" else 2,
        "status": status,
        "last_verified_stage": "check_exited"
        if status in ("failed", "finished")
        else "check_started",
        "recorded_at": event["recorded_at"],
        "expires_at": event["expires_at"],
    }
    assert 0 < event["expires_at"] - event["recorded_at"] <= 3600


def test_private_retry_window(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    command = [sys.executable, "-c", "raise SystemExit(1)"]
    args = {"store": tmp_path, "principal": "owner"}
    assert check_event.run_check(command, job=JOB, **args) == 1
    assert not list(tmp_path.iterdir())
    now = int(time.time())
    monkeypatch.setattr(time, "time", lambda: now)
    job = dict(JOB, patch_id="c" * 40)
    assert check_event.run_check(command, job=job, retry_seconds=999999, **args) == 1
    (path,) = tmp_path.iterdir()
    before = path.stat()
    assert check_event.latest(tmp_path, principal="other", **SCOPE) is None
    event = check_event.latest(**args, **SCOPE)
    assert event["patch_id"] == job["patch_id"]
    assert event["expires_at"] == now + 86400
    for seq in (2, 1):
        with pytest.raises(ValueError, match="stale event sequence"):
            check_event.run_check(command, job=dict(job, event_seq=seq), retry_seconds=30, **args)
    assert check_event.latest(**args, **SCOPE) == event
    assert before.st_mtime_ns == path.stat().st_mtime_ns
    now += 60
    check_event.run_check(command, job=dict(job, event_seq=3), retry_seconds=86400, **args)
    assert check_event.latest(**args, **SCOPE)["expires_at"] == event["expires_at"]
    now = event["expires_at"]
    assert check_event.latest(**args, **SCOPE) is None
    with pytest.raises(ValueError, match="retry window expired"):
        check_event.run_check(command, job=dict(job, event_seq=5), retry_seconds=30, **args)


@pytest.mark.parametrize(
    "extra",
    [
        {"prompt": CANARIES},
        {"status": "failed"},
        {"branch": "fix/credential-canary"},
        {"check_id": "ghp_fake"},
        {"evidence_refs": ["diff-canary"]},
        {"revision": ""},
        {"attempt": True},
        {"event_seq": 0},
        {"branch": "š" * 9, "evidence_refs": ["b" * 32] * 108},
    ],
)
def test_reject_before_write(tmp_path: Path, extra: dict[str, object]) -> None:
    with pytest.raises(ValueError, match=r"invalid|too large") as error:
        check_event.run_check(
            [sys.executable, "-c", "pass"],
            store=tmp_path,
            principal="owner",
            job=JOB | extra,
            retry_seconds=60,
        )
    assert "canary" not in str(error.value)
    assert not list(tmp_path.iterdir())


def test_late_result_cannot_replace_newer_check(tmp_path: Path) -> None:
    # Let the newer check finish between the older start and its successful exit.
    newer = f"""
import sys
from pathlib import Path
sys.path.insert(0, {str(RECOVERY)!r})
import check_event
check_event.run_check([sys.executable, "-c", "raise SystemExit(1)"],
                      store=Path({str(tmp_path)!r}), principal="owner",
                      job={dict(JOB, event_seq=3)!r}, retry_seconds=60)
"""
    with pytest.raises(ValueError, match="stale event sequence"):
        check_event.run_check(
            [sys.executable, "-I", "-c", newer],
            store=tmp_path,
            principal="owner",
            job=JOB,
            retry_seconds=60,
        )
    event = check_event.latest(tmp_path, principal="owner", **SCOPE)
    assert (event["event_seq"], event["status"]) == (4, "failed")

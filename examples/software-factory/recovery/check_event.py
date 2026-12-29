"""Private, latest-only check results for a trusted POSIX job runner."""

import fcntl
import json
import os
import re
import subprocess
import tempfile
import time
from hashlib import sha256
from pathlib import Path
from typing import Literal, NotRequired, TypedDict, cast


class Job(TypedDict):
    tenant: str
    task: str
    run: str
    attempt: int
    event_seq: int
    repo: str
    branch: str
    revision: str
    patch_id: NotRequired[str]
    check_id: str
    evidence_refs: list[str]


class CheckEvent(Job):
    status: Literal["started", "failed", "finished", "unknown"]
    last_verified_stage: Literal["check_started", "check_exited"]
    recorded_at: int
    expires_at: int


_LIMIT = 4096
_DAY = 86400
_SECRET = re.compile(
    r"canary|secret|password|credential|token|bearer|private[-_]?key|api[-_]?key|"
    r"gh[pousr]_|github_pat_|\bsk-|xox[baprs]-|AKIA[A-Z0-9]{16}",
    re.IGNORECASE,
)


def _encode(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def _positive(value: object) -> bool:
    return type(value) is int and 0 < value < 2**63


def _identifier(value: object) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"\w[\w./-]{0,127}", value) is not None
        and not _SECRET.search(value)
    )


def validate_event(value: object) -> CheckEvent:
    """Check structure only. Provenance comes from the runner's private store."""
    if not isinstance(value, dict) or set(value) - {"patch_id"} != CheckEvent.__required_keys__:
        raise ValueError("invalid check event fields")
    refs = value["evidence_refs"]
    exited = value["status"] in ("failed", "finished")
    if not (
        all(_identifier(value[k]) for k in ("tenant", "task", "run", "repo", "branch", "check_id"))
        and all(_positive(value[k]) for k in ("attempt", "event_seq", "recorded_at", "expires_at"))
        and 0 < value["expires_at"] - value["recorded_at"] <= _DAY
        and isinstance(refs, list)
        and 0 < len(refs) <= _LIMIT // 32
        and all(isinstance(ref, str) and re.fullmatch("[0-9a-f]{32}", ref) for ref in refs)
        and all(
            isinstance(value[k], str) and re.fullmatch("[0-9a-f]{40}([0-9a-f]{24})?", value[k])
            for k in ("revision", "patch_id")
            if k in value
        )
        and (exited or value["status"] in ("started", "unknown"))
        and value["last_verified_stage"] == ("check_exited" if exited else "check_started")
    ):
        raise ValueError("invalid check event")
    if len(_encode(value)) > _LIMIT:
        raise ValueError("check event too large")
    return cast(CheckEvent, value)


def _path(store: Path, principal: str, tenant: str, task: str, run: str, attempt: int) -> Path:
    if not (
        isinstance(principal, str)
        and principal.strip()
        and _positive(attempt)
        and all(_identifier(k) for k in (tenant, task, run))
    ):
        raise ValueError("invalid job identity")
    info = store.stat()
    if info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise PermissionError("runner needs a private store")
    key = sha256(_encode([principal, tenant, task, run, attempt])).hexdigest()
    return store / (key + ".json")


def _read(path: Path) -> CheckEvent | None:
    try:
        with path.open("rb") as source:
            data = source.read(_LIMIT + 1)
    except FileNotFoundError:
        return None
    if len(data) > _LIMIT:
        raise ValueError("check event too large")
    return validate_event(json.loads(data))


def latest(
    store: Path, *, principal: str, tenant: str, task: str, run: str, attempt: int
) -> CheckEvent | None:
    event = _read(_path(store, principal, tenant, task, run, attempt))
    return event if event and event["expires_at"] > time.time() else None


def _save(path: Path, event: CheckEvent) -> None:
    # Serialize compare-and-replace across runners without holding a lock during a check.
    directory = os.open(path.parent, os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        previous = _read(path)
        if previous:
            if event["event_seq"] <= previous["event_seq"]:
                raise ValueError("stale event sequence")
            event["expires_at"] = min(event["expires_at"], previous["expires_at"])
        if event["expires_at"] <= time.time():
            raise ValueError("retry window expired")
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as target:
            temporary = Path(target.name)
            try:
                target.write(_encode(validate_event(event)))
                target.flush()
                os.fsync(target.fileno())
                os.replace(temporary, path)
                os.fsync(directory)
            finally:
                temporary.unlink(missing_ok=True)
    finally:
        os.close(directory)


def run_check(
    command: list[str], *, store: Path, principal: str, job: Job, retry_seconds: int = 0
) -> int:
    """Run an approved check. Only the trusted scheduler supplies these arguments."""
    if type(retry_seconds) is not int or retry_seconds < 0:
        raise ValueError("invalid retry window")
    if retry_seconds:
        if not isinstance(job, dict) or set(job) - {"patch_id"} != Job.__required_keys__:
            raise ValueError("invalid job fields")
        now = int(time.time())
        start = validate_event(
            dict(
                job,
                status="started",
                last_verified_stage="check_started",
                recorded_at=now,
                expires_at=now + min(retry_seconds, _DAY),
            )
        )
        # Reserve the result sequence and room for the longest possible result.
        start["evidence_refs"] = start["evidence_refs"].copy()
        result = start.copy()
        result["event_seq"] += 1
        validate_event(result)
        path = _path(
            store, principal, start["tenant"], start["task"], start["run"], start["attempt"]
        )
        _save(path, start)

    try:
        code = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        ).returncode
    except OSError:
        raise RuntimeError("could not launch check") from None
    if retry_seconds:
        result["recorded_at"] = int(time.time())
        result["status"] = "unknown" if code < 0 else "finished" if code == 0 else "failed"
        if code >= 0:
            result["last_verified_stage"] = "check_exited"
        _save(path, result)
    return code

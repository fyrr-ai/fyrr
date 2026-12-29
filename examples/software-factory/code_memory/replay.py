"""Replay factory scenarios against each available HTTP reader build."""

import inspect
import os
import runpy
import sys
import tempfile
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[3]
ev = runpy.run_path(str(ROOT / "scripts/eval-retrieval"))
from benchlib import Diagnostics  # type: ignore[import-not-found]  # noqa: E402

sys.path.pop(0)

sys.path.insert(0, str(ROOT / "clients/python"))
from tests.conftest import Deployment  # noqa: E402

sys.path.pop(0)


def readers(full: Path) -> list[Path]:
    reader = ev["reader_override"](full)
    return [full, reader] if reader else [full]


@contextmanager
def checks(name: str, binary: Path, work: Path) -> Iterator[None]:
    statuses: Counter[int] = Counter()
    send = httpx.HTTPTransport.handle_request

    def count(transport: httpx.HTTPTransport, request: httpx.Request) -> httpx.Response:
        response = send(transport, request)
        statuses[response.status_code] += 1
        return response

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(httpx.HTTPTransport, "handle_request", count)
        yield
    counts: Counter[str] = Counter()
    for path in work.glob("*.reader.jsonl"):
        counts.update(Diagnostics(path).take())
    print(f"{name} {binary} HTTP {dict(statuses)} reader storage {dict(counts)}", file=sys.stderr)
    assert statuses and not statuses[429]
    assert counts and counts.keys() <= {"GET", "HEAD", "LIST"}


@contextmanager
def deployment(
    full: Path, binary: Path, work: Path, name: str = "code_memory"
) -> Iterator[Deployment]:
    accounts = {"admin": ["write", "admin", "read"], "ann": ["read"], "bob": ["read"]}
    base, env, writer, reader = ev["configure"](full, work, accounts=accounts)
    # Keep one publication across the audience checks in this fixture alone.
    with (work / "fyrr.toml").open("a") as config:
        config.write("[writer.serve]\nmaintenance = false\n")
    reader_env = dict(env, FYRR_OBJECT_STORE_DIAGNOSTICS=str(work / "fyrr.reader.jsonl"))
    with checks(name, binary, work), ev["serve"](base, env, "writer", writer) as w:
        ev["post"](w, env["EVAL_ADMIN"], "documents", upserts=[{"id": "hello", "text": "Hi"}])
        with ev["serve"]([binary, *base[1:]], reader_env, "reader", reader):
            yield Deployment(
                f"http://{reader}",
                f"http://{writer}",
                env["EVAL_ADMIN"],
                env["EVAL_ANN"],
                env["EVAL_BOB"],
            )


def review(full: Path, binary: Path) -> None:
    from tests import test_factory_memory_review as suite

    # Restore starts and stops readers on both the live and restored stores.
    def serve(path: Path, role: str, endpoint: str) -> AbstractContextManager[object]:
        env = dict(os.environ, EVAL_ANN=os.environ["ANN_KEY"])
        if role == "reader":
            env["FYRR_OBJECT_STORE_DIAGNOSTICS"] = str(path.with_suffix(".reader.jsonl"))
        executable = binary if role == "reader" else full
        service: AbstractContextManager[object] = ev["serve"](
            [executable, "--config", path], env, role, endpoint
        )
        return service

    for case in ("review", "restore"):
        with (
            tempfile.TemporaryDirectory(dir=ROOT / "target") as directory,
            pytest.MonkeyPatch.context() as patch,
            checks(f"memory_review/{case}", binary, Path(directory)),
        ):
            tmp = Path(directory)
            patch.setattr(suite, "serve", serve)
            store = inspect.unwrap(suite.review_store)(tmp, patch)
            if case == "review":
                suite.test_memory_review(store, tmp)
            else:
                suite.test_review_restore(tmp, patch, None if binary == full else binary, store)


def replay(binary: Path) -> None:
    from tests import test_factory_code_history as history
    from tests import test_factory_learning as learning
    from tests import test_factory_recall_quality as quality
    from tests.test_factory_code_memory import test_code_memory
    from tests.test_factory_task_context import test_payment_retry

    full = Path(os.environ["FYRR_EVAL_BINARY"])

    @contextmanager
    def run(name: str) -> Iterator[tuple[Deployment, Path, pytest.MonkeyPatch]]:
        with (
            tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp,
            deployment(full, binary, Path(tmp), name) as instance,
            pytest.MonkeyPatch.context() as patch,
        ):
            yield instance, Path(tmp), patch

    with run("code_memory") as (instance, tmp, _):
        test_code_memory(instance, tmp)
    with run("code_history") as (instance, _, patch):
        history.test_payment_history(instance, patch)
    review(full, binary)
    with run("learning") as (instance, _, _):
        factory = contextmanager(inspect.unwrap(learning.factory))
        with factory(instance, SimpleNamespace()) as data:
            learning.test_private_lesson(data)
        with factory(instance, SimpleNamespace(param=learning.learning.FROZEN_JOBS)) as data:
            learning.test_paired_costs(data)
    with run("recall_quality") as (instance, tmp, patch):
        factory = contextmanager(inspect.unwrap(quality.factory))
        with factory(instance, patch) as data:
            quality.test_signals_and_revalidation(data)
        with factory(instance, patch) as data:
            quality.test_late_verdict(data)
        with factory(instance, patch) as data:
            quality.test_publication_change(data, patch)
        with factory(instance, patch) as data:
            quality.test_live_outcome(data, instance, tmp)
        with factory(instance, patch) as data:
            quality.test_held_out(data)
    with run("task_context") as (instance, tmp, patch):
        # The pytest fixture requires a pair, but the replay can also have just one CLI.
        test_payment_retry(tuple(readers(full)), instance, patch, tmp)  # type: ignore[arg-type]


if __name__ == "__main__":
    full = Path(os.environ["FYRR_EVAL_BINARY"])
    (ROOT / "target").mkdir(exist_ok=True)
    binaries = readers(full)
    # Each build needs its own environment, fixtures and HTTP transport.
    with ProcessPoolExecutor(max_workers=len(binaries)) as pool:
        list(pool.map(replay, binaries))

"""Replay the same Git history against both HTTP reader builds."""

import os
import runpy
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
ev = runpy.run_path(str(ROOT / "scripts/eval-retrieval"))
from benchlib import Diagnostics  # type: ignore[import-not-found]  # noqa: E402

sys.path.pop(0)

sys.path.insert(0, str(ROOT / "clients/python"))
from tests.conftest import Deployment  # noqa: E402

sys.path.pop(0)


def readers(full: Path) -> list[Path]:
    sibling = full.parent.parent / "reader/fyrr"
    if override := ev["reader_override"]():
        return [full, override]
    return [full, sibling] if sibling.is_file() else [full]


@contextmanager
def deployment(full: Path, binary: Path, work: Path) -> Iterator[Deployment]:
    accounts = {"admin": ["write", "admin", "read"], "ann": ["read"], "bob": ["read"]}
    base, env, writer, reader = ev["configure"](full, work, accounts=accounts)
    # Keep one publication across the audience checks in this fixture alone.
    with (work / "fyrr.toml").open("a") as config:
        config.write("[writer.serve]\nmaintenance = false\n")
    log = Diagnostics(work / "reader.jsonl")
    reader_env = dict(env, FYRR_OBJECT_STORE_DIAGNOSTICS=str(log.path))
    with ev["serve"](base, env, "writer", writer) as w:
        ev["post"](w, env["EVAL_ADMIN"], "documents", upserts=[{"id": "hello", "text": "Hi"}])
        with ev["serve"]([binary, *base[1:]], reader_env, "reader", reader):
            yield Deployment(
                f"http://{reader}",
                f"http://{writer}",
                env["EVAL_ADMIN"],
                env["EVAL_ANN"],
                env["EVAL_BOB"],
            )
    counts = log.take()
    assert counts and counts.keys() <= {"GET", "HEAD", "LIST"}
    print("code memory", binary.parent.name, dict(counts), file=sys.stderr)


if __name__ == "__main__":
    from tests.test_factory_code_memory import test_code_memory

    full = Path(os.environ["FYRR_EVAL_BINARY"])
    (ROOT / "target").mkdir(exist_ok=True)
    for binary in readers(full):
        with (
            tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp,
            deployment(full, binary, Path(tmp)) as instance,
        ):
            test_code_memory(instance, Path(tmp))

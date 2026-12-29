import os
from pathlib import Path

import pytest
import run_matrix as matrix


@pytest.fixture(scope="module")
def rows():
    return matrix.run(Path(os.environ["FYRR_BINARY"]))["rows"]


def test_reader(rows):
    for path, _, source, _ in matrix.fixtures(False):
        if source is not None:
            for arm in ("native", "fyrr"):
                assert rows[f"{arm}/{path}/text"]["status"] == "passed", path
    for key in (
        "fyrr/private/positive",
        "fyrr/private/denied",
        "native/a.ipynb/syntax",
        "native/a.ipynb/reference-site",
    ):
        assert rows[key]["status"] == "passed"
    assert rows["fyrr/a.ipynb/syntax"]["status"] == "untested"
    assert rows["Engram/Codex/startup"]["status"] == "untested"


def test_release_controls(rows):
    # Isolate each fault against an otherwise perfect inventory, never against existing failures.
    clean = {key: {"status": "passed"} for key in rows}
    assert matrix.release(clean) == "passed"
    source = next(text for path, _, text, _ in matrix.fixtures(False) if path == matrix.NOTEBOOK)
    definitions, references = matrix.notebook_control(source)
    syntax = "native/a.ipynb/syntax"
    site = "native/a.ipynb/reference-site"
    for key, changed in (
        (syntax, matrix.controls(*matrix.notebook_control(source, parse=None))),
        (syntax, matrix.controls([(92, 115)], references)),
        (site, matrix.controls(definitions, [])),
    ):
        assert changed[key]["status"] == "failed"
        assert rows["native/a.ipynb/text"]["status"] == "passed"
        assert matrix.release(clean | changed) == "blocked"
    for actual in (None, [], ["b::retry"], ["a::retry", "a::retry"]):
        result = matrix.check(2238, "Indexer or reference missing", ["a::retry"], actual)
        assert matrix.release(clean | {"fyrr/a.rs/resolved": result}) == "blocked"
    denied = matrix.check(2223, "Access denied", [1], [1], available=False)
    assert matrix.release(clean | {"Engram/Codex/startup": denied}) == "open"
    for query in ({"hits": [1]}, {"hits": [], "metadata": {"title": "ForbiddenTitle"}}):
        leak = matrix.denied(query, {"documents": []})
        assert matrix.release(clean | {"fyrr/private/denied": leak}) == "blocked"
    del clean[site]
    with pytest.raises(ValueError, match="missing row"):
        matrix.release(clean)

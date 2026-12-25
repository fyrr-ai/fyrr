"""One 256 KiB group with 1024 float16 dimensions, as a writer passes it."""

from dataclasses import replace

import pytest

from fyrr_connectors import testkit

SMALL_GROUP = replace(
    testkit.DEFAULT_LIMITS,
    document_max_bytes=262_143,
    max_bytes=256 << 10,
    change_max_bytes=240 << 10,
    record_bytes=4096,
)
oversized = pytest.mark.parametrize(
    "body",
    ["文" * 90_000, "文" * 87_350, "x" * 225_000, '"' * 120_000],
    ids=["document", "row", "chunks", "escaped"],
)

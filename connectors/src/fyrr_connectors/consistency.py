"""Reads that stay consistent while the source changes during a run.

A source can change between two pages of a listing, or after a run read a
fact it then reuses. Two helpers keep such changes from being handed over:

- `consistent_read` reads a whole listing again until two consecutive reads
  agree, so a page shifted by a concurrent change is never taken.
- `ConfirmedFacts` remembers each fact a run reads once and reuses, with the
  read that produced it; `confirm()` reads them all again right before a
  batch is handed over and fails it on any difference.

Both raise `ValueError` with the code the connector names, as every
connector failure does, so a failed run hands nothing over.
See docs/connectors/authoring.md#consistent-reads.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable
from typing import Any, TypeVar

T = TypeVar("T")

#: Complete reads `consistent_read` makes, by default, before it gives up.
READ_ATTEMPTS = 4


def consistent_read(
    read: Callable[[], T],
    *,
    compare: Callable[[T], Any] | None = None,
    attempts: int = READ_ATTEMPTS,
    error: str = "source_read_unsettled",
) -> T:
    """The result of `read`, which reads a listing to its end, once two
    consecutive reads agree on `compare(result)` (the result itself when
    `compare` is None). Raises `ValueError(error)` when none of `attempts`
    reads agrees with the one before it."""
    if attempts < 2:
        raise ValueError("consistent_read needs at least two reads")
    key = compare or (lambda value: value)
    previous: Any = None
    for attempt in range(attempts):
        result = read()
        current = key(result)
        if attempt and current == previous:
            return result
        previous = current
    raise ValueError(error)


class ConfirmedFacts:
    """Facts a run reads once and reuses, each with the read that produced it.

    `get(key, read)` reads a fact the first time its key is asked for and
    returns the stored value afterwards; a read that raises stores nothing.
    `confirm()` reads every stored fact again and raises `ValueError(error)`
    when one differs (`held()` answers False instead); call it right
    before handing over a batch built from the facts. `compare` maps a read
    to what must stay the same (the read itself when None), so a counter or
    an order that does not affect the result never reads as a change."""

    def __init__(
        self,
        *,
        error: str = "source_fact_changed",
        compare: Callable[[Any], Any] | None = None,
    ) -> None:
        self._error = error
        self._key = compare or (lambda value: value)
        self._facts: dict[Hashable, tuple[Callable[[], Any], Any]] = {}

    def get(self, key: Hashable, read: Callable[[], T]) -> T:
        if key not in self._facts:
            value = read()
            self._facts[key] = (read, value)
        return self._facts[key][1]

    def held(self) -> bool:
        """Whether every stored fact reads the same again, in the order they
        were first read; reading stops at the first that does not."""
        facts = list(self._facts.values())
        return all(self._key(read()) == self._key(value) for read, value in facts)

    def confirm(self) -> None:
        if not self.held():
            raise ValueError(self._error)

    def forget(self) -> None:
        """Drop every stored fact: the next `get` reads afresh."""
        self._facts.clear()

    def __len__(self) -> int:
        return len(self._facts)

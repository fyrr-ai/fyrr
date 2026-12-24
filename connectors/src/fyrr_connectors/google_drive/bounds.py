"""Aggregate acquisition limits; overflow aborts a complete snapshot."""

import json

MAX_ENTRIES = 200_000
MAX_EDGES = 1_000_000
MAX_BYTES = 64 << 20
#: The writer stores one members snapshot as one object of at most this size (`SEAL_MAX`
#: in `secrets.rs`). A larger one would fail every commit, not only this source.
MAX_MEMBERS_BYTES = 16 << 20


class Budget:
    def __init__(self) -> None:
        self.entries = self.edges = self.bytes = 0

    def add(
        self, value: object, *, edges: int = 0, entries: int = 1, previous: object = None
    ) -> None:
        self.entries += entries
        self.edges += edges
        self.bytes += len(json.dumps(value, ensure_ascii=True).encode())
        if previous is not None:
            self.bytes -= len(json.dumps(previous, ensure_ascii=True).encode())
        if self.entries > MAX_ENTRIES or self.edges > MAX_EDGES or self.bytes > MAX_BYTES:
            raise ValueError("google_drive_aggregate_limit")

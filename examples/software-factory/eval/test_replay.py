"""Integration and integrity checks for the paired replay."""

import errno
import json
import os
import socket
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import replay


class ReplayTest(unittest.TestCase):
    def setUp(self):
        default = replay.HERE.parents[2] / "target/ci-build/full/fyrr"
        self.binary = Path(os.environ.get("FYRR_EVAL_BINARY", default)).resolve()

    def test_listener_addresses(self):
        first = None

        class ReusePort(socket.socket):
            def bind(self, address):
                nonlocal first
                # Prefer the first ephemeral port as soon as it is released.
                if first is not None:
                    try:
                        return super().bind(first)
                    except OSError as error:
                        if error.errno != errno.EADDRINUSE:
                            raise
                super().bind(address)
                first = self.getsockname()

        with tempfile.TemporaryDirectory() as work, patch("socket.socket", ReusePort):
            _, _, writer, reader = replay.fixture["configure"](self.binary, Path(work))
        self.assertNotEqual(writer, reader)

    def test_pairs(self):
        result = replay.replay(self.binary, 711)
        rows = result["sessions"]
        self.assertEqual(len(rows), 70)
        for arm, totals in result["arms"].items():
            self.assertEqual((totals["accepted"], totals["timeout"]), (12, 2))
            self.assertEqual((totals["verified"], totals["no_delivery"]), (6, 4))
            self.assertEqual(totals["used"], 4 if "E" in arm else 2)
            self.assertEqual(totals["repeated_s"], 0 if "E" in arm else 60)
            self.assertEqual(totals["blocked_s"], 60)
            self.assertEqual(totals["retries"], 2 if "E" in arm else 4)
            self.assertEqual(totals.get("E_delivered", 0), 6 if "E" in arm else 0)
            self.assertEqual(totals.get("L_delivered", 0), 8 if "L" in arm else 0)
            self.assertEqual(totals["storage_ops"] > 0, arm != "N")
        for row in rows:
            if row["task"] == 2:
                self.assertEqual(row["repeated_s"], 0)
                self.assertEqual(row["accepted"], 1)
            if row["task"] == 5:
                self.assertEqual(row["no_delivery"], 1)
        timeout = Counter(next(row for row in rows if row.get("timeout")))
        self.assertEqual(replay.summarize(timeout)["per_accepted"], "unavailable")
        timeout.update(accepted=1, tested=1, reviewed=1)
        timeout["failures"] = 0
        with self.assertRaisesRegex(ValueError, "invalid acceptance"):
            replay.validate(timeout)

        supplement = replay.replay(self.binary, 711, native_handoff=True)
        self.assertEqual(len(supplement["sessions"]), 42)
        self.assertEqual(set(supplement["paired_acceptance_95"]), {"N+E vs N", "S+E vs N+E"})
        self.assertEqual(supplement["arms"]["N"], result["arms"]["N"])
        native = supplement["arms"]["N+E"]
        self.assertEqual((native["repeated_s"], native["blocked_s"]), (0, 60))
        self.assertEqual((native["confirmations"], native["handoff_writes"]), (4, 4))
        self.assertEqual((native["handoff_reads"], native["cache_reads"]), (4, 4))
        self.assertEqual((native["storage_ops"], native["cash"], native["seconds"]), (0, 229, 1781))
        pairs = {
            (row["arm"], row["task"], row["phase"]): Counter(row) for row in supplement["sessions"]
        }
        for task in range(7):
            for phase in ("cold", "repeat"):
                control = pairs["N+E", task, phase]
                indexed = pairs["S+E", task, phase]
                for field in (
                    "E_delivered",
                    "invalid_hints",
                    "verified",
                    "E_used",
                    "no_delivery",
                    "cached_input",
                    "ci",
                    "retries",
                    "timeout",
                    "accepted",
                ):
                    self.assertEqual(control[field], indexed[field], (task, phase, field))

    def test_frozen_inputs(self):
        snapshot = json.loads((replay.HERE / "snapshot.json").read_bytes())
        held_out = json.loads((replay.HERE / "held_out.json").read_bytes())
        snapshot["tasks"][0]["future_pr"] = held_out[0]
        with self.assertRaisesRegex(ValueError, "snapshot changed"):
            replay.freeze(json.dumps(snapshot).encode())
        del snapshot["tasks"][0]["future_pr"]
        del snapshot["sources"]["Cedar"]
        with self.assertRaisesRegex(ValueError, "snapshot changed"):
            replay.freeze(json.dumps(snapshot).encode())


if __name__ == "__main__":
    unittest.main()

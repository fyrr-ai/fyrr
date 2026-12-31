"""Install the local CLI and SDK wheels with uvx and follow a note over MCP."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from pathlib import Path
from select import select


def smoke(wheel: Path, sdk: Path, root: Path) -> None:
    notes = root / "mé poznámky"
    notes.mkdir()
    note = notes / "note.md"
    note.write_text("apricot")
    command = [
        "uvx",
        "--isolated",
        "--python",
        sys.executable,
        "--from",
        str(wheel),
        "--with",
        str(sdk),
        "fyrr",
        "mcp",
        str(notes),
    ]
    env = dict(os.environ, XDG_STATE_HOME=str(root / "state"))
    with subprocess.Popen(
        command,
        cwd=root,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        start_new_session=True,
    ) as server:
        assert server.stdin and server.stdout
        writer, reader = server.stdin, server.stdout
        sequence = 0

        def call(method: str, **params: object) -> dict:
            nonlocal sequence
            sequence += 1
            request = dict(jsonrpc="2.0", id=sequence, method=method, params=params)
            writer.write(json.dumps(request).encode() + b"\n")
            writer.flush()
            if not select([reader], [], [], 120)[0]:
                raise TimeoutError(method)
            reply = json.loads(reader.readline())
            if reply.get("id") != sequence or "result" not in reply:
                raise RuntimeError(reply)
            return reply["result"]

        def search(word: str, count: int) -> None:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                page = call("tools/call", name="search", arguments={"query": word})[
                    "structuredContent"
                ]
                if (
                    "hits" in page
                    and [hit["root_id"] for hit in page["hits"]] == [note.name] * count
                ):
                    return
                time.sleep(0.5)
            raise TimeoutError(f"search for {word}: {page}")

        try:
            call(
                "initialize",
                protocolVersion="2025-03-26",
                capabilities={},
                clientInfo={"name": "wheel-check", "version": "1"},
            )
            writer.write(b'{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
            search("apricot", 1)
            note.write_text("blueberry")
            search("blueberry", 1)
            search("apricot", 0)
        finally:
            writer.close()
            try:
                server.wait(timeout=15)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                # wait() may have reaped uvx before raising KeyboardInterrupt.
                if server.returncode is None:
                    with suppress(ProcessLookupError):
                        os.killpg(server.pid, signal.SIGKILL)
                    server.wait()
                raise
        if server.returncode:
            raise RuntimeError(f"fyrr mcp exited with {server.returncode}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        smoke(
            Path(sys.argv[1]).resolve(),
            Path(sys.argv[2]).resolve(),
            Path(directory).resolve(),
        )

"""One private file store and one live reader per experiment."""

import json
import os
import runpy
import secrets
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
fixture = runpy.run_path(str(ROOT / "scripts/eval-retrieval"))
bench = runpy.run_path(str(ROOT / "scripts/benchlib.py"))
HUMAN, WRITER = 5, 6


class Local:
    def __init__(
        self,
        work: Path,
        stack: ExitStack,
        binary: str | Path = "fyrr",
        reader: str | Path | None = None,
    ) -> None:
        # Drain blocking calls before tearing down the reader on a cancelled wave.
        self.stack = stack.enter_context(ExitStack())
        self.pool = stack.enter_context(ThreadPoolExecutor(max_workers=HUMAN + 1))
        self.config = work / "fyrr.toml"
        self.base = [str(binary), "--config", str(self.config)]
        self.reader_base = [str(reader or binary), *self.base[1:]]
        self.log = bench["Diagnostics"](work / "operations")
        self.reader_log = bench["Diagnostics"](work / "reader.jsonl")
        self.statuses: list[int] = []
        self.env = dict(
            os.environ,
            FYRR_OBJECT_STORE_DIAGNOSTICS=str(self.log.path),
            VIRTUAL_ENV=str(ROOT / "connectors/.venv"),
        )
        for var in ("LOAD_HASH", "LOAD_ENCRYPT", "LOAD_OPERATOR"):
            self.env[var] = secrets.token_hex(32)
        self.writer = fixture["free_address"]()
        self.reader = fixture["free_address"]()
        self.server: Any = None
        self.settings = f"""[namespace]
name = "eval"
[namespace.write_api]
open = false
[storage]
uri = "{(work / "index").as_uri()}"
[identity]
hashing_key = {{ env = "LOAD_HASH" }}
encryption_key = {{ env = "LOAD_ENCRYPT" }}
[writer]
threads = 2
[writer.serve.admin]
listen = "{self.writer}"
operator_token = {{ env = "LOAD_OPERATOR" }}
[reader]
mirror_path = "{work / "mirror"}"
[reader.http]
listen = "{self.reader}"
public_url = "http://{self.reader}/mcp"
user_requests_per_minute = 120
group_requests_per_minute = 120
"""
        for i in range(WRITER + 1):
            self.env[f"LOAD_{i}"] = "fyrr_key_" + secrets.token_hex(32)
        self.env["EVAL_ANN"] = self.env[f"LOAD_{HUMAN}"]  # Readiness probe in eval-retrieval.

    def publish(self, changes: dict[str, str], grants: dict[int, list[str]]) -> None:
        settings = self.settings
        for i in range(WRITER + 1):
            settings += f'[[identity.api_keys]]\nname = "load{i}"\nkey = {{ env = "LOAD_{i}" }}\n'
            if i == WRITER:
                settings += 'roles = ["write"]\n'
            else:
                tokens = ["grp:" + team for team in grants[i]]
                settings += f"readers = {json.dumps(tokens)}\n"
        self.config.write_text(settings)
        if self.server is None:
            subprocess.run(
                [*self.base, "writer", "keys"],
                env=self.env,
                check=True,
                timeout=15,
                stdout=subprocess.DEVNULL,
            )
        rows = [
            dict(id=k, text=v, readers=["grp:" + k], vector=fixture["axis"](0))
            for k, v in changes.items()
        ]
        embedding = {"model": "fixture", "dimensions": fixture["DIM"]}
        with fixture["serve"](self.base, self.env, "writer", self.writer) as server:
            status, body, _ = server.call(
                "POST",
                fixture["PATH"] + "documents",
                self.env[f"LOAD_{WRITER}"],
                json.dumps(dict(upserts=rows, settings={"embedding": embedding})).encode(),
                timeout=15,
            )
            if status != 200 or body["upserted"] != len(rows):
                raise RuntimeError(f"incomplete publication (HTTP {status})")
        if self.server is None:
            env = dict(self.env, FYRR_OBJECT_STORE_DIAGNOSTICS=str(self.reader_log.path))
            self.server = self.stack.enter_context(
                fixture["serve"](self.reader_base, env, "reader", self.reader)
            )

    def query(self, scope: int) -> dict[str, str]:
        body = dict(
            query="Verdict",
            retrieval="lexical",
            consistency="strong",
            limit=10,
            text_hits=10,
            excerpt_chars=100,
        )
        status, data, _ = self.server.call(
            "POST",
            fixture["PATH"] + "query",
            self.env[f"LOAD_{scope}"],
            json.dumps(body).encode(),
            timeout=10,
        )
        self.statuses.append(status)
        if status != 200 or data["metadata"]["stale_version"] or data["metadata"]["degraded"]:
            raise RuntimeError(f"invalid evidence (HTTP {status})")
        return {hit["root_id"]: hit["excerpt"]["text"] for hit in data["hits"]}

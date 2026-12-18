# Local cache with Docker Compose

[Start the cache and connect an MCP client](../../docs/local-cache.md).
The example runs fyrr and Bekko A25M on the CPU, mounts your notes read-only,
and skips common noise folders (`.git`, `node_modules`, `target`, `.venv`,
`.obsidian`, `.trash`). Set `FYRR_NOTES` (and optionally `FYRR_EMBED_THREADS`)
in `.env` before starting Compose.

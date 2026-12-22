"""A TLS-only PostgreSQL table with separate indexing and reader policies."""

import secrets
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

IMAGE = "postgres:18@sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579"
START = r"""
initdb --no-sync --auth-local=peer --auth-host=scram-sha-256
cd "$PGDATA"
echo 'local all all peer' > pg_hba.conf
echo 'hostssl all all all scram-sha-256' >> pg_hba.conf
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=127.0.0.1 \
    -addext subjectAltName=IP:127.0.0.1 -keyout server.key -out server.crt
exec postgres -c ssl=on
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args, stdin=None):
        return subprocess.check_output(
            ["docker", *args], input=stdin, text=True, timeout=120, stderr=subprocess.PIPE
        ).strip()

    with ExitStack() as cleanup:
        container = docker(
            "create", "-u", "postgres", "-p", "127.0.0.1::5432", IMAGE, "sh", "-ec", START
        )
        cleanup.callback(docker, "rm", "-fv", container)
        docker("start", container)
        port = int(docker("port", container, "5432/tcp").split(":")[-1])
        cert = docker(
            "exec",
            container,
            "sh",
            "-ec",
            'until pg_isready -q; do sleep 0.1; done; cat "$PGDATA/server.crt"',
        )
        # The writer passes HOME through to libpq, which verifies the IP and certificate.
        trust = work / ".postgresql"
        trust.mkdir()
        cleanup.callback(trust.rmdir)
        root = trust / "root.crt"
        cleanup.callback(root.unlink, missing_ok=True)
        root.write_text(cert + "\n")

        def sql(statement):
            command = ["psql", "-Xv", "ON_ERROR_STOP=1", "-v", f"marker={marker}"]
            docker("exec", "-i", container, *command, stdin=statement)

        env = {"FYRR_PG_INDEX": secrets.token_hex(32), "FYRR_PG_ALICE": secrets.token_hex(32)}
        sql(f"""
            CREATE ROLE indexer LOGIN PASSWORD '{env["FYRR_PG_INDEX"]}';
            CREATE ROLE alice LOGIN PASSWORD '{env["FYRR_PG_ALICE"]}';
            CREATE TABLE docs (id integer PRIMARY KEY, title text, body text);
            INSERT INTO docs VALUES (1, 'Handbook', :'marker');
            GRANT SELECT ON docs TO indexer, alice;
            ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
            CREATE POLICY indexing ON docs FOR SELECT TO indexer USING (true);
            CREATE POLICY reading ON docs FOR SELECT TO alice USING (true);
        """)
        settings = {
            "host": "127.0.0.1",
            "port": port,
            "database": "postgres",
            "username": "indexer",
            "password": {"env": "FYRR_PG_INDEX"},
            "profiles": [
                {"user_id": "alice", "username": "alice", "password": {"env": "FYRR_PG_ALICE"}}
            ],
        }
        scope = {"schema": "public", "table": "docs", "key": "id", "columns": ["title", "body"]}

        def revoke():
            sql("ALTER POLICY reading ON docs USING (false);")

        def restore():
            sql("ALTER POLICY reading ON docs USING (true);")

        yield settings, scope, env, "usr:profile:live:alice", revoke, restore

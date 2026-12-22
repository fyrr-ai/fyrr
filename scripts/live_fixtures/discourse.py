"""One Discourse topic moved between the public General and private Staff categories."""

import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

IMAGE = (
    "discourse/base:2.0.20261222-0014-stable@sha256:"
    "7d98691914fa4142e1e4c8029806a81a73e318bec8ddbceeac6405f799eee726"
)
START = """
export PATH="/usr/lib/postgresql/18/bin:$PATH"
initdb -D /tmp/pg --no-sync --auth-local=peer --auth-host=reject
pg_ctl -D /tmp/pg -o "-h '' -k /tmp" -l /tmp/pg.log start
createdb discourse
redis-server --bind 127.0.0.1 --daemonize yes --save ""
bundle exec rake db:migrate
exec bundle exec pitchfork -c config/pitchfork.conf.rb
"""
SEED = """
post = PostCreator.create!(Discourse.system_user, title: "Public fixture discussion",
                           raw: STDIN.read, category: SiteSetting.general_category_id)
puts post.topic_id
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args, stdin=None):
        return subprocess.check_output(
            ["docker", *args],
            input=stdin,
            text=True,
            timeout=600,
            stderr=subprocess.PIPE,
        ).strip()

    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-discourse-{work.name}")
        cleanup.callback(docker, "network", "rm", network)
        container = docker(
            "create",
            f"--network={network}",
            "--publish=127.0.0.1::3000",
            "--user=discourse",
            "--workdir=/var/www/discourse",
            "--env=PGHOST=/tmp",
            "--env=DISCOURSE_DB_SOCKET=/tmp",
            "--env=DISCOURSE_HOSTNAME=127.0.0.1",
            # Repeated syncs would otherwise see cached public JSON after the move.
            "--env=DISCOURSE_ANON_CACHE_STORE_THRESHOLD=0",
            "--env=UNICORN_WORKERS=1",
            "--env=UNICORN_BIND_ALL=1",
            IMAGE,
            "sh",
            "-ec",
            START,
        )
        cleanup.callback(docker, "rm", "-fv", container)
        docker("start", container)
        host = docker("port", container, "3000/tcp")

        def curl(path, *args):
            url = f"http://127.0.0.1:3000/{path}"
            return docker("exec", container, "curl", "-sS", *args, url)

        curl(
            "srv/status",
            "-f",
            "--retry-connrefused",
            "--retry",
            "240",
            "--retry-delay",
            "1",
        )

        def rails(code, stdin=None):
            return docker("exec", "-i", container, "bin/rails", "runner", code, stdin=stdin)

        topic = int(rails(SEED, marker).splitlines()[-1])

        def move(category, status):
            rails(
                f"raise unless Topic.find({topic}).change_category_to_id("
                f"SiteSetting.{category}_category_id)"
            )
            # A failed anonymous read also drops grants. Require a real Discourse denial.
            result = curl(f"t/{topic}.json", "-o", "/dev/null", "-w", "%{http_code}")
            if result != status:
                raise RuntimeError("Unexpected Discourse topic visibility")

        def revoke():
            move("staff", "404")

        def restore():
            move("general", "200")

        settings = {"api_endpoint": f"http://{host}"}
        yield settings, {"topic_ids": [topic]}, {}, "usr:public:live", revoke, restore

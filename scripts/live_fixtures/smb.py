"""One read-only Samba share with mandatory SMB3 encryption."""

import json
import secrets
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

IMAGE = (
    "debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c"
)

SETUP = r"""
apt-get update -qq </dev/null
export DEBIAN_FRONTEND=noninteractive
apt-get install -qq --no-install-recommends samba </dev/null >/dev/null
cat > /etc/samba/smb.conf <<'EOF'
[global]
 server role = standalone server
 server min protocol = SMB3
 smb encrypt = required
 smb ports = 445
 disable netbios = yes
 load printers = no
[Team]
 path = /srv/team
 read only = yes
 follow symlinks = no
EOF
for user in primary alice; do
    useradd -M -U "$user"
    read -r password
    printf '%s\n%s\n' "$password" "$password" | smbpasswd -s -a "$user"
done
umask 022
mkdir -p /srv/team/Docs/child
echo "fixture document 0" > /srv/team/Docs/direct.md
chown primary /srv/team/Docs/direct.md
chmod 600 /srv/team/Docs/direct.md
chown primary:alice /srv/team/Docs/child
chmod 750 /srv/team/Docs/child
cat > /srv/team/Docs/child/test.md
smbd -D
until (: >/dev/tcp/127.0.0.1/445) 2>/dev/null; do sleep 0.1; done
"""


@contextmanager
def fixture(work: Path, marker: str):
    project = "fyrr-smb-" + secrets.token_hex(8)
    config = work / "samba.yaml"
    config.write_text(f"""services:
  samba:
    image: {IMAGE}
    labels: ["fyrr.fixture={work.name}"]
    command: sleep infinity
    stop_grace_period: 1s
    ports: ["127.0.0.1::445"]
""")

    def compose(*args, stdin=None):
        return subprocess.check_output(
            ["docker", "compose", "-p", project, "-f", config, *args],
            input=stdin,
            text=True,
            timeout=180,
        ).strip()

    env = {
        "FYRR_SMB_PRIMARY": secrets.token_hex(24),
        "FYRR_SMB_ALICE": secrets.token_hex(24),
    }
    try:
        compose("up", "-d")
        compose(
            "exec",
            "-T",
            "samba",
            "bash",
            "-ec",
            SETUP,
            stdin=f"{env['FYRR_SMB_PRIMARY']}\n{env['FYRR_SMB_ALICE']}\n{marker}\n",
        )
        settings = {
            "host": "127.0.0.1",
            "port": int(compose("port", "samba", "445").split(":")[-1]),
            "username": "primary",
            "password": {"env": "FYRR_SMB_PRIMARY"},
            "profiles": [
                {
                    "username": "alice",
                    "user_id": "alice",
                    "password": {"env": "FYRR_SMB_ALICE"},
                }
            ],
        }
        scope = {"share": "Team", "folder": "Docs", "include_subfolders": True}

        # Change directory access without changing the file revision used for grant proofs.
        def revoke():
            compose("exec", "-T", "samba", "chmod", "700", "/srv/team/Docs/child")

        def restore():
            compose("exec", "-T", "samba", "chmod", "750", "/srv/team/Docs/child")

        yield settings, scope, env, "usr:profile:live:alice", revoke, restore
    finally:
        compose("down", "-v")


if __name__ == "__main__":
    # scripts/diff-vs-main consumes the loopback port and the disposable fixture account.
    with TemporaryDirectory() as work, fixture(Path(work), "fixture document 1") as data:
        settings, _, env, *_ = data
        print(
            json.dumps({"endpoint": str(settings["port"]), "primary": env["FYRR_SMB_PRIMARY"]}),
            flush=True,
        )
        sys.stdin.read()

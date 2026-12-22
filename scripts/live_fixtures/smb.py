"""One read-only Samba share with mandatory SMB3 encryption."""

import secrets
import subprocess
from contextlib import contextmanager
from pathlib import Path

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
mkdir -p /srv/team/Docs
chown primary:alice /srv/team/Docs
chmod 750 /srv/team/Docs
cat > /srv/team/Docs/test.md
smbd -D
until (: >/dev/tcp/127.0.0.1/445) 2>/dev/null; do sleep 0.1; done
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args, stdin=None):
        return subprocess.check_output(
            ["docker", *args], input=stdin, text=True, timeout=180
        ).strip()

    env = {
        "FYRR_SMB_PRIMARY": secrets.token_hex(24),
        "FYRR_SMB_ALICE": secrets.token_hex(24),
    }
    cid = docker(
        "create",
        "--label",
        f"fyrr.fixture={work.name}",
        "-p",
        "127.0.0.1::445",
        "debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c",
        "sleep",
        "infinity",
    )
    try:
        docker("start", cid)
        docker(
            "exec",
            "-i",
            cid,
            "bash",
            "-ec",
            SETUP,
            stdin=f"{env['FYRR_SMB_PRIMARY']}\n{env['FYRR_SMB_ALICE']}\n{marker}\n",
        )
        settings = {
            "host": "127.0.0.1",
            "port": int(docker("port", cid, "445/tcp").split(":")[-1]),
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
        scope = {"share": "Team", "folder": "Docs"}

        # Change directory access without changing the file revision used for grant proofs.
        def revoke():
            docker("exec", cid, "chmod", "700", "/srv/team/Docs")

        def restore():
            docker("exec", cid, "chmod", "750", "/srv/team/Docs")

        yield settings, scope, env, "usr:profile:live:alice", revoke, restore
    finally:
        docker("rm", "-fv", cid)

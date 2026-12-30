"""Private Dovecot mailbox with two independently revocable app passwords."""

import imaplib
import secrets
import ssl
import subprocess
import time
from contextlib import contextmanager
from email import policy
from email.message import EmailMessage

IMAGE = (
    "dovecot/dovecot:2.3.21.1@sha256:"
    "547d28f9a893c93a1d2f6dc164880cd7bfa74009106dfa46b36a6a2ee636d921"
)


@contextmanager
def fixture(work, marker):
    config = work / "dovecot"
    config.mkdir()
    # Dovecot drops privileges before opening the reader password file.
    config.chmod(0o755)
    cert = config / "cert.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            config / "key.pem",
            "-out",
            cert,
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    env = {
        "IMAP_PRIMARY": secrets.token_hex(24),
        "IMAP_READER": secrets.token_hex(24),
        "SSL_CERT_FILE": str(cert),
    }
    (config / "dovecot.conf").write_text(f"""mail_home=/srv/mail/%Lu
mail_location=sdbox:~/Mail
mail_uid=1000
mail_gid=1000
protocols=imap
namespace inbox {{
 inbox=yes
 separator=/
 mailbox Trash {{
  auto=create
  special_use=\\Trash
 }}
}}
passdb {{
 driver = passwd-file
 args = scheme=PLAIN /etc/dovecot/reader
 result_failure = continue
}}
passdb {{
 driver = static
 args = password={env["IMAP_PRIMARY"]}
}}
userdb {{
 driver = static
 args = uid=1000 gid=1000 home=/srv/mail/%Lu
}}
ssl=required
ssl_cert=</etc/dovecot/cert.pem
ssl_key=</etc/dovecot/key.pem
listen=*
log_path=/dev/stdout
service imap-login {{
 inet_listener imap {{
  port = 0
 }}
}}
""")

    def rotate(password):
        # Dovecot reloads the file on second-resolution mtime changes.
        reader = config / "reader"
        if reader.exists():
            time.sleep(1.05)
        reader.write_text("ops:{PLAIN}" + password + "\n")
        reader.chmod(0o644)

    def restore():
        rotate(env["IMAP_READER"])

    restore()

    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()

    cid = docker("create", "-v", f"{config}:/etc/dovecot:ro", "-p", "127.0.0.1::993", IMAGE)
    try:
        docker("start", cid)
        port = int(docker("port", cid, "993/tcp").split(":")[-1])
        context = ssl.create_default_context(cafile=str(cert))
        for _ in range(30):
            try:
                mailbox = imaplib.IMAP4_SSL("127.0.0.1", port, ssl_context=context, timeout=10)
                break
            except (OSError, imaplib.IMAP4.error):
                time.sleep(0.2)
        else:
            raise TimeoutError("Dovecot not ready")
        with mailbox:
            mailbox.login("ops", env["IMAP_PRIMARY"])
            msg = EmailMessage(policy=policy.SMTP)
            msg["Subject"] = "Přehled"
            msg.set_content(marker)
            for folder in ("Projects/Reports", "Trash/Old"):
                if mailbox.create(folder)[0] != "OK":
                    raise RuntimeError("IMAP create failed")
            for folder in ("INBOX", "Projects/Reports", "Trash", "Trash/Old"):
                if mailbox.append(folder, None, None, msg.as_bytes())[0] != "OK":
                    raise RuntimeError("IMAP append failed")
        settings = {
            "host": "127.0.0.1",
            "port": port,
            "username": "ops",
            "password": {"env": "IMAP_PRIMARY"},
            "profiles": [
                {"user_id": "alice", "username": "ops", "password": {"env": "IMAP_READER"}}
            ],
        }
        yield (
            settings,
            {"mailboxes": ["*"]},
            env,
            "usr:profile:live:alice",
            lambda: rotate(secrets.token_hex(24)),
            restore,
        )
    finally:
        docker("rm", "-fv", cid)

"""Two private channels and a later public one the indexing bot never joins."""

import json
import os
import secrets
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

import requests

ZULIP = (
    "ghcr.io/zulip/zulip-server:13.5-0@sha256:"
    "1c928100b3e7744ab34da01418dbf8529a2403188ad4d7e1c5bc20792cf95fa6"
)
POSTGRES = (
    "ghcr.io/zulip/zulip-postgresql:18@sha256:"
    "be382d7cf1f9827d84ee60df5f50a478eb30517d8dc9f1bf433e56f864bc27da"
)
RABBITMQ = "rabbitmq:4.2@sha256:0b7d3c89232873db9efac8827086e3a886be3a44e5fd44ad6576988458e1925f"
MEMCACHED = (
    "memcached:alpine@sha256:6cddaa7796e9322de7ca2778b48ed7878c51b6514acaa68773f3282a75c76f32"
)
REDIS = "redis:7.4-bookworm@sha256:19f8c410eb398a34e767a57c9fd37cb9fb6e8c7b34439db8e8b856d861c10669"

# Bootstrap the root organization and accounts without invitations or passwords.
BOOTSTRAP = """
from zerver.actions.create_realm import do_create_realm
from zerver.actions.create_user import do_create_user
from zerver.models import UserProfile

realm = do_create_realm("", "Fyrr", invite_required=True)
owner = do_create_user("owner@example.invalid", None, realm, "Owner", acting_user=None,
                       role=UserProfile.ROLE_REALM_OWNER, realm_creation=True)
alice = do_create_user("alice@example.invalid", None, realm, "Alice", acting_user=owner)
bot = do_create_user("index-bot@example.invalid", None, realm, "Indexer", acting_user=owner,
                     bot_type=UserProfile.DEFAULT_BOT, bot_owner=owner)
print(owner.id, owner.delivery_email, owner.api_key, alice.id,
      bot.id, bot.delivery_email, bot.api_key)
"""


@contextmanager
def fixture(work: Path, marker: str):
    def docker(*args, **env):
        return subprocess.check_output(
            ["docker", *args], env={**os.environ, **env}, text=True, timeout=600
        ).strip()

    with ExitStack() as cleanup:
        network = docker("network", "create", f"fyrr-zulip-{work.name}")
        cleanup.callback(docker, "network", "rm", network)

        def start(image, *command, options=(), **env):
            flags = [flag for key in env for flag in ("-e", key)]
            cid = docker("create", "--network", network, *options, *flags, image, *command, **env)
            cleanup.callback(docker, "rm", "-fv", cid)
            docker("start", cid)
            return cid

        # Share loopback with the services and reserve the port before configuring Zulip.
        password = secrets.token_hex(32)
        db = start(
            POSTGRES,
            "postgres",
            "-F",
            options=("-p", "127.0.0.1::443"),
            POSTGRES_USER="zulip",
            POSTGRES_PASSWORD=password,
        )
        network = f"container:{db}"
        start(RABBITMQ, RABBITMQ_DEFAULT_USER="zulip", RABBITMQ_DEFAULT_PASS=password)
        start(
            MEMCACHED,
            "sh",
            "-ec",
            """echo 'mech_list: plain' > "$SASL_CONF_PATH"
            echo "zulip@localhost:$PASSWORD" > "$MEMCACHED_SASL_PWDB"
            exec memcached -S""",
            SASL_CONF_PATH="/home/memcache/memcached.conf",
            MEMCACHED_SASL_PWDB="/home/memcache/memcached-sasl-db",
            PASSWORD=password,
        )
        start(
            REDIS,
            "sh",
            "-ec",
            'exec docker-entrypoint.sh --requirepass "$PASSWORD"',
            PASSWORD=password,
        )
        host = docker("port", db, "443/tcp")
        url = f"https://{host}"
        app = start(
            ZULIP,
            CERTIFICATES="self-signed",
            CONFIG_application_server__queue_workers_multiprocess="false",
            CONFIG_application_server__uwsgi_processes="2",
            SETTING_EXTERNAL_HOST=host,
            SETTING_FAKE_EMAIL_DOMAIN="example.invalid",
            SETTING_ZULIP_ADMINISTRATOR="owner@example.invalid",
            SETTING_EMAIL_BACKEND="django.core.mail.backends.dummy.EmailBackend",
            SECRETS_postgres_password=password,
            SECRETS_rabbitmq_password=password,
            SECRETS_memcached_password=password,
            SECRETS_redis_password=password,
        )
        docker(
            "exec",
            app,
            "sh",
            "-ec",
            "until curl -fs --cacert /etc/ssl/certs/zulip.combined-chain.crt "
            "https://127.0.0.1/health >/dev/null; do sleep 1; done",
        )
        output = docker(
            "exec",
            "-u",
            "zulip",
            app,
            "/home/zulip/deployments/current/manage.py",
            "shell",
            "-c",
            BOOTSTRAP,
        )
        owner, email, key, alice, bot, bot_email, bot_key = output.splitlines()[-1].split()
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False
        cert = work / "zulip.crt"
        cert.write_text(docker("exec", app, "cat", "/etc/ssl/certs/zulip.combined-chain.crt"))
        session.verify = str(cert)
        session.auth = (email, key)

        def api(method, path, **data):
            response = session.request(
                method, url + "/api/v1/" + path, data=data, timeout=15, allow_redirects=False
            )
            response.raise_for_status()
            return response.json()

        def channel(name, *, private):
            stream = api(
                "POST",
                "channels/create",
                name=name,
                invite_only=json.dumps(private),
                history_public_to_subscribers="true",
                subscribers=json.dumps([int(owner), int(bot)] if private else [int(owner)]),
            )["id"]
            api("POST", "messages", type="stream", to=stream, topic="Handbook", content=marker)
            return stream

        # Dense search can return unrelated welcome messages after revocation.
        defaults = [str(c["stream_id"]) for c in api("GET", "streams")["streams"]]
        stream = channel("Private", private=True)
        other = channel("Staff", private=True)
        news = None

        def check_public():
            if news is None or api("GET", f"streams/{news}")["stream"]["invite_only"] is not False:
                raise AssertionError("Expected a public Zulip channel")
            # Sync grants go to active human subscribers. Only the control should
            # find this topic, even though the bot can read it without joining.
            if api("GET", f"streams/{news}/members")["subscribers"] != [int(owner)]:
                raise AssertionError("Expected only the owner subscribed to News")

        def add_public_channel():
            nonlocal news
            news = channel("News", private=False)
            check_public()
            return str(news), "Handbook"

        def check_membership(subscribed):
            ids = api("GET", f"streams/{stream}/members")["subscribers"]
            expected = {int(owner), int(bot)}
            if subscribed:
                expected.add(int(alice))
            staff = api("GET", f"streams/{other}/members")["subscribers"]
            if set(ids) != expected or set(staff) != {int(owner), int(bot)}:
                raise RuntimeError("Unexpected Zulip membership")

        def revoke():
            api(
                "DELETE",
                "users/me/subscriptions",
                subscriptions='["Private"]',
                principals=json.dumps([int(alice)]),
                send_messages_to_removed_subscribers="false",
            )
            check_membership(False)

        def restore():
            api(
                "POST",
                "users/me/subscriptions",
                subscriptions='[{"name":"Private"}]',
                principals=json.dumps([int(alice)]),
                send_new_subscription_messages="false",
            )
            check_membership(True)

        restore()
        settings = {
            "api_endpoint": url,
            "bot_email": bot_email,
            "api_key": {"env": "FYRR_ZULIP_API_KEY"},
        }
        scope = {"include": ["*"], "exclude": defaults}
        env = {"FYRR_ZULIP_API_KEY": bot_key, "REQUESTS_CA_BUNDLE": str(cert)}
        control = (
            f"usr:zulip:{host}:{owner}",
            (str(stream), "Handbook"),
            (str(other), "Handbook"),
            add_public_channel,
        )
        yield settings, scope, env, f"usr:zulip:{host}:{alice}", revoke, restore, control
        check_public()

"""One Discord message in a private channel opened to a single ordinary member."""

import time
from contextlib import ExitStack, contextmanager

import requests

API = "https://discord.com"
VIEW = 1 << 10
READ = VIEW | (1 << 16)  # VIEW_CHANNEL and READ_MESSAGE_HISTORY
ADMINISTRATOR = 1 << 3


@contextmanager
def account(case, credentials):
    scope = case["scope"]
    guild, channel = scope["guild_id"], scope["channel_id"]
    (member,) = scope["user_ids"]
    message = case["expected"]["root_id"].rsplit(":", 1)[1]

    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False
        session.headers["Authorization"] = "Bot " + credentials["token"]
        session.headers["User-Agent"] = "DiscordBot (https://example.com, 1)"

        def api(method, path, **data):
            response = session.request(
                method,
                API + "/api/v10" + path,
                json=data or None,
                timeout=30,
                allow_redirects=False,
            )
            response.raise_for_status()
            return response.json() if response.content else None

        def record():
            found = api("GET", f"/channels/{channel}/messages/{message}")
            return found["id"], found["content"], found["edited_timestamp"]

        original = record()

        # A bot cannot read as the member. Discord derives the member's access from these
        # rows, so require that nothing except their own channel overwrite can grant it.
        def allowed():
            server = api("GET", f"/guilds/{guild}")
            user = api("GET", f"/guilds/{guild}/members/{member}")
            room = api("GET", f"/channels/{channel}")
            rows = {row["id"]: row for row in room["permission_overwrites"]}
            everyone = next(role for role in server["roles"] if role["id"] == guild)
            if (
                room["guild_id"] != guild
                or server["owner_id"] == member
                or user["user"].get("bot", False)
                or user["roles"]
                or int(everyone["permissions"]) & ADMINISTRATOR
                or not int(rows[guild]["deny"]) & VIEW
            ):
                raise AssertionError("Another rule decides the member's access")
            return member in rows and int(rows[member]["allow"]) & READ == READ

        def check_access(expected):
            deadline = time.monotonic() + 60
            while allowed() != expected:
                if time.monotonic() > deadline:
                    raise AssertionError("Unexpected Discord channel access")
                time.sleep(2)
            if record() != original:
                raise AssertionError("Indexed message changed")

        overwrite = f"/channels/{channel}/permissions/{member}"

        def revoke():
            api("DELETE", overwrite)
            check_access(False)

        def restore():
            api("PUT", overwrite, type=1, allow=str(READ), deny="0")
            check_access(True)

        # Stop before the first change if the member is privileged or the channel is open.
        allowed()
        cleanup.callback(restore)
        restore()
        settings = {"bot_token": {"env": "FYRR_DISCORD_TOKEN"}}
        env = {"FYRR_DISCORD_TOKEN": credentials["token"]}
        reader = f"usr:discord:discord.com:{guild}:{member}"
        yield settings, scope, env, reader, revoke, restore

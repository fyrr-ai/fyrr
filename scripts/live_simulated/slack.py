"""One message in a private channel. The reader loses it when they leave the channel.

https://docs.slack.dev/reference/methods/conversations.members
https://docs.slack.dev/reference/methods/conversations.history
"""

from contextlib import contextmanager

from slack.fake_slack import FakeServer, FakeSlack


@contextmanager
def fixture(work, marker):
    world = FakeSlack()
    world.user("U002")
    world.channel("C002", "platform-private", private=True)
    world.post("C002", marker)

    def restore():
        world.set_members("C002", ["U001", "U002"])

    def revoke():
        world.set_members("C002", ["U001"])

    restore()
    with FakeServer(world) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "workspace_id": world.workspace,
            "token": {"env": "FYRR_SIMULATED_SLACK"},
        }
        scope = {"include": ["C002"], "channel_types": ["private_channel"]}
        env = {"FYRR_SIMULATED_SLACK": world.token}
        yield settings, scope, env, f"usr:slack.com:{world.workspace}:U002", revoke, restore

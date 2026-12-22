"""An issue and a file in a private repository, on the stateful server of the connector tests.

Alice loses access when removed as a collaborator. The owner stays on the list.

https://docs.github.com/en/rest/collaborators/collaborators
"""

from contextlib import contextmanager

from github.fake_github import FakeGitHub, FakeServer


@contextmanager
def fixture(work, marker):
    world = FakeGitHub()
    world.topic(body=f"Notes {marker}")
    world.branch(1, {"README.md": f"# Notes\n\n{marker}\n"})
    world.collaborator(1, 40, login="owner")
    alice = world.collaborator(1, 41, login="alice")
    settings = {
        "app_id": world.app_id,
        "installation_id": world.installation_id,
        "account_id": world.account_id,
        "private_key": {"env": "FYRR_SIMULATED_GITHUB_KEY"},
    }
    scope = {"repositories": [{"id": 1, "branch": "main"}]}
    env = {"FYRR_SIMULATED_GITHUB_KEY": world.key}
    access = world.acls[1]
    with FakeServer(world) as server:
        settings["api_endpoint"] = server.endpoint
        yield (
            settings,
            scope,
            env,
            "usr:github.com:41",
            lambda: access.remove(alice),
            lambda: access.append(alice),
        )

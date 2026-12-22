"""One issue in a private team. Losing access means leaving the team.

https://linear.app/developers/graphql
https://linear.app/docs/private-teams
https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql

`Query.team` cannot be null, so a team that the user cannot see is an error. Linear does not
document the body. This one was recorded for an unknown team, not for a private one:
https://github.com/Synapsium-Labs/overlord/pull/2122 (error-linear-forbidden.json)
"""

import json
from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

TEAM = "3d9a4c1e-52b7-4f0e-8c64-9b1f7a2e5d30"
# The answer has exactly these fields. Another document needs another answer.
QUERY = """query TeamIssues($team: String!, $after: String) { team(id: $team) { id
issues(first: 50, after: $after, includeArchived: false, includeSubTeams: false) {
nodes { id identifier title description url updatedAt team { id } project { name } state { name } }
pageInfo { hasNextPage endCursor } } } }"""
DENIED = {
    "message": "Entity not found: Team",
    "path": ["team"],
    "locations": [{"line": 3, "column": 3}],
    "extensions": {
        "type": "invalid input",
        "code": "INPUT_ERROR",
        "statusCode": 400,
        "userError": True,
        "userPresentableMessage": "Could not find referenced Team.",
    },
}


@contextmanager
def fixture(work, marker):
    issue = {
        "id": "7c2e91b4-0d3f-4a86-b5e9-1f6d8a0c4b72",
        "identifier": "HAN-7",
        "title": "Describe the release steps",
        "description": marker,
        "url": "https://linear.app/example-team/issue/HAN-7/describe-the-release-steps",
        "updatedAt": "2026-03-01T10:00:00.123Z",
        "team": {"id": TEAM},
        "project": None,
        "state": {"name": "Todo"},
    }
    page = {"nodes": [issue], "pageInfo": {"hasNextPage": False, "endCursor": issue["id"]}}

    def answer(request):
        if (request.method, request.path, request.query) != ("POST", "/graphql", {}):
            return 404, {}
        body = json.loads(request.body)
        if body["query"].split() != QUERY.split() or body["variables"] != {
            "team": TEAM,
            "after": None,
        }:
            return 400, {"errors": [{"message": "Unexpected document or variables"}]}
        if not request.allowed:
            return 200, {"errors": [DENIED], "data": None}
        return 200, {"data": {"team": {"id": TEAM, "issues": page}}}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "api_key": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "api_key": {"env": ALICE}}],
        }
        scope = {"team_ids": [TEAM]}
        reader = "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore

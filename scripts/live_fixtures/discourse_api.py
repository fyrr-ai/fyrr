"""Single-user API key on a login-required Discourse server."""

from functools import partial

from . import discourse

fixture = partial(discourse.fixture, login=True)

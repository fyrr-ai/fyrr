"""Bundled Forgejo provider for issues, pull requests and repository files."""

from .._gitea import ForgeSnapshot, ForgeSpec
from .config import Scope, Settings


class Forgejo(ForgeSnapshot):
    Settings = Settings
    Scope = Scope
    _spec = ForgeSpec(name="forgejo", default_endpoint="https://codeberg.org")

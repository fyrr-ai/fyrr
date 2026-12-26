"""Bundled Gitea provider for issues, pull requests and repository files."""

from .._gitea import ForgeSnapshot, ForgeSpec
from .config import Scope, Settings


class Gitea(ForgeSnapshot):
    Settings = Settings
    Scope = Scope
    _spec = ForgeSpec(name="gitea", default_endpoint="https://gitea.com")

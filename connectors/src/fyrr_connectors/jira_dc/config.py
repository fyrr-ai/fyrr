"""One numeric Jira Data Center project."""

from .._atlassian_dc import Settings as Settings
from ..config import ConfigModel, setting


class Scope(ConfigModel):
    project_id: int = setting(description="Numeric Jira project ID", minimum=1, maximum=2**63 - 1)

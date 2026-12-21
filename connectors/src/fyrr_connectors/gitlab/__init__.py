"""Bundled GitLab provider. Discovery does not load the HTTP client."""

__all__ = ["GitLab"]


def __getattr__(name):
    if name == "GitLab":
        from .connector import GitLab

        return GitLab
    raise AttributeError(name)

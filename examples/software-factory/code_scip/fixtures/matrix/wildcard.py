from alternate import retry  # type: ignore[import-not-found]
from service import *  # type: ignore[import-not-found]  # noqa: F403


def send():
    return retry(1)

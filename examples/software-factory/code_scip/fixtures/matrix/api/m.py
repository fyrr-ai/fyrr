from . import local
from .service import retry
from .x import direct


def go():
    return retry(1), direct(2), local(3)

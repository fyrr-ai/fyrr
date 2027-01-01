from alternate import retry

before = retry
from service import *  # noqa: E402, F403

handler = retry
try:
    early = direct  # noqa: F405
except NameError:
    missing = True

from alternate import retry  # noqa: E402
from service import retry as direct  # noqa: E402

after = retry
stable = direct


def local():
    return 3


keep = local

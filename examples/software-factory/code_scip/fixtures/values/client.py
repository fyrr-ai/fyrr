import alternate
from compat import retry as indirect
from service import retry as direct

try:
    from service import retry as work
except ImportError:
    from alternate import retry as work

handler = work
fn = indirect
ok = direct
other = alternate.retry


def pick(work):
    return work, direct, indirect

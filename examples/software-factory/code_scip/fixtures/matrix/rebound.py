from compat import retry as indirect  # type: ignore[import-not-found]
from service import retry as direct  # type: ignore[import-not-found]
from service import retry as wrapped
from wildcard import send  # type: ignore[import-not-found]

try:
    from service import retry
except ImportError:
    from alternate import retry  # type: ignore[import-not-found]


def wrap(fn):
    return fn


def over(order):
    return order


over = wrap(over)


@wrap
def decorated(order):
    return order


def twice(order):
    return order


def twice(order):  # type: ignore[no-redef]  # noqa: F811
    return order + 1


wrapped = over  # noqa: F811
over(1)
decorated(1)
twice(1)
wrapped(1)
retry(1)

direct(1)
indirect(1)
send()


def captured(fn):
    return fn


match wrap:
    case captured:  # noqa: F811
        pass
captured(1)

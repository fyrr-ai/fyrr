from alternate import retry as work
from service import retry
from service import retry as work  # noqa: F811

try:
    _ = anext
except NameError:
    from service import retry as anext

step = anext
default = retry


class Client:
    if __name__ == "__main__":
        from alternate import retry
    handler = retry

    from alternate import retry as work

    direct = work
    first = [x for x in (work,)]  # noqa: RUF012
    later = [x for _ in (1,) for x in (work,)]  # noqa: RUF012
    deferred = (work for _ in (1,))


def advance(items):
    from service import retry as restart

    return anext(items), restart()

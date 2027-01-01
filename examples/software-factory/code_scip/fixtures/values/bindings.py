from service import retry
from service import retry as work


class Direct:
    from alternate import retry as work

    pick = lambda value=work: (value, work)  # noqa: E731


class Fallback:
    try:
        import missing_dependency
        from service import retry as work
    except ImportError:
        from alternate import retry as work

    pick = lambda value=work: (value, work)  # noqa: E731


match [[1]][0]:
    case [*retry]:  # noqa: F811
        saved = retry, work
